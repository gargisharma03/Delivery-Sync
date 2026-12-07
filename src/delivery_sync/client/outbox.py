import sqlite3
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from delivery_sync.shared.schemas import DeliveryEvent, DeliveryState, EventType
from delivery_sync.shared.state_machine import get_next_state


class InvalidLocalTransitionError(ValueError):
    """Raised when a rider attempts an action invalid for the local state."""


class OutboxRepository:
    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def seed_manifest(
        self,
        delivery_id: str,
        device_id: str,
        assignment_version: int = 1,
        initial_state: DeliveryState = DeliveryState.ASSIGNED,
    ) -> None:
        """Caches an assigned delivery locally so the rider can work offline."""
        now = datetime.now(timezone.utc).isoformat()
        with self.conn:
            self.conn.execute(
                """
                INSERT INTO local_deliveries
                    (delivery_id, device_id, assignment_version, optimistic_state, authoritative_state, updated_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(delivery_id) DO UPDATE SET
                    device_id = excluded.device_id,
                    assignment_version = excluded.assignment_version,
                    optimistic_state = excluded.optimistic_state,
                    authoritative_state = excluded.authoritative_state,
                    updated_at = excluded.updated_at
                """,
                (
                    delivery_id,
                    device_id,
                    assignment_version,
                    initial_state.value,
                    initial_state.value,
                    now,
                ),
            )
            self.conn.execute(
                """
                INSERT OR IGNORE INTO client_streams (delivery_id, device_id, next_seq, last_acked_seq)
                VALUES (?, ?, 1, 0)
                """,
                (delivery_id, device_id),
            )

    def record_event(
        self,
        delivery_id: str,
        device_id: str,
        event_type: EventType,
        payload: dict[str, Any] | None = None,
        client_created_at: datetime | None = None,
        allow_optimistic_bypass: bool = False,
    ) -> DeliveryEvent:
        """
        Atomically:
        1. Validates the transition against local optimistic state (unless bypassed for fault tests).
        2. Allocates the next contiguous per-(delivery_id, device_id) seq.
        3. Inserts the event into the durable outbox.
        4. Advances the local optimistic state.
        """
        created_at = client_created_at or datetime.now(timezone.utc)

        with self.conn:
            row = self.conn.execute(
                """
                SELECT assignment_version, optimistic_state
                FROM local_deliveries
                WHERE delivery_id = ? AND device_id = ?
                """,
                (delivery_id, device_id),
            ).fetchone()

            if row is None:
                raise KeyError(f"Delivery {delivery_id} not cached for device {device_id}")

            current_state = DeliveryState(row["optimistic_state"])
            next_state = get_next_state(current_state, event_type)

            if next_state is None and not allow_optimistic_bypass:
                raise InvalidLocalTransitionError(
                    f"Cannot apply {event_type.value} from {current_state.value}"
                )

            stream_row = self.conn.execute(
                """
                SELECT next_seq FROM client_streams
                WHERE delivery_id = ? AND device_id = ?
                """,
                (delivery_id, device_id),
            ).fetchone()
            seq = int(stream_row["next_seq"])

            event = DeliveryEvent(
                event_id=str(uuid4()),
                delivery_id=delivery_id,
                device_id=device_id,
                seq=seq,
                event_type=event_type,
                assignment_version=int(row["assignment_version"]),
                payload=payload or {},
                client_created_at=created_at,
            )

            self.conn.execute(
                """
                INSERT INTO outbox
                    (event_id, delivery_id, device_id, seq, event_type,
                     assignment_version, body_json, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                (
                    event.event_id,
                    event.delivery_id,
                    event.device_id,
                    event.seq,
                    event.event_type.value,
                    event.assignment_version,
                    event.model_dump_json(),
                    created_at.isoformat(),
                ),
            )

            self.conn.execute(
                """
                UPDATE client_streams
                SET next_seq = ?
                WHERE delivery_id = ? AND device_id = ?
                """,
                (seq + 1, delivery_id, device_id),
            )

            if next_state is not None:
                self.conn.execute(
                    """
                    UPDATE local_deliveries
                    SET optimistic_state = ?, updated_at = ?
                    WHERE delivery_id = ?
                    """,
                    (next_state.value, created_at.isoformat(), delivery_id),
                )

        return event

    def fetch_pending(self, limit: int = 50) -> list[DeliveryEvent]:
        """Returns unacknowledged events ordered by stream sequence."""
        rows = self.conn.execute(
            """
            SELECT body_json FROM outbox
            WHERE status = 'PENDING'
            ORDER BY delivery_id ASC, seq ASC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        return [DeliveryEvent.model_validate_json(r["body_json"]) for r in rows]