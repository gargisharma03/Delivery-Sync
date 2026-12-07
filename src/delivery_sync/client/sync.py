import sqlite3
from datetime import datetime, timezone
from typing import Protocol
import httpx

from delivery_sync.client.outbox import OutboxRepository
from delivery_sync.shared.schemas import (
    BatchIngestRequest,
    BatchIngestResponse,
    DeliveryEvent,
    DeliveryState,
)
from delivery_sync.shared.state_machine import get_next_state


class TransportError(Exception):
    """Raised when network delivery or response receipt fails."""


class SyncTransport(Protocol):
    def send_batch(self, request: BatchIngestRequest) -> BatchIngestResponse:
        ...


class HttpxTransport:
    """Live HTTP transport talking to Teammate 2's FastAPI ingest endpoint."""

    def __init__(self, base_url: str, timeout_s: float = 5.0, client: httpx.Client | None = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.client = client or httpx.Client(base_url=self.base_url, timeout=timeout_s)

    def send_batch(self, request: BatchIngestRequest) -> BatchIngestResponse:
        try:
            resp = self.client.post(
                "/v1/events:batch",
                content=request.model_dump_json(),
                headers={"Content-Type": "application/json"},
            )
            resp.raise_for_status()
            return BatchIngestResponse.model_validate_json(resp.text)
        except httpx.HTTPError as exc:
            raise TransportError(f"Batch ingest request failed: {exc}") from exc


class SyncEngine:
    def __init__(self, conn: sqlite3.Connection, transport: SyncTransport) -> None:
        self.conn = conn
        self.repo = OutboxRepository(conn)
        self.transport = transport

    def sync_once(self, batch_limit: int = 50) -> BatchIngestResponse | None:
        """
        Fetches pending events in sequence order, sends one batch, and atomically
        reconciles cumulative acknowledgements, quarantined events, and local state.
        Returns None if outbox has no pending events.
        """
        pending = self.repo.fetch_pending(limit=batch_limit)
        if not pending:
            return None

        request = BatchIngestRequest(events=pending)

        try:
            response = self.transport.send_batch(request)
        except TransportError:
            self._record_retry_attempts(pending)
            raise

        self.apply_sync_response(response)
        return response

    def _record_retry_attempts(self, events: list[DeliveryEvent]) -> None:
        event_ids = [(e.event_id,) for e in events]
        with self.conn:
            self.conn.executemany(
                "UPDATE outbox SET retry_count = retry_count + 1 WHERE event_id = ?",
                event_ids,
            )

    def apply_sync_response(self, response: BatchIngestResponse) -> None:
        """
        Atomically applies cumulative acks, records quarantined rejections,
        and rebases optimistic local delivery state against server truth.
        """
        now = datetime.now(timezone.utc).isoformat()

        with self.conn:
            # 1. Process explicit per-event outcomes (specifically quarantined rejections)
            for outcome in response.outcomes:
                if outcome.status == "quarantined":
                    self.conn.execute(
                        """
                        UPDATE outbox
                        SET status = 'QUARANTINED', reason_code = ?
                        WHERE event_id = ? AND status = 'PENDING'
                        """,
                        (outcome.reason_code or "rejected_by_server", outcome.event_id),
                    )
                elif outcome.status in ("applied", "duplicate"):
                    self.conn.execute(
                        """
                        UPDATE outbox
                        SET status = 'ACKED'
                        WHERE event_id = ? AND status = 'PENDING'
                        """,
                        (outcome.event_id,),
                    )
                # Note: status == 'held' intentionally remains 'PENDING' until gap fills

            # 2. Apply cumulative stream acks and rebase local delivery state
            for ack in response.stream_acks:
                self.conn.execute(
                    """
                    UPDATE client_streams
                    SET last_acked_seq = MAX(last_acked_seq, ?)
                    WHERE delivery_id = ? AND device_id = ?
                    """,
                    (ack.highest_contiguous_seq, ack.delivery_id, ack.device_id),
                )

                self.conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'ACKED'
                    WHERE delivery_id = ? AND device_id = ?
                      AND seq <= ? AND status = 'PENDING'
                    """,
                    (ack.delivery_id, ack.device_id, ack.highest_contiguous_seq),
                )

                # Rebase optimistic_state by replaying any still-PENDING events on top of authoritative_state
                remaining_rows = self.conn.execute(
                    """
                    SELECT body_json FROM outbox
                    WHERE delivery_id = ? AND device_id = ? AND status = 'PENDING'
                    ORDER BY seq ASC
                    """,
                    (ack.delivery_id, ack.device_id),
                ).fetchall()

                rebased_state = ack.authoritative_state
                for row in remaining_rows:
                    ev = DeliveryEvent.model_validate_json(row["body_json"])
                    candidate = get_next_state(rebased_state, ev.event_type)
                    if candidate is not None:
                        rebased_state = candidate

                self.conn.execute(
                    """
                    UPDATE local_deliveries
                    SET authoritative_state = ?,
                        optimistic_state = ?,
                        assignment_version = ?,
                        updated_at = ?
                    WHERE delivery_id = ? AND device_id = ?
                    """,
                    (
                        ack.authoritative_state.value,
                        rebased_state.value,
                        ack.assignment_version,
                        now,
                        ack.delivery_id,
                        ack.device_id,
                    ),
                )