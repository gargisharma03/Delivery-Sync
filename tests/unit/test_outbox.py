import sqlite3
from pathlib import Path
import pytest

from delivery_sync.client.outbox import InvalidLocalTransitionError, OutboxRepository
from delivery_sync.client.store import init_db
from delivery_sync.shared.schemas import DeliveryState, EventType


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "client_test.db"


@pytest.fixture
def repo(db_path: Path) -> OutboxRepository:
    conn = init_db(db_path)
    repository = OutboxRepository(conn)
    repository.seed_manifest(
        delivery_id="DEL-101",
        device_id="RIDER-01",
        assignment_version=1,
        initial_state=DeliveryState.ASSIGNED,
    )
    yield repository
    conn.close()


def test_happy_path_contiguous_seq_and_optimistic_state(repo: OutboxRepository) -> None:
    """Valid offline actions allocate contiguous seq numbers and advance optimistic state."""
    ev1 = repo.record_event("DEL-101", "RIDER-01", EventType.ARRIVE_PICKUP)
    ev2 = repo.record_event("DEL-101", "RIDER-01", EventType.PICK_UP, payload={"note": "Bag sealed"})

    assert ev1.seq == 1
    assert ev2.seq == 2
    assert ev1.event_id != ev2.event_id

    pending = repo.fetch_pending()
    assert [e.event_id for e in pending] == [ev1.event_id, ev2.event_id]

    row = repo.conn.execute(
        "SELECT optimistic_state, authoritative_state FROM local_deliveries WHERE delivery_id = ?",
        ("DEL-101",),
    ).fetchone()
    assert row["optimistic_state"] == DeliveryState.PICKED_UP.value
    assert row["authoritative_state"] == DeliveryState.ASSIGNED.value  # server hasn't acked yet


def test_invalid_transition_rolls_back_cleanly(repo: OutboxRepository) -> None:
    """Attempting to skip states raises an error and leaves seq and outbox untouched."""
    with pytest.raises(InvalidLocalTransitionError):
        repo.record_event("DEL-101", "RIDER-01", EventType.DELIVER)

    assert repo.fetch_pending() == []

    stream = repo.conn.execute(
        "SELECT next_seq FROM client_streams WHERE delivery_id = ? AND device_id = ?",
        ("DEL-101", "RIDER-01"),
    ).fetchone()
    assert stream["next_seq"] == 1


def test_unique_seq_constraint_enforced_by_sqlite(repo: OutboxRepository) -> None:
    """Database UNIQUE(delivery_id, device_id, seq) prevents duplicate sequence insertion."""
    ev1 = repo.record_event("DEL-101", "RIDER-01", EventType.ARRIVE_PICKUP)

    with pytest.raises(sqlite3.IntegrityError):
        with repo.conn:
            repo.conn.execute(
                """
                INSERT INTO outbox
                    (event_id, delivery_id, device_id, seq, event_type,
                     assignment_version, body_json, status, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                (
                    "different-event-id",
                    ev1.delivery_id,
                    ev1.device_id,
                    ev1.seq,  # duplicate seq=1 on same stream
                    ev1.event_type.value,
                    ev1.assignment_version,
                    ev1.model_dump_json(),
                    ev1.client_created_at.isoformat(),
                ),
            )


def test_crash_point_cp1_before_commit_leaves_no_partial_state(db_path: Path) -> None:
    """CP1: Crash mid-transaction before commit leaves outbox empty and seq at 1."""
    conn = init_db(db_path)
    repo = OutboxRepository(conn)
    repo.seed_manifest("DEL-101", "RIDER-01")

    with pytest.raises(RuntimeError, match="Simulated power loss"):
        with conn:
            conn.execute(
                """
                INSERT INTO outbox
                    (event_id, delivery_id, device_id, seq, event_type,
                     assignment_version, body_json, status, created_at)
                VALUES ('uncommitted-id', 'DEL-101', 'RIDER-01', 1, 'ARRIVE_PICKUP',
                        1, '{}', 'PENDING', '2026-12-07T10:00:00Z')
                """
            )
            raise RuntimeError("Simulated power loss before commit")

    conn.close()

    # Reopen fresh connection simulating app restart after crash
    recovered_conn = init_db(db_path)
    recovered_repo = OutboxRepository(recovered_conn)
    assert recovered_repo.fetch_pending() == []

    stream = recovered_conn.execute(
        "SELECT next_seq FROM client_streams WHERE delivery_id = ? AND device_id = ?",
        ("DEL-101", "RIDER-01"),
    ).fetchone()
    assert stream["next_seq"] == 1
    recovered_conn.close()


def test_crash_point_cp2_after_commit_survives_restart_with_same_event_id(db_path: Path) -> None:
    """CP2: Crash after outbox commit preserves exact event_id, seq, and optimistic state."""
    conn = init_db(db_path)
    repo = OutboxRepository(conn)
    repo.seed_manifest("DEL-101", "RIDER-01")

    created_event = repo.record_event("DEL-101", "RIDER-01", EventType.ARRIVE_PICKUP)
    conn.close()  # Simulate abrupt app termination before network sync

    # Reopen fresh connection simulating app restart
    recovered_conn = init_db(db_path)
    recovered_repo = OutboxRepository(recovered_conn)
    pending = recovered_repo.fetch_pending()

    assert len(pending) == 1
    assert pending[0].event_id == created_event.event_id
    assert pending[0].seq == 1
    assert pending[0].event_type == EventType.ARRIVE_PICKUP

    row = recovered_conn.execute(
        "SELECT optimistic_state FROM local_deliveries WHERE delivery_id = ?",
        ("DEL-101",),
    ).fetchone()
    assert row["optimistic_state"] == DeliveryState.AT_PICKUP.value
    recovered_conn.close()