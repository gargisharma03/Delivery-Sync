from pathlib import Path
import pytest

from delivery_sync.client.outbox import OutboxRepository
from delivery_sync.client.store import init_db
from delivery_sync.client.sync import SyncEngine, TransportError
from delivery_sync.shared.schemas import (
    BatchIngestRequest,
    BatchIngestResponse,
    DeliveryState,
    EventOutcome,
    EventType,
    StreamAck,
)


class FakeServerTransport:
    """Simulates server responses and dropped network replies without needing HTTP."""

    def __init__(self) -> None:
        self.sent_batches: list[BatchIngestRequest] = []
        self.next_responses: list[BatchIngestResponse | Exception] = []

    def queue_response(self, item: BatchIngestResponse | Exception) -> None:
        self.next_responses.append(item)

    def send_batch(self, request: BatchIngestRequest) -> BatchIngestResponse:
        self.sent_batches.append(request)
        if not self.next_responses:
            raise AssertionError("No fake response queued")
        item = self.next_responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "sync_test.db"


def test_happy_path_sync_acks_outbox_and_updates_authoritative_state(db_path: Path) -> None:
    conn = init_db(db_path)
    repo = OutboxRepository(conn)
    repo.seed_manifest("DEL-201", "RIDER-02")

    ev1 = repo.record_event("DEL-201", "RIDER-02", EventType.ARRIVE_PICKUP)
    ev2 = repo.record_event("DEL-201", "RIDER-02", EventType.PICK_UP)

    transport = FakeServerTransport()
    transport.queue_response(
        BatchIngestResponse(
            outcomes=[
                EventOutcome(event_id=ev1.event_id, delivery_id="DEL-201", device_id="RIDER-02", seq=1, status="applied"),
                EventOutcome(event_id=ev2.event_id, delivery_id="DEL-201", device_id="RIDER-02", seq=2, status="applied"),
            ],
            stream_acks=[
                StreamAck(
                    delivery_id="DEL-201",
                    device_id="RIDER-02",
                    highest_contiguous_seq=2,
                    authoritative_state=DeliveryState.PICKED_UP,
                    assignment_version=1,
                )
            ],
        )
    )

    engine = SyncEngine(conn, transport)
    engine.sync_once()

    assert repo.fetch_pending() == []
    row = conn.execute(
        "SELECT optimistic_state, authoritative_state FROM local_deliveries WHERE delivery_id = 'DEL-201'"
    ).fetchone()
    assert row["optimistic_state"] == DeliveryState.PICKED_UP.value
    assert row["authoritative_state"] == DeliveryState.PICKED_UP.value
    conn.close()


def test_scenario_s2_dropped_response_retries_same_event_id_and_reconciles(db_path: Path) -> None:
    """S2: Server commits event, response drops; client retries same event_id and gets duplicate ack."""
    conn = init_db(db_path)
    repo = OutboxRepository(conn)
    repo.seed_manifest("DEL-202", "RIDER-02")
    ev1 = repo.record_event("DEL-202", "RIDER-02", EventType.ARRIVE_PICKUP)

    transport = FakeServerTransport()
    # Attempt 1: network drops response after server applied it
    transport.queue_response(TransportError("Connection reset before response"))
    # Attempt 2: server recognizes duplicate event_id and returns cumulative ack
    transport.queue_response(
        BatchIngestResponse(
            outcomes=[
                EventOutcome(event_id=ev1.event_id, delivery_id="DEL-202", device_id="RIDER-02", seq=1, status="duplicate"),
            ],
            stream_acks=[
                StreamAck(
                    delivery_id="DEL-202",
                    device_id="RIDER-02",
                    highest_contiguous_seq=1,
                    authoritative_state=DeliveryState.AT_PICKUP,
                    assignment_version=1,
                )
            ],
        )
    )

    engine = SyncEngine(conn, transport)

    with pytest.raises(TransportError):
        engine.sync_once()

    # Event must still be PENDING with retry_count=1 and identical event_id
    pending = repo.fetch_pending()
    assert len(pending) == 1
    assert pending[0].event_id == ev1.event_id

    # Second attempt succeeds and marks ACKED
    engine.sync_once()
    assert repo.fetch_pending() == []
    assert transport.sent_batches[0].events[0].event_id == transport.sent_batches[1].events[0].event_id
    conn.close()


def test_option1_held_event_remains_pending_until_cumulative_ack_advances(db_path: Path) -> None:
    """Option 1: Server returns status='held' for gap; client keeps it PENDING until contiguous ack arrives."""
    conn = init_db(db_path)
    repo = OutboxRepository(conn)
    repo.seed_manifest("DEL-203", "RIDER-02")
    ev1 = repo.record_event("DEL-203", "RIDER-02", EventType.ARRIVE_PICKUP)

    transport = FakeServerTransport()
    transport.queue_response(
        BatchIngestResponse(
            outcomes=[
                EventOutcome(
                    event_id=ev1.event_id,
                    delivery_id="DEL-203",
                    device_id="RIDER-02",
                    seq=1,
                    status="held",
                    expected_seq=1,
                )
            ],
            stream_acks=[
                StreamAck(
                    delivery_id="DEL-203",
                    device_id="RIDER-02",
                    highest_contiguous_seq=0,
                    authoritative_state=DeliveryState.ASSIGNED,
                    assignment_version=1,
                )
            ],
        )
    )

    engine = SyncEngine(conn, transport)
    engine.sync_once()

    # Must NOT be marked ACKED while held
    pending = repo.fetch_pending()
    assert [e.event_id for e in pending] == [ev1.event_id]
    conn.close()


def test_scenario_s7_quarantined_conflict_rebases_optimistic_state_to_server_truth(db_path: Path) -> None:
    """S7: Dispatcher cancelled while rider was offline; rider's event is quarantined and local state rebases."""
    conn = init_db(db_path)
    repo = OutboxRepository(conn)
    repo.seed_manifest("DEL-204", "RIDER-02")
    ev1 = repo.record_event("DEL-204", "RIDER-02", EventType.ARRIVE_PICKUP)

    transport = FakeServerTransport()
    transport.queue_response(
        BatchIngestResponse(
            outcomes=[
                EventOutcome(
                    event_id=ev1.event_id,
                    delivery_id="DEL-204",
                    device_id="RIDER-02",
                    seq=1,
                    status="quarantined",
                    reason_code="invalid_transition_terminal",
                )
            ],
            stream_acks=[
                StreamAck(
                    delivery_id="DEL-204",
                    device_id="RIDER-02",
                    highest_contiguous_seq=1,
                    authoritative_state=DeliveryState.CANCELLED,
                    assignment_version=1,
                )
            ],
        )
    )

    engine = SyncEngine(conn, transport)
    engine.sync_once()

    # Removed from PENDING queue and recorded as QUARANTINED with reason
    assert repo.fetch_pending() == []
    outbox_row = conn.execute(
        "SELECT status, reason_code FROM outbox WHERE event_id = ?", (ev1.event_id,)
    ).fetchone()
    assert outbox_row["status"] == "QUARANTINED"
    assert outbox_row["reason_code"] == "invalid_transition_terminal"

    # Optimistic local view snaps back to authoritative CANCELLED state
    delivery_row = conn.execute(
        "SELECT optimistic_state, authoritative_state FROM local_deliveries WHERE delivery_id = 'DEL-204'"
    ).fetchone()
    assert delivery_row["authoritative_state"] == DeliveryState.CANCELLED.value
    assert delivery_row["optimistic_state"] == DeliveryState.CANCELLED.value
    conn.close()