from datetime import datetime
from enum import Enum
from typing import Any, Literal
from uuid import uuid4
from pydantic import BaseModel, Field


class DeliveryState(str, Enum):
    CREATED = "CREATED"
    ASSIGNED = "ASSIGNED"
    AT_PICKUP = "AT_PICKUP"
    PICKED_UP = "PICKED_UP"
    IN_TRANSIT = "IN_TRANSIT"
    AT_DROP = "AT_DROP"
    DELIVERED = "DELIVERED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class EventType(str, Enum):
    ASSIGN = "ASSIGN"
    ARRIVE_PICKUP = "ARRIVE_PICKUP"
    PICK_UP = "PICK_UP"
    START_TRANSIT = "START_TRANSIT"
    ARRIVE_DROP = "ARRIVE_DROP"
    DELIVER = "DELIVER"
    FAIL = "FAIL"
    CANCEL = "CANCEL"


class DeliveryEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    delivery_id: str
    device_id: str
    seq: int = Field(ge=1)
    event_type: EventType
    event_class: Literal["critical"] = "critical"
    assignment_version: int = Field(ge=1)
    schema_version: int = 1
    payload: dict[str, Any] = Field(default_factory=dict)
    client_created_at: datetime


class BatchIngestRequest(BaseModel):
    events: list[DeliveryEvent] = Field(min_length=1, max_length=100)


class EventOutcome(BaseModel):
    event_id: str
    delivery_id: str
    device_id: str
    seq: int
    status: Literal["applied", "duplicate", "held", "quarantined"]
    reason_code: str | None = None
    expected_seq: int | None = None


class StreamAck(BaseModel):
    delivery_id: str
    device_id: str
    highest_contiguous_seq: int
    authoritative_state: DeliveryState
    assignment_version: int


class BatchIngestResponse(BaseModel):
    outcomes: list[EventOutcome]
    stream_acks: list[StreamAck]