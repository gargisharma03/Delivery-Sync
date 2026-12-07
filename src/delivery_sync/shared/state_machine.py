from delivery_sync.shared.schemas import DeliveryState, EventType

TERMINAL_STATES: frozenset[DeliveryState] = frozenset({
    DeliveryState.DELIVERED,
    DeliveryState.FAILED,
    DeliveryState.CANCELLED,
})

EVENT_TO_TARGET_STATE: dict[EventType, DeliveryState] = {
    EventType.ASSIGN: DeliveryState.ASSIGNED,
    EventType.ARRIVE_PICKUP: DeliveryState.AT_PICKUP,
    EventType.PICK_UP: DeliveryState.PICKED_UP,
    EventType.START_TRANSIT: DeliveryState.IN_TRANSIT,
    EventType.ARRIVE_DROP: DeliveryState.AT_DROP,
    EventType.DELIVER: DeliveryState.DELIVERED,
    EventType.FAIL: DeliveryState.FAILED,
    EventType.CANCEL: DeliveryState.CANCELLED,
}

ALLOWED_TRANSITIONS: dict[DeliveryState, frozenset[DeliveryState]] = {
    DeliveryState.CREATED: frozenset({DeliveryState.ASSIGNED, DeliveryState.CANCELLED}),
    DeliveryState.ASSIGNED: frozenset({
        DeliveryState.AT_PICKUP,
        DeliveryState.CANCELLED,
        DeliveryState.ASSIGNED,  # server-authored reassignment
    }),
    DeliveryState.AT_PICKUP: frozenset({DeliveryState.PICKED_UP, DeliveryState.CANCELLED}),
    DeliveryState.PICKED_UP: frozenset({
        DeliveryState.IN_TRANSIT,
        DeliveryState.FAILED,
        DeliveryState.CANCELLED,
    }),
    DeliveryState.IN_TRANSIT: frozenset({
        DeliveryState.AT_DROP,
        DeliveryState.FAILED,
        DeliveryState.CANCELLED,
    }),
    DeliveryState.AT_DROP: frozenset({DeliveryState.DELIVERED, DeliveryState.FAILED}),
    DeliveryState.DELIVERED: frozenset(),
    DeliveryState.FAILED: frozenset(),
    DeliveryState.CANCELLED: frozenset(),
}


def get_next_state(current: DeliveryState, event_type: EventType) -> DeliveryState | None:
    target = EVENT_TO_TARGET_STATE.get(event_type)
    if target is None or current in TERMINAL_STATES:
        return None
    if target in ALLOWED_TRANSITIONS.get(current, frozenset()):
        return target
    return None