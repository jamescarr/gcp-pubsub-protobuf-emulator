import pytest

from orders.v1.order_event_pb2 import OrderEvent
from orders_demo.envelope import (
    InvalidEvent,
    decode_event,
    derived_event_id,
    encode_event,
)


def paid_event() -> OrderEvent:
    event = OrderEvent(
        event_id="evt-paid-1",
        order_id="ord-1",
        occurred_at_unix_ms=1_700_000_000_000,
        source="test",
        correlation_id="corr-1",
        causation_id="evt-placed-1",
    )
    event.order_paid.payment_id = "pay-1"
    event.order_paid.amount.currency_code = "USD"
    event.order_paid.amount.amount_minor = 1999
    return event


def test_round_trip_keeps_fields_attributes_and_ordering_key():
    event = paid_event()
    wire = encode_event(event)

    assert wire.attributes == {"event_type": "OrderPaid", "event_id": "evt-paid-1"}
    assert wire.ordering_key == "ord-1"
    decoded = decode_event(wire.data, wire.attributes)
    assert decoded == event
    assert decoded.WhichOneof("payload") == "order_paid"


def test_encode_rejects_event_without_payload():
    with pytest.raises(InvalidEvent) as raised:
        encode_event(OrderEvent(event_id="evt-1", order_id="ord-1"))
    assert raised.value.reason == "invalid_payload"


def test_derived_event_id_is_deterministic_and_type_specific():
    assert derived_event_id("evt-1", "OrderPaid") == derived_event_id("evt-1", "OrderPaid")
    assert derived_event_id("evt-1", "OrderPaid") != derived_event_id("evt-1", "OrderShipped")
