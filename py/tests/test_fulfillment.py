from orders.v1.order_event_pb2 import OrderEvent
from orders_demo.fulfillment import react


def placed_event() -> OrderEvent:
    return OrderEvent(
        event_id="evt-placed-1",
        order_id="ord-1",
        occurred_at_unix_ms=1_700_000_000_000,
        source="storefront-ts",
        correlation_id="corr-1",
        order_placed=OrderEvent.OrderPlaced(
            customer_id="cust-1",
            total=OrderEvent.Money(currency_code="USD", amount_minor=3998),
        ),
    )


def test_react_twice_returns_the_same_event_ids():
    first = react(placed_event(), now_ms=1)
    second = react(placed_event(), now_ms=2)
    assert [e.event_id for e in first] == [e.event_id for e in second]


def test_outputs_are_paid_then_shipped():
    assert [e.WhichOneof("payload") for e in react(placed_event(), now_ms=1)] == ["order_paid", "order_shipped"]


def test_paid_amount_equals_placed_total():
    placed = placed_event()
    paid, _ = react(placed, now_ms=1)
    assert paid.order_paid.amount == placed.order_placed.total


def test_shipped_is_caused_by_paid():
    paid, shipped = react(placed_event(), now_ms=1)
    assert shipped.causation_id == paid.event_id
    assert paid.causation_id == "evt-placed-1"
