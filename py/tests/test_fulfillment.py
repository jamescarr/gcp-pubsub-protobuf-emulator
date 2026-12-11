import pytest
from google.api_core.exceptions import GoogleAPICallError
from google.cloud.pubsub_v1.publisher.exceptions import (
    PublishToPausedOrderingKeyException,
)

from orders.v1.order_event_pb2 import OrderEvent
from orders_demo.fulfillment import Fulfillment, charge_ok, charge_outage, react


def placed_event() -> OrderEvent:
    return OrderEvent(
        event_id="evt-placed-1",
        order_id="ord-1",
        occurred_at_unix_ms=1_700_000_000_000,
        source="storefront-ts",
        correlation_id="corr-1",
        order_placed=OrderEvent.OrderPlaced(
            customer_id="cust-1",
            items=[OrderEvent.LineItem(sku="SKU-1", quantity=2, unit_price=OrderEvent.Money(currency_code="USD", amount_minor=1999))],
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


class FakeFuture:
    def __init__(self, error: BaseException | None) -> None:
        self._error = error

    def result(self, timeout: float | None = None) -> str:
        if self._error is not None:
            raise self._error
        return "message-id"


class FakePublisher:
    """Mimics the ordered publisher: resuming a key that is not paused raises RuntimeError."""

    def __init__(self, error: BaseException | None, paused: set[str]) -> None:
        self._error = error
        self.paused = paused
        self.resume_calls: list[str] = []
        self.publish_calls = 0

    def publish(self, topic: str, data: bytes, ordering_key: str = "", **attributes: str) -> FakeFuture:
        self.publish_calls += 1
        return FakeFuture(self._error)

    def resume_publish(self, topic: str, ordering_key: str) -> None:
        self.resume_calls.append(ordering_key)
        if ordering_key not in self.paused:
            raise RuntimeError("Ordering key is not paused.")
        self.paused.discard(ordering_key)


class FakeMessage:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.attributes: dict[str, str] = {"event_type": "OrderPlaced", "event_id": "evt-placed-1"}
        self.delivery_attempt = 1
        self.outcome: str | None = None

    def ack(self) -> None:
        self.outcome = "ack"

    def nack(self) -> None:
        self.outcome = "nack"


def handle_with(publisher: FakePublisher) -> FakeMessage:
    message = FakeMessage(placed_event().SerializeToString())
    service = Fulfillment(publisher, "projects/p/topics/order-events-v1", charge_ok)
    service(message)  # must not raise: a raising callback kills the subscriber stream
    assert service.summary()["handled"] == 0
    assert service.summary()["decode_failures"] == 0
    return message


def test_publish_timeout_nacks_without_resuming_the_key():
    publisher = FakePublisher(TimeoutError(), paused=set())
    assert handle_with(publisher).outcome == "nack"
    assert publisher.resume_calls == []


def test_publish_failure_resumes_the_paused_key_and_nacks():
    publisher = FakePublisher(PublishToPausedOrderingKeyException("ord-1"), paused={"ord-1"})
    assert handle_with(publisher).outcome == "nack"
    assert publisher.paused == set()


@pytest.mark.parametrize("error", [GoogleAPICallError("unavailable"), PublishToPausedOrderingKeyException("ord-1")])
def test_publish_failure_on_a_key_another_callback_resumed_nacks_instead_of_raising(error):
    publisher = FakePublisher(error, paused=set())
    assert handle_with(publisher).outcome == "nack"
    assert publisher.resume_calls == ["ord-1"]


def test_placed_event_without_total_is_nacked_as_invalid_payload():
    placed = placed_event()
    placed.order_placed.ClearField("total")
    message = FakeMessage(placed.SerializeToString())
    publisher = FakePublisher(None, paused=set())
    service = Fulfillment(publisher, "projects/p/topics/order-events-v1", charge_ok)

    service(message)

    assert message.outcome == "nack"
    assert service.summary()["invalid_by_reason"] == {"invalid_payload": 1}
    assert service.summary()["handled"] == 0


def test_payment_outage_nacks_without_publishing_and_counts_a_transient_failure():
    message = FakeMessage(placed_event().SerializeToString())
    publisher = FakePublisher(None, paused=set())
    service = Fulfillment(publisher, "projects/p/topics/order-events-v1", charge_outage)

    service(message)

    assert message.outcome == "nack"
    assert publisher.publish_calls == 0
    summary = service.summary()
    assert summary["transient_failures"] == 1
    assert summary["handled"] == 0
    assert summary["decode_failures"] == 0
