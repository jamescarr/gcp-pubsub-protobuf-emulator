from types import SimpleNamespace

from google.api_core.exceptions import ServiceUnavailable

from orders_demo.dlq import peek, redrive
from orders_demo.vectors import build

SOURCE = "order-events-v1.fulfillment"
VALID = next(v for v in build() if v["name"] == "valid_order_placed")


def received(ack_id: str, data: bytes, attributes: dict[str, str], ordering_key: str = "ord-1") -> SimpleNamespace:
    dead_letter = {
        "CloudPubSubDeadLetterSourceSubscription": SOURCE,
        "CloudPubSubDeadLetterSourceDeliveryCount": "5",
    }
    message = SimpleNamespace(
        message_id=f"mid-{ack_id}",
        data=data,
        attributes={**attributes, **dead_letter},
        ordering_key=ordering_key,
    )
    return SimpleNamespace(ack_id=ack_id, message=message)


def valid_message(ack_id: str = "a1", **extra: str) -> SimpleNamespace:
    return received(ack_id, bytes.fromhex(VALID["data_hex"]), {**VALID["attributes"], **extra})


class FakeSubscriber:
    """Returns its messages on the first pull and nothing afterwards."""

    def __init__(self, messages: list[SimpleNamespace]) -> None:
        self._messages = messages
        self.acked: list[str] = []
        self.nacked: list[str] = []

    def subscription_path(self, project: str, name: str) -> str:
        return f"projects/{project}/subscriptions/{name}"

    def pull(self, subscription: str, max_messages: int, timeout: float) -> SimpleNamespace:
        batch, self._messages = self._messages, []
        return SimpleNamespace(received_messages=batch)

    def acknowledge(self, subscription: str, ack_ids: list[str]) -> None:
        self.acked += ack_ids

    def modify_ack_deadline(self, subscription: str, ack_ids: list[str], ack_deadline_seconds: int) -> None:
        assert ack_deadline_seconds == 0
        self.nacked += ack_ids


class FakeFuture:
    def __init__(self, error: BaseException | None) -> None:
        self._error = error

    def result(self, timeout: float | None = None) -> str:
        if self._error is not None:
            raise self._error
        return "message-id"


class FakePublisher:
    def __init__(self, error: BaseException | None = None) -> None:
        self._error = error
        self.published: list[dict] = []
        self.resumed: list[str] = []

    def topic_path(self, project: str, topic: str) -> str:
        return f"projects/{project}/topics/{topic}"

    def publish(self, topic: str, data: bytes, ordering_key: str = "", **attributes: str) -> FakeFuture:
        self.published.append({"topic": topic, "data": data, "ordering_key": ordering_key, "attributes": attributes})
        return FakeFuture(self._error)

    def resume_publish(self, topic: str, ordering_key: str) -> None:
        self.resumed.append(ordering_key)


def test_redrive_strips_dead_letter_attributes_keeps_the_ordering_key_and_acks_only_that_message():
    subscriber = FakeSubscriber([valid_message("a1")])
    publisher = FakePublisher()

    result = redrive(subscriber, publisher, "p", [SOURCE])

    assert result[SOURCE] == {"redriven": 1, "skipped": []}
    [sent] = publisher.published
    assert sent["topic"] == "projects/p/topics/order-events-v1"
    assert sent["ordering_key"] == "ord-1"
    assert sent["data"] == bytes.fromhex(VALID["data_hex"])
    assert sent["attributes"] == {**VALID["attributes"], "redrive_count": "1"}
    assert subscriber.acked == ["a1"]
    assert subscriber.nacked == []


def test_redrive_skips_and_nacks_an_undecodable_message():
    subscriber = FakeSubscriber([received("a1", b"\xff" * 11, VALID["attributes"])])
    publisher = FakePublisher()

    result = redrive(subscriber, publisher, "p", [SOURCE])

    assert result[SOURCE]["redriven"] == 0
    assert result[SOURCE]["skipped"] == [{"message_id": "mid-a1", "reason": "invalid:not_protobuf"}]
    assert publisher.published == []
    assert subscriber.acked == []
    assert subscriber.nacked == ["a1"]


def test_redrive_stops_at_max_redrives():
    subscriber = FakeSubscriber([valid_message("a1", redrive_count="3")])
    publisher = FakePublisher()

    result = redrive(subscriber, publisher, "p", [SOURCE])

    assert result[SOURCE]["skipped"] == [{"message_id": "mid-a1", "reason": "max_redrives"}]
    assert publisher.published == []
    assert subscriber.nacked == ["a1"]


def test_failed_publish_resumes_the_key_and_leaves_the_message_queued():
    subscriber = FakeSubscriber([valid_message("a1")])
    publisher = FakePublisher(ServiceUnavailable("down"))

    result = redrive(subscriber, publisher, "p", [SOURCE])

    assert result[SOURCE] == {"redriven": 0, "skipped": [{"message_id": "mid-a1", "reason": "publish_failed"}]}
    assert publisher.resumed == ["ord-1"]
    assert subscriber.acked == []
    assert subscriber.nacked == ["a1"]


def test_peek_acknowledges_nothing_and_nacks_everything_it_pulled():
    subscriber = FakeSubscriber([valid_message("a1"), received("a2", b"\xff" * 11, VALID["attributes"])])

    described = peek(subscriber, "p", [SOURCE])

    assert [m["invalid_reason"] for m in described[SOURCE]] == [None, "not_protobuf"]
    assert [m["delivery_count"] for m in described[SOURCE]] == [5, 5]
    assert subscriber.acked == []
    assert subscriber.nacked == ["a1", "a2"]

