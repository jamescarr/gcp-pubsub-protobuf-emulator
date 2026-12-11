"""Consumer that produces: OrderPlaced in, OrderPaid and OrderShipped out.

Stateless on purpose. Output ids derive from the causing event id, so a redelivered OrderPlaced
republishes the same ids and downstream consumers drop the copies.

stdout: one JSON summary line on stop. Everything else goes to stderr.
"""

import argparse
import contextlib
import json
import logging
import signal
import sys
import threading
import time
from collections.abc import Callable

from google.api_core.exceptions import GoogleAPICallError
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.publisher.exceptions import (
    PublishToPausedOrderingKeyException,
)
from google.cloud.pubsub_v1.subscriber.message import Message
from google.cloud.pubsub_v1.types import FlowControl, PublisherOptions

from orders.v1.order_event_pb2 import OrderEvent
from orders_demo.config import FULFILLMENT_SUBSCRIPTION, SOURCE, TOPIC, project_id
from orders_demo.envelope import (
    InvalidEvent,
    decode_event,
    derived_event_id,
    encode_event,
    event_type,
)

log = logging.getLogger("fulfillment")

# Ends a publish wait before the subscription's 30 s ack deadline, so a slow publish nacks instead of expiring.
PUBLISH_TIMEOUT_S = 20


class PaymentUnavailable(Exception):
    """The payment provider cannot be reached. Transient: redelivery may succeed."""


def charge_ok(placed: OrderEvent) -> None:
    """The demo has no payment provider, so charging always succeeds."""


def charge_outage(placed: OrderEvent) -> None:
    raise PaymentUnavailable(f"payment provider unavailable for order {placed.order_id}")


def react(placed: OrderEvent, now_ms: int) -> list[OrderEvent]:
    """Events caused by an OrderPlaced. Pure: same input, same event ids."""
    paid_id = derived_event_id(placed.event_id, "OrderPaid")
    paid = OrderEvent(
        event_id=paid_id,
        order_id=placed.order_id,
        occurred_at_unix_ms=now_ms,
        source=SOURCE,
        correlation_id=placed.correlation_id,
        causation_id=placed.event_id,
        order_paid=OrderEvent.OrderPaid(payment_id=f"pay-{placed.order_id}", amount=placed.order_placed.total),
    )
    shipped = OrderEvent(
        event_id=derived_event_id(placed.event_id, "OrderShipped"),
        order_id=placed.order_id,
        occurred_at_unix_ms=now_ms,
        source=SOURCE,
        correlation_id=placed.correlation_id,
        causation_id=paid_id,
        order_shipped=OrderEvent.OrderShipped(carrier="DEMO-EXPRESS", tracking_number=f"trk-{placed.order_id}"),
    )
    return [paid, shipped]


class Fulfillment:
    """Subscriber callback. Runs on the client's thread pool, so counters sit behind a lock."""

    def __init__(
        self,
        publisher: pubsub_v1.PublisherClient,
        topic_path: str,
        charge: Callable[[OrderEvent], None],
    ) -> None:
        self._publisher = publisher
        self._topic_path = topic_path
        self._charge = charge
        self._lock = threading.Lock()
        self._last_message_at = time.monotonic()
        self._handled = 0
        self._published = 0
        self._decode_failures = 0
        self._transient_failures = 0
        self._invalid_by_reason: dict[str, int] = {}

    def __call__(self, message: Message) -> None:
        with self._lock:
            self._last_message_at = time.monotonic()
        try:
            event = decode_event(message.data, message.attributes)
        except InvalidEvent as err:
            with self._lock:
                self._decode_failures += 1
                self._invalid_by_reason[err.reason] = self._invalid_by_reason.get(err.reason, 0) + 1
            log.warning(
                "decode_failure reason=%s event_id=%s delivery_attempt=%s: %s",
                err.reason,
                message.attributes.get("event_id", "<none>"),
                message.delivery_attempt,
                err,
            )
            # Redelivery cannot fix the bytes; after max_delivery_attempts the message is dead-lettered.
            message.nack()
            return

        if event.WhichOneof("payload") != "order_placed":
            log.info("ignored %s event_id=%s", event_type(event), event.event_id)
            message.ack()
            return

        try:
            self._charge(event)
        except PaymentUnavailable as err:
            # Not the message's fault: nack so it is redelivered, and after max_delivery_attempts dead-lettered
            # as a valid event that `dlq redrive` can republish once the provider is back.
            with self._lock:
                self._transient_failures += 1
            log.warning(
                "payment unavailable event_id=%s order=%s delivery_attempt=%s: %s",
                event.event_id,
                event.order_id,
                message.delivery_attempt,
                err,
            )
            message.nack()
            return

        outputs = [encode_event(e) for e in react(event, int(time.time() * 1000))]
        futures = [
            self._publisher.publish(self._topic_path, w.data, ordering_key=w.ordering_key, **w.attributes)
            for w in outputs
        ]
        # Every failure leaves the input unacked so it is redelivered. The retry republishes the same
        # derived ids, so a publish that still lands late only produces copies that consumers drop.
        try:
            for future in futures:
                future.result(timeout=PUBLISH_TIMEOUT_S)
        except TimeoutError:
            # Ordered publishes retry without a deadline, so a timeout means slow, not failed:
            # the key is not paused and must not be resumed.
            log.warning("publish timed out for event_id=%s order=%s", event.event_id, event.order_id)
            message.nack()
            return
        except (GoogleAPICallError, PublishToPausedOrderingKeyException) as err:
            # A failed ordered publish pauses its key; later publishes for this order fail until resumed.
            self._resume(event.order_id)
            log.error("publish failed for event_id=%s order=%s: %s", event.event_id, event.order_id, err)
            message.nack()
            return

        with self._lock:
            self._handled += 1
            self._published += len(outputs)
        log.info("handled OrderPlaced event_id=%s order=%s -> OrderPaid, OrderShipped", event.event_id, event.order_id)
        message.ack()

    def _resume(self, ordering_key: str) -> None:
        # RuntimeError "Ordering key is not paused": another callback for the same order resumed it first.
        # The fulfillment subscription is unordered, so the duplicate OrderPlaced can run concurrently.
        with contextlib.suppress(RuntimeError):
            self._publisher.resume_publish(self._topic_path, ordering_key)

    def idle_seconds(self) -> float:
        with self._lock:
            return time.monotonic() - self._last_message_at

    def summary(self) -> dict[str, object]:
        with self._lock:
            return {
                "consumer": "fulfillment",
                "handled": self._handled,
                "published": self._published,
                "decode_failures": self._decode_failures,
                "transient_failures": self._transient_failures,
                "invalid_by_reason": dict(self._invalid_by_reason),
            }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="fulfillment", description="OrderPlaced in, OrderPaid and OrderShipped out.")
    parser.add_argument("--idle-exit", type=float, metavar="SECONDS", help="stop after this long without a message")
    parser.add_argument(
        "--payment-outage", action="store_true", help="the payment provider is down: nack every OrderPlaced"
    )
    args = parser.parse_args(argv)
    logging.basicConfig(stream=sys.stderr, level=logging.WARNING, format="%(name)s %(levelname)s %(message)s")
    log.setLevel(logging.INFO)

    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())

    project = project_id()
    publisher = pubsub_v1.PublisherClient(publisher_options=PublisherOptions(enable_message_ordering=True))
    subscriber = pubsub_v1.SubscriberClient()
    service = Fulfillment(
        publisher, publisher.topic_path(project, TOPIC), charge_outage if args.payment_outage else charge_ok
    )

    with subscriber:
        streaming = subscriber.subscribe(
            subscriber.subscription_path(project, FULFILLMENT_SUBSCRIPTION),
            service,
            # A lease is never extended past 120 s, so a stuck handler cannot hold a message for the default hour.
            # Shutdown waits for callbacks that are running, so their ack or nack still reaches the server.
            flow_control=FlowControl(max_messages=10, max_lease_duration=120),
            await_callbacks_on_shutdown=True,
        )
        try:
            while not stop.is_set():
                try:
                    streaming.result(timeout=1)  # returns only when the stream fails
                except TimeoutError:
                    pass
                if args.idle_exit is not None and service.idle_seconds() >= args.idle_exit:
                    break
        finally:
            streaming.cancel()
            streaming.result()
    publisher.stop()
    print(json.dumps(service.summary()))


if __name__ == "__main__":
    main()
