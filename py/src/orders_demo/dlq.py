"""Inspect, redrive and purge the dead-letter inspect subscriptions.

peek     describe every dead letter and leave it where it is (one JSON line per message)
redrive  republish decodable dead letters to the order topic, then acknowledge them
purge    acknowledge everything, which deletes it

A redrive goes to the topic, so every subscription receives the event again. That is safe only because
each consumer dedupes on event_id.
"""

import argparse
import contextlib
import json
import sys
from collections.abc import Iterable
from typing import Any

from google.api_core.exceptions import DeadlineExceeded, GoogleAPICallError
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.publisher.exceptions import (
    PublishToPausedOrderingKeyException,
)
from google.cloud.pubsub_v1.types import PublisherOptions

from orders_demo.config import DLQ_INSPECT, TOPIC, project_id
from orders_demo.envelope import InvalidEvent, decode_event

DEAD_LETTER_PREFIX = "CloudPubSubDeadLetter"
DELIVERY_COUNT_ATTRIBUTE = "CloudPubSubDeadLetterSourceDeliveryCount"
PULL_CALLS = 10
PULL_BATCH = 100
PULL_TIMEOUT_S = 5
PUBLISH_TIMEOUT_S = 30


def _pull_all(subscriber: pubsub_v1.SubscriberClient, path: str) -> list[Any]:
    received: list[Any] = []
    for _ in range(PULL_CALLS):
        try:
            response = subscriber.pull(subscription=path, max_messages=PULL_BATCH, timeout=PULL_TIMEOUT_S)
        except DeadlineExceeded:
            break
        if not response.received_messages:
            break
        received.extend(response.received_messages)
    return received


def _invalid_reason(message: Any) -> str | None:
    try:
        decode_event(message.data, message.attributes)
    except InvalidEvent as err:
        return err.reason
    return None


def _describe(received: Any) -> dict[str, Any]:
    message = received.message
    attributes = dict(message.attributes)
    count = attributes.get(DELIVERY_COUNT_ATTRIBUTE)
    return {
        "message_id": message.message_id,
        "attributes": attributes,
        "ordering_key": message.ordering_key,
        "invalid_reason": _invalid_reason(message),
        "delivery_count": int(count) if count is not None else None,
    }


def _release(subscriber: pubsub_v1.SubscriberClient, path: str, ack_ids: list[str]) -> None:
    """Nack: the message becomes deliverable again at once."""
    if ack_ids:
        subscriber.modify_ack_deadline(subscription=path, ack_ids=ack_ids, ack_deadline_seconds=0)


def _acknowledge(subscriber: pubsub_v1.SubscriberClient, path: str, ack_ids: list[str]) -> None:
    if ack_ids:
        subscriber.acknowledge(subscription=path, ack_ids=ack_ids)


def peek(subscriber: pubsub_v1.SubscriberClient, project: str, sources: Iterable[str]) -> dict[str, list[dict]]:
    """Describe every dead letter per source subscription. Acknowledges nothing."""
    described: dict[str, list[dict]] = {}
    for source in sources:
        path = subscriber.subscription_path(project, DLQ_INSPECT[source])
        received = _pull_all(subscriber, path)
        described[source] = [_describe(r) for r in received]
        _release(subscriber, path, [r.ack_id for r in received])
    return described


def redrive(
    subscriber: pubsub_v1.SubscriberClient,
    publisher: pubsub_v1.PublisherClient,
    project: str,
    sources: Iterable[str],
    max_redrives: int = 3,
) -> dict[str, dict]:
    """Republish decodable dead letters to the topic and acknowledge them; skipped ones stay queued."""
    topic_path = publisher.topic_path(project, TOPIC)
    result: dict[str, dict] = {}
    for source in sources:
        path = subscriber.subscription_path(project, DLQ_INSPECT[source])
        redriven_ack_ids: list[str] = []
        skipped_ack_ids: list[str] = []
        skipped: list[dict[str, str]] = []
        for received in _pull_all(subscriber, path):
            message = received.message
            reason = _skip_reason(message, max_redrives)
            if reason is None:
                reason = _republish(publisher, topic_path, message)
            if reason is None:
                redriven_ack_ids.append(received.ack_id)
            else:
                skipped_ack_ids.append(received.ack_id)
                skipped.append({"message_id": message.message_id, "reason": reason})
        _acknowledge(subscriber, path, redriven_ack_ids)
        _release(subscriber, path, skipped_ack_ids)
        result[source] = {"redriven": len(redriven_ack_ids), "skipped": skipped}
    return result


def _skip_reason(message: Any, max_redrives: int) -> str | None:
    invalid = _invalid_reason(message)
    if invalid is not None:
        return f"invalid:{invalid}"
    if int(message.attributes.get("redrive_count", "0")) >= max_redrives:
        return "max_redrives"
    return None


def _republish(publisher: pubsub_v1.PublisherClient, topic_path: str, message: Any) -> str | None:
    """Publish a copy without the dead-letter attributes. Returns a skip reason, or None on success."""
    attributes = {k: v for k, v in message.attributes.items() if not k.startswith(DEAD_LETTER_PREFIX)}
    attributes["redrive_count"] = str(int(attributes.get("redrive_count", "0")) + 1)
    try:
        publisher.publish(topic_path, message.data, ordering_key=message.ordering_key, **attributes).result(
            timeout=PUBLISH_TIMEOUT_S
        )
    except (GoogleAPICallError, PublishToPausedOrderingKeyException, TimeoutError):
        # RuntimeError "Ordering key is not paused": the failure was a timeout, which does not pause the key.
        with contextlib.suppress(RuntimeError):
            publisher.resume_publish(topic_path, message.ordering_key)
        return "publish_failed"
    return None


def purge(subscriber: pubsub_v1.SubscriberClient, project: str, sources: Iterable[str]) -> dict[str, int]:
    """Acknowledge, and so delete, every dead letter. Returns the count per source subscription."""
    purged: dict[str, int] = {}
    for source in sources:
        path = subscriber.subscription_path(project, DLQ_INSPECT[source])
        received = _pull_all(subscriber, path)
        _acknowledge(subscriber, path, [r.ack_id for r in received])
        purged[source] = len(received)
    return purged


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dlq", description="Inspect, redrive or purge the dead-letter topics.")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("peek", "redrive", "purge"):
        command = commands.add_parser(name)
        command.add_argument("--source", choices=sorted(DLQ_INSPECT), help="one source subscription (default: all)")
        if name == "redrive":
            command.add_argument("--max-redrives", type=int, default=3)
    args = parser.parse_args(argv)
    sources = [args.source] if args.source else list(DLQ_INSPECT)
    project = project_id()

    if args.command == "redrive":
        publisher = pubsub_v1.PublisherClient(publisher_options=PublisherOptions(enable_message_ordering=True))
        with pubsub_v1.SubscriberClient() as subscriber:
            result = redrive(subscriber, publisher, project, sources, args.max_redrives)
        publisher.stop()
        print(json.dumps(result))
        failed = any(s["reason"] == "publish_failed" for r in result.values() for s in r["skipped"])
        return 1 if failed else 0

    with pubsub_v1.SubscriberClient() as subscriber:
        if args.command == "peek":
            for source, messages in peek(subscriber, project, sources).items():
                for message in messages:
                    print(json.dumps({"source_subscription": source, **message}))
        else:
            print(json.dumps({"purged": purge(subscriber, project, sources)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
