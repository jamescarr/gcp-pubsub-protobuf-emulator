"""Drain the dead-letter inspect subscriptions and print one JSON line per message."""

import json

from google.api_core.exceptions import DeadlineExceeded
from google.cloud import pubsub_v1

from orders_demo.config import DLQ_INSPECT, project_id
from orders_demo.envelope import InvalidEvent, decode_event


def drain(subscriber: pubsub_v1.SubscriberClient, project: str) -> dict[str, list[dict]]:
    """Pull and ack what sits on each dead-letter inspect subscription, keyed by source subscription."""
    drained: dict[str, list[dict]] = {}
    for source, inspect in DLQ_INSPECT.items():
        path = subscriber.subscription_path(project, inspect)
        try:
            response = subscriber.pull(subscription=path, max_messages=100, timeout=10)
        except DeadlineExceeded:
            drained[source] = []
            continue
        received = response.received_messages
        if received:
            subscriber.acknowledge(subscription=path, ack_ids=[r.ack_id for r in received])
        drained[source] = [
            {
                "message_id": r.message.message_id,
                "attributes": dict(r.message.attributes),
                "decodable": _decodable(r.message.data),
            }
            for r in received
        ]
    return drained


def _decodable(data: bytes) -> bool:
    try:
        decode_event(data)
    except InvalidEvent:
        return False
    return True


def main() -> None:
    with pubsub_v1.SubscriberClient() as subscriber:
        drained = drain(subscriber, project_id())
    for source, messages in drained.items():
        for message in messages:
            print(json.dumps({"source_subscription": source, **message}))


if __name__ == "__main__":
    main()
