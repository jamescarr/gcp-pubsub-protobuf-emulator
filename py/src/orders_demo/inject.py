"""Publish one message that the order consumers cannot handle normally.

poison:  bytes that are not an OrderEvent, labelled OrderPlaced so both consumers receive it.
         Both nack it until it reaches their dead-letter topic.
unknown: a valid envelope whose payload is field 14, a type from a newer schema revision.
         Consumers built from this schema see no payload case and must not crash.
"""

import argparse
import json
import time
import uuid

from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.types import PublisherOptions

from orders.v1.order_event_pb2 import OrderEvent
from orders_demo.config import TOPIC, project_id

# Tag of field 14, wire type 2 (length-delimited), followed by length 0.
_UNKNOWN_PAYLOAD_FIELD = b"\x72\x00"


def poison() -> tuple[bytes, dict[str, str], str]:
    return b"\xff" * 11, {"event_type": "OrderPlaced", "event_id": f"poison-{uuid.uuid4()}"}, ""


def unknown() -> tuple[bytes, dict[str, str], str]:
    event = OrderEvent(
        event_id=str(uuid.uuid4()),
        order_id=f"ord-future-{uuid.uuid4().hex[:8]}",
        occurred_at_unix_ms=int(time.time() * 1000),
        source="future-producer",
        correlation_id=str(uuid.uuid4()),
    )
    data = event.SerializeToString() + _UNKNOWN_PAYLOAD_FIELD
    return data, {"event_type": "OrderRefunded", "event_id": event.event_id}, event.order_id


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="inject", description="Publish one poison or unknown-type message.")
    parser.add_argument("kind", choices=["poison", "unknown"])
    args = parser.parse_args(argv)

    data, attributes, ordering_key = poison() if args.kind == "poison" else unknown()
    publisher = pubsub_v1.PublisherClient(publisher_options=PublisherOptions(enable_message_ordering=True))
    topic_path = publisher.topic_path(project_id(), TOPIC)
    message_id = publisher.publish(topic_path, data, ordering_key=ordering_key, **attributes).result(timeout=30)
    publisher.stop()
    print(json.dumps({"injected": args.kind, "message_id": message_id, **attributes}))


if __name__ == "__main__":
    main()
