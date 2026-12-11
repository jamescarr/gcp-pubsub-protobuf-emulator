"""Publish one message that the order consumers cannot handle normally.

poison:     bytes that are not an OrderEvent, labelled OrderPlaced so both consumers receive it.
            Both nack it until it reaches their dead-letter topic. --ordering-key puts it on an order's key.
unknown:    a valid envelope whose payload is field 14, a type from a newer schema revision.
            Consumers built from this schema see no payload case and must not crash.
invalid:    a valid envelope whose OrderPlaced has no total. Both consumers reject it as invalid_payload.
mislabeled: a fully valid OrderPlaced labelled OrderCancelled. The fulfillment filter drops it unseen;
            the tracker rejects it as attribute_mismatch.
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


def poison(ordering_key: str = "") -> tuple[bytes, dict[str, str], str]:
    return b"\xff" * 11, {"event_type": "OrderPlaced", "event_id": f"poison-{uuid.uuid4()}"}, ordering_key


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


def _event(order_id: str, source: str, **payload: OrderEvent.OrderPlaced) -> OrderEvent:
    return OrderEvent(
        event_id=str(uuid.uuid4()),
        order_id=order_id,
        occurred_at_unix_ms=int(time.time() * 1000),
        source=source,
        correlation_id=str(uuid.uuid4()),
        **payload,
    )


def _usd(amount_minor: int) -> OrderEvent.Money:
    return OrderEvent.Money(currency_code="USD", amount_minor=amount_minor)


def invalid() -> tuple[bytes, dict[str, str], str]:
    placed = OrderEvent.OrderPlaced(
        customer_id="cust-invalid",
        items=[OrderEvent.LineItem(sku="SKU-1", quantity=1, unit_price=_usd(1999))],
    )
    event = _event(f"ord-invalid-{uuid.uuid4().hex[:8]}", "invalid-producer", order_placed=placed)
    return event.SerializeToString(), {"event_type": "OrderPlaced", "event_id": event.event_id}, event.order_id


def mislabeled() -> tuple[bytes, dict[str, str], str]:
    placed = OrderEvent.OrderPlaced(
        customer_id="cust-mislabeled",
        items=[OrderEvent.LineItem(sku="SKU-1", quantity=1, unit_price=_usd(1999))],
        total=_usd(1999),
    )
    event = _event(f"ord-mislabeled-{uuid.uuid4().hex[:8]}", "mislabeling-producer", order_placed=placed)
    return event.SerializeToString(), {"event_type": "OrderCancelled", "event_id": event.event_id}, event.order_id


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="inject", description="Publish one message the consumers cannot handle normally.")
    parser.add_argument("kind", choices=["poison", "unknown", "invalid", "mislabeled"])
    parser.add_argument("--ordering-key", default="", help="ordering key of the message (poison only)")
    args = parser.parse_args(argv)
    if args.ordering_key and args.kind != "poison":
        parser.error("--ordering-key is accepted for poison only")

    if args.kind == "poison":
        data, attributes, ordering_key = poison(args.ordering_key)
    else:
        data, attributes, ordering_key = {"unknown": unknown, "invalid": invalid, "mislabeled": mislabeled}[args.kind]()
    publisher = pubsub_v1.PublisherClient(publisher_options=PublisherOptions(enable_message_ordering=True))
    topic_path = publisher.topic_path(project_id(), TOPIC)
    message_id = publisher.publish(topic_path, data, ordering_key=ordering_key, **attributes).result(timeout=30)
    publisher.stop()
    print(json.dumps({"injected": args.kind, "message_id": message_id, "ordering_key": ordering_key, **attributes}))


if __name__ == "__main__":
    main()
