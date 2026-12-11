"""The only place that maps an OrderEvent to a Pub/Sub message and back.

ts/src/envelope.ts implements the same rules.
"""

import uuid
from dataclasses import dataclass

from google.protobuf.message import DecodeError

from orders.v1.order_event_pb2 import OrderEvent

_DERIVED_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "orders-demo/fulfillment")


class InvalidEvent(ValueError):
    """Bytes that are not a usable OrderEvent. Retrying cannot fix them."""


@dataclass(frozen=True)
class WireMessage:
    data: bytes
    attributes: dict[str, str]
    ordering_key: str


def event_type(event: OrderEvent) -> str | None:
    """Nested message name of the payload (the `event_type` attribute), None when no case is set."""
    case = event.WhichOneof("payload")
    if case is None:
        return None
    return OrderEvent.DESCRIPTOR.fields_by_name[case].message_type.name


def encode_event(event: OrderEvent) -> WireMessage:
    kind = event_type(event)
    if kind is None:
        raise InvalidEvent(f"event {event.event_id or '<no event_id>'} has no payload")
    _require_ids(event)
    return WireMessage(
        data=event.SerializeToString(),
        attributes={"event_type": kind, "event_id": event.event_id},
        ordering_key=event.order_id,
    )


def decode_event(data: bytes) -> OrderEvent:
    """Parse an OrderEvent. An unset payload case is valid: an event type from a newer schema revision."""
    try:
        event = OrderEvent.FromString(data)
    except DecodeError as err:
        raise InvalidEvent(f"not an OrderEvent: {err}") from err
    _require_ids(event)
    return event


def derived_event_id(causation_event_id: str, event_type: str) -> str:
    """Deterministic id for an event caused by another, so redelivery republishes the same id."""
    return str(uuid.uuid5(_DERIVED_ID_NAMESPACE, f"{causation_event_id}:{event_type}"))


def _require_ids(event: OrderEvent) -> None:
    if not event.event_id or not event.order_id:
        raise InvalidEvent("event_id and order_id are required")
