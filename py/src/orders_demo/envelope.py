"""The only place that maps an OrderEvent to a Pub/Sub message and back.

ts/src/envelope.ts implements the same rules; testdata/envelope_vectors.json pins them for both.

Rules, checked in this order, the first failure wins and names the reason:
  not_protobuf        the bytes do not parse as OrderEvent
  bad_id              event_id or order_id is not 1-128 characters of [A-Za-z0-9_-] starting alphanumeric
  missing_metadata    occurred_at_unix_ms <= 0 or source empty
  invalid_payload     the payload fails its per-type rules (an unset payload case has none)
  attribute_mismatch  decode only: the attributes disagree with the body
"""

import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass

from google.protobuf.message import DecodeError

from orders.v1.order_event_pb2 import OrderEvent

_DERIVED_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "orders-demo/fulfillment")
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_CURRENCY = re.compile(r"[A-Z]{3}")
_KNOWN_TYPES = frozenset({"OrderPlaced", "OrderPaid", "OrderShipped", "OrderCancelled"})


class InvalidEvent(ValueError):
    """Bytes or fields that are not a usable OrderEvent. Retrying cannot fix them."""

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason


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


def validate_event(event: OrderEvent) -> None:
    """bad_id, missing_metadata and invalid_payload. An unset payload case is valid: a type from a newer schema."""
    if not _ID.fullmatch(event.event_id) or not _ID.fullmatch(event.order_id):
        raise InvalidEvent("bad_id", "event_id and order_id must match [A-Za-z0-9][A-Za-z0-9_-]{0,127}")
    if event.occurred_at_unix_ms <= 0 or not event.source:
        raise InvalidEvent("missing_metadata", "occurred_at_unix_ms and source are required")
    problem = _payload_problem(event)
    if problem is not None:
        raise InvalidEvent("invalid_payload", problem)


def encode_event(event: OrderEvent) -> WireMessage:
    kind = event_type(event)
    if kind is None:
        raise InvalidEvent("invalid_payload", f"event {event.event_id or '<no event_id>'} has no payload")
    validate_event(event)
    return WireMessage(
        data=event.SerializeToString(),
        attributes={"event_type": kind, "event_id": event.event_id},
        ordering_key=event.order_id,
    )


def decode_event(data: bytes, attributes: Mapping[str, str]) -> OrderEvent:
    """Parse and validate an OrderEvent, and check that the wire attributes agree with the body."""
    try:
        event = OrderEvent.FromString(data)
    except DecodeError as err:
        raise InvalidEvent("not_protobuf", f"not an OrderEvent: {err}") from err
    validate_event(event)
    if attributes.get("event_id") != event.event_id:
        raise InvalidEvent("attribute_mismatch", "attribute event_id differs from the body")
    kind = event_type(event)
    labelled = attributes.get("event_type")
    if kind is not None and labelled != kind:
        raise InvalidEvent("attribute_mismatch", f"attribute event_type {labelled!r} differs from payload {kind}")
    if kind is None and (not labelled or labelled in _KNOWN_TYPES):
        raise InvalidEvent("attribute_mismatch", f"attribute event_type {labelled!r} labels a payload this schema lacks")
    return event


def derived_event_id(causation_event_id: str, event_type: str) -> str:
    """Deterministic id for an event caused by another, so redelivery republishes the same id."""
    return str(uuid.uuid5(_DERIVED_ID_NAMESPACE, f"{causation_event_id}:{event_type}"))


def _payload_problem(event: OrderEvent) -> str | None:
    case = event.WhichOneof("payload")
    if case == "order_placed":
        return _placed_problem(event.order_placed)
    if case == "order_paid":
        paid = event.order_paid
        if not paid.payment_id:
            return "order_paid.payment_id is required"
        if not paid.HasField("amount") or not _CURRENCY.fullmatch(paid.amount.currency_code) or paid.amount.amount_minor <= 0:
            return "order_paid.amount needs an ISO currency and a positive amount"
        return None
    if case == "order_shipped" and not (event.order_shipped.carrier and event.order_shipped.tracking_number):
        return "order_shipped.carrier and tracking_number are required"
    return None


def _placed_problem(placed: OrderEvent.OrderPlaced) -> str | None:
    if not placed.customer_id:
        return "order_placed.customer_id is required"
    if not placed.items:
        return "order_placed needs at least one item"
    if not placed.HasField("total") or not _CURRENCY.fullmatch(placed.total.currency_code) or placed.total.amount_minor <= 0:
        return "order_placed.total needs an ISO currency and a positive amount"
    expected = 0
    for item in placed.items:
        if not item.sku or item.quantity < 1:
            return "order_placed items need a sku and quantity >= 1"
        if not item.HasField("unit_price") or not _CURRENCY.fullmatch(item.unit_price.currency_code):
            return "order_placed items need a unit_price with an ISO currency"
        if item.unit_price.amount_minor < 0:
            return "order_placed unit_price must not be negative"
        if item.unit_price.currency_code != placed.total.currency_code:
            return "order_placed item currency differs from the total's"
        expected += item.quantity * item.unit_price.amount_minor
    if placed.total.amount_minor != expected:
        return f"order_placed.total {placed.total.amount_minor} differs from the items' sum {expected}"
    return None
