"""Shared test vectors for the envelope rules, read by py/tests/test_vectors.py and ts/test/vectors.test.ts.

`python -m orders_demo.vectors > testdata/envelope_vectors.json` regenerates the committed file
(`just vectors`). Each vector is {name, data_hex, attributes, expect, expect_type}: `expect` is "ok" or a
reason code, `expect_type` the nested message name of a decoded event (null: no payload case, or a rejection).
"""

import json
from typing import Any

from orders.v1.order_event_pb2 import OrderEvent

# Tag of field 14, wire type 2 (length-delimited), followed by length 0: a payload type from a newer schema.
UNKNOWN_PAYLOAD_FIELD = b"\x72\x00"


def _base(**fields: Any) -> OrderEvent:
    values: dict[str, Any] = {
        "event_id": "evt-1",
        "order_id": "ord-1",
        "occurred_at_unix_ms": 1_700_000_000_000,
        "source": "vectors",
        "correlation_id": "corr-1",
    }
    values.update(fields)
    return OrderEvent(**values)


def _money(amount_minor: int) -> OrderEvent.Money:
    return OrderEvent.Money(currency_code="USD", amount_minor=amount_minor)


def _placed(**overrides: Any) -> OrderEvent.OrderPlaced:
    fields: dict[str, Any] = {
        "customer_id": "cust-1",
        "items": [OrderEvent.LineItem(sku="SKU-1", quantity=2, unit_price=_money(1999))],
        "total": _money(3998),
    }
    fields.update(overrides)
    return OrderEvent.OrderPlaced(**fields)


def _paid(amount_minor: int = 3998) -> OrderEvent.OrderPaid:
    return OrderEvent.OrderPaid(payment_id="pay-1", amount=_money(amount_minor))


def _attributes(name: str | None, event_id: str = "evt-1") -> dict[str, str]:
    attributes = {"event_id": event_id}
    if name is not None:
        attributes = {"event_type": name, **attributes}
    return attributes


def _vector(name: str, data: bytes, attributes: dict[str, str], expect: str, expect_type: str | None) -> dict:
    return {
        "name": name,
        "data_hex": data.hex(),
        "attributes": attributes,
        "expect": expect,
        "expect_type": expect_type,
    }


def build() -> list[dict]:
    vectors: list[dict] = []

    def ok(name: str, event: OrderEvent, kind: str) -> None:
        vectors.append(_vector(name, event.SerializeToString(), _attributes(kind), "ok", kind))

    def rejected(name: str, event: OrderEvent, attributes: dict[str, str], reason: str) -> None:
        vectors.append(_vector(name, event.SerializeToString(), attributes, reason, None))

    ok("valid_order_placed", _base(order_placed=_placed()), "OrderPlaced")
    ok("valid_order_paid", _base(order_paid=_paid()), "OrderPaid")
    ok(
        "valid_order_shipped",
        _base(order_shipped=OrderEvent.OrderShipped(carrier="DEMO-EXPRESS", tracking_number="trk-1")),
        "OrderShipped",
    )
    ok("valid_order_cancelled", _base(order_cancelled=OrderEvent.OrderCancelled(reason=1)), "OrderCancelled")
    ok("cancelled_unknown_reason", _base(order_cancelled=OrderEvent.OrderCancelled(reason=9)), "OrderCancelled")

    unknown = _base().SerializeToString() + UNKNOWN_PAYLOAD_FIELD
    vectors.append(_vector("unknown_payload_field_14", unknown, _attributes("OrderRefunded"), "ok", None))

    placed_attributes = _attributes("OrderPlaced")
    vectors.append(_vector("not_protobuf", b"\xff" * 11, placed_attributes, "not_protobuf", None))
    vectors.append(_vector("empty_bytes", b"", placed_attributes, "bad_id", None))
    rejected("order_id_with_slash", _base(order_id="ord/1", order_placed=_placed()), placed_attributes, "bad_id")
    rejected(
        "missing_occurred_at",
        _base(occurred_at_unix_ms=0, order_placed=_placed()),
        placed_attributes,
        "missing_metadata",
    )

    invalid_payloads: list[tuple[str, OrderEvent]] = [
        ("placed_without_total", _base(order_placed=_placed(total=None))),
        ("placed_total_mismatch", _base(order_placed=_placed(total=_money(3999)))),
        ("placed_no_items", _base(order_placed=_placed(items=[]))),
        ("paid_zero_amount", _base(order_paid=_paid(0))),
    ]
    for name, event in invalid_payloads:
        kind = "OrderPaid" if event.WhichOneof("payload") == "order_paid" else "OrderPlaced"
        rejected(name, event, _attributes(kind), "invalid_payload")

    cancelled = _base(order_cancelled=OrderEvent.OrderCancelled(reason=1))
    rejected("attr_type_mismatch", cancelled, _attributes("OrderPlaced"), "attribute_mismatch")
    placed = _base(order_placed=_placed())
    rejected("attr_event_id_mismatch", placed, _attributes("OrderPlaced", event_id="evt-2"), "attribute_mismatch")
    vectors.append(
        _vector("unknown_payload_labelled_known", unknown, _attributes("OrderPlaced"), "attribute_mismatch", None)
    )
    rejected("missing_attributes", placed, {}, "attribute_mismatch")
    return vectors


def main() -> None:
    print(json.dumps(build(), indent=2))


if __name__ == "__main__":
    main()
