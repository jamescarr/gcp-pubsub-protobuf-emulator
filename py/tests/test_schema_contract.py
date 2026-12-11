"""The proto must stay registrable as a Pub/Sub topic schema (docs.cloud.google.com/pubsub/docs/schemas)."""

from pathlib import Path

from orders.v1 import order_event_pb2

PROTO_FILE = Path(__file__).resolve().parent / "../../proto/orders/v1/order_event.proto"


def test_exactly_one_top_level_message_named_order_event():
    assert list(order_event_pb2.DESCRIPTOR.message_types_by_name) == ["OrderEvent"]


def test_no_top_level_enums():
    assert len(order_event_pb2.DESCRIPTOR.enum_types_by_name) == 0


def test_no_imports():
    assert len(order_event_pb2.DESCRIPTOR.dependencies) == 0


def test_definition_is_under_the_size_limit():
    assert PROTO_FILE.stat().st_size < 300_000
