"""Check the outcome of a `just demo` run.

Assumes the demo recipe's inputs, all published before either consumer starts: --orders orders
(every third one cancelled), one duplicated OrderPlaced of order 0 (never a cancelled one), one poison
message and one event of an unknown type. Delivery-attempt counts are not asserted: real Pub/Sub
documents them as approximate.
"""

import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path

from google.cloud import pubsub_v1

from orders_demo.config import DLQ_INSPECT, project_id
from orders_demo.dlq import drain


@dataclass(frozen=True)
class Check:
    name: str
    expected: object
    actual: object
    ok: bool


def equal(name: str, expected: object, actual: object) -> Check:
    return Check(name, expected, actual, actual == expected)


def at_least(name: str, minimum: int, actual: object) -> Check:
    return Check(name, f">= {minimum}", actual, isinstance(actual, int) and actual >= minimum)


def evaluate(orders: int, fulfillment: dict, tracker: dict, dead_letters: dict[str, list[dict]]) -> list[Check]:
    cancelled = orders // 3
    shipped = orders - cancelled
    placed_handled = orders + 1  # every order plus the duplicate
    applied = tracker.get("applied", {})
    final_status = tracker.get("final_status", {})

    checks = [
        equal("fulfillment handled", placed_handled, fulfillment.get("handled")),
        equal("fulfillment published", 2 * placed_handled, fulfillment.get("published")),
        at_least("fulfillment decode_failures", 1, fulfillment.get("decode_failures")),
        equal("tracker applied.OrderPlaced", orders, applied.get("OrderPlaced")),
        equal("tracker applied.OrderPaid", shipped, applied.get("OrderPaid")),
        equal("tracker applied.OrderShipped", shipped, applied.get("OrderShipped")),
        equal("tracker applied.OrderCancelled", cancelled, applied.get("OrderCancelled")),
        # The duplicate OrderPlaced plus the OrderPaid and OrderShipped fulfillment re-derives from it.
        equal("tracker duplicates", 3, tracker.get("duplicates")),
        # OrderPaid and OrderShipped arriving for orders that were already cancelled.
        equal("tracker conflicts", 2 * cancelled, tracker.get("conflicts")),
        equal("tracker unknown_types", 1, tracker.get("unknown_types")),
        at_least("tracker decode_failures", 1, tracker.get("decode_failures")),
        equal("tracker final_status.SHIPPED", shipped, final_status.get("SHIPPED")),
        equal("tracker final_status.CANCELLED", cancelled, final_status.get("CANCELLED")),
        equal("tracker final_status.PLACED", 0, final_status.get("PLACED")),
        equal("tracker final_status.PAID", 0, final_status.get("PAID")),
    ]
    for source in DLQ_INSPECT:
        messages = dead_letters.get(source, [])
        checks.append(equal(f"dead letters from {source}", 1, len(messages)))
        if len(messages) != 1:
            continue
        message = messages[0]
        attributes = message["attributes"]
        checks += [
            equal(
                f"dead letter from {source} CloudPubSubDeadLetterSourceSubscription",
                source,
                attributes.get("CloudPubSubDeadLetterSourceSubscription"),
            ),
            equal(f"dead letter from {source} event_type", "OrderPlaced", attributes.get("event_type")),
            equal(f"dead letter from {source} decodable", False, message["decodable"]),
        ]
    return checks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="verify", description="Check the outcome of a `just demo` run.")
    parser.add_argument("--orders", type=int, required=True)
    parser.add_argument("--fulfillment", type=Path, required=True, help="summary line printed by fulfillment")
    parser.add_argument("--tracker", type=Path, required=True, help="summary line printed by tracker")
    args = parser.parse_args(argv)

    fulfillment = json.loads(args.fulfillment.read_text())
    tracker = json.loads(args.tracker.read_text())
    with pubsub_v1.SubscriberClient() as subscriber:
        dead_letters = drain(subscriber, project_id())

    failures = [c for c in evaluate(args.orders, fulfillment, tracker, dead_letters) if not c.ok]
    for check in failures:
        print(f"FAIL {check.name}: expected {check.expected}, got {check.actual}")
    if failures:
        return 1
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
