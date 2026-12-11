"""Check the outcome of `just demo` or of one `just scenario <name>` run.

Reads the files the run left in --dir and never opens a Pub/Sub client. Delivery-attempt counts are not
asserted exactly: real Pub/Sub documents them as approximate.

demo assumes the demo recipe's inputs, all published before either consumer starts: --orders orders
(every third one cancelled), one duplicated OrderPlaced of order 0 (never a cancelled one), one poison
message and one event of an unknown type. The other scenarios document their steps in scenarios/<name>.sh.
"""

import argparse
import json
import sys
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from orders_demo.config import DLQ_INSPECT

FULFILLMENT = "order-events-v1.fulfillment"
TRACKER = "order-events-v1.tracker"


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


def _read(directory: Path, name: str) -> str | None:
    path = directory / name
    return path.read_text() if path.exists() else None


def load(directory: Path, name: str) -> dict:
    """The one JSON line a consumer or tool printed. A missing or empty file loads as {}, so its checks fail."""
    text = _read(directory, name)
    return json.loads(text) if text and text.strip() else {}


def load_lines(directory: Path, name: str) -> list[dict]:
    """One JSON object per line. A missing file loads as [], so its checks fail."""
    return [json.loads(line) for line in (_read(directory, name) or "").splitlines() if line.strip()]


def tracker_checks(
    label: str,
    tracker: dict,
    placed: int,
    paid: int,
    shipped: int,
    cancelled: int,
    conflicts: int,
    final_shipped: int,
    final_cancelled: int,
) -> list[Check]:
    applied = tracker.get("applied", {})
    final_status = tracker.get("final_status", {})
    return [
        equal(f"{label} applied.OrderPlaced", placed, applied.get("OrderPlaced")),
        equal(f"{label} applied.OrderPaid", paid, applied.get("OrderPaid")),
        equal(f"{label} applied.OrderShipped", shipped, applied.get("OrderShipped")),
        equal(f"{label} applied.OrderCancelled", cancelled, applied.get("OrderCancelled")),
        equal(f"{label} conflicts", conflicts, tracker.get("conflicts")),
        equal(f"{label} final_status.SHIPPED", final_shipped, final_status.get("SHIPPED")),
        equal(f"{label} final_status.CANCELLED", final_cancelled, final_status.get("CANCELLED")),
        equal(f"{label} final_status.PLACED", 0, final_status.get("PLACED")),
        equal(f"{label} final_status.PAID", 0, final_status.get("PAID")),
    ]


def _from_source(lines: list[dict], source: str) -> list[dict]:
    return [line for line in lines if line.get("source_subscription") == source]


def demo(directory: Path, orders: int) -> list[Check]:
    fulfillment = load(directory, "fulfillment.json")
    tracker = load(directory, "tracker.json")
    dead_letters = load_lines(directory, "dlq.jsonl")
    cancelled = orders // 3
    shipped = orders - cancelled
    placed_handled = orders + 1  # every order plus the duplicate

    checks = [
        equal("fulfillment handled", placed_handled, fulfillment.get("handled")),
        equal("fulfillment published", 2 * placed_handled, fulfillment.get("published")),
        at_least("fulfillment decode_failures", 1, fulfillment.get("decode_failures")),
        # OrderPaid and OrderShipped arriving for orders that were already cancelled.
        *tracker_checks("tracker", tracker, orders, shipped, shipped, cancelled, 2 * cancelled, shipped, cancelled),
        # The duplicate OrderPlaced plus the OrderPaid and OrderShipped fulfillment re-derives from it.
        equal("tracker duplicates", 3, tracker.get("duplicates")),
        equal("tracker unknown_types", 1, tracker.get("unknown_types")),
        at_least("tracker decode_failures", 1, tracker.get("decode_failures")),
    ]
    for source in DLQ_INSPECT:
        messages = _from_source(dead_letters, source)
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
            equal(f"dead letter from {source} invalid_reason", "not_protobuf", message["invalid_reason"]),
        ]
    return checks


def restart(directory: Path) -> list[Check]:
    first = _read(directory, "tracker-1.json")
    second = load(directory, "tracker-2.json")
    return [
        # The first tracker exited with status 70 before it could print a summary.
        equal("tracker-1.json is empty", "", first.strip() if first is not None else None),
        *tracker_checks("tracker-2", second, 4, 3, 3, 1, 2, 3, 1),
        # The event committed but not acknowledged before the crash comes back and is recognised.
        at_least("tracker-2 duplicates", 1, second.get("duplicates")),
    ]


def outage(directory: Path) -> list[Check]:
    first = load(directory, "fulfillment-1.json")
    before = load_lines(directory, "dlq-before.jsonl")
    again = load_lines(directory, "dlq-before-again.jsonl")
    redrive = load(directory, "redrive.json")
    second = load(directory, "fulfillment-2.json")
    tracker = load(directory, "tracker.json")
    after = load_lines(directory, "dlq-after.jsonl")
    redriven = redrive.get(FULFILLMENT, {})
    return [
        equal("fulfillment-1 handled", 0, first.get("handled")),
        equal("fulfillment-1 published", 0, first.get("published")),
        at_least("fulfillment-1 transient_failures", 3, first.get("transient_failures")),
        equal("dlq-before count", 3, len(before)),
        equal("dlq-before sources", {FULFILLMENT}, {line["source_subscription"] for line in before}),
        equal("dlq-before invalid_reason", [None] * len(before), [line["invalid_reason"] for line in before]),
        equal(
            "dlq-before ordering keys",
            {"ord-out-0", "ord-out-1", "ord-out-2"},
            {line["ordering_key"] for line in before},
        ),
        # Peeking does not consume: a second peek sees the same events.
        equal(
            "dlq-before-again event_ids",
            sorted(line["attributes"].get("event_id") for line in before),
            sorted(line["attributes"].get("event_id") for line in again),
        ),
        equal("redrive redriven", 3, redriven.get("redriven")),
        equal("redrive skipped", [], redriven.get("skipped")),
        equal("fulfillment-2 handled", 3, second.get("handled")),
        equal("fulfillment-2 published", 6, second.get("published")),
        equal("fulfillment-2 transient_failures", 0, second.get("transient_failures")),
        *tracker_checks("tracker", tracker, 3, 2, 2, 1, 2, 2, 1),
        # The redriven OrderPlaced reaches the tracker a second time.
        at_least("tracker duplicates", 3, tracker.get("duplicates")),
        equal("dlq-after count", 0, len(after)),
    ]


def contract(directory: Path) -> list[Check]:
    fulfillment = load(directory, "fulfillment.json")
    tracker = load(directory, "tracker.json")
    dead_letters = load_lines(directory, "dlq.jsonl")
    from_fulfillment = _from_source(dead_letters, FULFILLMENT)
    from_tracker = _from_source(dead_letters, TRACKER)
    return [
        equal("fulfillment handled", 0, fulfillment.get("handled")),
        equal("fulfillment published", 0, fulfillment.get("published")),
        equal("fulfillment invalid_by_reason keys", {"invalid_payload"}, set(fulfillment.get("invalid_by_reason", {}))),
        *tracker_checks("tracker", tracker, 0, 0, 0, 0, 0, 0, 0),
        equal(
            "tracker invalid_by_reason keys",
            {"invalid_payload", "attribute_mismatch"},
            set(tracker.get("invalid_by_reason", {})),
        ),
        equal("dlq lines from fulfillment", 1, len(from_fulfillment)),
        equal("dlq fulfillment reasons", ["invalid_payload"], [line["invalid_reason"] for line in from_fulfillment]),
        equal("dlq lines from tracker", 2, len(from_tracker)),
        equal(
            "dlq tracker reasons",
            ["attribute_mismatch", "invalid_payload"],
            sorted(line["invalid_reason"] for line in from_tracker),
        ),
    ]


def keyed_poison(directory: Path) -> list[Check]:
    fulfillment = load(directory, "fulfillment.json")
    tracker = load(directory, "tracker.json")
    dead_letters = load_lines(directory, "dlq.jsonl")
    checks = [
        equal("fulfillment handled", 1, fulfillment.get("handled")),
        equal("fulfillment published", 2, fulfillment.get("published")),
        at_least("fulfillment decode_failures", 1, fulfillment.get("decode_failures")),
        # The events behind the poison message of the same key still apply.
        *tracker_checks("tracker", tracker, 1, 1, 1, 0, 0, 1, 0),
        at_least("tracker decode_failures", 1, tracker.get("decode_failures")),
    ]
    for source in DLQ_INSPECT:
        messages = _from_source(dead_letters, source)
        checks.append(equal(f"dead letters from {source}", 1, len(messages)))
        if len(messages) != 1:
            continue
        message = messages[0]
        checks += [
            equal(f"dead letter from {source} ordering_key", "ord-kp-0", message["ordering_key"]),
            equal(f"dead letter from {source} invalid_reason", "not_protobuf", message["invalid_reason"]),
            at_least(f"dead letter from {source} delivery_count", 1, message["delivery_count"]),
        ]
    return checks


def replay(directory: Path) -> list[Check]:
    runs = [load(directory, f"tracker-{n}.json") for n in (1, 2, 3)]
    checks: list[Check] = []
    for n, run in enumerate(runs, start=1):
        checks += tracker_checks(f"tracker-{n}", run, 3, 2, 2, 1, 2, 2, 1)
    return [
        *checks,
        equal("tracker-1 duplicates", 0, runs[0].get("duplicates")),
        # A replay into the same store changes nothing: all ten events are recognised.
        at_least("tracker-2 duplicates", 10, runs[1].get("duplicates")),
    ]


SCENARIOS: dict[str, Callable[[Path], list[Check]]] = {
    "restart": restart,
    "outage": outage,
    "contract": contract,
    "keyed-poison": keyed_poison,
    "replay": replay,
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="verify", description="Check the outcome of a demo or scenario run.")
    parser.add_argument("scenario", choices=["demo", *SCENARIOS])
    parser.add_argument("--dir", type=Path, required=True, help="directory with the run's output files")
    parser.add_argument("--orders", type=int, help="orders the demo published (demo only, required there)")
    args = parser.parse_args(argv)

    if args.scenario == "demo":
        if args.orders is None:
            parser.error("--orders is required for demo")
        checks = demo(args.dir, args.orders)
    else:
        checks = SCENARIOS[args.scenario](args.dir)

    failures = [c for c in checks if not c.ok]
    for check in failures:
        print(f"FAIL {check.name}: expected {check.expected}, got {check.actual}")
    if failures:
        return 1
    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
