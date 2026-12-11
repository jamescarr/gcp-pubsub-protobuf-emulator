# The payment provider is down: valid OrderPlaced events are dead-lettered after 5 attempts, inspected
# without consuming them, redriven to the topic once the provider is back, and handled.
source "$(dirname "$0")/lib.sh"

storefront --orders 3 --run-id out > "$OUT/storefront.json"
fulfillment --payment-outage --idle-exit "$IDLE" > "$OUT/fulfillment-1.json"

dlq peek > "$OUT/dlq-before.jsonl"
dlq peek > "$OUT/dlq-before-again.jsonl"
dlq redrive --source order-events-v1.fulfillment > "$OUT/redrive.json"

both_consumers fulfillment-2.json tracker.json
dlq peek > "$OUT/dlq-after.jsonl"
verify
