# A poison message on an order's ordering key: it is dead-lettered without blocking the events of
# that order behind it.
source "$(dirname "$0")/lib.sh"

storefront --orders 1 --run-id kp > "$OUT/storefront.json"
inject poison --ordering-key ord-kp-0 > "$OUT/inject-poison.json"

both_consumers fulfillment.json tracker.json
dlq peek > "$OUT/dlq.jsonl"
verify
