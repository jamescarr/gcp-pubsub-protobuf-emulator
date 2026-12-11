# Events that break the contract are rejected by reason and dead-lettered, not applied:
# `invalid` fails payload validation in both consumers; `mislabeled` passes the fulfillment filter's
# view (it is dropped unseen) but the tracker finds the attributes disagree with the body.
source "$(dirname "$0")/lib.sh"

inject invalid > "$OUT/inject-invalid.json"
inject mislabeled > "$OUT/inject-mislabeled.json"

both_consumers fulfillment.json tracker.json
dlq peek > "$OUT/dlq.jsonl"
verify
