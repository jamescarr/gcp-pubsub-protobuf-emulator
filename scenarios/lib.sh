# Sourced by every scenario script. SCENARIO comes from `just scenario <name>`, which also exports
# PUBSUB_EMULATOR_HOST, PUBSUB_PROJECT_ID and FIRESTORE_EMULATOR_HOST.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="$ROOT/.demo/$SCENARIO"; rm -rf "$OUT"; mkdir -p "$OUT"
IDLE=8

storefront()  { (cd "$ROOT/ts" && npx tsx src/storefront.ts "$@"); }
tracker()     { (cd "$ROOT/ts" && npx tsx src/tracker.ts "$@"); }
fulfillment() { (cd "$ROOT/py" && uv run python -m orders_demo.fulfillment "$@"); }
inject()      { (cd "$ROOT/py" && uv run python -m orders_demo.inject "$@"); }
dlq()         { (cd "$ROOT/py" && uv run python -m orders_demo.dlq "$@"); }
replay()      { (cd "$ROOT/py" && uv run python -m orders_demo.replay "$@"); }
verify()      { (cd "$ROOT/py" && uv run python -m orders_demo.verify "$SCENARIO" --dir "$OUT" "$@"); }

# Both consumers until each has been idle for $IDLE seconds. Summaries go to $OUT/$1 (fulfillment)
# and $OUT/$2 (tracker).
both_consumers() {
  fulfillment --idle-exit "$IDLE" > "$OUT/$1" &
  local fulfillment_pid=$!
  tracker --idle-exit "$IDLE" > "$OUT/$2" &
  local tracker_pid=$!
  wait "$fulfillment_pid"
  wait "$tracker_pid"
}
