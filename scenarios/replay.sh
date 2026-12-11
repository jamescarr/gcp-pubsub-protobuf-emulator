# Replay by snapshot and seek: the tracker's projection is rebuilt from the topic, once into the same
# store (every event is recognised as a duplicate) and once into an empty one.
source "$(dirname "$0")/lib.sh"

replay snapshot order-events-v1.tracker before-run > "$OUT/snapshot.json"
storefront --orders 3 --run-id rp > "$OUT/storefront.json"
fulfillment --idle-exit "$IDLE" > "$OUT/fulfillment.json"
tracker --idle-exit "$IDLE" > "$OUT/tracker-1.json"

replay seek order-events-v1.tracker --snapshot before-run > "$OUT/seek-1.json"
tracker --idle-exit "$IDLE" > "$OUT/tracker-2.json"

replay seek order-events-v1.tracker --snapshot before-run > "$OUT/seek-2.json"
tracker --wipe-store --idle-exit "$IDLE" > "$OUT/tracker-3.json"
verify
