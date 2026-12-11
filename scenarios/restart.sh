# The tracker crashes after committing an event and before acknowledging it. A new process finds its
# state in Firestore: the unacknowledged events come back and the committed one is recognised.
source "$(dirname "$0")/lib.sh"

storefront --orders 4 --run-id rs > "$OUT/storefront.json"
# All publishing finishes before the first tracker run. Do not run fulfillment during it: later events
# of an order would overtake the ones the crashed tracker still holds leases on.
fulfillment --idle-exit "$IDLE" > "$OUT/fulfillment.json"

status=0
# --idle-exit only bounds the run if the crash never triggers: the status check below then fails fast
# instead of the script hanging.
tracker --crash-after 5 --idle-exit 20 > "$OUT/tracker-1.json" || status=$?
if [ "$status" -ne 70 ]; then
  echo "FAIL tracker --crash-after 5: expected exit status 70, got $status"
  exit 1
fi

# The crashed run's leases expire after about 10 s; the second run waits for them.
tracker --idle-exit 20 > "$OUT/tracker-2.json"
verify
