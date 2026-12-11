// Durable tracker state in Firestore: one document per processed event id (the dedupe record) and one per
// order (its status). The dedupe record and the status change commit in one transaction, so a crash
// leaves either both or neither, and the message is acknowledged only after the commit.
import { FieldValue, type Firestore, type Query, Timestamp } from "@google-cloud/firestore";
import { DEDUPE_TTL_DAYS, TRACKER_EVENTS, TRACKER_ORDERS } from "./config.js";
import { EVENT_TYPE } from "./envelope.js";
import type { OrderEvent } from "./gen/orders/v1/order_event_pb.js";
import { decide, type Outcome, type OrderStatus, type TrackerSummary } from "./tracker-state.js";

const ALREADY_EXISTS = 6; // gRPC status code
const DAY_MS = 86_400_000;
const STATUSES: readonly OrderStatus[] = ["PLACED", "PAID", "SHIPPED", "CANCELLED"];
const APPLIED_TYPES = Object.values(EVENT_TYPE);

export class TrackerStore {
  readonly #db: Firestore;

  constructor(db: Firestore) {
    this.#db = db;
  }

  // Records the event and applies it to its order, unless the event id was seen before.
  // A rejection means nothing was committed; the caller nacks and the event comes back.
  async handle(event: OrderEvent): Promise<Outcome> {
    const eventRef = this.#db.collection(TRACKER_EVENTS).doc(event.eventId);
    const orderRef = this.#db.collection(TRACKER_ORDERS).doc(event.orderId);
    try {
      return await this.#db.runTransaction(async (tx) => {
        const [eventDoc, orderDoc] = await tx.getAll(eventRef, orderRef);
        if (eventDoc.exists) {
          return "duplicate";
        }
        const payloadCase = event.payload.case;
        const decision = decide(orderDoc.get("status") as OrderStatus | undefined, payloadCase);
        const tally =
          decision.outcome === "applied" && payloadCase !== undefined
            ? `applied:${EVENT_TYPE[payloadCase]}`
            : decision.outcome;
        tx.create(eventRef, {
          event_id: event.eventId,
          order_id: event.orderId,
          outcome: decision.outcome,
          tally,
          processed_at: FieldValue.serverTimestamp(),
          expire_at: Timestamp.fromMillis(Date.now() + DEDUPE_TTL_DAYS * DAY_MS),
        });
        if (decision.outcome === "applied") {
          tx.set(orderRef, {
            order_id: event.orderId,
            status: decision.next,
            last_event_id: event.eventId,
            updated_at: FieldValue.serverTimestamp(),
          });
        }
        return decision.outcome;
      });
    } catch (err) {
      // Another delivery of the same event committed first.
      if (err instanceof Error && "code" in err && err.code === ALREADY_EXISTS) {
        return "duplicate";
      }
      throw err;
    }
  }

  // Counts over everything the store holds, so they survive a restart.
  async totals(): Promise<Pick<TrackerSummary, "applied" | "conflicts" | "unknown_types" | "final_status">> {
    const events = this.#db.collection(TRACKER_EVENTS);
    const orders = this.#db.collection(TRACKER_ORDERS);
    const [applied, conflicts, unknownTypes, statuses] = await Promise.all([
      Promise.all(APPLIED_TYPES.map((type) => count(events.where("tally", "==", `applied:${type}`)))),
      count(events.where("tally", "==", "conflict")),
      count(events.where("tally", "==", "unknown_type")),
      Promise.all(STATUSES.map((status) => count(orders.where("status", "==", status)))),
    ]);
    return {
      applied: Object.fromEntries(APPLIED_TYPES.map((type, i) => [type, applied[i]])) as TrackerSummary["applied"],
      conflicts,
      unknown_types: unknownTypes,
      final_status: Object.fromEntries(STATUSES.map((status, i) => [status, statuses[i]])) as TrackerSummary["final_status"],
    };
  }

  // Drops all tracker state: the projection is rebuilt from the topic by replaying it.
  async wipe(): Promise<void> {
    await this.#db.recursiveDelete(this.#db.collection(TRACKER_EVENTS));
    await this.#db.recursiveDelete(this.#db.collection(TRACKER_ORDERS));
  }
}

async function count(query: Query): Promise<number> {
  return (await query.count().get()).data().count;
}
