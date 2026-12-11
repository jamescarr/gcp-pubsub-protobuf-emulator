// Order status projection rules. No I/O, so they are testable without Pub/Sub or Firestore.
// tracker-store.ts persists the outcome together with the event id it dedupes on.
import type { PayloadCase } from "./envelope.js";

export type OrderStatus = "PLACED" | "PAID" | "SHIPPED" | "CANCELLED";
export type Outcome = "applied" | "duplicate" | "conflict" | "unknown_type";

export interface TrackerSummary {
  applied: Record<"OrderPlaced" | "OrderPaid" | "OrderShipped" | "OrderCancelled", number>;
  duplicates: number;
  conflicts: number;
  unknown_types: number;
  final_status: Record<OrderStatus, number>;
}

// Two services write events for one order, so there is no gapless sequence number to check.
// The tracker checks lifecycle transitions instead; an event that does not fit is a conflict.
export type Decision = { outcome: "applied"; next: OrderStatus } | { outcome: "conflict" | "unknown_type" };

const TRANSITIONS: Record<PayloadCase, { from: ReadonlyArray<OrderStatus | undefined>; to: OrderStatus }> = {
  orderPlaced: { from: [undefined], to: "PLACED" },
  orderPaid: { from: ["PLACED"], to: "PAID" },
  orderShipped: { from: ["PAID"], to: "SHIPPED" },
  orderCancelled: { from: ["PLACED", "PAID"], to: "CANCELLED" },
};

// What an event that is not a duplicate does to an order currently in `current` (undefined: unseen).
export function decide(current: OrderStatus | undefined, payloadCase: PayloadCase | undefined): Decision {
  if (payloadCase === undefined) {
    return { outcome: "unknown_type" };
  }
  const transition = TRANSITIONS[payloadCase];
  if (!transition.from.includes(current)) {
    return { outcome: "conflict" };
  }
  return { outcome: "applied", next: transition.to };
}
