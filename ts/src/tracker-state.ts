// Order status projection. No I/O, so the rules are testable without Pub/Sub.
import { EVENT_TYPE, type PayloadCase } from "./envelope.js";
import type { OrderEvent } from "./gen/orders/v1/order_event_pb.js";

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
const TRANSITIONS: Record<PayloadCase, { from: ReadonlyArray<OrderStatus | undefined>; to: OrderStatus }> = {
  orderPlaced: { from: [undefined], to: "PLACED" },
  orderPaid: { from: ["PLACED"], to: "PAID" },
  orderShipped: { from: ["PAID"], to: "SHIPPED" },
  orderCancelled: { from: ["PLACED", "PAID"], to: "CANCELLED" },
};

export class OrderTracker {
  readonly #seenEventIds = new Set<string>();
  readonly #status = new Map<string, OrderStatus>();
  readonly #applied: TrackerSummary["applied"] = { OrderPlaced: 0, OrderPaid: 0, OrderShipped: 0, OrderCancelled: 0 };
  #duplicates = 0;
  #conflicts = 0;
  #unknownTypes = 0;

  handle(event: OrderEvent): Outcome {
    if (this.#seenEventIds.has(event.eventId)) {
      this.#duplicates++;
      return "duplicate";
    }
    this.#seenEventIds.add(event.eventId);

    const payloadCase = event.payload.case;
    if (payloadCase === undefined) {
      this.#unknownTypes++;
      return "unknown_type";
    }
    const transition = TRANSITIONS[payloadCase];
    if (!transition.from.includes(this.#status.get(event.orderId))) {
      this.#conflicts++;
      return "conflict";
    }
    this.#status.set(event.orderId, transition.to);
    this.#applied[EVENT_TYPE[payloadCase]]++;
    return "applied";
  }

  summary(): TrackerSummary {
    const finalStatus: Record<OrderStatus, number> = { PLACED: 0, PAID: 0, SHIPPED: 0, CANCELLED: 0 };
    for (const status of this.#status.values()) {
      finalStatus[status]++;
    }
    return {
      applied: { ...this.#applied },
      duplicates: this.#duplicates,
      conflicts: this.#conflicts,
      unknown_types: this.#unknownTypes,
      final_status: finalStatus,
    };
  }
}
