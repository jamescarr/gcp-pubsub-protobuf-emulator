import { create } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { OrderEventSchema } from "../src/gen/orders/v1/order_event_pb.js";
import { OrderTracker } from "../src/tracker-state.js";

const ORDER = "ord-1";
const placed = (eventId: string) =>
  create(OrderEventSchema, { eventId, orderId: ORDER, payload: { case: "orderPlaced", value: {} } });
const paid = (eventId: string) =>
  create(OrderEventSchema, { eventId, orderId: ORDER, payload: { case: "orderPaid", value: {} } });
const shipped = (eventId: string) =>
  create(OrderEventSchema, { eventId, orderId: ORDER, payload: { case: "orderShipped", value: {} } });
const cancelled = (eventId: string) =>
  create(OrderEventSchema, { eventId, orderId: ORDER, payload: { case: "orderCancelled", value: {} } });

describe("OrderTracker", () => {
  it("applies placed -> paid -> shipped and ends SHIPPED", () => {
    const tracker = new OrderTracker();
    const outcomes = [placed("e1"), paid("e2"), shipped("e3")].map((e) => tracker.handle(e));

    expect(outcomes).toEqual(["applied", "applied", "applied"]);
    const summary = tracker.summary();
    expect(summary.applied).toEqual({ OrderPlaced: 1, OrderPaid: 1, OrderShipped: 1, OrderCancelled: 0 });
    expect(summary.final_status).toEqual({ PLACED: 0, PAID: 0, SHIPPED: 1, CANCELLED: 0 });
  });

  it("reports the same event twice as duplicate", () => {
    const tracker = new OrderTracker();
    expect(tracker.handle(placed("e1"))).toBe("applied");
    expect(tracker.handle(placed("e1"))).toBe("duplicate");
    expect(tracker.summary().duplicates).toBe(1);
  });

  it("reports paid after cancelled as conflict and keeps CANCELLED", () => {
    const tracker = new OrderTracker();
    tracker.handle(placed("e1"));
    tracker.handle(cancelled("e2"));

    expect(tracker.handle(paid("e3"))).toBe("conflict");
    expect(tracker.summary().final_status.CANCELLED).toBe(1);
    expect(tracker.summary().conflicts).toBe(1);
  });

  it("reports paid without prior state as conflict", () => {
    const tracker = new OrderTracker();
    expect(tracker.handle(paid("e1"))).toBe("conflict");
  });

  it("reports an event without payload case as unknown_type", () => {
    const tracker = new OrderTracker();
    expect(tracker.handle(create(OrderEventSchema, { eventId: "e1", orderId: ORDER }))).toBe("unknown_type");
    expect(tracker.summary().unknown_types).toBe(1);
  });
});
