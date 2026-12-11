import { describe, expect, it } from "vitest";
import { decide, type OrderStatus } from "../src/tracker-state.js";

describe("decide", () => {
  it("applies placed -> paid -> shipped and ends SHIPPED", () => {
    let status: OrderStatus | undefined;
    const outcomes: string[] = [];
    for (const payloadCase of ["orderPlaced", "orderPaid", "orderShipped"] as const) {
      const decision = decide(status, payloadCase);
      outcomes.push(decision.outcome);
      if (decision.outcome === "applied") {
        status = decision.next;
      }
    }

    expect(outcomes).toEqual(["applied", "applied", "applied"]);
    expect(status).toBe("SHIPPED");
  });

  it("reports paid after cancelled as conflict", () => {
    expect(decide("CANCELLED", "orderPaid")).toEqual({ outcome: "conflict" });
  });

  it("allows cancelling a placed or a paid order", () => {
    expect(decide("PLACED", "orderCancelled")).toEqual({ outcome: "applied", next: "CANCELLED" });
    expect(decide("PAID", "orderCancelled")).toEqual({ outcome: "applied", next: "CANCELLED" });
  });

  it("reports paid without prior state as conflict", () => {
    expect(decide(undefined, "orderPaid")).toEqual({ outcome: "conflict" });
  });

  it("reports an event without payload case as unknown_type", () => {
    expect(decide(undefined, undefined)).toEqual({ outcome: "unknown_type" });
  });
});
