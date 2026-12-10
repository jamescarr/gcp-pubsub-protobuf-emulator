import { create, equals, toBinary } from "@bufbuild/protobuf";
import { describe, expect, it } from "vitest";
import { decodeEvent, encodeEvent, InvalidEventError } from "../src/envelope.js";
import { OrderEventSchema } from "../src/gen/orders/v1/order_event_pb.js";

function paidEvent() {
  return create(OrderEventSchema, {
    eventId: "evt-paid-1",
    orderId: "ord-1",
    occurredAtUnixMs: 1_700_000_000_000n,
    source: "test",
    correlationId: "corr-1",
    causationId: "evt-placed-1",
    payload: {
      case: "orderPaid",
      value: { paymentId: "pay-1", amount: { currencyCode: "USD", amountMinor: 1999n } },
    },
  });
}

describe("encodeEvent / decodeEvent", () => {
  it("round-trips an OrderPaid event with attributes and ordering key", () => {
    const event = paidEvent();
    const wire = encodeEvent(event);

    expect(wire.attributes).toEqual({ event_type: "OrderPaid", event_id: "evt-paid-1" });
    expect(wire.orderingKey).toBe("ord-1");
    const decoded = decodeEvent(wire.data);
    expect(equals(OrderEventSchema, decoded, event)).toBe(true);
    expect(decoded.payload.case).toBe("orderPaid");
  });

  it("rejects an event without payload on encode", () => {
    const event = create(OrderEventSchema, { eventId: "evt-1", orderId: "ord-1" });
    expect(() => encodeEvent(event)).toThrow(InvalidEventError);
  });

  it("rejects bytes that are not protobuf", () => {
    expect(() => decodeEvent(new Uint8Array(11).fill(0xff))).toThrow(InvalidEventError);
  });

  it("rejects empty bytes because event_id is empty", () => {
    expect(() => decodeEvent(new Uint8Array())).toThrow(InvalidEventError);
  });

  it("decodes an unknown payload type as an event without payload case", () => {
    const known = toBinary(OrderEventSchema, create(OrderEventSchema, { eventId: "evt-1", orderId: "ord-1" }));
    // Field 14, length-delimited, empty: a payload type added by a newer schema revision.
    const decoded = decodeEvent(new Uint8Array([...known, 0x72, 0x00]));
    expect(decoded.eventId).toBe("evt-1");
    expect(decoded.payload.case).toBeUndefined();
  });
});
