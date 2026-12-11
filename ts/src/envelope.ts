// The only place that maps an OrderEvent to a Pub/Sub message and back.
// py/src/orders_demo/envelope.py implements the same rules.
import { fromBinary, toBinary } from "@bufbuild/protobuf";
import { type OrderEvent, OrderEventSchema } from "./gen/orders/v1/order_event_pb.js";

export type PayloadCase = NonNullable<OrderEvent["payload"]["case"]>;

// Values of the `event_type` attribute: the nested message names. Subscription filters match on them.
export const EVENT_TYPE = {
  orderPlaced: "OrderPlaced",
  orderPaid: "OrderPaid",
  orderShipped: "OrderShipped",
  orderCancelled: "OrderCancelled",
} as const satisfies Record<PayloadCase, string>;

export class InvalidEventError extends Error {
  override readonly name = "InvalidEventError";
}

export interface WireMessage {
  data: Buffer;
  attributes: { event_type: string; event_id: string };
  orderingKey: string;
}

export function encodeEvent(event: OrderEvent): WireMessage {
  const payloadCase = event.payload.case;
  if (payloadCase === undefined) {
    throw new InvalidEventError(`event ${event.eventId || "<no event_id>"} has no payload`);
  }
  requireIds(event);
  const bytes = toBinary(OrderEventSchema, event);
  return {
    data: Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    attributes: { event_type: EVENT_TYPE[payloadCase], event_id: event.eventId },
    orderingKey: event.orderId,
  };
}

// An unset payload case is valid: it is an event type from a newer schema revision.
export function decodeEvent(data: Uint8Array): OrderEvent {
  let event: OrderEvent;
  try {
    event = fromBinary(OrderEventSchema, data);
  } catch (err) {
    throw new InvalidEventError(`not an OrderEvent: ${(err as Error).message}`, { cause: err });
  }
  requireIds(event);
  return event;
}

function requireIds(event: OrderEvent): void {
  if (!event.eventId || !event.orderId) {
    throw new InvalidEventError("event_id and order_id are required");
  }
}
