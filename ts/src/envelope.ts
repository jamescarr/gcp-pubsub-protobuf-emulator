// The only place that maps an OrderEvent to a Pub/Sub message and back.
// py/src/orders_demo/envelope.py implements the same rules; testdata/envelope_vectors.json pins them for both.
//
// Rules, checked in this order, the first failure wins and names the reason:
//   not_protobuf        the bytes do not parse as OrderEvent
//   bad_id              event_id or order_id is not 1-128 characters of [A-Za-z0-9_-] starting alphanumeric
//   missing_metadata    occurred_at_unix_ms <= 0 or source empty
//   invalid_payload     the payload fails its per-type rules (an unset payload case has none)
//   attribute_mismatch  decode only: the attributes disagree with the body
import { fromBinary, toBinary } from "@bufbuild/protobuf";
import { type OrderEvent, type OrderEvent_OrderPlaced, OrderEventSchema } from "./gen/orders/v1/order_event_pb.js";

export type PayloadCase = NonNullable<OrderEvent["payload"]["case"]>;

// Values of the `event_type` attribute: the nested message names. Subscription filters match on them.
export const EVENT_TYPE = {
  orderPlaced: "OrderPlaced",
  orderPaid: "OrderPaid",
  orderShipped: "OrderShipped",
  orderCancelled: "OrderCancelled",
} as const satisfies Record<PayloadCase, string>;

export type InvalidReason =
  | "not_protobuf"
  | "bad_id"
  | "missing_metadata"
  | "invalid_payload"
  | "attribute_mismatch";

export class InvalidEventError extends Error {
  override readonly name = "InvalidEventError";

  constructor(
    readonly reason: InvalidReason,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

export interface WireMessage {
  data: Buffer;
  attributes: { event_type: string; event_id: string };
  orderingKey: string;
}

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$/;
const CURRENCY_PATTERN = /^[A-Z]{3}$/;
const KNOWN_TYPES: ReadonlySet<string> = new Set(Object.values(EVENT_TYPE));

// bad_id, missing_metadata and invalid_payload. An unset payload case is valid: a type from a newer schema.
export function validateEvent(event: OrderEvent): void {
  if (!ID_PATTERN.test(event.eventId) || !ID_PATTERN.test(event.orderId)) {
    throw new InvalidEventError("bad_id", "event_id and order_id must match [A-Za-z0-9][A-Za-z0-9_-]{0,127}");
  }
  if (event.occurredAtUnixMs <= 0n || event.source === "") {
    throw new InvalidEventError("missing_metadata", "occurred_at_unix_ms and source are required");
  }
  const problem = payloadProblem(event);
  if (problem !== undefined) {
    throw new InvalidEventError("invalid_payload", problem);
  }
}

export function encodeEvent(event: OrderEvent): WireMessage {
  const payloadCase = event.payload.case;
  if (payloadCase === undefined) {
    throw new InvalidEventError("invalid_payload", `event ${event.eventId || "<no event_id>"} has no payload`);
  }
  validateEvent(event);
  const bytes = toBinary(OrderEventSchema, event);
  return {
    data: Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength),
    attributes: { event_type: EVENT_TYPE[payloadCase], event_id: event.eventId },
    orderingKey: event.orderId,
  };
}

// Parse and validate an OrderEvent, and check that the wire attributes agree with the body.
export function decodeEvent(data: Uint8Array, attributes: Record<string, string>): OrderEvent {
  let event: OrderEvent;
  try {
    event = fromBinary(OrderEventSchema, data);
  } catch (err) {
    throw new InvalidEventError("not_protobuf", `not an OrderEvent: ${(err as Error).message}`, { cause: err });
  }
  validateEvent(event);
  if (attributes.event_id !== event.eventId) {
    throw new InvalidEventError("attribute_mismatch", "attribute event_id differs from the body");
  }
  const payloadCase = event.payload.case;
  const labelled = attributes.event_type;
  if (payloadCase !== undefined) {
    if (labelled !== EVENT_TYPE[payloadCase]) {
      throw new InvalidEventError(
        "attribute_mismatch",
        `attribute event_type ${JSON.stringify(labelled)} differs from payload ${EVENT_TYPE[payloadCase]}`,
      );
    }
  } else if (!labelled || KNOWN_TYPES.has(labelled)) {
    throw new InvalidEventError(
      "attribute_mismatch",
      `attribute event_type ${JSON.stringify(labelled)} labels a payload this schema lacks`,
    );
  }
  return event;
}

function payloadProblem(event: OrderEvent): string | undefined {
  const payload = event.payload;
  switch (payload.case) {
    case "orderPlaced":
      return placedProblem(payload.value);
    case "orderPaid": {
      const { paymentId, amount } = payload.value;
      if (paymentId === "") {
        return "order_paid.payment_id is required";
      }
      if (amount === undefined || !CURRENCY_PATTERN.test(amount.currencyCode) || amount.amountMinor <= 0n) {
        return "order_paid.amount needs an ISO currency and a positive amount";
      }
      return undefined;
    }
    case "orderShipped":
      return payload.value.carrier === "" || payload.value.trackingNumber === ""
        ? "order_shipped.carrier and tracking_number are required"
        : undefined;
    default:
      return undefined;
  }
}

function placedProblem(placed: OrderEvent_OrderPlaced): string | undefined {
  const { customerId, items, total } = placed;
  if (customerId === "") {
    return "order_placed.customer_id is required";
  }
  if (items.length === 0) {
    return "order_placed needs at least one item";
  }
  if (total === undefined || !CURRENCY_PATTERN.test(total.currencyCode) || total.amountMinor <= 0n) {
    return "order_placed.total needs an ISO currency and a positive amount";
  }
  let expected = 0n;
  for (const item of items) {
    if (item.sku === "" || item.quantity < 1) {
      return "order_placed items need a sku and quantity >= 1";
    }
    const price = item.unitPrice;
    if (price === undefined || !CURRENCY_PATTERN.test(price.currencyCode)) {
      return "order_placed items need a unit_price with an ISO currency";
    }
    if (price.amountMinor < 0n) {
      return "order_placed unit_price must not be negative";
    }
    if (price.currencyCode !== total.currencyCode) {
      return "order_placed item currency differs from the total's";
    }
    expected += BigInt(item.quantity) * price.amountMinor;
  }
  if (total.amountMinor !== expected) {
    return `order_placed.total ${total.amountMinor} differs from the items' sum ${expected}`;
  }
  return undefined;
}
