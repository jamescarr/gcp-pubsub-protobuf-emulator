// Producer: publishes OrderPlaced for every order and OrderCancelled for every third one.
// stdout: one JSON summary line. Everything else goes to stderr.
import { randomUUID } from "node:crypto";
import { parseArgs } from "node:util";
import { create } from "@bufbuild/protobuf";
import { PubSub, type Topic } from "@google-cloud/pubsub";
import { projectId, SOURCE, TOPIC } from "./config.js";
import { encodeEvent } from "./envelope.js";
import { type OrderEvent, OrderEvent_CancellationReason, OrderEventSchema } from "./gen/orders/v1/order_event_pb.js";

const { values } = parseArgs({
  options: {
    orders: { type: "string", default: "6" },
    duplicates: { type: "string", default: "0" },
    "run-id": { type: "string" },
  },
});
const orders = parseCount(values.orders, "--orders");
const duplicates = parseCount(values.duplicates, "--duplicates");
if (duplicates > orders) {
  console.error(`--duplicates (${duplicates}) must not exceed --orders (${orders})`);
  process.exit(2);
}

const runId = values["run-id"] ?? randomUUID().slice(0, 8);
if (!/^[A-Za-z0-9]{1,16}$/.test(runId)) {
  console.error(`--run-id must be 1-16 letters or digits, got ${runId}`);
  process.exit(2);
}
const published: Record<string, number> = { OrderPlaced: 0, OrderCancelled: 0 };
const pubsub = new PubSub({ projectId: projectId() });
// Ordering keys only take effect on a topic handle created with messageOrdering.
const topic = pubsub.topic(TOPIC, { messageOrdering: true });

try {
  const flows = Array.from({ length: orders }, (_, i) => orderFlow(i));
  // Events of one order go out one after another; orders run in parallel.
  await Promise.all(
    flows.map(async (events) => {
      for (const event of events) {
        await publish(topic, event);
      }
    }),
  );
  // At-least-once in practice: the same OrderPlaced (same event_id) a second time.
  for (const [placed] of flows.slice(0, duplicates)) {
    await publish(topic, placed);
  }
  console.log(JSON.stringify({ producer: "storefront", run_id: runId, published }));
} finally {
  await pubsub.close();
}

function orderFlow(i: number): [OrderEvent, ...OrderEvent[]] {
  const orderId = `ord-${runId}-${i}`;
  const correlationId = randomUUID();
  const quantity = i + 1;
  const placed = create(OrderEventSchema, {
    eventId: randomUUID(),
    orderId,
    occurredAtUnixMs: BigInt(Date.now()),
    source: SOURCE,
    correlationId,
    payload: {
      case: "orderPlaced",
      value: {
        customerId: `cust-${i}`,
        items: [{ sku: "SKU-1", quantity, unitPrice: usd(1999n) }],
        total: usd(BigInt(quantity) * 1999n),
      },
    },
  });
  if (i % 3 !== 2) {
    return [placed];
  }
  const cancelled = create(OrderEventSchema, {
    eventId: randomUUID(),
    orderId,
    occurredAtUnixMs: BigInt(Date.now()),
    source: SOURCE,
    correlationId,
    causationId: placed.eventId,
    payload: { case: "orderCancelled", value: { reason: OrderEvent_CancellationReason.CUSTOMER_REQUEST } },
  });
  return [placed, cancelled];
}

async function publish(target: Topic, event: OrderEvent): Promise<void> {
  const message = encodeEvent(event);
  try {
    const messageId = await target.publishMessage(message);
    published[message.attributes.event_type] = (published[message.attributes.event_type] ?? 0) + 1;
    console.error(
      `storefront published ${message.attributes.event_type} event_id=${event.eventId} order=${event.orderId} message_id=${messageId}`,
    );
  } catch (err) {
    // A failed ordered publish pauses its key; later publishes for this order fail until resumed.
    target.resumePublishing(message.orderingKey);
    throw err;
  }
}

function usd(amountMinor: bigint) {
  return { currencyCode: "USD", amountMinor };
}

function parseCount(raw: string, flag: string): number {
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 0) {
    console.error(`${flag} must be a non-negative integer, got ${raw}`);
    process.exit(2);
  }
  return n;
}
