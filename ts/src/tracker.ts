// Consumer: projects every event on the topic into an order status kept in Firestore.
// stdout: one JSON summary line on stop. Everything else goes to stderr.
import { parseArgs } from "node:util";
import { Firestore } from "@google-cloud/firestore";
import { Duration, type Message, PubSub } from "@google-cloud/pubsub";
import { projectId, TRACKER_SUBSCRIPTION } from "./config.js";
import { decodeEvent, InvalidEventError } from "./envelope.js";
import type { OrderEvent } from "./gen/orders/v1/order_event_pb.js";
import { KeyedSerialQueue, type TaskResult } from "./keyed-queue.js";
import type { Outcome } from "./tracker-state.js";
import { TrackerStore } from "./tracker-store.js";

const { values } = parseArgs({
  options: {
    "idle-exit": { type: "string" },
    // Test hook for scenario `restart`: exit without acknowledging after the n-th committed event.
    "crash-after": { type: "string" },
    "wipe-store": { type: "boolean", default: false },
  },
});
const idleExitMs = values["idle-exit"] === undefined ? undefined : parseSeconds(values["idle-exit"]) * 1000;
const crashAfter = values["crash-after"] === undefined ? undefined : parseCount(values["crash-after"]);

if (process.env.PUBSUB_EMULATOR_HOST && !process.env.FIRESTORE_EMULATOR_HOST) {
  // Without it the store would go to real Firestore while Pub/Sub runs locally.
  console.error("FIRESTORE_EMULATOR_HOST is not set (PUBSUB_EMULATOR_HOST is); refusing to use real Firestore");
  process.exit(2);
}

const pubsub = new PubSub({ projectId: projectId() });
const db = new Firestore({ projectId: projectId() });
const store = new TrackerStore(db);
const queue = new KeyedSerialQueue();
const subscription = pubsub.subscription(TRACKER_SUBSCRIPTION, {
  flowControl: { maxMessages: 10 },
  // On stop, wait up to 30 s for messages that are still being applied to be acknowledged.
  closeOptions: { behavior: "WAIT", timeout: Duration.from({ seconds: 30 }) },
  // floci-gcp keeps one queue per subscription and hands messages to whichever StreamingPull stream
  // asks next; it has no ordering-key-to-stream affinity. With the default 5 streams, two events of
  // one order can land on different streams and be handled out of order. Real Pub/Sub keeps a key
  // on one stream, so the default is fine there.
  ...(process.env.PUBSUB_EMULATOR_HOST ? { streamingOptions: { maxStreams: 1 } } : {}),
});

let duplicates = 0;
let decodeFailures = 0;
let transientFailures = 0;
let skipped = 0;
let committed = 0;
const invalidByReason: Record<string, number> = {};
let lastMessageAt = Date.now();
let stopping = false;

if (values["wipe-store"]) {
  await store.wipe();
  console.error("tracker wiped the store");
  lastMessageAt = Date.now();
}

// The client emits `message` in order per ordering key but does not await this handler, so each order's
// events go through a keyed queue: one at a time per order_id, orders in parallel.
subscription.on("message", (message: Message) => {
  lastMessageAt = Date.now();
  let event: OrderEvent;
  try {
    event = decodeEvent(message.data, message.attributes);
  } catch (err) {
    if (!(err instanceof InvalidEventError)) {
      throw err;
    }
    decodeFailures++;
    invalidByReason[err.reason] = (invalidByReason[err.reason] ?? 0) + 1;
    console.error(
      `tracker decode_failure reason=${err.reason} event_id=${message.attributes.event_id ?? "<none>"} delivery_attempt=${message.deliveryAttempt}: ${err.message}`,
    );
    // Redelivery cannot fix it, and the event can never apply, so it does not hold up later events of
    // its order. After max_delivery_attempts the message moves to the dead-letter topic.
    message.nack();
    return;
  }
  queue.push(
    event.orderId,
    () => apply(message, event),
    () => {
      // An earlier event of this order was nacked for a transient reason and will come back first.
      // Applying this one now would turn it into a final conflict.
      skipped++;
      message.nack();
    },
  );
});

async function apply(message: Message, event: OrderEvent): Promise<TaskResult> {
  let outcome: Outcome;
  try {
    outcome = await store.handle(event);
  } catch (err) {
    lastMessageAt = Date.now();
    transientFailures++;
    console.error(
      `tracker transient_failure event_id=${event.eventId} order=${event.orderId} delivery_attempt=${message.deliveryAttempt}: ${(err as Error).message}`,
    );
    message.nack();
    return "retry";
  }
  lastMessageAt = Date.now();
  console.error(
    `tracker ${outcome} ${message.attributes.event_type ?? "<none>"} event_id=${event.eventId} order=${event.orderId}`,
  );
  if (outcome === "duplicate") {
    duplicates++;
  } else if (++committed === crashAfter) {
    console.error("tracker crash-after reached, exiting without ack");
    process.exit(70);
  }
  // Every outcome is final and committed; retrying would give the same answer.
  message.ack();
  return "done";
}

subscription.on("error", (err: Error) => {
  console.error(`tracker subscription error: ${err.message}`);
  process.exit(1);
});

const idleTimer =
  idleExitMs === undefined
    ? undefined
    : setInterval(() => {
        if (Date.now() - lastMessageAt >= idleExitMs) {
          void stop();
        }
      }, 250);
process.once("SIGINT", () => void stop());
process.once("SIGTERM", () => void stop());

async function stop(): Promise<void> {
  if (stopping) {
    return;
  }
  stopping = true;
  clearInterval(idleTimer);
  await subscription.close();
  await queue.idle();
  console.log(
    JSON.stringify({
      consumer: "tracker",
      ...(await store.totals()),
      duplicates,
      decode_failures: decodeFailures,
      invalid_by_reason: invalidByReason,
      transient_failures: transientFailures,
      skipped,
    }),
  );
  await db.terminate();
  await pubsub.close();
}

function parseSeconds(raw: string): number {
  const seconds = Number(raw);
  if (!Number.isFinite(seconds) || seconds <= 0) {
    console.error(`--idle-exit must be a positive number of seconds, got ${raw}`);
    process.exit(2);
  }
  return seconds;
}

function parseCount(raw: string): number {
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0) {
    console.error(`--crash-after must be a positive integer, got ${raw}`);
    process.exit(2);
  }
  return n;
}
