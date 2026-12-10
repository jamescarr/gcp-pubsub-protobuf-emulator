// Consumer: projects every event on the topic into an order status.
// stdout: one JSON summary line on stop. Everything else goes to stderr.
import { parseArgs } from "node:util";
import { type Message, PubSub } from "@google-cloud/pubsub";
import { projectId, TRACKER_SUBSCRIPTION } from "./config.js";
import { decodeEvent, InvalidEventError } from "./envelope.js";
import type { OrderEvent } from "./gen/orders/v1/order_event_pb.js";
import { OrderTracker } from "./tracker-state.js";

const { values } = parseArgs({ options: { "idle-exit": { type: "string" } } });
const idleExitMs = values["idle-exit"] === undefined ? undefined : parseSeconds(values["idle-exit"]) * 1000;

const pubsub = new PubSub({ projectId: projectId() });
const subscription = pubsub.subscription(TRACKER_SUBSCRIPTION, {
  flowControl: { maxMessages: 10 },
  // floci-gcp keeps one queue per subscription and hands messages to whichever StreamingPull stream
  // asks next; it has no ordering-key-to-stream affinity. With the default 5 streams, two events of
  // one order can land on different streams and be handled out of order. Real Pub/Sub keeps a key
  // on one stream, so the default is fine there.
  ...(process.env.PUBSUB_EMULATOR_HOST ? { streamingOptions: { maxStreams: 1 } } : {}),
});

const tracker = new OrderTracker();
let decodeFailures = 0;
let lastMessageAt = Date.now();
let stopping = false;

// Synchronous on purpose: the client emits `message` in order per ordering key but does not await
// the handler. An async handler would need a promise chain per order_id to stay ordered.
subscription.on("message", (message: Message) => {
  lastMessageAt = Date.now();
  let event: OrderEvent;
  try {
    event = decodeEvent(message.data);
  } catch (err) {
    if (!(err instanceof InvalidEventError)) {
      throw err;
    }
    decodeFailures++;
    console.error(
      `tracker decode_failure event_id=${message.attributes.event_id ?? "<none>"} delivery_attempt=${message.deliveryAttempt}: ${err.message}`,
    );
    // Redelivery cannot fix the bytes; after max_delivery_attempts the message moves to the dead-letter topic.
    message.nack();
    return;
  }
  const outcome = tracker.handle(event);
  console.error(
    `tracker ${outcome} ${message.attributes.event_type ?? "<none>"} event_id=${event.eventId} order=${event.orderId}`,
  );
  // Every outcome is final; retrying would give the same answer.
  message.ack();
});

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
  console.log(JSON.stringify({ consumer: "tracker", ...tracker.summary(), decode_failures: decodeFailures }));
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
