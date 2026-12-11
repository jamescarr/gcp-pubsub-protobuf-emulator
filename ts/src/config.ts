export const TOPIC = "order-events-v1";
export const TRACKER_SUBSCRIPTION = "order-events-v1.tracker";
export const SOURCE = "storefront-ts";

// Firestore collections of the tracker: one document per processed event id, one per order.
export const TRACKER_EVENTS = "tracker_events";
export const TRACKER_ORDERS = "tracker_orders";
// Longer than dead-letter retention (31 days) plus topic retention (7 days): a redelivered or replayed
// event is recognised for as long as it can still arrive.
export const DEDUPE_TTL_DAYS = 45;

export function projectId(): string {
  const id = process.env.PUBSUB_PROJECT_ID;
  if (!id) {
    throw new Error("PUBSUB_PROJECT_ID is not set");
  }
  return id;
}
