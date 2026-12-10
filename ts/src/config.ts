export const TOPIC = "order-events-v1";
export const TRACKER_SUBSCRIPTION = "order-events-v1.tracker";
export const SOURCE = "storefront-ts";

export function projectId(): string {
  const id = process.env.PUBSUB_PROJECT_ID;
  if (!id) {
    throw new Error("PUBSUB_PROJECT_ID is not set");
  }
  return id;
}
