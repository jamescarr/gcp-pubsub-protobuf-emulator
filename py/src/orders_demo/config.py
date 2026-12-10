import os

TOPIC = "order-events-v1"
FULFILLMENT_SUBSCRIPTION = "order-events-v1.fulfillment"
SOURCE = "fulfillment-py"

# Source subscription -> subscription on its dead-letter topic.
DLQ_INSPECT = {
    "order-events-v1.fulfillment": "order-events-v1.fulfillment.dlq.inspect",
    "order-events-v1.tracker": "order-events-v1.tracker.dlq.inspect",
}


def project_id() -> str:
    project = os.environ.get("PUBSUB_PROJECT_ID")
    if not project:
        raise RuntimeError("PUBSUB_PROJECT_ID is not set")
    return project
