locals {
  on_emulator = var.emulator_endpoint != null
  topic       = "order-events-v1"
  consumers = {
    fulfillment = { filter = "attributes.event_type = \"OrderPlaced\"", ordered = false }
    tracker     = { filter = null, ordered = true }
  }
  # Real GCP only: schema registry and dead-letter forwarding permissions.
  gcp_only_consumers = local.on_emulator ? {} : local.consumers
  # Real GCP only: floci-gcp does not store expirationPolicy, so the block would never converge there.
  never_expire = local.on_emulator ? [] : [1]
}

provider "google" {
  project                = var.project
  access_token           = local.on_emulator ? "emulator" : null
  pubsub_custom_endpoint = local.on_emulator ? "${var.emulator_endpoint}/v1/" : null
}

resource "google_pubsub_schema" "order_event" {
  count      = local.on_emulator ? 0 : 1
  name       = "order-event-v1"
  type       = "PROTOCOL_BUFFER"
  definition = file("${path.module}/../../proto/orders/v1/order_event.proto")
}

resource "google_pubsub_topic" "order_events" {
  name = local.topic

  # On real GCP any subscription, including one created later, can seek back this far.
  message_retention_duration = "604800s"

  dynamic "schema_settings" {
    for_each = google_pubsub_schema.order_event
    content {
      schema   = schema_settings.value.id
      encoding = "BINARY"
    }
  }
}

resource "google_pubsub_topic" "dlq" {
  for_each = local.consumers
  name     = "${local.topic}.${each.key}.dlq"
}

# A dead-letter topic without a subscription drops what it receives.
resource "google_pubsub_subscription" "dlq_inspect" {
  for_each = local.consumers
  name     = "${google_pubsub_topic.dlq[each.key].name}.inspect"
  topic    = google_pubsub_topic.dlq[each.key].id

  # `dlq peek` and `dlq redrive` hold messages for up to a minute; dead letters stay for the maximum 31 days.
  ack_deadline_seconds       = 60
  message_retention_duration = "2678400s"

  dynamic "expiration_policy" {
    for_each = local.never_expire
    content {
      ttl = ""
    }
  }
}

resource "google_pubsub_subscription" "consumer" {
  for_each                   = local.consumers
  name                       = "${local.topic}.${each.key}"
  topic                      = google_pubsub_topic.order_events.id
  ack_deadline_seconds       = 30
  message_retention_duration = "604800s"
  enable_message_ordering    = each.value.ordered
  filter                     = each.value.filter

  dynamic "expiration_policy" {
    for_each = local.never_expire
    content {
      ttl = ""
    }
  }

  dead_letter_policy {
    dead_letter_topic     = google_pubsub_topic.dlq[each.key].id
    max_delivery_attempts = 5
  }

  retry_policy {
    minimum_backoff = "1s"
    maximum_backoff = "60s"
  }

  depends_on = [google_pubsub_subscription.dlq_inspect]
}

# Real GCP only: floci-gcp has an implicit Firestore database. The tracker keeps its state there.
# An existing project already has a "(default)" database: `terraform import` it instead of applying.
resource "google_firestore_database" "tracker" {
  count       = local.on_emulator ? 0 : 1
  name        = "(default)"
  location_id = var.firestore_location
  type        = "FIRESTORE_NATIVE"
}

# Dedupe records expire at expire_at (45 days after processing), longer than dead-letter retention
# plus topic retention, so an event that can still arrive is still recognised.
resource "google_firestore_field" "tracker_events_ttl" {
  count      = local.on_emulator ? 0 : 1
  database   = google_firestore_database.tracker[0].name
  collection = "tracker_events"
  field      = "expire_at"

  ttl_config {}
  index_config {}
}

data "google_project" "this" {
  count = local.on_emulator ? 0 : 1
}

resource "google_pubsub_topic_iam_member" "dlq_publisher" {
  for_each = local.gcp_only_consumers
  topic    = google_pubsub_topic.dlq[each.key].name
  role     = "roles/pubsub.publisher"
  member   = "serviceAccount:service-${data.google_project.this[0].number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}

resource "google_pubsub_subscription_iam_member" "dlq_subscriber" {
  for_each     = local.gcp_only_consumers
  subscription = google_pubsub_subscription.consumer[each.key].name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:service-${data.google_project.this[0].number}@gcp-sa-pubsub.iam.gserviceaccount.com"
}
