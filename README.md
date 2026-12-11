# Pub/Sub + Protobuf order events on a local GCP emulator

Several order event types share one domain topic, `order-events-v1`, as a protobuf envelope with a `oneof` payload. A TypeScript storefront publishes `OrderPlaced` and `OrderCancelled`. A Python fulfillment service consumes `OrderPlaced` through a filtered subscription and publishes `OrderPaid` and `OrderShipped`. A TypeScript tracker reads every event through an ordered subscription and projects order status into Firestore. The demo covers ordering keys, an attribute filter, dead-lettering with retry policy, idempotent consumers (dedupe on `event_id`, deterministic derived ids), and an event type the consumers were not built with. Five more scenarios each run one corner case with its own assertions: a tracker restart, a payment outage with dead-letter redrive, contract violations, a poison message on an ordering key, and replay. Infrastructure is Terraform that targets either [floci-gcp](https://floci.io/floci-gcp/services/pubsub) or real GCP.

## Quick start

Needs Docker, Node >= 22.13, [uv](https://docs.astral.sh/uv/), [just](https://just.systems) and [mise](https://mise.jdx.dev) (mise installs buf, protoc and terraform from `mise.toml`).

```sh
mise trust && mise install
just setup   # npm install, buf generate, uv sync
just demo    # emulator up, reset, terraform apply, run everything, assert counts
```

`just demo` prints `PASS` and exits 0 when every count matches. `just scenarios` runs the corner cases below and prints `PASS` once per scenario. Other checks: `just lint` (buf lint, tsc, ruff, terraform validate), `just test` (unit tests, no emulator needed), `just breaking` (buf breaking against `main`). CI (`.github/workflows/ci.yml`) runs all of them, the demo and the scenarios on every pull request.

## Message flow

<picture>
  <source srcset="docs/flow/order-events-flow-dark.png" media="(prefers-reduced-motion: reduce) and (prefers-color-scheme: dark)">
  <source srcset="docs/flow/order-events-flow-light.png" media="(prefers-reduced-motion: reduce)">
  <source srcset="docs/flow/order-events-flow-dark.gif" media="(prefers-color-scheme: dark)">
  <img src="docs/flow/order-events-flow-light.gif" width="800" alt="Animated loop of the demo with three orders. The storefront publishes OrderPlaced for ord-0, ord-1 and ord-2 and OrderCancelled for ord-2 to the topic order-events-v1, and every message is copied to two subscriptions. The fulfillment subscription's filter passes only OrderPlaced; the fulfillment service turns each one into OrderPaid and OrderShipped and publishes them back to the topic. The tracker subscription delivers every event in order per order_id, and the tracker fills one row per order: ord-0 and ord-1 end SHIPPED, ord-2 ends CANCELLED, and the OrderPaid and OrderShipped that arrive for it afterwards count as 2 conflicts. A second delivery of ord-0's OrderPlaced, and the OrderPaid and OrderShipped derived from it, count as 3 duplicates. A poison message is delivered 5 times to each consumer and then rests in each dead-letter topic. One event of an unknown type is counted once. Final counters: applied 8, duplicates 3, conflicts 2, unknown 1, dead-lettered 2.">
</picture>

The loop plays `just storefront --orders 3 --duplicates 1`, `just inject poison` and `just inject unknown` and ends on the counts they produce: 8 applied, 3 duplicates, 2 conflicts, 1 unknown type, one dead letter per consumer. It draws the consumers running while the storefront publishes; speed and spacing are animation values, and on floci the five delivery attempts take milliseconds. Scene source: `docs/flow/order-events-flow.js`.

```mermaid
flowchart LR
  storefront["storefront (TS)"] -->|OrderPlaced, OrderCancelled| topic[["order-events-v1"]]
  topic --> fsub["order-events-v1.fulfillment<br/>filter: event_type = OrderPlaced"]
  fsub --> fulfillment["fulfillment (Python)"]
  fulfillment -->|OrderPaid, OrderShipped| topic
  topic --> tsub["order-events-v1.tracker<br/>ordering on"]
  tsub --> tracker["tracker (TS)"]
  tracker --> store[("Firestore<br/>tracker_events, tracker_orders")]
  fsub -->|after 5 attempts| fdlq[["order-events-v1.fulfillment.dlq"]]
  fdlq --> finspect["order-events-v1.fulfillment.dlq.inspect"]
  tsub -->|after 5 attempts| tdlq[["order-events-v1.tracker.dlq"]]
  tdlq --> tinspect["order-events-v1.tracker.dlq.inspect"]
```

Every message carries the binary `OrderEvent` as data, attributes `event_type` (nested message name, such as `OrderPaid`) and `event_id`, and ordering key `order_id`. The mapping lives in `ts/src/envelope.ts` and `py/src/orders_demo/envelope.py`, which apply the same rules.

## Design decisions

| # | Finding | Consequence here | Source |
|---|---|---|---|
| R1 | Neither emulator validates protobuf topic schemas: floci-gcp has no Schema service; Google's emulator lists protobuf schemas as a known limitation (Avro only). | The contract is enforced by `buf lint`, `buf breaking`, a registrability test (`py/tests/test_schema_contract.py`) and envelope validation in consumers. The schema and `schema_settings` exist in Terraform for real GCP only. | [floci-gcp Pub/Sub](https://floci.io/floci-gcp/services/pubsub), [Pub/Sub emulator](https://docs.cloud.google.com/pubsub/docs/emulator) |
| R2 | floci-gcp 0.14.0 supports filters, dead-lettering with `delivery_attempt` on pull, retry policy, the ordering flag, IAM, and the REST surface the Terraform google provider uses. Google's emulator breaks dead-lettering when ordering is on. | Emulator is `floci/floci-gcp:0.14.0`. | [floci-gcp Pub/Sub](https://floci.io/floci-gcp/services/pubsub), [issue 399692454](https://issuetracker.google.com/issues/399692454) |
| R3 | A Pub/Sub protobuf schema is one file with one top-level message, no `import`, no custom options, at most 300 KB and 20 revisions. | One self-contained `proto/orders/v1/order_event.proto`: `OrderEvent` envelope with every other type nested, time as epoch millis, its own `Money`. | [Schemas](https://docs.cloud.google.com/pubsub/docs/schemas) |
| R4 | One schema per topic plus several event types means an envelope with `oneof`. Ordering is per ordering key and only on subscriptions created with ordering enabled. | Topic `order-events-v1`, ordering key `order_id`, `oneof payload`. | [Ordering](https://docs.cloud.google.com/pubsub/docs/ordering) |
| R5 | Subscription filters see attributes only, are immutable and at most 256 bytes; filtered-out messages are acked automatically. | The publisher copies the event type into attribute `event_type`; the body stays the source of truth. | [Filters](https://docs.cloud.google.com/pubsub/docs/subscription-message-filter) |
| R6 | Dead-letter policy is per subscription, `max_delivery_attempts` is 5-100 and approximate; a dead-letter topic without a subscription drops messages; subscriptions expire after 31 idle days by default; the Pub/Sub service agent needs publisher on the dead-letter topic and subscriber on the source subscription. | One dead-letter topic and a never-expiring inspect subscription per consumer; IAM members in Terraform for real GCP. | [Dead-letter topics](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics) |
| R7 | Delivery is at least once; a consumer that republishes must not mint new ids on redelivery. | Consumers dedupe on `event_id`; fulfillment derives output ids with UUIDv5 from the causing event id. | At-least-once delivery practice |
| R8 | floci keeps one FIFO queue per subscription and hands messages to whichever StreamingPull stream asks; there is no key-to-stream affinity. Node opens 5 streams by default. Nacked messages go back to the front with no backoff. | The tracker sets `streamingOptions.maxStreams = 1` only when `PUBSUB_EMULATOR_HOST` is set. The poison message reaches the dead-letter topic within milliseconds locally. | floci source, `services/pubsub/PubSubService.java` (`pull`, `requeueOrDeadLetter`) |
| R9 | Node's subscriber emits `message` events in order but does not await async handlers. | The tracker handler is asynchronous (one Firestore transaction per event), so `ts/src/keyed-queue.ts` runs one event per `order_id` at a time. | [Ordering](https://docs.cloud.google.com/pubsub/docs/ordering) |
| R10 | Two writers for one order cannot share a gapless sequence number. | No `sequence` field; the tracker validates lifecycle transitions and counts events that do not fit as `conflict`. | Consequence of the producer split |
| R11 | Delivery is at least once and a consumer can crash between applying an event and acknowledging it; an in-memory dedupe set is empty after the restart. | The tracker commits the `event_id` dedupe record and the order status in one Firestore transaction (`ts/src/tracker-store.ts`) and acknowledges after the commit. Summary totals are counted from the store, so they survive a restart. Scenario `restart`. | [floci-gcp Firestore](https://floci.io/floci-gcp/services/firestore), [Exactly-once delivery](https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery) |
| R12 | A message that can never succeed and one that fails for a passing reason both leave through the dead-letter topic after `max_delivery_attempts`, but a consumer should treat them differently. | An invalid event (bad bytes, failed validation, attributes that contradict the body) is nacked into the dead-letter topic without holding its order. A transient failure (payment outage, store error) is nacked and holds the later events of that order, which are nacked unprocessed so they cannot become final conflicts. Scenarios `contract`, `outage`. | [Handling message failures](https://docs.cloud.google.com/pubsub/docs/handling-failures) |
| R13 | A dead-letter topic only helps if something reads it, and republishing to the source topic reaches every subscription. | `just dlq peek` describes dead letters without consuming them, `redrive` republishes decodable ones to the topic with `redrive_count` (at most 3 per message) and `purge` deletes. Every subscription sees a redriven event again; that is safe only because each consumer dedupes on `event_id`. | [Dead-letter topics](https://docs.cloud.google.com/pubsub/docs/dead-letter-topics) |
| R14 | Replay needs retained messages and consumers that tolerate seeing them again. | Topic and consumer subscriptions retain 7 days, dead-letter inspect subscriptions 31. `just replay snapshot` and `seek` redeliver acknowledged messages; scenario `replay` rebuilds the projection into the same store and into an empty one. Dedupe records expire after 45 days (Firestore TTL on `expire_at`), longer than the 31-day dead-letter retention plus the 7-day topic retention. | [Replay](https://docs.cloud.google.com/pubsub/docs/replay-overview), [Firestore TTL](https://docs.cloud.google.com/firestore/native/docs/ttl) |

## Local emulator vs real GCP

| Topic | floci-gcp | Real GCP |
|---|---|---|
| Schema validation | None. Any bytes are accepted. | `schema_settings` with `BINARY` encoding rejects publishes that do not parse as `OrderEvent`. |
| Ordering affinity | No key-to-stream affinity, so the tracker opens one StreamingPull stream when `PUBSUB_EMULATOR_HOST` is set. | A key stays on one stream; the client default of 5 streams keeps order. |
| Nack backoff | Nacked messages are redelivered at once; `retry_policy` has no visible effect. | Exponential backoff between `minimum_backoff` 1s and `maximum_backoff` 60s. |
| Dead-letter IAM | Not needed. | The Pub/Sub service agent `service-<number>@gcp-sa-pubsub.iam.gserviceaccount.com` needs `roles/pubsub.publisher` on each dead-letter topic and `roles/pubsub.subscriber` on each source subscription. Terraform creates both. |
| Delivery attempts | Exact: the poison message is dead-lettered after exactly 5 attempts. | Approximate. The verifier asserts only `decode_failures >= 1`. |
| Subscription expiration | `expirationPolicy` is not stored, so Terraform omits the block there (it would never converge). | `ttl = ""` keeps the subscriptions from expiring after 31 idle days. |
| Ordered publishing | Single endpoint. | Publish through a regional endpoint (such as `us-east1-pubsub.googleapis.com`) so all messages of one key reach the same region. |
| Ordered redelivery | A nacked or expired message returns to the front of one queue; there is no per-key hold. | Later messages of the key are held and redelivered, also ones already acknowledged; with a dead-letter topic this is best effort. Scenario `keyed-poison` does not assert `duplicates` for that reason. |
| Seek to a time | Affects unacknowledged messages only. | Redelivers anything within topic or subscription retention. The scenarios seek to a snapshot, which works on both. |
| Dedupe expiry | Dedupe records never expire. | A TTL policy on `tracker_events.expire_at` deletes them after 45 days. |
| Firestore database | Implicit; `FIRESTORE_EMULATOR_HOST` points at floci. | Terraform creates `(default)` in `var.firestore_location`; `terraform import` it if the project already has one. |
| Exactly-once delivery | The flag is stored and has no effect. | Available on pull subscriptions in one region. Not used here: publisher duplicates still need the `event_id` dedupe. |

## Running pieces by hand

The justfile exports `PUBSUB_EMULATOR_HOST=localhost:4588`, `FIRESTORE_EMULATOR_HOST=localhost:4588` and `PUBSUB_PROJECT_ID=orders-demo` to every recipe. The tracker refuses to start when `PUBSUB_EMULATOR_HOST` is set and `FIRESTORE_EMULATOR_HOST` is not, so its state never lands in a real Firestore by accident.

```sh
just up                        # start floci-gcp and wait for health
just provision                 # terraform apply against the emulator
just tracker                   # terminal 1: Ctrl-C prints the summary line; --wipe-store empties Firestore first
just fulfillment               # terminal 2
just storefront --orders 3     # terminal 3; --duplicates 1 republishes the first OrderPlaced
just inject poison             # undecodable bytes; both consumers dead-letter it
just inject unknown            # payload field 14, a type from a newer schema revision
just inject invalid            # valid envelope, OrderPlaced without a total
just inject mislabeled         # valid OrderPlaced labelled OrderCancelled
just dlq peek                  # describe dead letters, one JSON line each; consumes nothing
just dlq redrive               # republish decodable dead letters to the topic (--source, --max-redrives)
just dlq purge                 # acknowledge, and so delete, every dead letter
just replay snapshot order-events-v1.tracker before   # keep the backlog and everything published later
just replay seek order-events-v1.tracker --snapshot before
just reset                     # wipe emulator state and the Terraform state
```

Consumers print one JSON summary line on stdout when stopped (Ctrl-C, or `--idle-exit <seconds>`); logs go to stderr. Generated code (`ts/src/gen/`, `py/src/orders/`) is not committed: `just gen` recreates it after a proto change.

## Scenarios

`just demo` and its counts stay as they are. Each corner case below is its own run: `just scenario <name>` resets the emulator, provisions it, runs `scenarios/<name>.sh` and prints `PASS` or one `FAIL` line per broken check. `just scenarios` runs all five (about four minutes). Every run leaves its consumers' summaries and tool output in `.demo/<name>/`; `py/src/orders_demo/verify.py` reads those files and never opens a Pub/Sub client.

| Scenario | What it shows |
|---|---|
| `restart` | The tracker exits with status 70 after committing an event and before acknowledging it. A second process finds its state in Firestore, recognises the unacknowledged event as a duplicate and ends with the same totals as an uninterrupted run. |
| `outage` | The payment provider is down (`fulfillment --payment-outage`). Valid `OrderPlaced` events are dead-lettered, peeked twice (peek does not consume), redriven to the topic and handled; the tracker sees the redriven events as duplicates. |
| `contract` | An `OrderPlaced` without a total and a valid one labelled `OrderCancelled`. Each consumer rejects what it receives with a reason (`invalid_payload`, `attribute_mismatch`), counts it in `invalid_by_reason` and dead-letters it. |
| `keyed-poison` | A poison message on an order's ordering key is dead-lettered by both consumers; the events of that order still apply. |
| `replay` | Snapshot, run, seek back: a replay into the same store changes nothing (every event is a duplicate), and a replay into a wiped store rebuilds the same projection. |

## Applying to real GCP

```sh
terraform -chdir=infra/terraform init
terraform -chdir=infra/terraform apply -var project=<project-id>
```

Without `emulator_endpoint` the same configuration also registers schema `order-event-v1`, binds it to the topic, sets subscription expiration, grants the dead-letter permissions, and creates the Firestore database with a TTL policy for the tracker's dedupe records. Run the apps with `PUBSUB_EMULATOR_HOST` and `FIRESTORE_EMULATOR_HOST` unset, `PUBSUB_PROJECT_ID=<project-id>` and Application Default Credentials. This path is checked by `terraform validate` only; this project never applies it.

## What the split lifecycle costs

Storefront and fulfillment both write events for the same order, so neither can stamp a gapless per-order sequence number, and fulfillment pays and ships orders the storefront has already cancelled; the tracker can only reject those as `conflict` after the fact. The single-writer alternative is one order service that owns the aggregate and publishes every event type with a per-order sequence, while payment and shipping report back through their own topics or commands, which lets consumers detect gaps and lets cancellation stop fulfillment.

## Production-readiness checklist

What a reliable Pub/Sub system needs, and where this demo stands.

| Concern | Here | Where, or what is missing |
|---|---|---|
| State change and publish are atomic | No | Storefront publishes directly and stops at the first failed publish; needs an outbox table and a relay |
| Publisher retry keeps the event id | Yes | `storefront --duplicates` |
| Failed ordered publish resumes its key | Yes | `storefront.ts`, `fulfillment.py` |
| Schema compatibility gate | Yes | `buf breaking` in CI |
| Envelope and payload validation | Yes | `envelope.ts`, `envelope.py`, `testdata/envelope_vectors.json` |
| Attributes agree with the body | Tracker only | A filter trusts attributes; scenario `contract` |
| Unknown event type or enum value | Yes | `inject unknown`, vector `cancelled_unknown_reason` |
| Idempotent receiver with durable state | Tracker | Scenario `restart`; fulfillment is stateless with derived ids |
| Same order placed twice under a new event id | No | Fulfillment pays twice; the tracker rejects the second as a conflict |
| Per-key order with an async handler | Yes | `keyed-queue.ts` |
| Event that arrives before its prerequisite | No | Acknowledged as a final conflict; needs a pending buffer |
| Transient and permanent failures handled differently | Yes | Scenarios `outage`, `contract` |
| Poison message isolation | Yes | Scenario `keyed-poison` |
| Dead-letter inspect, redrive, purge | Yes | `just dlq`, scenario `outage` |
| Replay and rebuild of a projection | Yes | Scenario `replay` |
| Backfill for a new subscription | GCP only | Seek to a time within topic retention |
| Slow handler past the ack deadline | Configured | Lease capped at 120 s; not demonstrated |
| Graceful shutdown | Yes | `await_callbacks_on_shutdown`, `closeOptions` |
| Several instances of one consumer | By design | The tracker store is shared; not demonstrated |
| Exactly-once delivery option | No | Pull only, one region, and publisher duplicates still need dedupe |
| Alerts on backlog age and dead-letter depth | No | |
| Trace and correlation across hops | Partly | `correlation_id` in the body only |
| Least-privilege IAM, CMEK, storage regions | No | |
| Message and ordering-key throughput limits | No | Ids are capped at 128 characters; 10 MB per message and 1 MB/s per key are not checked |
