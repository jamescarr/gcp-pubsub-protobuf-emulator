# Pub/Sub + Protobuf order events on a local GCP emulator

Several order event types share one domain topic, `order-events-v1`, as a protobuf envelope with a `oneof` payload. A TypeScript storefront publishes `OrderPlaced` and `OrderCancelled`. A Python fulfillment service consumes `OrderPlaced` through a filtered subscription and publishes `OrderPaid` and `OrderShipped`. A TypeScript tracker reads every event through an ordered subscription and projects order status. The demo covers ordering keys, an attribute filter, dead-lettering with retry policy, idempotent consumers (dedupe on `event_id`, deterministic derived ids), and an event type the consumers were not built with. Infrastructure is Terraform that targets either [floci-gcp](https://floci.io/floci-gcp/services/pubsub) or real GCP.

## Quick start

Needs Docker, Node >= 22, [uv](https://docs.astral.sh/uv/), [just](https://just.systems) and [mise](https://mise.jdx.dev) (mise installs buf, protoc and terraform from `mise.toml`).

```sh
mise trust && mise install
just setup   # npm install, buf generate, uv sync
just demo    # emulator up, reset, terraform apply, run everything, assert counts
```

`just demo` prints `PASS` and exits 0 when every count matches. Other checks: `just lint` (buf lint, tsc, ruff, terraform validate), `just test` (unit tests, no emulator needed), `just breaking` (buf breaking against `main`).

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
| R9 | Node's subscriber emits `message` events in order but does not await async handlers. | The tracker handler is synchronous. | [Ordering](https://docs.cloud.google.com/pubsub/docs/ordering) |
| R10 | Two writers for one order cannot share a gapless sequence number. | No `sequence` field; the tracker validates lifecycle transitions and counts events that do not fit as `conflict`. | Consequence of the producer split |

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

## Running pieces by hand

The justfile exports `PUBSUB_EMULATOR_HOST=localhost:4588` and `PUBSUB_PROJECT_ID=orders-demo` to every recipe.

```sh
just up                        # start floci-gcp and wait for health
just provision                 # terraform apply against the emulator
just tracker                   # terminal 1: Ctrl-C prints the summary line
just fulfillment               # terminal 2
just storefront --orders 3     # terminal 3; --duplicates 1 republishes the first OrderPlaced
just inject poison             # undecodable bytes; both consumers dead-letter it
just inject unknown            # payload field 14, a type from a newer schema revision
just dlq                       # drain the dead-letter inspect subscriptions
just reset                     # wipe emulator state and the Terraform state
```

Consumers print one JSON summary line on stdout when stopped (Ctrl-C, or `--idle-exit <seconds>`); logs go to stderr. Generated code (`ts/src/gen/`, `py/src/orders/`) is not committed: `just gen` recreates it after a proto change.

## Applying to real GCP

```sh
terraform -chdir=infra/terraform init
terraform -chdir=infra/terraform apply -var project=<project-id>
```

Without `emulator_endpoint` the same configuration also registers schema `order-event-v1`, binds it to the topic, sets subscription expiration, and grants the dead-letter permissions. Run the apps with `PUBSUB_EMULATOR_HOST` unset, `PUBSUB_PROJECT_ID=<project-id>` and Application Default Credentials. This path is checked by `terraform validate` only; this project never applies it.

## What the split lifecycle costs

Storefront and fulfillment both write events for the same order, so neither can stamp a gapless per-order sequence number, and fulfillment pays and ships orders the storefront has already cancelled; the tracker can only reject those as `conflict` after the fact. The single-writer alternative is one order service that owns the aggregate and publishes every event type with a per-order sequence, while payment and shipping report back through their own topics or commands, which lets consumers detect gaps and lets cancellation stop fulfillment.
