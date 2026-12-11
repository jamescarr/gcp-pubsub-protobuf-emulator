set shell := ["bash", "-euo", "pipefail", "-c"]

export PUBSUB_EMULATOR_HOST := "localhost:4588"
export PUBSUB_PROJECT_ID := "orders-demo"
export FIRESTORE_EMULATOR_HOST := "localhost:4588"

tf := "terraform -chdir=infra/terraform"

# install dependencies and generate protobuf code
setup:
    cd ts && npm install
    buf generate
    cd py && uv sync

gen:
    buf generate

up:
    docker compose up -d
    for i in $(seq 1 60); do curl -fsS "http://$PUBSUB_EMULATOR_HOST/_floci/health" >/dev/null 2>&1 && exit 0; sleep 0.5; done; echo "floci-gcp not ready" >&2; exit 1

down:
    docker compose down

# wipe emulator state and the Terraform state that described it
reset:
    curl -fsS -X POST "http://$PUBSUB_EMULATOR_HOST/_floci/state/reset" >/dev/null
    rm -f infra/terraform/terraform.tfstate infra/terraform/terraform.tfstate.backup

provision:
    {{tf}} init -input=false
    {{tf}} apply -input=false -auto-approve -var "project=$PUBSUB_PROJECT_ID" -var "emulator_endpoint=http://$PUBSUB_EMULATOR_HOST"

lint:
    buf lint
    cd ts && npx tsc --noEmit
    cd py && uv run ruff check .
    {{tf}} init -input=false -backend=false >/dev/null
    {{tf}} validate

test:
    cd ts && npx vitest run
    cd py && uv run pytest

# regenerate the envelope test vectors shared by both languages
vectors:
    cd py && uv run python -m orders_demo.vectors > ../testdata/envelope_vectors.json

# contract gate; meaningful once the proto is on main
breaking against=".git#branch=main":
    buf breaking --against '{{against}}'

storefront *args:
    cd ts && npx tsx src/storefront.ts {{args}}

tracker *args:
    cd ts && npx tsx src/tracker.ts {{args}}

fulfillment *args:
    cd py && uv run python -m orders_demo.fulfillment {{args}}

inject *args:
    cd py && uv run python -m orders_demo.inject {{args}}

dlq *args:
    cd py && uv run python -m orders_demo.dlq {{args}}

replay *args:
    cd py && uv run python -m orders_demo.replay {{args}}

# end-to-end run with assertions
demo: up reset provision
    #!/usr/bin/env bash
    set -euo pipefail
    out=.demo/demo
    rm -rf "$out"
    mkdir -p "$out"
    (cd ts && npx tsx src/storefront.ts --orders 6 --duplicates 1) > "$out/storefront.json"
    (cd py && uv run python -m orders_demo.inject poison)
    (cd py && uv run python -m orders_demo.inject unknown)
    (cd py && uv run python -m orders_demo.fulfillment --idle-exit 10) > "$out/fulfillment.json" &
    fulfillment_pid=$!
    (cd ts && npx tsx src/tracker.ts --idle-exit 10) > "$out/tracker.json" &
    tracker_pid=$!
    wait "$fulfillment_pid"
    wait "$tracker_pid"
    (cd py && uv run python -m orders_demo.dlq peek) > "$out/dlq.jsonl"
    (cd py && uv run python -m orders_demo.verify demo --orders 6 --dir ../.demo/demo)

# one corner case with its own assertions: restart, outage, contract, keyed-poison, replay
scenario name:
    just up
    just reset
    just provision
    SCENARIO={{name}} bash scenarios/{{name}}.sh

scenarios:
    for s in restart outage contract keyed-poison replay; do just scenario "$s"; done
