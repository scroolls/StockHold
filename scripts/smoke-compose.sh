#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

export API_KEY
API_KEY=$(openssl rand -hex 24)
export GRPC_PORT=${SMOKE_GRPC_PORT:-29090}
export KAFKA_PORT=${SMOKE_KAFKA_PORT:-29092}

project="stockhold-smoke-$(date +%s)-$$"
compose=(docker compose --file compose.yaml --env-file .env.example --project-name "$project")

cleanup() {
    if [[ $1 != 0 ]]; then
        "${compose[@]}" ps -a >&2 || true
        "${compose[@]}" logs --no-color >&2 || true
    fi
    "${compose[@]}" down --volumes >&2 || true
}
trap 'cleanup $?' EXIT

ctl() {
    "${compose[@]}" exec -T api /stockholdctl "$@"
}

sql() {
    "${compose[@]}" exec -T db psql -v ON_ERROR_STOP=1 -U stockhold -d stockhold -Atc "$1"
}

wait_for() {
    local attempt
    for ((attempt = 0; attempt < 45; attempt++)); do
        if "$@"; then
            return 0
        fi
        sleep 1
    done
    printf 'Timed out waiting for %s\n' "$1" >&2
    return 1
}

outbox_empty() {
    [[ $(sql 'SELECT count(*) FROM outbox_events WHERE published_at IS NULL') == 0 ]]
}

publication_failed() {
    [[ $(sql 'SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND last_error IS NOT NULL') == 1 ]]
}

api_ready() {
    ctl health >/dev/null 2>&1
}

"${compose[@]}" config --quiet
"${compose[@]}" build --no-cache --pull api
"${compose[@]}" up -d --wait --wait-timeout 120

ctl health | jq -e '.status == "SERVING"' >/dev/null
[[ $(sql 'SELECT count(*) FROM schema_migrations') == 4 ]]
if response=$("${compose[@]}" exec -T -e API_KEY=incorrect-local-smoke-key api /stockholdctl get-item SMOKE-01 2>&1) ||
    [[ $response != *Unauthenticated* ]]; then
    printf 'gRPC did not reject an invalid key\n' >&2
    exit 1
fi

ctl create-item SMOKE-01 "Audit stock" 10 | jq -e '.sku == "SMOKE-01" and .onHand == "10" and .available == "10"' >/dev/null
reservation=$(ctl reserve SMOKE-01 2 300 smoke-reserve-001)
id=$(jq -er '.reservation.id' <<< "$reservation")
ctl reserve SMOKE-01 2 300 smoke-reserve-001 | jq -e --arg id "$id" '.replayed and .reservation.id == $id' >/dev/null
ctl confirm "$id" | jq -e '.status == "RESERVATION_STATUS_CONFIRMED"' >/dev/null
wait_for outbox_empty

"${compose[@]}" stop redpanda
ctl health | jq -e '.status == "SERVING"' >/dev/null
ctl restock SMOKE-01 3 smoke-restock-001 | jq -e '.item.onHand == "11" and .item.available == "11"' >/dev/null
wait_for publication_failed
"${compose[@]}" start redpanda
wait_for outbox_empty

"${compose[@]}" stop db
if api_ready; then
    printf 'gRPC reported ready while PostgreSQL was stopped\n' >&2
    exit 1
fi
"${compose[@]}" up -d --wait --wait-timeout 60 db
wait_for api_ready

"${compose[@]}" down
"${compose[@]}" up -d --wait --wait-timeout 120
ctl get-item SMOKE-01 | jq -e '.onHand == "11" and .available == "11"' >/dev/null
ctl get-reservation "$id" | jq -e '.status == "RESERVATION_STATUS_CONFIRMED"' >/dev/null
[[ $(sql 'SELECT count(*) FROM schema_migrations') == 4 ]]
[[ $(sql 'SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL') == 4 ]]

timeout 30 "${compose[@]}" exec -T redpanda rpk topic consume stockhold.events.v1 -n 4 -o start -f '%v\n' -X brokers=redpanda:9092 |
    jq -es '
        map(.aggregate_sequence) == [1, 2, 3, 4] and
        map(.type) == ["stock.item_created", "reservation.created", "reservation.confirmed", "stock.restocked"] and
        all(.[]; .sku == "SMOKE-01" and .schema_version == 1 and (.event_id | type == "string" and length > 0)) and
        (map(.event_id) | unique | length) == 4
    ' >/dev/null

image=$("${compose[@]}" images -q api)
docker image inspect "$image" | jq -e '.[0].Config |
    .User == "65532:65532" and ((.Env // []) | all(startswith("API_KEY=") | not))' >/dev/null

container=$("${compose[@]}" ps -q api)
files=$(docker export "$container" | tar -tf -)
if grep -Eq '(^|/)(\.env[^/]*|go\.mod|go\.sum|\.git)(/|$)' <<< "$files"; then
    printf 'Unexpected build input found in the runtime image\n' >&2
    exit 1
fi

printf 'StockHold Compose smoke checks passed\n'
