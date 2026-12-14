#!/usr/bin/env bash
set -euo pipefail

BROKERS="${REDPANDA_BROKERS:-localhost:9092}"
ADMIN_USER="${REDPANDA_ADMIN_USER:-admin}"
ADMIN_PASS="${REDPANDA_ADMIN_PASSWORD:?REDPANDA_ADMIN_PASSWORD is required}"
RPK=(
    rpk
    -X "brokers=${BROKERS}"
    -X "user=${ADMIN_USER}"
    -X "pass=${ADMIN_PASS}"
    -X "sasl.mechanism=SCRAM-SHA-256"
)

echo "init-topics: waiting for Redpanda at ${BROKERS}..."
for _ in {1..60}; do
    if rpk cluster health >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
rpk cluster health >/dev/null

echo "init-topics: creating telemetry topics..."
"${RPK[@]}" topic create \
    telemetry.runs telemetry.game_cards telemetry.comments \
    telemetry.analyses telemetry.letsplays \
    -p 2 -r 1 \
    -c cleanup.policy=delete \
    -c retention.ms=172800000 \
    -c compression.type=zstd \
    -c min.insync.replicas=1 \
    --if-not-exists

"${RPK[@]}" topic create \
    telemetry.errors \
    -p 2 -r 1 \
    -c cleanup.policy=delete \
    -c retention.ms=259200000 \
    -c compression.type=zstd \
    -c min.insync.replicas=1 \
    --if-not-exists

echo "init-topics: done"
