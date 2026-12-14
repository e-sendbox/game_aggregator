#!/usr/bin/env bash
set -euo pipefail

ADMIN_USER="${REDPANDA_ADMIN_USER:-admin}"
ADMIN_PASS="${REDPANDA_ADMIN_PASSWORD:?REDPANDA_ADMIN_PASSWORD is required}"
PRODUCER_USER="${REDPANDA_PRODUCER_USER:-producer}"
PRODUCER_PASS="${REDPANDA_PRODUCER_PASSWORD:?REDPANDA_PRODUCER_PASSWORD is required}"
CONSUMER_USER="${REDPANDA_CONSUMER_USER:-consumer}"
CONSUMER_PASS="${REDPANDA_CONSUMER_PASSWORD:?REDPANDA_CONSUMER_PASSWORD is required}"

echo "init-auth: waiting for Redpanda admin API..."
for _ in {1..60}; do
    if rpk cluster health >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
rpk cluster health >/dev/null

create_user() {
    local user="$1"
    local pass="$2"
    if rpk security user list 2>/dev/null | awk 'NR > 1 { print $1 }' | grep -qx "$user"; then
        echo "init-auth: user ${user} already exists"
        return 0
    fi
    rpk security user create "$user" --password "$pass" --mechanism SCRAM-SHA-256
}

create_user "$ADMIN_USER" "$ADMIN_PASS"
create_user "$PRODUCER_USER" "$PRODUCER_PASS"
create_user "$CONSUMER_USER" "$CONSUMER_PASS"

ADMIN_RPK=(
    rpk
    -X "user=${ADMIN_USER}"
    -X "pass=${ADMIN_PASS}"
    -X "sasl.mechanism=SCRAM-SHA-256"
)

echo "init-auth: creating ACLs for ${PRODUCER_USER} and ${CONSUMER_USER}..."
"${ADMIN_RPK[@]}" acl create \
    --allow-principal "User:${PRODUCER_USER}" \
    --operation write \
    --operation describe \
    --topic test. \
    --resource-pattern-type prefixed

"${ADMIN_RPK[@]}" acl create \
    --allow-principal "User:${CONSUMER_USER}" \
    --operation read \
    --operation describe \
    --topic test. \
    --resource-pattern-type prefixed

"${ADMIN_RPK[@]}" acl create \
    --allow-principal "User:${CONSUMER_USER}" \
    --operation read \
    --operation describe \
    --group test- \
    --resource-pattern-type prefixed

echo "init-auth: done"
