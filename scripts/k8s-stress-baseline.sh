#!/usr/bin/env bash
# Standing throughput baseline (design/31 §6.0).
# Shape: 1e6 × 256B, BatchSend max 1000 / 128 KiB, linger 10ms, 3 partitions,
# conc=8, pipeline=32, 8 Shared consumers, via Proxy, produce then drain consume.
# Gate short stress stays on scripts/k8s-stress.sh.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

NS="${OM_NS:-open-message}"
AUTH="${OM_AUTH_TOKEN:-dev-token}"
STAMP="$(date +%s)"
TOPIC="${OM_TOPIC:-public/default/p3b256d-${STAMP}}"

broker_pod() {
  kubectl -n "$NS" get pods -l app=broker --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}'
}

POD="$(broker_pod)"
if [[ -z "$POD" ]]; then
  echo "no Running broker pod in ns=$NS" >&2
  exit 1
fi

echo "==> throughput baseline topic=$TOPIC via Proxy"
echo "==> create topic + partitions=3 on $POD"
kubectl -n "$NS" exec "$POD" -- omctl --token "$AUTH" topics create "$TOPIC"
kubectl -n "$NS" exec "$POD" -- omctl --token "$AUTH" topics partitions set "$TOPIC" --n 3

OM_STRESS_MODE="${OM_STRESS_MODE:-incluster}" \
OM_TOPIC="$TOPIC" \
OM_MSG_COUNT="${OM_MSG_COUNT:-1000000}" \
OM_MSG_BYTES="${OM_MSG_BYTES:-256}" \
OM_CONCURRENCY="${OM_CONCURRENCY:-8}" \
OM_PIPELINE="${OM_PIPELINE:-32}" \
OM_BATCH_LINGER_MS="${OM_BATCH_LINGER_MS:-10}" \
OM_BATCH_MAX_MESSAGES="${OM_BATCH_MAX_MESSAGES:-1000}" \
OM_BATCH_MAX_BYTES="${OM_BATCH_MAX_BYTES:-$((128 * 1024))}" \
OM_CONSUME="${OM_CONSUME:-1}" \
OM_CONSUME_CONCURRENCY="${OM_CONSUME_CONCURRENCY:-8}" \
  "$ROOT/scripts/k8s-stress.sh"
