#!/usr/bin/env bash
# Single-partition stress baseline against local k8s (design/31 §6).
# Lookup via Proxy, produce/consume direct to owner Broker (port-forward remap).
# Results → tmp/ops-records/ (gitignored).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

NS="${OM_NS:-open-message}"
TOPIC="${OM_TOPIC:-public/default/stress-$(date +%s)}"
MSG_COUNT="${OM_MSG_COUNT:-20000}"
MSG_BYTES="${OM_MSG_BYTES:-256}"
CONC="${OM_CONCURRENCY:-8}"
PIPE="${OM_PIPELINE:-32}"
CONSUME="${OM_CONSUME:-0}"
AUTH="${OM_AUTH_TOKEN:-dev-token}"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OM_OUT_DIR:-$ROOT/tmp/ops-records}"
REPORT="$OUT_DIR/stress-${STAMP}.json"
PROXY_PORT="${OM_PROXY_PORT:-16650}"
B0_PORT="${OM_B0_PORT:-16651}"
B1_PORT="${OM_B1_PORT:-16652}"

mkdir -p "$OUT_DIR"
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done
}
trap cleanup EXIT

echo "==> build omstress (release)"
cargo build --release -p omstress

echo "==> port-forward proxy + broker-0/1"
kubectl -n "$NS" port-forward svc/proxy "${PROXY_PORT}:6650" >/tmp/om-stress-pf-proxy.log 2>&1 &
PIDS+=($!)
kubectl -n "$NS" port-forward pod/broker-0 "${B0_PORT}:6650" >/tmp/om-stress-pf-b0.log 2>&1 &
PIDS+=($!)
kubectl -n "$NS" port-forward pod/broker-1 "${B1_PORT}:6650" >/tmp/om-stress-pf-b1.log 2>&1 &
PIDS+=($!)

for port in "$PROXY_PORT" "$B0_PORT" "$B1_PORT"; do
  for _ in $(seq 1 40); do
    if nc -z 127.0.0.1 "$port" 2>/dev/null; then break; fi
    sleep 0.25
  done
done

echo "==> stress topic=$TOPIC count=$MSG_COUNT bytes=$MSG_BYTES conc=$CONC"
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="broker-0=127.0.0.1:${B0_PORT},broker-1=127.0.0.1:${B1_PORT}" \
OM_TOPIC="$TOPIC" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT="$MSG_COUNT" \
OM_MSG_BYTES="$MSG_BYTES" \
OM_CONCURRENCY="$CONC" \
OM_PIPELINE="$PIPE" \
OM_CONSUME="$CONSUME" \
OM_REPORT="$REPORT" \
  ./target/release/omstress

echo "stress-baseline: PASS report=$REPORT"
cat "$REPORT"
