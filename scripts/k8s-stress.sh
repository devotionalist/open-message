#!/usr/bin/env bash
# Short gate stress (design/31 §6A): default single Send, one partition, 20k.
# Throughput baseline is scripts/k8s-stress-baseline.sh (design/31 §6.0).
# Prefers in-cluster omstress (no port-forward RTT). Falls back to host port-forward.
# Results → tmp/ops-records/ (gitignored).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

NS="${OM_NS:-open-message}"
TOPIC="${OM_TOPIC:-public/default/stress-$(date +%s)}"
MSG_COUNT="${OM_MSG_COUNT:-20000}"
MSG_BYTES="${OM_MSG_BYTES:-256}"
CONC="${OM_CONCURRENCY:-8}"
PIPE="${OM_PIPELINE:-64}"
BATCH_LINGER_MS="${OM_BATCH_LINGER_MS:-0}"
BATCH_MAX_MESSAGES="${OM_BATCH_MAX_MESSAGES:-}"
BATCH_MAX_BYTES="${OM_BATCH_MAX_BYTES:-}"
CONSUME="${OM_CONSUME:-0}"
CONSUME_CONC="${OM_CONSUME_CONCURRENCY:-8}"
# Shared avoids Exclusive ConsumerBusy when a prior consume session lingers on Broker.
SUB_MODE="${OM_SUB_MODE:-Shared}"
AUTH="${OM_AUTH_TOKEN:-dev-token}"
MODE="${OM_STRESS_MODE:-incluster}" # incluster | portforward
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OM_OUT_DIR:-$ROOT/tmp/ops-records}"
REPORT_NAME="stress-${STAMP}.json"
mkdir -p "$OUT_DIR"

run_incluster() {
  echo "==> in-cluster omstress (image open-message:local)"
  kubectl -n "$NS" delete pod om-stress --ignore-not-found >/dev/null 2>&1 || true
  local extra_env=()
  [[ -n "$BATCH_LINGER_MS" ]] && extra_env+=(--env=OM_BATCH_LINGER_MS="$BATCH_LINGER_MS")
  [[ -n "$BATCH_MAX_MESSAGES" ]] && extra_env+=(--env=OM_BATCH_MAX_MESSAGES="$BATCH_MAX_MESSAGES")
  [[ -n "$BATCH_MAX_BYTES" ]] && extra_env+=(--env=OM_BATCH_MAX_BYTES="$BATCH_MAX_BYTES")
  kubectl -n "$NS" run om-stress --rm -i --restart=Never \
    --image=open-message:local --image-pull-policy=Never \
    --env=OM_SERVICE_URL=proxy.open-message.svc.cluster.local:6650 \
    --env=OM_TOPIC="$TOPIC" \
    --env=OM_AUTH_TOKEN="$AUTH" \
    --env=OM_MSG_COUNT="$MSG_COUNT" \
    --env=OM_MSG_BYTES="$MSG_BYTES" \
    --env=OM_CONCURRENCY="$CONC" \
    --env=OM_PIPELINE="$PIPE" \
    --env=OM_CONSUME="$CONSUME" \
    --env=OM_CONSUME_CONCURRENCY="$CONSUME_CONC" \
    --env=OM_SUB_MODE="$SUB_MODE" \
    --env=OM_REPORT="/tmp/${REPORT_NAME}" \
    "${extra_env[@]}" \
    --command -- /usr/local/bin/omstress
  # Pull report if pod still has it is hard with --rm; print is enough from stdout.
}

run_portforward() {
  echo "==> build omstress (release)"
  unset RUSTFLAGS CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER || true
  cargo build --release -p omstress
  local PROXY_PORT="${OM_PROXY_PORT:-16650}"
  local B0_PORT="${OM_B0_PORT:-16651}"
  local B1_PORT="${OM_B1_PORT:-16652}"
  local PIDS=()
  cleanup() { for p in "${PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done; }
  trap cleanup EXIT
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
  local REPORT="$OUT_DIR/$REPORT_NAME"
  OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
  OM_OWNER_MAP="proxy=127.0.0.1:${PROXY_PORT},broker-0=127.0.0.1:${B0_PORT},broker-1=127.0.0.1:${B1_PORT}" \
  OM_TOPIC="$TOPIC" \
  OM_AUTH_TOKEN="$AUTH" \
  OM_MSG_COUNT="$MSG_COUNT" \
  OM_MSG_BYTES="$MSG_BYTES" \
  OM_CONCURRENCY="$CONC" \
  OM_PIPELINE="$PIPE" \
  OM_BATCH_LINGER_MS="$BATCH_LINGER_MS" \
  OM_CONSUME="$CONSUME" \
  OM_CONSUME_CONCURRENCY="$CONSUME_CONC" \
  OM_SUB_MODE="$SUB_MODE" \
  OM_REPORT="$REPORT" \
  ${BATCH_MAX_MESSAGES:+OM_BATCH_MAX_MESSAGES="$BATCH_MAX_MESSAGES"} \
  ${BATCH_MAX_BYTES:+OM_BATCH_MAX_BYTES="$BATCH_MAX_BYTES"} \
    ./target/release/omstress
  echo "report $REPORT"
  cat "$REPORT"
}

echo "==> stress mode=$MODE topic=$TOPIC count=$MSG_COUNT bytes=$MSG_BYTES conc=$CONC pipe=$PIPE batch_linger_ms=$BATCH_LINGER_MS"
case "$MODE" in
  incluster) run_incluster ;;
  portforward) run_portforward ;;
  *) echo "unknown OM_STRESS_MODE=$MODE"; exit 2 ;;
esac
echo "stress-baseline: PASS"
