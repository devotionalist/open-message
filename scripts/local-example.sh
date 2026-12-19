#!/usr/bin/env bash
# Start in-process Broker + Proxy, run omexample produce→consume, then tear down.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

BROKER_LOG="${TMPDIR:-/tmp}/om-local-broker.log"
PROXY_LOG="${TMPDIR:-/tmp}/om-local-proxy.log"
cleanup() {
  if [[ -n "${BROKER_PID:-}" ]]; then kill "$BROKER_PID" 2>/dev/null || true; fi
  if [[ -n "${PROXY_PID:-}" ]]; then kill "$PROXY_PID" 2>/dev/null || true; fi
}
trap cleanup EXIT

echo "==> build broker proxy omexample"
cargo build -q -p broker -p proxy -p omexample

echo "==> start broker (memory meta) → $BROKER_LOG"
METADATA_BACKEND=memory RUST_LOG=warn \
  LISTEN_ADDR=127.0.0.1:6651 ADVERTISE_ADDR=127.0.0.1:6651 ADMIN_ADDR=127.0.0.1:18080 \
  OM_METRICS_ADDR=127.0.0.1:19091 \
  ./target/debug/broker >"$BROKER_LOG" 2>&1 &
BROKER_PID=$!

echo "==> start proxy → $PROXY_LOG"
RUST_LOG=warn LISTEN_ADDR=127.0.0.1:6650 DEFAULT_BROKER=127.0.0.1:6651 \
  ./target/debug/proxy >"$PROXY_LOG" 2>&1 &
PROXY_PID=$!

for i in $(seq 1 40); do
  if (echo >/dev/tcp/127.0.0.1/6650) >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
  if [[ "$i" -eq 40 ]]; then
    echo "proxy did not listen on :6650" >&2
    tail -n 40 "$BROKER_LOG" "$PROXY_LOG" >&2 || true
    exit 1
  fi
done

echo "==> run omexample"
OM_SERVICE_URL=127.0.0.1:6650 OM_TOPIC=public/default/demo \
  ./target/debug/omexample

echo "==> local-example: PASS"
