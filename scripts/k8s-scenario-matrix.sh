#!/usr/bin/env bash
# Run subscription-mode matrix (omscenario) + node fault/recovery checks.
# Writes a markdown report under tmp/ops-records/.
#
# Env:
#   OM_MATRIX_SECTION=all|modes|fault  (default all)
#     modes — omscenario only (used by client-api gate S/O smokes)
#     fault — section 2 node kills only
#     all   — both
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
NS_OM=open-message
NS_OL=open-ledger
AUTH="${OM_AUTH_TOKEN:-dev-token}"
SECTION="${OM_MATRIX_SECTION:-all}"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OM_OUT_DIR:-$ROOT/tmp/ops-records}"
REPORT="$OUT_DIR/scenario-matrix-${STAMP}.md"
mkdir -p "$OUT_DIR"

PROXY_PORT="${OM_PROXY_PORT:-16650}"
B0_PORT="${OM_B0_PORT:-16651}"
B1_PORT="${OM_B1_PORT:-16652}"
B2_PORT="${OM_B2_PORT:-16653}"
PIDS=()
cleanup() { for p in "${PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done; }
trap cleanup EXIT

# Host omscenario cannot resolve *.svc.cluster.local; rewrite Lookup owners via port-forwards.
# Include broker-2 when the StatefulSet has scaled past 2 replicas.
owner_map_env() {
  local map="broker-0=127.0.0.1:${B0_PORT},broker-1=127.0.0.1:${B1_PORT}"
  if kubectl -n "$NS_OM" get pod broker-2 >/dev/null 2>&1; then
    map="${map},broker-2=127.0.0.1:${B2_PORT}"
  fi
  printf '%s' "$map"
}

start_broker_pfs() {
  kubectl -n "$NS_OM" port-forward pod/broker-0 "${B0_PORT}:6650" >/tmp/om-sc-pf-b0.log 2>&1 &
  PIDS+=($!)
  kubectl -n "$NS_OM" port-forward pod/broker-1 "${B1_PORT}:6650" >/tmp/om-sc-pf-b1.log 2>&1 &
  PIDS+=($!)
  if kubectl -n "$NS_OM" get pod broker-2 >/dev/null 2>&1; then
    kubectl -n "$NS_OM" port-forward pod/broker-2 "${B2_PORT}:6650" >/tmp/om-sc-pf-b2.log 2>&1 &
    PIDS+=($!)
  fi
}

wait_pf_ports() {
  local ports=("$PROXY_PORT" "$B0_PORT" "$B1_PORT")
  if kubectl -n "$NS_OM" get pod broker-2 >/dev/null 2>&1; then
    ports+=("$B2_PORT")
  fi
  local port
  for port in "${ports[@]}"; do
    for _ in $(seq 1 60); do
      if nc -z 127.0.0.1 "$port" 2>/dev/null; then break; fi
      sleep 0.25
    done
  done
}

pass=0
fail=0
skip=0
log_line() { echo "$1" | tee -a "$REPORT"; }

echo "# Scenario matrix ${STAMP}" >"$REPORT"
echo >>"$REPORT"

echo "==> build omscenario (release)"
# Host build must not inherit musl linker flags from OL image builds.
unset RUSTFLAGS CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER || true
cargo build --release -p omscenario

echo "==> port-forward proxy/brokers"
kubectl -n "$NS_OM" port-forward svc/proxy "${PROXY_PORT}:6650" >/tmp/om-sc-pf-proxy.log 2>&1 &
PIDS+=($!)
start_broker_pfs
wait_pf_ports
sleep 3

MODE_RC=0
if [[ "$SECTION" == "all" || "$SECTION" == "modes" ]]; then
  echo "==> section 1: subscription modes (omscenario)"
  log_line "## 1. Multi-client subscription modes"
  log_line ""
  set +e
  OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
  OM_OWNER_MAP="$(owner_map_env)" \
  OM_AUTH_TOKEN="$AUTH" \
  OM_MSG_COUNT="${OM_MSG_COUNT:-40}" \
  OM_SCENARIO="${OM_SCENARIO:-all}" \
    ./target/release/omscenario 2>&1 | tee /tmp/omscenario.out
  MODE_RC=${PIPESTATUS[0]}
  set -e
  log_line '```'
  log_line "$(cat /tmp/omscenario.out)"
  log_line '```'
  log_line ""
  while read -r line; do
    case "$line" in
      *" PASS "*|\[PASS\]*) pass=$((pass + 1)) ;;
      *" FAIL "*|\[FAIL\]*) fail=$((fail + 1)) ;;
    esac
  done < <(grep -E '^\[(PASS|FAIL)\]' /tmp/omscenario.out || true)
fi

if [[ "$SECTION" == "modes" ]]; then
  log_line ""
  log_line "## Summary (modes only)"
  log_line ""
  log_line "pass=$pass fail=$fail skip=$skip mode_rc=$MODE_RC"
  echo "report: $REPORT"
  echo "summary: pass=$pass fail=$fail skip=$skip (modes-only)"
  if [[ "$fail" -gt 0 || "$MODE_RC" -ne 0 ]]; then
    exit 1
  fi
  exit 0
fi

echo "==> section 2: node fault / recovery"
log_line "## 2. Node fault then recovery"
log_line ""
log_line "| ID | Result | Notes |"
log_line "|---|---|---|"

refresh_pfs() {
  for p in "${PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done
  PIDS=()
  kubectl -n "$NS_OM" port-forward svc/proxy "${PROXY_PORT}:6650" >/tmp/om-sc-pf-proxy.log 2>&1 &
  PIDS+=($!)
  start_broker_pfs
  wait_pf_ports
  sleep 2
}

# Helper: produce ok via omscenario M-E1 smoke (refresh PF + retries).
smoke_produce() {
  local label="$1"
  refresh_pfs
  local i rc=1
  for i in 1 2 3 4 5; do
    OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
    OM_OWNER_MAP="$(owner_map_env)" \
    OM_AUTH_TOKEN="$AUTH" \
    OM_MSG_COUNT=8 \
    OM_SCENARIO=M-E1 \
      ./target/release/omscenario >/tmp/om-sc-smoke.out 2>&1
    rc=$?
    if [[ $rc -eq 0 ]]; then return 0; fi
    echo "    smoke $label attempt $i failed; retry"
    sleep 5
    refresh_pfs
  done
  return "$rc"
}

record() {
  local id="$1" result="$2" notes="$3"
  log_line "| $id | $result | $notes |"
  case "$result" in
    PASS) pass=$((pass + 1)) ;;
    FAIL) fail=$((fail + 1)) ;;
    SKIP) skip=$((skip + 1)) ;;
  esac
}

# C-B0: kill owner broker-0
echo "==> C-B0 kill broker-0"
set +e
smoke_produce before-b0
BEFORE_B0=$?
kubectl -n "$NS_OM" delete pod broker-0 --wait=false
sleep 8
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
smoke_produce after-b0
AFTER_B0=$?
set -e
if [[ $AFTER_B0 -eq 0 ]]; then
  record "C-B0" "PASS" "broker-0 delete + Ready; M-E1 smoke ok"
else
  record "C-B0" "FAIL" "post-recover M-E1 failed (see /tmp/om-sc-smoke.out)"
fi

# C-B1: kill broker-1
echo "==> C-B1 kill broker-1"
set +e
kubectl -n "$NS_OM" delete pod broker-1 --wait=false
sleep 8
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
smoke_produce after-b1
AFTER_B1=$?
set -e
if [[ $AFTER_B1 -eq 0 ]]; then
  record "C-B1" "PASS" "broker-1 recycle; smoke ok"
else
  record "C-B1" "FAIL" "post broker-1 recover smoke failed"
fi

# C-P0: recycle proxy
echo "==> C-P0 recycle proxy"
set +e
kubectl -n "$NS_OM" delete pod -l app=proxy --wait=false 2>/dev/null || \
  kubectl -n "$NS_OM" rollout restart deploy/proxy
kubectl -n "$NS_OM" rollout status deploy/proxy --timeout=180s
smoke_produce after-proxy
AFTER_P=$?
set -e
if [[ $AFTER_P -eq 0 ]]; then
  record "C-P0" "PASS" "proxy recycle; smoke ok"
else
  record "C-P0" "FAIL" "post proxy recover smoke failed"
fi

# C-K1: kill one bookie
echo "==> C-K1 kill bookie-0"
set +e
kubectl -n "$NS_OL" delete pod bookie-0 --wait=false
sleep 10
smoke_produce during-1bookie
DURING_K1=$?
kubectl -n "$NS_OL" wait --for=condition=ready pod/bookie-0 --timeout=180s
sleep 3
smoke_produce after-1bookie
AFTER_K1=$?
set -e
if [[ $AFTER_K1 -eq 0 ]]; then
  record "C-K1" "PASS" "1 bookie down window during_rc=$DURING_K1; recovered smoke ok"
else
  record "C-K1" "FAIL" "after bookie-0 Ready smoke failed"
fi

# C-K2: kill two bookies (expect degradation then recover)
echo "==> C-K2 kill bookie-0 and bookie-1"
set +e
kubectl -n "$NS_OL" delete pod bookie-0 bookie-1 --grace-period=0 --force --wait=false 2>/dev/null || \
  kubectl -n "$NS_OL" delete pod bookie-0 bookie-1 --wait=false
sleep 12
smoke_produce during-2bookie
DURING_K2=$?
kubectl -n "$NS_OL" wait --for=condition=ready pod/bookie-0 pod/bookie-1 --timeout=240s || true
sleep 8
smoke_produce after-2bookie
AFTER_K2=$?
set -e
if [[ $AFTER_K2 -eq 0 ]]; then
  record "C-K2" "PASS" "2-bookie kill window during_rc=$DURING_K2; write recovered"
else
  record "C-K2" "FAIL" "write did not recover after 2 bookies Ready"
fi

# C-M0: restart oxia
echo "==> C-M0 restart oxia-0"
set +e
kubectl -n "$NS_OL" delete pod oxia-0 --wait=false
kubectl -n "$NS_OL" wait --for=condition=ready pod/oxia-0 --timeout=180s
sleep 5
smoke_produce after-oxia
AFTER_M=$?
set -e
if [[ $AFTER_M -eq 0 ]]; then
  record "C-M0" "PASS" "oxia recycle; smoke ok"
else
  record "C-M0" "FAIL" "post oxia smoke failed"
fi

record "C-Combo" "SKIP" "needs controlled half-write crash inject (design 12 §1); not automated here"
record "C-Roll" "SKIP" "needs Index Cas interrupt inject (design 12 §3); not automated here"

# Optional full faultdrill if requested
if [[ "${OM_RUN_FAULTDRILL:-0}" == "1" ]]; then
  echo "==> optional faultdrill (OM_RUN_FAULTDRILL=1)"
  OM_SKIP_BUILD=1 DRILL_DURATION=6m "$ROOT/scripts/k8s-fault-drill.sh" || true
fi

log_line ""
log_line "## Summary"
log_line ""
log_line "pass=$pass fail=$fail skip=$skip mode_rc=$MODE_RC"
log_line ""
echo "report: $REPORT"
echo "summary: pass=$pass fail=$fail skip=$skip"
if [[ "$fail" -gt 0 || "$MODE_RC" -ne 0 ]]; then
  exit 1
fi
exit 0
