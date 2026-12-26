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
NS_OL=open-message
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
cleanup() {
  for p in "${PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done
  # Leave default retention 0 unless the operator overrode OM_MATRIX_RETENTION_MS.
  if [[ "${OM_MATRIX_KEEP_RETENTION:-0}" != "1" ]]; then
    set_ns_retention 0 >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# Host omscenario cannot resolve *.svc.cluster.local; rewrite Lookup owners via port-forwards.
# Proxy Lookup returns the Proxy DNS name, so host clients must map `proxy=` as well.
# Include broker-2 when the StatefulSet has scaled past 2 replicas.
owner_map_env() {
  local map="proxy=127.0.0.1:${PROXY_PORT},broker-0=127.0.0.1:${B0_PORT},broker-1=127.0.0.1:${B1_PORT}"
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

# Default namespace retention is 0: fully-acked CLOSED ledgers trim immediately.
# Earliest history checks (M-A4 / C-AP) need a short retention window so a Latest
# or caught-up cursor cannot delete unread history before the next subscribe.
MATRIX_RETENTION_MS="${OM_MATRIX_RETENTION_MS:-900000}"
set_ns_retention() {
  local ms="$1"
  local pod
  pod="$(kubectl -n "$NS_OM" get pods -l app=broker --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}')"
  if [[ -z "$pod" ]]; then
    echo "no Running broker for namespace retention" >&2
    return 1
  fi
  kubectl -n "$NS_OM" exec "$pod" -- omctl --token "$AUTH" namespaces set-policy public default \
    --retention-ms "$ms" --min-brokers 1 --min-bookies 3 >/dev/null
  # Brokers reload namespace policy on the trim tick (default 10s).
  sleep 12
}
echo "==> set public/default retention_ms=${MATRIX_RETENTION_MS} for Earliest history"
set_ns_retention "$MATRIX_RETENTION_MS"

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

# C-BN: kill a non-Owner broker (contrast with Owner kill).
# Warm a topic, read /admin/v1/stats owned on each broker, delete a broker that
# does not own that traffic when possible; expect smoke to stay green.
echo "==> C-BN kill non-owner broker"
A0_PORT="${OM_A0_PORT:-18080}"
A1_PORT="${OM_A1_PORT:-18081}"
kubectl -n "$NS_OM" port-forward pod/broker-0 "${A0_PORT}:8080" >/tmp/om-sc-pf-a0.log 2>&1 &
PIDS+=($!)
kubectl -n "$NS_OM" port-forward pod/broker-1 "${A1_PORT}:8080" >/tmp/om-sc-pf-a1.log 2>&1 &
PIDS+=($!)
for _ in $(seq 1 40); do
  nc -z 127.0.0.1 "$A0_PORT" 2>/dev/null && nc -z 127.0.0.1 "$A1_PORT" 2>/dev/null && break
  sleep 0.25
done
set +e
smoke_produce before-bn
# Prefer killing broker-1 when broker-0 reports owned>0; else kill broker-0.
OWN0=$(curl -sf -H "Authorization: Bearer ${AUTH}" "http://127.0.0.1:${A0_PORT}/admin/v1/stats" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print(int(d.get("owned") or 0))' 2>/dev/null || echo 0)
OWN1=$(curl -sf -H "Authorization: Bearer ${AUTH}" "http://127.0.0.1:${A1_PORT}/admin/v1/stats" \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); print(int(d.get("owned") or 0))' 2>/dev/null || echo 0)
KILL_POD=broker-1
if [[ "$OWN0" -gt 0 && "$OWN1" -eq 0 ]]; then
  KILL_POD=broker-1
elif [[ "$OWN1" -gt 0 && "$OWN0" -eq 0 ]]; then
  KILL_POD=broker-0
elif [[ "$OWN0" -ge "$OWN1" ]]; then
  KILL_POD=broker-1
else
  KILL_POD=broker-0
fi
echo "    C-BN owned broker-0=$OWN0 broker-1=$OWN1 → delete $KILL_POD"
kubectl -n "$NS_OM" delete pod "$KILL_POD" --wait=false
sleep 5
smoke_produce during-bn
DURING_BN=$?
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
smoke_produce after-bn
AFTER_BN=$?
set -e
if [[ $DURING_BN -eq 0 && $AFTER_BN -eq 0 ]]; then
  record "C-BN" "PASS" "non-owner kill $KILL_POD (owned0=$OWN0 owned1=$OWN1); smoke ok during+after"
else
  record "C-BN" "FAIL" "non-owner kill $KILL_POD during_rc=$DURING_BN after_rc=$AFTER_BN"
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
# Oxia recycle drops bookie sessions; Ready pods may stop refreshing Writable registry.
OL_NS="$NS_OL" OM_HEAL_TIMEOUT_S=180 \
  "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
smoke_produce after-oxia
AFTER_M=$?
set -e
if [[ $AFTER_M -eq 0 ]]; then
  record "C-M0" "PASS" "oxia recycle; smoke ok"
else
  record "C-M0" "FAIL" "post oxia smoke failed"
fi

# C-UL: Admin unload (drain) under traffic → client recovers via Lookup.
echo "==> C-UL drain/unload owner then smoke"
set +e
smoke_produce before-ul
A_PORT="${OM_A0_PORT:-18080}"
kubectl -n "$NS_OM" port-forward pod/broker-0 "${A_PORT}:8080" >/tmp/om-sc-pf-aul.log 2>&1 &
PIDS+=($!)
for _ in $(seq 1 40); do nc -z 127.0.0.1 "$A_PORT" 2>/dev/null && break; sleep 0.25; done
curl -sf -X POST -H "Authorization: Bearer ${AUTH}" \
  "http://127.0.0.1:${A_PORT}/admin/v1/brokers/drain" >/tmp/om-sc-drain.out 2>&1
DRAIN_RC=$?
sleep 3
smoke_produce after-ul
AFTER_UL=$?
# Bring broker-0 back to Serving if drain left it draining: restart pod.
kubectl -n "$NS_OM" delete pod broker-0 --wait=false
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
smoke_produce after-ul-restart
AFTER_UL2=$?
set -e
if [[ $AFTER_UL -eq 0 || $AFTER_UL2 -eq 0 ]]; then
  record "C-UL" "PASS" "drain_rc=$DRAIN_RC after_smoke=$AFTER_UL restart_smoke=$AFTER_UL2"
else
  record "C-UL" "FAIL" "unload/drain recover failed drain_rc=$DRAIN_RC"
fi

# O-ROLL: rolling restart all brokers under short smoke between pods.
echo "==> O-ROLL rolling restart brokers"
set +e
ROLL_OK=1
for pod in broker-0 broker-1 broker-2; do
  if ! kubectl -n "$NS_OM" get pod "$pod" >/dev/null 2>&1; then
    continue
  fi
  kubectl -n "$NS_OM" delete pod "$pod" --wait=false
  kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
  smoke_produce "after-$pod"
  if [[ $? -ne 0 ]]; then ROLL_OK=0; fi
done
set -e
if [[ $ROLL_OK -eq 1 ]]; then
  record "O-ROLL" "PASS" "rolling broker delete; smoke ok between pods"
else
  record "O-ROLL" "FAIL" "rolling restart smoke failed"
fi

# O-SI: scale-in brokers (3→2) then smoke; scale back to prior replicas.
echo "==> O-SI broker scale-in"
set +e
CUR_REP=$(kubectl -n "$NS_OM" get sts broker -o jsonpath='{.spec.replicas}')
if [[ -z "$CUR_REP" || "$CUR_REP" -lt 2 ]]; then
  record "O-SI" "SKIP" "need ≥2 broker replicas for scale-in (have ${CUR_REP:-0})"
else
  TARGET=$((CUR_REP - 1))
  # Drain the highest-index broker before scale-in when possible.
  LAST="broker-$((CUR_REP - 1))"
  LA_PORT="${OM_SI_ADMIN_PORT:-18082}"
  kubectl -n "$NS_OM" port-forward pod/"$LAST" "${LA_PORT}:8080" >/tmp/om-sc-pf-si.log 2>&1 &
  PIDS+=($!)
  for _ in $(seq 1 40); do nc -z 127.0.0.1 "$LA_PORT" 2>/dev/null && break; sleep 0.25; done
  curl -sf -X POST -H "Authorization: Bearer ${AUTH}" \
    "http://127.0.0.1:${LA_PORT}/admin/v1/brokers/drain" >/tmp/om-sc-si-drain.out 2>&1 || true
  sleep 2
  kubectl -n "$NS_OM" scale sts/broker --replicas="$TARGET"
  kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
  smoke_produce after-scale-in
  SI_RC=$?
  kubectl -n "$NS_OM" scale sts/broker --replicas="$CUR_REP"
  kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
  smoke_produce after-scale-restore
  SI2_RC=$?
  if [[ $SI_RC -eq 0 ]]; then
    record "O-SI" "PASS" "scale ${CUR_REP}→${TARGET} smoke_ok; restored=${SI2_RC}"
  else
    record "O-SI" "FAIL" "scale-in smoke failed rc=$SI_RC"
  fi
fi

# Helper: PRE scenario → kill Owner Pod from INJECT_KILL_POD → Ready → refresh PF → POST.
# Leave `set +e` for the caller: a non-zero return must not abort the matrix (`set -e`).
run_owner_kill_pair() {
  local pre="$1"
  local post="$2"
  local topic="$3"
  local pre_out="/tmp/om-sc-${pre}.out"
  local post_out="/tmp/om-sc-${post}.out"
  local pre_rc=1
  local post_rc=1
  local attempt
  set +e
  refresh_pfs
  for attempt in 1 2 3; do
    OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
    OM_OWNER_MAP="$(owner_map_env)" \
    OM_AUTH_TOKEN="$AUTH" \
    OM_MSG_COUNT="${OM_MSG_COUNT:-16}" \
    OM_TOPIC="$topic" \
    OM_SCENARIO="$pre" \
      ./target/release/omscenario >"$pre_out" 2>&1
    pre_rc=$?
    cat "$pre_out"
    if [[ "$pre_rc" -eq 0 ]] && rg -q 'INJECT_KILL_POD=' "$pre_out"; then
      break
    fi
    echo "    $pre attempt $attempt failed; refresh PF and retry"
    sleep 3
    refresh_pfs
  done
  local pod
  pod="$(rg -o 'INJECT_KILL_POD=[^[:space:]]+' "$pre_out" 2>/dev/null | tail -1 | cut -d= -f2 || true)"
  if [[ -z "$pod" ]]; then
    echo "    no INJECT_KILL_POD from $pre"
    return 1
  fi
  echo "    inject: delete pod $pod then wait Ready + refresh PF"
  kubectl -n "$NS_OM" delete pod "$pod" --wait=false >/dev/null 2>&1 || true
  kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s >/dev/null 2>&1 || true
  sleep 3
  refresh_pfs
  # Export markers printed by PRE for POST.
  local half n fl fe
  half="$(rg -o 'C_AP_HALF=[0-9]+' "$pre_out" 2>/dev/null | tail -1 | cut -d= -f2 || true)"
  n="$(rg -o 'C_AP_N=[0-9]+' "$pre_out" 2>/dev/null | tail -1 | cut -d= -f2 || true)"
  fl="$(rg -o 'C_M2X_FIRST_LEDGER=[0-9]+' "$pre_out" 2>/dev/null | tail -1 | cut -d= -f2 || true)"
  fe="$(rg -o 'C_M2X_FIRST_ENTRY=[0-9]+' "$pre_out" 2>/dev/null | tail -1 | cut -d= -f2 || true)"
  C_AP_HALF="${half:-}" C_AP_N="${n:-}" \
  C_M2X_FIRST_LEDGER="${fl:-}" C_M2X_FIRST_ENTRY="${fe:-}" \
  OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
  OM_OWNER_MAP="$(owner_map_env)" \
  OM_AUTH_TOKEN="$AUTH" \
  OM_MSG_COUNT="${OM_MSG_COUNT:-16}" \
  OM_TOPIC="$topic" \
  OM_SCENARIO="$post" \
    ./target/release/omscenario >"$post_out" 2>&1
  post_rc=$?
  cat "$post_out"
  [[ "$pre_rc" -eq 0 && "$post_rc" -eq 0 ]]
}

# C-AP: acked subscription prefix survives Owner kill (no cursor rewind).
echo "==> C-AP acked prefix after Owner kill"
set +e
CAP_TOPIC="public/default/c-ap-${STAMP}"
run_owner_kill_pair C-AP-PRE C-AP-POST "$CAP_TOPIC"
CAP_RC=$?
set -e
if [[ $CAP_RC -eq 0 ]] && rg -q '^\[PASS\] C-AP-POST' /tmp/om-sc-C-AP-POST.out; then
  record "C-AP" "PASS" "$(rg '^\[PASS\] C-AP-POST' /tmp/om-sc-C-AP-POST.out | tail -1)"
else
  record "C-AP" "FAIL" "$(rg '^\[(PASS|FAIL)\] C-AP' /tmp/om-sc-C-AP-PRE.out /tmp/om-sc-C-AP-POST.out 2>/dev/null | tail -4 | tr '\n' ' ')"
fi

# C-M2X: after Owner kill, M2 same-seq re-Send may duplicate (design 23 §6.2).
echo "==> C-M2X cross-Owner M2 re-Send may duplicate"
set +e
CM2_TOPIC="public/default/c-m2x-${STAMP}"
run_owner_kill_pair C-M2X-PRE C-M2X-POST "$CM2_TOPIC"
CM2_RC=$?
set -e
if [[ $CM2_RC -eq 0 ]] && rg -q '^\[PASS\] C-M2X-POST' /tmp/om-sc-C-M2X-POST.out; then
  record "C-M2X" "PASS" "$(rg '^\[PASS\] C-M2X-POST' /tmp/om-sc-C-M2X-POST.out | tail -1)"
else
  record "C-M2X" "FAIL" "$(rg '^\[(PASS|FAIL)\] C-M2X' /tmp/om-sc-C-M2X-PRE.out /tmp/om-sc-C-M2X-POST.out 2>/dev/null | tail -4 | tr '\n' ' ')"
fi

# C-WS: assign Warm Standby on peer broker, promote under short traffic, smoke.
echo "==> C-WS Warm Standby promote under traffic"
bundle_for_topic() {
  python3 - "$1" <<'PY'
import sys
topic_leaf = sys.argv[1]
name = f"public/default/{topic_leaf}".encode()
h = 0x811c9dc5
for b in name:
    h ^= b
    h = (h * 0x01000193) & 0xFFFFFFFF
n = 4
span = (0x100000000) // n
idx = min(h // span, n - 1)
start = idx * span
end = 0xFFFFFFFF if idx + 1 == n else (idx + 1) * span - 1
print(f"{start:08x}-{end:08x}")
PY
}
set +e
WS_LEAF="c-ws-${STAMP}"
WS_TOPIC="public/default/${WS_LEAF}"
WS_BUNDLE="$(bundle_for_topic "$WS_LEAF")"
# Warm ownership via smoke on fixed topic.
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=8 \
OM_TOPIC="$WS_TOPIC" \
OM_SCENARIO=M-E1 \
  ./target/release/omscenario >/tmp/om-sc-C-WS-warm.out 2>&1
# Resolve primary from Lookup print is hard; use admin owned + try both peers.
A0="${OM_A0_PORT:-18080}"
A1="${OM_A1_PORT:-18081}"
# Ensure admin PFs (may already be up from C-BN).
if ! nc -z 127.0.0.1 "$A0" 2>/dev/null; then
  kubectl -n "$NS_OM" port-forward pod/broker-0 "${A0}:8080" >/tmp/om-sc-pf-a0.log 2>&1 &
  PIDS+=($!)
fi
if ! nc -z 127.0.0.1 "$A1" 2>/dev/null; then
  kubectl -n "$NS_OM" port-forward pod/broker-1 "${A1}:8080" >/tmp/om-sc-pf-a1.log 2>&1 &
  PIDS+=($!)
fi
for _ in $(seq 1 40); do
  nc -z 127.0.0.1 "$A0" 2>/dev/null && nc -z 127.0.0.1 "$A1" 2>/dev/null && break
  sleep 0.25
done
# Primary = broker that currently serves Lookup for the topic (via host omscenario lookup hint).
# Assign standby on the other of broker-0/1, then promote there.
# Try: standby=broker-1 if assign on A1 succeeds after warm; else swap.
ASSIGN_RC=1
PROMOTE_RC=1
STANDBY_PORT="$A1"
PRIMARY_HINT="broker-0"
curl -sf -X POST -H "Authorization: Bearer ${AUTH}" \
  "http://127.0.0.1:${A1}/admin/v1/namespaces/public/default/bundles/${WS_BUNDLE}/assign-standby" \
  >/tmp/om-sc-ws-assign.out 2>&1
ASSIGN_RC=$?
if [[ $ASSIGN_RC -ne 0 ]]; then
  STANDBY_PORT="$A0"
  PRIMARY_HINT="broker-1"
  curl -sf -X POST -H "Authorization: Bearer ${AUTH}" \
    "http://127.0.0.1:${A0}/admin/v1/namespaces/public/default/bundles/${WS_BUNDLE}/assign-standby" \
    >/tmp/om-sc-ws-assign.out 2>&1
  ASSIGN_RC=$?
fi
# Background trickle while promoting.
(
  OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
  OM_OWNER_MAP="$(owner_map_env)" \
  OM_AUTH_TOKEN="$AUTH" \
  OM_MSG_COUNT=4 \
  OM_TOPIC="${WS_TOPIC}-bg" \
  OM_SCENARIO=P-ONLY \
    ./target/release/omscenario >/tmp/om-sc-C-WS-bg.out 2>&1 || true
) &
BG_WS=$!
sleep 1
curl -sf -X POST -H "Authorization: Bearer ${AUTH}" \
  "http://127.0.0.1:${STANDBY_PORT}/admin/v1/namespaces/public/default/bundles/${WS_BUNDLE}/promote" \
  >/tmp/om-sc-ws-promote.out 2>&1
PROMOTE_RC=$?
wait "$BG_WS" 2>/dev/null || true
refresh_pfs
sleep 3
smoke_produce after-ws-promote
WS_SMOKE=$?
set -e
if [[ $ASSIGN_RC -eq 0 && $PROMOTE_RC -eq 0 && $WS_SMOKE -eq 0 ]]; then
  record "C-WS" "PASS" "bundle=${WS_BUNDLE} standby_port=${STANDBY_PORT} promote_ok smoke_ok (peer of ${PRIMARY_HINT})"
else
  record "C-WS" "FAIL" "assign=$ASSIGN_RC promote=$PROMOTE_RC smoke=$WS_SMOKE bundle=${WS_BUNDLE} assign_body=$(tr '\n' ' ' </tmp/om-sc-ws-assign.out 2>/dev/null | head -c 120) promote_body=$(tr '\n' ' ' </tmp/om-sc-ws-promote.out 2>/dev/null | head -c 120)"
fi

# C-M3X: durable idempotency across Owner kill (PERSIST_IDEM / design 23 M3).
echo "==> C-M3X cross-Owner M3 re-Send must not duplicate"
set +e
CM3_TOPIC="public/default/c-m3x-${STAMP}"
run_owner_kill_pair C-M3X-PRE C-M3X-POST "$CM3_TOPIC"
CM3_RC=$?
set -e
if [[ $CM3_RC -eq 0 ]] && rg -q '^\[PASS\] C-M3X-POST' /tmp/om-sc-C-M3X-POST.out; then
  record "C-M3X" "PASS" "$(rg '^\[PASS\] C-M3X-POST' /tmp/om-sc-C-M3X-POST.out | tail -1)"
else
  record "C-M3X" "FAIL" "$(rg '^\[(PASS|FAIL)\] C-M3X' /tmp/om-sc-C-M3X-PRE.out /tmp/om-sc-C-M3X-POST.out 2>/dev/null | tail -4 | tr '\n' ' ')"
fi

# --- Fault inject helpers (require OM_FAULT_INJECT=1 on brokers; default off in deploy) ---
echo "==> enable OM_FAULT_INJECT for chaos rows (restore false after)"
kubectl -n "$NS_OM" set env statefulset/broker OM_FAULT_INJECT=true
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=240s
# Pods restarted; refresh broker data port-forwards (admin PFs follow below).
refresh_pfs
wait_pf_ports

fault_arm() {
  local kind="$1"
  local times="${2:-1}"
  local port="${3:-$A0}"
  curl -sf -X POST -H "Authorization: Bearer ${AUTH}" -H 'Content-Type: application/json' \
    -d "{\"action\":\"arm\",\"kind\":\"${kind}\",\"times\":${times}}" \
    "http://127.0.0.1:${port}/admin/v1/debug/fault"
}
fault_clear() {
  local port="${1:-$A0}"
  curl -sf -X POST -H "Authorization: Bearer ${AUTH}" -H 'Content-Type: application/json' \
    -d '{"action":"clear"}' \
    "http://127.0.0.1:${port}/admin/v1/debug/fault" >/dev/null 2>&1 || true
}
orphan_marked() {
  local port="${1:-$A0}"
  curl -sf -H "Authorization: Bearer ${AUTH}" "http://127.0.0.1:${port}/admin/v1/stats" \
    | python3 -c 'import json,sys; print(int(json.load(sys.stdin).get("orphanMarked") or 0))' 2>/dev/null || echo 0
}

# Ensure admin PFs for inject on every broker (owner may be any ordinal).
A0="${OM_A0_PORT:-18080}"
A1="${OM_A1_PORT:-18081}"
A2="${OM_A2_PORT:-18082}"
for pair in "broker-0:$A0" "broker-1:$A1" "broker-2:$A2"; do
  pod="${pair%%:*}"
  port="${pair##*:}"
  if ! kubectl -n "$NS_OM" get pod "$pod" >/dev/null 2>&1; then
    continue
  fi
  if ! nc -z 127.0.0.1 "$port" 2>/dev/null; then
    kubectl -n "$NS_OM" port-forward pod/"$pod" "${port}:8080" >/tmp/om-sc-pf-a-${pod}.log 2>&1 &
    PIDS+=($!)
  fi
done
for port in "$A0" "$A1" "$A2"; do
  for _ in $(seq 1 40); do nc -z 127.0.0.1 "$port" 2>/dev/null && break; sleep 0.25; done
done

fault_arm_all() {
  local kind="$1"
  local times="${2:-1}"
  local ok=0
  for port in "$A0" "$A1" "$A2"; do
    if fault_arm "$kind" "$times" "$port" >/tmp/om-sc-arm-${port}.out 2>&1; then
      ok=1
    fi
  done
  [[ "$ok" -eq 1 ]]
}
fault_clear_all() {
  for port in "$A0" "$A1" "$A2"; do
    fault_clear "$port"
  done
}
orphan_marked_sum() {
  local sum=0 n
  for port in "$A0" "$A1" "$A2"; do
    n="$(orphan_marked "$port")"
    sum=$((sum + n))
  done
  echo "$sum"
}

# C-Combo: Index CAS fail after OL Create → MarkOrphan, no false Receipt (design 12 §3).
echo "==> C-Combo half-write / index CAS fail inject"
set +e
ARM_RC=1
COMBO_FAIL_RC=0
ORPHAN_BEFORE=0
ORPHAN_AFTER=0
COMBO_TOPIC="public/default/c-combo-${STAMP}"
for combo_attempt in 1 2 3; do
  refresh_pfs
  for pair in "broker-0:$A0" "broker-1:$A1" "broker-2:$A2"; do
    pod="${pair%%:*}"
    port="${pair##*:}"
    if ! nc -z 127.0.0.1 "$port" 2>/dev/null; then
      kubectl -n "$NS_OM" port-forward pod/"$pod" "${port}:8080" >/tmp/om-sc-pf-a-${pod}.log 2>&1 &
      PIDS+=($!)
    fi
  done
  for port in "$A0" "$A1" "$A2"; do
    for _ in $(seq 1 40); do nc -z 127.0.0.1 "$port" 2>/dev/null && break; sleep 0.25; done
  done
  fault_clear_all
  ORPHAN_BEFORE="$(orphan_marked_sum)"
  fault_arm_all index_cas_fail 2
  ARM_RC=$?
  OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
  OM_OWNER_MAP="$(owner_map_env)" \
  OM_AUTH_TOKEN="$AUTH" \
  OM_MSG_COUNT=4 \
  OM_TOPIC="${COMBO_TOPIC}-${combo_attempt}" \
  OM_SCENARIO=P-ONLY \
    ./target/release/omscenario >/tmp/om-sc-C-Combo-fail.out 2>&1
  COMBO_FAIL_RC=$?
  ORPHAN_AFTER="$(orphan_marked_sum)"
  for _ in $(seq 1 10); do
    [[ "$ORPHAN_AFTER" -gt "$ORPHAN_BEFORE" ]] && break
    sleep 0.5
    ORPHAN_AFTER="$(orphan_marked_sum)"
  done
  if [[ $ARM_RC -eq 0 && $COMBO_FAIL_RC -ne 0 && "$ORPHAN_AFTER" -gt "$ORPHAN_BEFORE" ]]; then
    break
  fi
  echo "    C-Combo attempt $combo_attempt arm=$ARM_RC fail_rc=$COMBO_FAIL_RC orphan ${ORPHAN_BEFORE}->${ORPHAN_AFTER}; retry"
done
fault_clear_all
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=4 \
OM_TOPIC="${COMBO_TOPIC}-ok" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario >/tmp/om-sc-C-Combo-ok.out 2>&1
COMBO_OK_RC=$?
set -e
if [[ $ARM_RC -eq 0 && $COMBO_FAIL_RC -ne 0 && $COMBO_OK_RC -eq 0 && "$ORPHAN_AFTER" -gt "$ORPHAN_BEFORE" ]]; then
  record "C-Combo" "PASS" "arm_ok fail_produce orphan ${ORPHAN_BEFORE}->${ORPHAN_AFTER} recover_ok"
else
  record "C-Combo" "FAIL" "arm=$ARM_RC fail_rc=$COMBO_FAIL_RC ok_rc=$COMBO_OK_RC orphan ${ORPHAN_BEFORE}->${ORPHAN_AFTER}"
fi

# C-Roll: Index CAS interrupt on open_new (roll successor path shares open_new).
echo "==> C-Roll mid-rollover Index CAS inject"
set +e
fault_clear_all
fault_arm_all index_cas_fail 2
ROLL_ARM=$?
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=2 \
OM_TOPIC="public/default/c-roll-${STAMP}" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario >/tmp/om-sc-C-Roll-fail.out 2>&1
ROLL_FAIL=$?
fault_clear_all
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=2 \
OM_TOPIC="public/default/c-roll-${STAMP}-ok" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario >/tmp/om-sc-C-Roll-ok.out 2>&1
ROLL_OK=$?
set -e
if [[ $ROLL_ARM -eq 0 && $ROLL_FAIL -ne 0 && $ROLL_OK -eq 0 ]]; then
  record "C-Roll" "PASS" "index_cas_fail blocks open_new; recover produce ok"
else
  record "C-Roll" "FAIL" "arm=$ROLL_ARM fail=$ROLL_FAIL ok=$ROLL_OK"
fi

# C-Facet-OM / C-Facet-OL: OM Meta vs OL face unavailable → produce errors, then recover (design 27 §3).
echo "==> C-Facet OM Meta down inject"
set +e
fault_clear_all
fault_arm_all om_meta_down 3
FACET_OM_ARM=$?
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=2 \
OM_TOPIC="public/default/c-facet-om-${STAMP}" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario >/tmp/om-sc-C-Facet-OM-fail.out 2>&1
FACET_OM_FAIL=$?
fault_clear_all
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=2 \
OM_TOPIC="public/default/c-facet-om-${STAMP}-ok" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario >/tmp/om-sc-C-Facet-OM-ok.out 2>&1
FACET_OM_OK=$?
set -e
if [[ $FACET_OM_ARM -eq 0 && $FACET_OM_FAIL -ne 0 && $FACET_OM_OK -eq 0 ]]; then
  record "C-Facet-OM" "PASS" "om_meta_down → produce fail; clear → ok"
else
  record "C-Facet-OM" "FAIL" "arm=$FACET_OM_ARM fail=$FACET_OM_FAIL ok=$FACET_OM_OK"
fi

echo "==> C-Facet OL down inject"
set +e
fault_clear_all
fault_arm_all ol_down 3
FACET_OL_ARM=$?
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=2 \
OM_TOPIC="public/default/c-facet-ol-${STAMP}" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario >/tmp/om-sc-C-Facet-OL-fail.out 2>&1
FACET_OL_FAIL=$?
fault_clear_all
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$(owner_map_env)" \
OM_AUTH_TOKEN="$AUTH" \
OM_MSG_COUNT=2 \
OM_TOPIC="public/default/c-facet-ol-${STAMP}-ok" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario >/tmp/om-sc-C-Facet-OL-ok.out 2>&1
FACET_OL_OK=$?
set -e
if [[ $FACET_OL_ARM -eq 0 && $FACET_OL_FAIL -ne 0 && $FACET_OL_OK -eq 0 ]]; then
  record "C-Facet-OL" "PASS" "ol_down → produce fail; clear → ok"
else
  record "C-Facet-OL" "FAIL" "arm=$FACET_OL_ARM fail=$FACET_OL_FAIL ok=$FACET_OL_OK"
fi

echo "==> restore OM_FAULT_INJECT=false"
fault_clear_all || true
kubectl -n "$NS_OM" set env statefulset/broker OM_FAULT_INJECT=false
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=240s || true
refresh_pfs || true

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
