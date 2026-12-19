#!/usr/bin/env bash
# Client API under-traffic gate (design/31 §6A): Stress → Fault → Scale.
#
# Every client-facing wire surface must pass produce+consume under load,
# then under injected faults, then under Broker/Bookie scale-out — in that order.
#
# Env:
#   OM_SKIP_BUILD=1          skip image rebuild (default 1; set 0 to rebuild)
#   DRILL_DURATION           fault drill length (default 6m)
#   OM_MSG_COUNT             stress message count (default 8000)
#   OM_GATE_SCALE_BROKER_TO  broker replicas after scale (default 3)
#   OM_GATE_SCALE_BOOKIE_TO  bookie replicas after scale (default 4)
#   OM_OUT_DIR               report dir (default tmp/ops-records)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

NS="${OM_NS:-open-message}"
OL_NS="${OL_NS:-open-message}"
AUTH="${OM_AUTH_TOKEN:-dev-token}"
export OM_AUTH_TOKEN="$AUTH"
SKIP_BUILD="${OM_SKIP_BUILD:-1}"
DRILL_DURATION="${DRILL_DURATION:-6m}"
MSG_COUNT="${OM_MSG_COUNT:-8000}"
BROKER_TO="${OM_GATE_SCALE_BROKER_TO:-3}"
BOOKIE_TO="${OM_GATE_SCALE_BOOKIE_TO:-4}"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OM_OUT_DIR:-$ROOT/tmp/ops-records}"
REPORT="$OUT_DIR/client-api-gate-${STAMP}.json"
mkdir -p "$OUT_DIR"

pass_stress=0
pass_modes=0
pass_fault=0
pass_broker_scale=0
pass_bookie_scale=0
pass_post_consume=0
reasons=()

note() { echo "==> $*"; }
fail_reason() { reasons+=("$1"); }

# Host cargo (omscenario) must not inherit musl linker flags from OL image builds.
unset RUSTFLAGS CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER || true

if [[ "$SKIP_BUILD" != "1" ]]; then
  note "rebuild images (OM_SKIP_BUILD=0)"
  "$ROOT/scripts/k8s-up.sh"
else
  note "skip image build (OM_SKIP_BUILD=1)"
  kubectl -n "$NS" rollout status statefulset/broker --timeout=180s
  kubectl -n "$NS" rollout status deploy/proxy --timeout=120s
fi

# Warm ownership / Proxy after rollouts so Lookup is not Unavailable.
note "warmup produce (omexample)"
kubectl -n "$NS" delete pod om-gate-warm --ignore-not-found >/dev/null 2>&1 || true
set +e
kubectl -n "$NS" run om-gate-warm --rm -i --restart=Never \
  --image=open-message:local --image-pull-policy=Never \
  --env=OM_SERVICE_URL=proxy.open-message.svc.cluster.local:6650 \
  --env=OM_TOPIC="public/default/gate-warm-${STAMP}" \
  --env=OM_AUTH_TOKEN="$AUTH" \
  --command -- /usr/local/bin/omexample >/tmp/om-gate-warm.log 2>&1
WARM_RC=$?
set -e
if [[ "$WARM_RC" -ne 0 ]]; then
  fail_reason "warmup_failed"
  note "warmup FAIL (continuing; stress may still fail)"
  cat /tmp/om-gate-warm.log | tail -20 || true
else
  note "warmup PASS"
fi

# --- 1) Stress: produce + consume ---
note "phase S: stress produce+consume count=$MSG_COUNT"
set +e
OM_STRESS_MODE=incluster OM_CONSUME=1 OM_MSG_COUNT="$MSG_COUNT" \
  "$ROOT/scripts/k8s-stress.sh" 2>&1 | tee /tmp/om-gate-stress.log
STRESS_RC=${PIPESTATUS[0]}
set -e
if [[ "$STRESS_RC" -eq 0 ]] && rg -q 'produce ok=' /tmp/om-gate-stress.log && rg -q 'consume ok=' /tmp/om-gate-stress.log; then
  pass_stress=1
  note "stress PASS"
else
  fail_reason "stress_failed"
  note "stress FAIL rc=$STRESS_RC"
fi

# --- 1b) Subscription modes / Nack (client surface) ---
note "phase S: subscription mode matrix (omscenario, modes-only)"
set +e
OM_MATRIX_SECTION=modes OM_MSG_COUNT="${OM_SCENARIO_MSG_COUNT:-24}" \
  "$ROOT/scripts/k8s-scenario-matrix.sh" 2>&1 | tee /tmp/om-gate-modes.log
MODE_RC=${PIPESTATUS[0]}
set -e
MODE_FAILS="$(rg -c '^\[FAIL\]' /tmp/om-gate-modes.log 2>/dev/null || echo 0)"
MODE_FAILS="${MODE_FAILS:-0}"
if [[ "$MODE_RC" -eq 0 && "$MODE_FAILS" -eq 0 ]]; then
  pass_modes=1
  note "modes PASS"
else
  fail_reason "scenario_matrix_fail=${MODE_FAILS}"
  note "modes FAIL rc=$MODE_RC fails=$MODE_FAILS"
fi

# --- 2) Fault under traffic ---
note "phase C: fault drill duration=$DRILL_DURATION"
set +e
OM_SKIP_BUILD=1 OM_SKIP_RESTART=1 DRILL_DURATION="$DRILL_DURATION" \
  "$ROOT/scripts/k8s-fault-drill.sh" 2>&1 | tee /tmp/om-gate-fault.log
FAULT_RC=${PIPESTATUS[0]}
set -e
FAULT_REPORT="$(ls -1t "$OUT_DIR"/fault-drill-*.md 2>/dev/null | head -1 || true)"
# Exact hard PASS only — do not treat PASS_WITH_FINDINGS as success.
if rg -q 'faultdrill: PASS' /tmp/om-gate-fault.log 2>/dev/null \
  && rg -q '\*\*总评：PASS\*\*' "$FAULT_REPORT" 2>/dev/null; then
  pass_fault=1
  note "fault PASS"
elif rg -q 'PASS_WITH_FINDINGS|总评：PASS_WITH_FINDINGS' /tmp/om-gate-fault.log "$FAULT_REPORT" 2>/dev/null; then
  fail_reason "fault_pass_with_findings"
  note "fault PASS_WITH_FINDINGS (gate requires hard PASS + safety)"
else
  fail_reason "fault_failed"
  note "fault FAIL rc=$FAULT_RC"
fi

# After chaos, bookies may be Ready with a dead Oxia session (not Writable).
# Heal registry + wait for Serving produce before mode smoke (avoids Unavailable flake).
# After chaos: heal Writable registry, then mode smoke with retries.
# (omexample Exclusive consume is flaky post-fault; omscenario M-E1/M-S2 is the gate.)
note "phase C: settle after fault (heal bookie registry)"
BOOKIE_EXPECT="$(kubectl -n "$OL_NS" get sts bookie -o jsonpath='{.status.readyReplicas}')"
OL_NS="$OL_NS" OM_EXPECT="${BOOKIE_EXPECT:-3}" OM_HEAL_TIMEOUT_S=180 \
  "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
kubectl -n "$NS" rollout status statefulset/broker --timeout=180s || true
kubectl -n "$NS" rollout status deploy/proxy --timeout=120s || true

# Post-fault mode smoke (lightweight Exclusive path already in faultdrill;
# re-run M-E1 + M-S2 for Ack/Nack after chaos).
note "phase C: post-fault mode smoke"
set +e
PF_MODE_RC=1
PF_FAILS=99
for _pf in 1 2 3; do
  OM_MATRIX_SECTION=modes OM_MSG_COUNT=8 OM_SCENARIO=M-E1,M-S2 \
    "$ROOT/scripts/k8s-scenario-matrix.sh" 2>&1 | tee /tmp/om-gate-modes-post-fault.log
  PF_MODE_RC=${PIPESTATUS[0]}
  PF_FAILS="$(rg -c '^\[FAIL\]' /tmp/om-gate-modes-post-fault.log 2>/dev/null || echo 0)"
  PF_FAILS="${PF_FAILS:-0}"
  if [[ "$PF_MODE_RC" -eq 0 && "$PF_FAILS" -eq 0 ]]; then
    break
  fi
  note "post-fault smoke attempt ${_pf} failed; retry after heal"
  OL_NS="$OL_NS" OM_EXPECT="${BOOKIE_EXPECT:-3}" OM_HEAL_TIMEOUT_S=90 \
    "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
  sleep 8
done
set -e
if [[ "$PF_MODE_RC" -ne 0 || "${PF_FAILS:-0}" -ne 0 ]]; then
  fail_reason "post_fault_mode_smoke_fail"
fi

# --- 3) Scale under traffic ---
# Broker scale: ensure baseline replicas = BROKER_TO-1 when possible.
BROKER_NOW="$(kubectl -n "$NS" get sts broker -o jsonpath='{.spec.replicas}')"
if [[ "${BROKER_NOW:-0}" -ge "$BROKER_TO" ]]; then
  note "broker already >= $BROKER_TO; scale down to $((BROKER_TO - 1)) for drill"
  kubectl -n "$NS" scale sts/broker --replicas=$((BROKER_TO - 1))
  kubectl -n "$NS" rollout status sts/broker --timeout=300s
fi

note "phase O: broker scale-out under traffic → $BROKER_TO"
set +e
OM_SCALE_TO="$BROKER_TO" OM_TOPICS=16 OM_MSG_PER_TOPIC=80 OM_TRAFFIC_PARALLEL=4 \
  "$ROOT/scripts/k8s-broker-scale-lb.sh" 2>&1 | tee /tmp/om-gate-broker-scale.log
BSCALE_RC=${PIPESTATUS[0]}
set -e
if [[ "$BSCALE_RC" -eq 0 ]] && rg -qi 'verdict.: .PASS|"verdict": "PASS"|PASS' /tmp/om-gate-broker-scale.log; then
  pass_broker_scale=1
  note "broker scale PASS"
else
  fail_reason "broker_scale_failed"
  note "broker scale FAIL rc=$BSCALE_RC"
fi

# Bookie scale: start from BOOKIE_TO-1.
BOOKIE_NOW="$(kubectl -n "$OL_NS" get sts bookie -o jsonpath='{.spec.replicas}')"
if [[ "${BOOKIE_NOW:-0}" -ge "$BOOKIE_TO" ]]; then
  note "bookie already >= $BOOKIE_TO; scale down to $((BOOKIE_TO - 1)) for drill"
  kubectl -n "$OL_NS" scale sts/bookie --replicas=$((BOOKIE_TO - 1))
  kubectl -n "$OL_NS" rollout status sts/bookie --timeout=420s
  # Registry must drop the scaled-out ordinal and keep survivors Writable.
  OL_NS="$OL_NS" OM_EXPECT=$((BOOKIE_TO - 1)) OM_HEAL_TIMEOUT_S=180 \
    "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
fi

note "phase O: bookie scale-out under traffic → $BOOKIE_TO"
set +e
OM_SCALE_TO="$BOOKIE_TO" OM_TOPICS=12 OM_MSG_PER_TOPIC=60 \
  OM_NEW_TOPICS_DURING=8 OM_NEW_TOPICS_AFTER=12 OM_MSG_NEW=40 OM_TRAFFIC_PARALLEL=4 \
  "$ROOT/scripts/k8s-bookie-scale-out.sh" 2>&1 | tee /tmp/om-gate-bookie-scale.log
BKSCALE_RC=${PIPESTATUS[0]}
set -e
if [[ "$BKSCALE_RC" -eq 0 ]] && rg -q '"verdict": "PASS"' /tmp/om-gate-bookie-scale.log; then
  pass_bookie_scale=1
  note "bookie scale PASS"
else
  fail_reason "bookie_scale_failed"
  note "bookie scale FAIL rc=$BKSCALE_RC"
fi

# Post-scale consume verification (Subscribe/Flow/Ack after capacity change).
note "phase O: post-scale produce+consume"
set +e
OM_STRESS_MODE=incluster OM_CONSUME=1 OM_MSG_COUNT=2000 OM_CONCURRENCY=4 OM_PIPELINE=32 \
  "$ROOT/scripts/k8s-stress.sh" 2>&1 | tee /tmp/om-gate-post-consume.log
PC_RC=${PIPESTATUS[0]}
set -e
if [[ "$PC_RC" -eq 0 ]] && rg -q 'consume ok=' /tmp/om-gate-post-consume.log; then
  pass_post_consume=1
  note "post-scale consume PASS"
else
  fail_reason "post_scale_consume_failed"
  note "post-scale consume FAIL rc=$PC_RC"
fi

note "phase O: post-scale settle + mode smoke"
OL_NS="$OL_NS" OM_EXPECT="$BOOKIE_TO" OM_HEAL_TIMEOUT_S=120 \
  "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
set +e
PS_MODE_RC=1
PS_FAILS=99
for _ps in 1 2 3; do
  OM_MATRIX_SECTION=modes OM_MSG_COUNT=8 OM_SCENARIO=M-E1,M-S1,M-S2 \
    "$ROOT/scripts/k8s-scenario-matrix.sh" 2>&1 | tee /tmp/om-gate-modes-post-scale.log
  PS_MODE_RC=${PIPESTATUS[0]}
  PS_FAILS="$(rg -c '^\[FAIL\]' /tmp/om-gate-modes-post-scale.log 2>/dev/null || echo 0)"
  PS_FAILS="${PS_FAILS:-0}"
  if [[ "$PS_MODE_RC" -eq 0 && "$PS_FAILS" -eq 0 ]]; then
    break
  fi
  note "post-scale smoke attempt ${_ps} failed; retry"
  sleep 5
done
set -e
if [[ "$PS_MODE_RC" -ne 0 || "${PS_FAILS:-0}" -ne 0 ]]; then
  fail_reason "post_scale_mode_smoke_fail"
fi

VERDICT=PASS
if [[ "$pass_stress" -ne 1 || "$pass_modes" -ne 1 || "$pass_fault" -ne 1 \
   || "$pass_broker_scale" -ne 1 || "$pass_bookie_scale" -ne 1 || "$pass_post_consume" -ne 1 \
   || ${#reasons[@]} -gt 0 ]]; then
  VERDICT=FAIL
fi

REASONS_JSON="$(printf '%s\n' "${reasons[@]:-}" | python3 -c 'import sys,json; print(json.dumps([l.strip() for l in sys.stdin if l.strip()]))')"
python3 - <<PY
import json
report = {
  "stamp": "$STAMP",
  "verdict": "$VERDICT",
  "gate": "G-API",
  "order": ["stress", "fault", "scale"],
  "phases": {
    "stress_produce_consume": bool($pass_stress),
    "stress_modes": bool($pass_modes),
    "fault": bool($pass_fault),
    "broker_scale": bool($pass_broker_scale),
    "bookie_scale": bool($pass_bookie_scale),
    "post_scale_consume": bool($pass_post_consume),
  },
  "reasons": json.loads('''$REASONS_JSON'''),
  "design": "docs/zh/test/31-test-strategy.md §6A",
}
open("$REPORT", "w").write(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))
PY

note "report $REPORT verdict=$VERDICT"
[[ "$VERDICT" == "PASS" ]]
