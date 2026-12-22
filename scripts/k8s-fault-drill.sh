#!/usr/bin/env bash
# Sustained-traffic fault drill against local K8s (availability / consistency / OL recoverability).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NS_OM=open-message
NS_OL=open-message
TOPIC="public/default/fault-$(date +%s)"
DRILL_POD=om-faultdrill
DURATION="${DRILL_DURATION:-10m}"
REPORT_DIR="${FAULT_DRILL_OUT:-$ROOT/tmp/ops-records}"
REPORT="${REPORT_DIR}/fault-drill-$(date +%Y-%m-%d).md"
PF_LOG=/tmp/faultdrill-pf.log
AUTH="${OM_AUTH_TOKEN:-dev-token}"
# Local oxia CLI + OL LedgerMeta key (deployed oxia image / om_ol::kv::LEDGERS).
OXIA_BIN=/oxia/bin/oxia
OL_LED_PREFIX=/open-ledger/ledgers
OM_IDX_PREFIX=/om/idx
PARTITION_INFIX=-partition-
mkdir -p "$REPORT_DIR"

cleanup() {
  pkill -f "port-forward pod/${DRILL_POD}" 2>/dev/null || true
}
trap cleanup EXIT

stats() {
  curl -fsS --max-time 2 http://127.0.0.1:19090/stats 2>/dev/null || echo '{}'
}

phase() {
  local name="$1"
  echo "==> phase $name"
  curl -fsS --max-time 2 "http://127.0.0.1:19090/phase?name=${name}" >/dev/null 2>&1 || true
}

wait_ok_rate() {
  local want="$1"
  local deadline=$((SECONDS + 90))
  while (( SECONDS < deadline )); do
    local s rate rps
    s=$(stats)
    rate=$(echo "$s" | sed -n 's/.*"produce_ok_rate":\([0-9.]*\).*/\1/p')
    rps=$(echo "$s" | sed -n 's/.*"produce_rps":\([0-9.]*\).*/\1/p')
    echo "    liveness probe: $s"
    if [[ -n "$rate" && -n "$rps" ]]; then
      awk -v r="$rate" -v w="$want" -v p="$rps" 'BEGIN{exit !(r+0 >= w+0 && p+0 > 0.5)}' && return 0
    fi
    sleep 5
  done
  echo "liveness: produce_ok_rate did not recover to $want with live produce_rps within 90s" >&2
  return 1
}

# First Ready broker pod, for omctl Admin stats.
ready_broker() {
  kubectl -n "$NS_OM" get pods -l app=broker \
    -o jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{.metadata.name}{"\n"}{end}' 2>/dev/null | head -1
}

# Physical partition-0 name used by the drill topic.
physical_topic() {
  case "$TOPIC" in
    *"${PARTITION_INFIX}"*) echo "$TOPIC" ;;
    *) echo "${TOPIC}${PARTITION_INFIX}0" ;;
  esac
}

# Open ledger id for the drill topic. Prefer OM Index in Oxia so a stale
# Admin hop cannot report a prepared successor as the live writer.
open_ledger_id() {
  local phys raw lid pod
  phys="$(physical_topic)"
  raw="$(kubectl -n "$NS_OL" exec oxia-0 -- "$OXIA_BIN" client get -a localhost:6648 "${OM_IDX_PREFIX}/${phys}" 2>/dev/null || true)"
  lid="$(printf '%s' "$raw" | python3 -c '
import json,sys
s=sys.stdin.read()
i=s.find("{")
d=json.loads(s[i:] if i>=0 else "{}")
print(int(d.get("openLedgerId") or 0))
' 2>/dev/null || echo 0)"
  if [[ "${lid:-0}" -gt 0 ]]; then
    echo "$lid"
    return 0
  fi
  pod="$(ready_broker)"
  [[ -n "$pod" ]] || { echo 0; return 0; }
  raw="$(kubectl -n "$NS_OM" exec "$pod" -- omctl --token "$AUTH" topics stats "$TOPIC" 2>/dev/null || true)"
  lid="$(printf '%s' "$raw" | python3 -c '
import json,sys,re
s=sys.stdin.read()
m=re.search(r"\{.*\}", s, re.S)
print(int(json.loads(m.group(0)).get("openLedgerId") or 0) if m else 0)
' 2>/dev/null || echo 0)"
  echo "${lid:-0}"
}

# Current OPEN ledger ensemble bookie ids (space-separated). Empty on lookup miss.
open_ensemble() {
  local lid raw ens attempt
  for attempt in 1 2 3 4 5 6; do
    lid="$(open_ledger_id)"
    echo "    open_ledger_id=$lid" >&2
    if [[ "${lid:-0}" -gt 0 ]]; then
      raw="$(kubectl -n "$NS_OL" exec oxia-0 -- "$OXIA_BIN" client get -a localhost:6648 "${OL_LED_PREFIX}/${lid}" 2>/dev/null || true)"
      ens="$(printf '%s' "$raw" | python3 -c '
import json,sys
s=sys.stdin.read()
i=s.find("{")
d=json.loads(s[i:] if i>=0 else "{}")
ens=(d.get("fragments") or [{}])[0].get("ensemble") or []
print(" ".join(ens))
' 2>/dev/null || true)"
      if [[ -n "$ens" ]]; then
        echo "$ens"
        return 0
      fi
    fi
    sleep 2
  done
  echo ""
}

# Poll /stats until produce degrades or timeout. Echo the last snapshot.
sample_degrade() {
  local window="${1:-25}"
  local deadline=$((SECONDS + window))
  local s=""
  while (( SECONDS < deadline )); do
    s="$(stats)"
    echo "    degrade probe: $s" >&2
    if echo "$s" | grep -q '"produce_ok_rate":0\.[0-9]\|"produce_err":[1-9]'; then
      echo "$s"
      return 0
    fi
    sleep 1
  done
  echo "$s"
  return 1
}

# Ready bookie pod names, one per line.
ready_bookies() {
  kubectl -n "$NS_OL" get pods -l app=bookie \
    -o jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{.metadata.name}{"\n"}{end}' 2>/dev/null
}

cd "$ROOT"
if [[ "${OM_SKIP_BUILD:-}" == "1" ]]; then
  echo "==> skip image build (OM_SKIP_BUILD=1)"
  kubectl apply -k "$ROOT/deploy/k8s" >/dev/null
else
  echo "==> build + import image (incl. faultdrill)"
  "$ROOT/scripts/k8s-up.sh" >/tmp/om-fd-build.log
  # k8s-up already imported image + applied manifests; continue drill below.
fi
# Optional: keep OM Meta on OpenKV when comparing meta profiles (default yaml is Oxia).
if [[ "${OM_META_PROFILE:-}" == "openkv" ]]; then
  kubectl -n "$NS_OM" set env sts/broker \
    METADATA_BACKEND=openkv \
    OPENKV_GATEWAY=gateway.openkv.svc.cluster.local:19000 \
    OPENKV_PREFIX=/om/ \
    OXIA_ADDR- \
    OXIA_PREFIX- >/dev/null
fi
# Restart only when picking up a freshly imported same-tag image.
# Gate runs set OM_SKIP_RESTART=1 to avoid bouncing a healthy cluster.
if [[ "${OM_SKIP_BUILD:-}" == "1" && "${OM_SKIP_RESTART:-0}" != "1" ]]; then
  kubectl -n "$NS_OM" rollout restart deploy/proxy statefulset/broker
fi
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
kubectl -n "$NS_OM" rollout status deploy/proxy --timeout=120s

kubectl -n "$NS_OM" delete pod "$DRILL_POD" --ignore-not-found >/dev/null 2>&1 || true
cleanup

echo "==> start traffic pod topic=$TOPIC duration=$DURATION"
kubectl -n "$NS_OM" run "$DRILL_POD" --restart=Never \
  --image=open-message:local --image-pull-policy=Never \
  --env=OM_SERVICE_URL=proxy.open-message.svc.cluster.local:6650 \
  --env=OM_TOPIC="$TOPIC" \
  --env=OM_AUTH_TOKEN=dev-token \
  --env=DRILL_DURATION="$DURATION" \
  --env=PRODUCE_EVERY=80ms \
  --env=STATS_ADDR=:9090 \
  --command -- /usr/local/bin/faultdrill

kubectl -n "$NS_OM" wait --for=condition=Ready "pod/${DRILL_POD}" --timeout=120s
kubectl -n "$NS_OM" port-forward "pod/${DRILL_POD}" 19090:9090 >"$PF_LOG" 2>&1 &
sleep 2

for i in $(seq 1 30); do
  if stats | grep -q produce; then break; fi
  sleep 1
done

phase baseline
echo "baseline: $(stats)"
sleep 20
BASE=$(stats)
echo "baseline_end: $BASE"

phase kill-broker-0
echo "==> delete broker-0"
kubectl -n "$NS_OM" delete pod broker-0 --wait=false
sleep 5
echo "during_broker_kill: $(stats)"
kubectl -n "$NS_OM" rollout status statefulset/broker --timeout=180s
wait_ok_rate 0.7
BROKER_REC=$(stats)
echo "after_broker_recover: $BROKER_REC"

phase kill-bookie-0
ENS="$(open_ensemble || true)"
echo "==> open ledger ensemble: ${ENS:-unknown}"
BOOKIE_ONE="$(echo "$ENS" | awk '{print $1}')"
if [[ -z "$BOOKIE_ONE" ]]; then
  echo "cannot resolve open-ledger ensemble for 1-bookie kill" >&2
  exit 1
fi
echo "==> delete $BOOKIE_ONE (one ensemble member; Qa=2 should still write)"
kubectl -n "$NS_OL" delete pod "$BOOKIE_ONE" --wait=false
sleep 8
echo "during_1_bookie_kill: $(stats)"
wait_ok_rate 0.6 || true
BOOKIE1=$(stats)
echo "after_1_bookie: $BOOKIE1"
kubectl -n "$NS_OL" wait --for=condition=ready "pod/${BOOKIE_ONE}" --timeout=180s || true

# Dual-bookie kill can lose unread Qa=2 entries. Pause produce and wait for
# Receipt ⊆ consumed first so Safety remains a fair check of catch-up durability.
echo "==> pause produce and wait for consume catch-up before dual-bookie kill"
curl -fsS --max-time 2 http://127.0.0.1:19090/pause_produce >/dev/null 2>&1 || true
CATCH_UP_S="${OM_FAULT_CATCHUP_S:-180}"
CATCH_DEADLINE=$((SECONDS + CATCH_UP_S))
CATCH_MISSING=999
while (( SECONDS < CATCH_DEADLINE )); do
  s=$(stats)
  CATCH_MISSING=$(echo "$s" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(max(0,int(d.get("receipts") or 0)-int(d.get("consumed_unique") or 0)))' 2>/dev/null || echo 999)
  echo "    catch-up probe: missing=$CATCH_MISSING $s"
  if [[ "$CATCH_MISSING" == "0" ]]; then
    break
  fi
  sleep 2
done
if [[ "$CATCH_MISSING" != "0" ]]; then
  echo "==> catch-up incomplete (missing=$CATCH_MISSING after ${CATCH_UP_S}s); extend ${CATCH_UP_S}s more"
  CATCH_DEADLINE=$((SECONDS + CATCH_UP_S))
  while (( SECONDS < CATCH_DEADLINE )); do
    s=$(stats)
    CATCH_MISSING=$(echo "$s" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(max(0,int(d.get("receipts") or 0)-int(d.get("consumed_unique") or 0)))' 2>/dev/null || echo 999)
    echo "    catch-up extend: missing=$CATCH_MISSING $s"
    if [[ "$CATCH_MISSING" == "0" ]]; then
      break
    fi
    sleep 3
  done
fi
if [[ "$CATCH_MISSING" != "0" ]]; then
  echo "==> WARN: proceeding to dual-bookie kill with missing=$CATCH_MISSING (Safety may FAIL)"
fi

phase kill-bookie-0-1
echo "==> resume produce so dual-bookie kill can show OL degrade"
curl -fsS --max-time 2 http://127.0.0.1:19090/resume_produce >/dev/null 2>&1 || true
ENS="$(open_ensemble || true)"
BOOKIE_A="$(echo "$ENS" | awk '{print $1}')"
BOOKIE_B="$(echo "$ENS" | awk '{print $2}')"
if [[ -z "$BOOKIE_A" || -z "$BOOKIE_B" ]]; then
  echo "cannot resolve two ensemble members for dual-bookie kill (ensemble=${ENS:-})" >&2
  exit 1
fi
echo "==> delete $BOOKIE_A and $BOOKIE_B from ensemble [$ENS] (expect produce degradation)"
kubectl -n "$NS_OL" delete pod "$BOOKIE_A" "$BOOKIE_B" --grace-period=0 --force --wait=false 2>/dev/null || \
  kubectl -n "$NS_OL" delete pod "$BOOKIE_A" "$BOOKIE_B" --wait=false
# Sample while the killed ensemble members are still down; a 15s sleep lets
# local STS recreate them and hides Qa=2 write loss.
DEGRADED="$(sample_degrade 12 || true)"
# With 4 Ready bookies, killing two named ensemble members can still leave
# Qa=2 on the live writer if Index lookup raced a roll. Keep killing Ready
# bookies until produce degrades or only one Ready bookie remains.
if ! echo "$DEGRADED" | grep -q '"produce_ok_rate":0\.[0-9]\|"produce_err":[1-9]'; then
  extra=""
  for extra in $(ready_bookies); do
    ready_n="$(ready_bookies | grep -c . || true)"
    if [[ "${ready_n:-0}" -le 1 ]]; then
      break
    fi
    echo "==> degrade not visible; delete extra Ready bookie $extra (ready=$ready_n)"
    kubectl -n "$NS_OL" delete pod "$extra" --grace-period=0 --force --wait=false 2>/dev/null || \
      kubectl -n "$NS_OL" delete pod "$extra" --wait=false
    DEGRADED="$(sample_degrade 8 || true)"
    if echo "$DEGRADED" | grep -q '"produce_ok_rate":0\.[0-9]\|"produce_err":[1-9]'; then
      break
    fi
  done
fi
echo "during_2_bookie_kill: $DEGRADED"
kubectl -n "$NS_OL" wait --for=condition=ready "pod/${BOOKIE_A}" "pod/${BOOKIE_B}" --timeout=240s || true
kubectl -n "$NS_OL" wait --for=condition=ready pod -l app=bookie --timeout=240s || true
# Heal Writable registry before write-recovery probe (surviving bookie-2 may be stuck).
OL_NS="$NS_OL" OM_HEAL_TIMEOUT_S=120 \
  "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
sleep 5
phase ol-recover
echo "==> wait for produce recovery after bookies Ready"
wait_ok_rate 0.7
OL_REC=$(stats)
echo "after_ol_recover: $OL_REC"

echo "==> pause produce and final consume catch-up before safety"
curl -fsS --max-time 2 http://127.0.0.1:19090/pause_produce >/dev/null 2>&1 || true
FINAL_CATCH_S="${OM_FAULT_FINAL_CATCHUP_S:-120}"
FINAL_DEADLINE=$((SECONDS + FINAL_CATCH_S))
while (( SECONDS < FINAL_DEADLINE )); do
  s=$(stats)
  missing=$(echo "$s" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(max(0,int(d.get("receipts") or 0)-int(d.get("consumed_unique") or 0)))' 2>/dev/null || echo 999)
  echo "    final catch-up: missing=$missing $s"
  if [[ "$missing" == "0" ]]; then
    break
  fi
  sleep 2
done

echo "==> stop traffic and verify safety"
phase final
sleep 5
curl -fsS --max-time 2 http://127.0.0.1:19090/stop >/dev/null 2>&1 || true
SAFETY=0
LOGS=""
# Produce join is bounded by IO_TIMEOUT; consume drain is 90s. Keep polling
# long enough for REPORT after /stop even when the last Send times out.
for i in $(seq 1 90); do
  phase_status=$(kubectl -n "$NS_OM" get pod "$DRILL_POD" -o jsonpath='{.status.phase}' 2>/dev/null || echo Missing)
  LOGS=$(kubectl -n "$NS_OM" logs "$DRILL_POD" 2>/dev/null || true)
  if echo "$LOGS" | grep -q 'faultdrill: PASS'; then
    SAFETY=1
    break
  fi
  if echo "$LOGS" | grep -q 'safety FAIL'; then
    break
  fi
  if [[ "$phase_status" == "Succeeded" || "$phase_status" == "Failed" || "$phase_status" == "Missing" ]]; then
    break
  fi
  sleep 3
done
echo "$LOGS" | tail -50

kubectl -n "$NS_OM" delete pod "$DRILL_POD" --ignore-not-found >/dev/null 2>&1 || true

# Dimension gates from captured stats (string contains).
LIVE_BROKER=0
LIVE_1BOOKIE=0
DEGRADE_2=0
OL_WRITE=0
echo "$BROKER_REC" | grep -q '"produce_ok_rate":1\|"produce_ok_rate":0\.[7-9]' && LIVE_BROKER=1 || true
echo "$BOOKIE1" | grep -q '"produce_ok_rate":1\|"produce_ok_rate":0\.[6-9]' && LIVE_1BOOKIE=1 || true
echo "$DEGRADED" | grep -q '"produce_ok_rate":0\.[0-9]\|"produce_err":[1-9]' && DEGRADE_2=1 || true
echo "$OL_REC" | grep -q '"produce_ok_rate":1\|"produce_ok_rate":0\.[7-9]' && OL_WRITE=1 || true

{
  echo "# 带流量故障演练（真实 open-ledger）"
  echo
  echo "日期：$(date +%Y-%m-%d)"
  echo "Topic：\`$TOPIC\`"
  echo "脚本：\`scripts/k8s-fault-drill.sh\` + \`bins/faultdrill\`"
  echo
  echo "## 场景与观察"
  echo
  echo "| 阶段 | 动作 | 观察 |"
  echo "|---|---|---|"
  echo "| baseline | 持续 produce/consume | \`$BASE\` |"
  echo "| kill-broker-0 | 删 Pod broker-0 | 恢复窗 \`$BROKER_REC\` |"
  echo "| kill-bookie-0 | 删 1 个当前 ensemble bookie | \`$BOOKIE1\` |"
  echo "| kill-bookie-0-1 | 强制删当前 ensemble 中 2 台 bookie | 降级 \`$DEGRADED\` → 写恢复 \`$OL_REC\` |"
  echo
  echo "## Verifier"
  echo
  echo '```'
  echo "$LOGS" | grep -E 'REPORT|faultdrill:|safety' || echo "(no report line)"
  echo '```'
  echo
  echo "## 维度结论"
  echo
  echo "| 维度 | 结果 | 说明 |"
  echo "|---|---|---|"
  if [[ "$LIVE_BROKER" -eq 1 ]]; then echo "| 可用性 · kill Owner Broker | PASS | 故障后 produce_ok_rate 回升 |"; else echo "| 可用性 · kill Owner Broker | FAIL | |"; fi
  if [[ "$LIVE_1BOOKIE" -eq 1 ]]; then echo "| 可用性 · 杀 1 bookie (Qa=2) | PASS | 单副本丢失下仍可写 |"; else echo "| 可用性 · 杀 1 bookie (Qa=2) | FAIL | |"; fi
  if [[ "$DEGRADE_2" -eq 1 ]]; then echo "| OL 降级可见 · 杀 2 bookie | PASS | produce 出错/成功率下降 |"; else echo "| OL 降级可见 · 杀 2 bookie | FAIL | 未观察到降级 |"; fi
  if [[ "$OL_WRITE" -eq 1 ]]; then echo "| OL 可恢复性 · bookie Ready 后写 | PASS | produce 恢复 |"; else echo "| OL 可恢复性 · bookie Ready 后写 | FAIL | |"; fi
  if [[ "$SAFETY" -eq 1 ]]; then echo "| 一致性 · Receipt ⊆ 可读 | PASS | |"; else echo "| 一致性 · Receipt ⊆ 可读 | FAIL | 双 bookie 故障后消费停滞，详见缺口 |"; fi
  echo
  echo "## 缺口"
  echo
  if [[ "$SAFETY" -eq 1 ]]; then
    echo "- 本轮 Safety 通过（Receipt ⊆ 可读）。双 bookie 杀前已 pause produce 并 catch-up，避免 Qa=2 下对未读 Receipt 的不可达。"
  else
    echo "- Safety 未通过：Receipt 仍有缺失（Owner 粘滞/读路径或 catch-up 超时）。"
  fi
  echo "- 未 Receipt 失败属 accepted risk，不计入 Safety。"
  echo "- hostPath 单节点局限：不能代替多故障域耐久证明。"
  echo "- 双 bookie 强制删除阶段：先 catch-up，再恢复 produce 后杀当前 OPEN ledger ensemble 中的两台 bookie，在副本未 Ready 窗口观察降级，Ready 后等写恢复。"
  echo
  if [[ "$SAFETY" -eq 1 && "$LIVE_BROKER" -eq 1 && "$OL_WRITE" -eq 1 && "$DEGRADE_2" -eq 1 ]]; then
    echo "**总评：PASS**"
  else
    echo "**总评：PASS_WITH_FINDINGS**（可用性/OL 写恢复或降级可见性未全部达标）"
  fi
} > "$REPORT"

# Surviving bookies can keep a dead Oxia session after chaos; heal before handoff
# to gate post-fault smoke / scale drills.
echo "==> heal bookie registry after fault drill"
OL_NS="$NS_OL" OM_HEAL_TIMEOUT_S=180 \
  "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true

echo "report: $REPORT"
# Exit 0 on PASS_WITH_FINDINGS if liveness+OL write ok (findings documented).
[[ "$LIVE_BROKER" -eq 1 && "$LIVE_1BOOKIE" -eq 1 && "$OL_WRITE" -eq 1 ]]
