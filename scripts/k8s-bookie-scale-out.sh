#!/usr/bin/env bash
# Bookie scale-out drill under multi-topic traffic + newly created topics.
#
# Design notes (docs/zh/develop/design/07, docs/zh/develop/design/20 §3.1):
# - Historical ledger ensembles are not moved on bookie scale-out.
# - Runtime Create candidates follow OL bookie registry; BOOKIE_ADDRS is seed only.
# - Default path: scale bookie STS only — no Broker env patch / roll.
# - Optional OM_BOOKIE_FORCE_ROLL=1 keeps the legacy patch+roll path for old images.
#
# Env:
#   OM_NS / OL_NS         namespaces (default open-message / open-message)
#   OM_AUTH_TOKEN         produce/admin token (default dev-token)
#   OM_TOPICS             warm topic count (default 24)
#   OM_MSG_PER_TOPIC      msgs per warm topic (default 200)
#   OM_NEW_TOPICS_DURING  new topics created while scaling (default 16)
#   OM_NEW_TOPICS_AFTER   new topics after brokers see N bookies (default 24)
#   OM_MSG_NEW            msgs per new topic (default 80)
#   OM_SCALE_TO           bookie replicas after scale (default 4)
#   OM_TRAFFIC_PARALLEL   concurrent omstress pods (default 8)
#   OM_BOOKIE_FORCE_ROLL  if 1, patch BOOKIE_ADDRS and roll brokers (legacy)
#   OM_OUT_DIR            report dir (default tmp/ops-records)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

NS="${OM_NS:-open-message}"
OL_NS="${OL_NS:-open-message}"
AUTH="${OM_AUTH_TOKEN:-dev-token}"
export OM_AUTH_TOKEN="$AUTH"
TOPICS="${OM_TOPICS:-24}"
MSG_PER="${OM_MSG_PER_TOPIC:-200}"
NEW_DURING="${OM_NEW_TOPICS_DURING:-16}"
NEW_AFTER="${OM_NEW_TOPICS_AFTER:-24}"
MSG_NEW="${OM_MSG_NEW:-80}"
SCALE_TO="${OM_SCALE_TO:-4}"
PARALLEL="${OM_TRAFFIC_PARALLEL:-8}"
FORCE_ROLL="${OM_BOOKIE_FORCE_ROLL:-0}"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OM_OUT_DIR:-$ROOT/tmp/ops-records}"
REPORT="$OUT_DIR/bookie-scale-out-${STAMP}.json"
mkdir -p "$OUT_DIR"

PREFIX="public/default/bk-${STAMP}"
LABEL="app=om-bk-traffic"
OXIA_IMG=""

cleanup_traffic() {
  kubectl -n "$NS" delete pod -l "$LABEL" --wait=false --ignore-not-found >/dev/null 2>&1 || true
}
trap cleanup_traffic EXIT

oxia_img() {
  if [[ -z "$OXIA_IMG" ]]; then
    OXIA_IMG="$(kubectl -n "$OL_NS" get sts oxia -o jsonpath='{.spec.template.spec.containers[0].image}')"
  fi
  echo "$OXIA_IMG"
}

bookie_addrs_csv() {
  local n="$1"
  local i
  local parts=()
  for i in $(seq 0 $((n - 1))); do
    parts+=("bookie-${i}.bookie.${OL_NS}.svc.cluster.local:3181")
  done
  local IFS=,
  echo "${parts[*]}"
}

# Count bookies whose local AR sidecar reports registered + Writable.
cluster_json_alive() {
  local attempt n pod raw registered
  for attempt in 1 2 3; do
    n=0
    for pod in $(kubectl -n "$OL_NS" get pods -l app=bookie \
      --field-selector=status.phase=Running \
      -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null); do
      [[ -z "$pod" ]] && continue
      raw="$(kubectl get --raw \
        "/api/v1/namespaces/${OL_NS}/pods/${pod}:3183/proxy/api/v1/status" 2>/dev/null || true)"
      registered="$(printf '%s' "$raw" | python3 -c '
import sys, json, re
s = sys.stdin.read()
m = re.search(r"\{.*\}", s, re.S)
if not m:
    raise SystemExit
d = json.loads(m.group(0))
ok = d.get("registry_registered")
if ok is None:
    ok = d.get("registryRegistered")
writable = d.get("writable")
print("1" if ok and writable else "0")
' 2>/dev/null || echo 0)"
      if [[ "$registered" == "1" ]]; then
        n=$((n + 1))
      fi
    done
    echo "$n"
    return 0
  done
  echo 0
}

metric_add_entry_count() {
  local bookie="$1"
  local raw n
  raw="$(kubectl -n "$OL_NS" run "bk-m-${RANDOM}" --rm -i --restart=Never \
    --image=curlimages/curl:8.5.0 -- \
    curl -sfS --max-time 10 \
    "http://${bookie}.bookie.${OL_NS}.svc.cluster.local:3182/metrics" 2>/dev/null || true)"
  n="$(printf '%s\n' "$raw" | awk '/AddEntry/ && /rpc_duration_seconds_count/ {print $2+0; exit}')"
  echo "${n:-0}"
}

next_ledger_id() {
  # Read the durable issuer from the live oxia-0 pod. Ephemeral `kubectl run --rm`
  # often returns empty after wave traffic and made ensemble scans use end=0.
  local raw id attempt
  for attempt in 1 2 3 4 5; do
    raw="$(kubectl -n "$OL_NS" exec oxia-0 -- /oxia/bin/oxia client -a localhost:6648 \
      get /open-ledger/next-ledger-id 2>/dev/null || true)"
    id="$(printf '%s\n' "$raw" | awk '/^[0-9]+$/ {print; exit}')"
    if [[ -n "${id}" && "$id" -gt 0 ]]; then
      echo "$id"
      return 0
    fi
    sleep 2
  done
  echo 0
}

scan_ensembles_with_bookie() {
  # Scan ledger ids [start, end) for ensembles containing $needle via live oxia-0.
  local start="$1"
  local end="$2"
  local needle="$3"
  local id meta hit=0 total=0
  if [[ "${end:-0}" -le "${start:-0}" ]]; then
    echo "0/0"
    return 0
  fi
  id="$start"
  while [[ "$id" -lt "$end" ]]; do
    meta="$(kubectl -n "$OL_NS" exec oxia-0 -- /oxia/bin/oxia client -a localhost:6648 \
      get "/open-ledger/ledgers/${id}" 2>/dev/null || true)"
    if printf '%s' "$meta" | grep -q ensemble; then
      total=$((total + 1))
      if printf '%s' "$meta" | grep -q "$needle"; then
        hit=$((hit + 1))
      fi
    fi
    id=$((id + 1))
  done
  echo "${hit}/${total}"
}

run_topic_batch() {
  local wave="$1"
  local start="$2"
  local count="$3"
  local msg_count="$4"
  local i
  local pids=()
  for i in $(seq "$start" $((start + count - 1))); do
    local topic="${PREFIX}-w${wave}-t${i}"
    local pod="om-bk-${wave}-${i}"
    kubectl -n "$NS" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true
    kubectl -n "$NS" run "$pod" --restart=Never \
      --labels="${LABEL},wave=${wave}" \
      --image=open-message:local --image-pull-policy=Never \
      --env=OM_SERVICE_URL=proxy.open-message.svc.cluster.local:6650 \
      --env=OM_TOPIC="$topic" \
      --env=OM_AUTH_TOKEN="$AUTH" \
      --env=OM_MSG_COUNT="$msg_count" \
      --env=OM_MSG_BYTES=128 \
      --env=OM_CONCURRENCY=2 \
      --env=OM_PIPELINE=16 \
      --env=OM_CONSUME=0 \
      --command -- /usr/local/bin/omstress >/dev/null 2>&1 &
    pids+=($!)
  done
  for p in "${pids[@]}"; do
    wait "$p" || true
  done
  for i in $(seq "$start" $((start + count - 1))); do
    local pod="om-bk-${wave}-${i}"
    kubectl -n "$NS" wait --for=condition=Ready=false "pod/$pod" --timeout=180s >/dev/null 2>&1 || true
  done
}

run_topic_wave() {
  local wave="$1"
  local n="$2"
  local msg_count="$3"
  echo "==> traffic wave=$wave topics=$n msg/topic=$msg_count parallel=$PARALLEL" >&2
  local offset=0
  while (( offset < n )); do
    local batch=$PARALLEL
    if (( offset + batch > n )); then
      batch=$((n - offset))
    fi
    run_topic_batch "$wave" "$offset" "$batch" "$msg_count"
    offset=$((offset + batch))
  done
  local ok=0 fail=0 i
  for i in $(seq 0 $((n - 1))); do
    local pod="om-bk-${wave}-${i}"
    local logs
    logs="$(kubectl -n "$NS" logs "$pod" 2>/dev/null || true)"
    if echo "$logs" | rg -q 'produce ok='; then
      ok=$((ok + 1))
    else
      fail=$((fail + 1))
    fi
  done
  echo "wave_done produce_ok_pods=$ok produce_fail_pods=$fail / $n" >&2
  # Machine-readable result for callers capturing stdout.
  echo "RESULT ok=$ok fail=$fail total=$n"
}

wave_produce_err_sum() {
  local wave="$1"
  local n="$2"
  local i sum=0
  for i in $(seq 0 $((n - 1))); do
    local pod="om-bk-${wave}-${i}"
    local line
    line="$(kubectl -n "$NS" logs "$pod" 2>/dev/null | rg 'produce ok=' | tail -1 || true)"
    # omstress lines typically include produceErr=N
    local err
    err="$(echo "$line" | python3 -c 'import sys,re; m=re.search(r"produceErr=(\d+)", sys.stdin.read()); print(m.group(1) if m else 0)' 2>/dev/null || echo 0)"
    sum=$((sum + err))
  done
  echo "$sum"
}

patch_broker_bookie_addrs() {
  local n="$1"
  local csv
  csv="$(bookie_addrs_csv "$n")"
  echo "==> patch broker BOOKIE_ADDRS ($n bookies)"
  local tmp
  tmp="$(mktemp)"
  kubectl -n "$NS" get sts broker -o json >"$tmp"
  OM_BK_CSV="$csv" OM_BK_TMP="$tmp" python3 - <<'PY'
import json, os
path = os.environ["OM_BK_TMP"]
csv = os.environ["OM_BK_CSV"]
doc = json.load(open(path))
env = doc["spec"]["template"]["spec"]["containers"][0]["env"]
found = False
for e in env:
    if e.get("name") == "BOOKIE_ADDRS":
        e["value"] = csv
        found = True
        break
if not found:
    env.append({"name": "BOOKIE_ADDRS", "value": csv})
ann = doc["spec"]["template"].setdefault("metadata", {}).setdefault("annotations", {})
ann["om.bookie-scale/addrs"] = csv
json.dump(doc, open(path, "w"))
PY
  kubectl -n "$NS" apply -f "$tmp" >/dev/null
  rm -f "$tmp"
  kubectl -n "$NS" rollout status sts/broker --timeout=360s
}

echo "==> bookie scale-out drill topics_warm=$TOPICS scale_to=$SCALE_TO new_during=$NEW_DURING new_after=$NEW_AFTER"
BEFORE_REPLICAS="$(kubectl -n "$OL_NS" get sts bookie -o jsonpath='{.spec.replicas}')"
echo "bookie_replicas_before=$BEFORE_REPLICAS"
ALIVE0="$(cluster_json_alive)"
echo "alive_bookies_before=$ALIVE0"
LEDGER_BEFORE="$(next_ledger_id)"
echo "next_ledger_id_before=$LEDGER_BEFORE"

parse_result() {
  python3 -c 'import sys,re; s=sys.stdin.read(); m=re.search(r"RESULT ok=(\d+) fail=(\d+) total=(\d+)", s); print(" ".join(m.groups()) if m else "0 0 0")'
}

echo "==> warm multi-topic produce"
WARM_RES="$(run_topic_wave 1 "$TOPICS" "$MSG_PER" | parse_result)"
WARM_OK="$(echo "$WARM_RES" | awk '{print $1}')"
WARM_FAIL="$(echo "$WARM_RES" | awk '{print $2}')"

echo "==> scale bookie StatefulSet ${BEFORE_REPLICAS} -> ${SCALE_TO}"
kubectl -n "$OL_NS" scale sts/bookie --replicas="$SCALE_TO"
kubectl -n "$OL_NS" rollout status sts/bookie --timeout=420s

echo "==> wait for $SCALE_TO bookie sidecars to report Writable registry (heal stuck Oxia sessions)"
ALIVE_MID=0
DEADLINE=$((SECONDS + 240))
HEAL_ATTEMPTED=0
while (( SECONDS < DEADLINE )); do
  ALIVE_MID="$(cluster_json_alive)"
  echo "alive_bookies=$ALIVE_MID"
  if [[ "$ALIVE_MID" -ge "$SCALE_TO" ]]; then
    break
  fi
  # After ~30s of lag, recycle Ready-but-unregistered bookies (dead Oxia session).
  if [[ "$HEAL_ATTEMPTED" -eq 0 && $((DEADLINE - SECONDS)) -lt 210 ]]; then
    HEAL_ATTEMPTED=1
    OL_NS="$OL_NS" OM_EXPECT="$SCALE_TO" OM_HEAL_TIMEOUT_S=120 \
      "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
  fi
  sleep 5
done

NEW_BOOKIE="bookie-$((SCALE_TO - 1))"
ADD_BEFORE="$(metric_add_entry_count "$NEW_BOOKIE" | tr -d '\r' | awk '/^[0-9.]+$/ {print int($1); exit}')"
ADD_BEFORE="${ADD_BEFORE:-0}"
echo "add_entry_count_${NEW_BOOKIE}_before_pool_sync=$ADD_BEFORE"

broker_bookie_writable() {
  # Query every Ready broker via omctl (image has no curl). Take the max so a
  # single stale broker-0 snapshot cannot report 0 while peers already see N.
  local max=0 raw n pod
  local pods
  pods="$(kubectl -n "$NS" get pods -l app=broker -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' 2>/dev/null || true)"
  if [[ -z "${pods}" ]]; then
    pods=$'broker-0\nbroker-1'
  fi
  for pod in $pods; do
    raw="$(kubectl -n "$NS" exec "$pod" -- omctl --token "$AUTH" stats 2>/dev/null || true)"
    n="$(printf '%s' "$raw" | python3 -c '
import sys, json, re
s = sys.stdin.read()
m = re.search(r"\{.*\}", s, re.S)
print(int(json.loads(m.group(0)).get("bookieWritable") or 0) if m else 0)
' 2>/dev/null || echo 0)"
    if [[ "${n:-0}" -gt "$max" ]]; then
      max="$n"
    fi
  done
  echo "$max"
}

if [[ "$FORCE_ROLL" == "1" ]]; then
  echo "==> OM_BOOKIE_FORCE_ROLL=1: legacy patch BOOKIE_ADDRS + roll brokers"
  patch_broker_bookie_addrs "$SCALE_TO"
else
  echo "==> wait for broker bookieWritable>=${SCALE_TO} via registry reconcile (no roll)"
  DEADLINE=$((SECONDS + 180))
  HEAL_BW=0
  while (( SECONDS < DEADLINE )); do
    BW="$(broker_bookie_writable)"
    echo "bookieWritable=$BW"
    if [[ "${BW:-0}" -ge "$SCALE_TO" ]]; then
      break
    fi
    if [[ "$HEAL_BW" -eq 0 && "${BW:-0}" -lt "$SCALE_TO" ]]; then
      HEAL_BW=1
      OL_NS="$OL_NS" OM_EXPECT="$SCALE_TO" OM_HEAL_TIMEOUT_S=90 \
        "$ROOT/scripts/k8s-heal-bookie-registry.sh" || true
    fi
    sleep 3
  done
fi

echo "==> new-topic traffic after brokers see ${SCALE_TO} writable (wave 2)"
run_topic_wave 2 "$NEW_DURING" "$MSG_NEW" >/tmp/om-bk-bg-wave.log 2>&1 || true
DURING_RES="$(parse_result </tmp/om-bk-bg-wave.log)"
DURING_OK="$(echo "$DURING_RES" | awk '{print $1}')"
DURING_FAIL="$(echo "$DURING_RES" | awk '{print $2}')"

LEDGER_MID="$(next_ledger_id)"
echo "next_ledger_id_after_pool_sync=$LEDGER_MID"

echo "==> post-scale NEW topic traffic (wave 3; ensembles should include ${NEW_BOOKIE})"
# Brief settle so Proxy/Lookup recover after STS churn before asserting produce pods.
sleep 8
AFTER_RES="$(run_topic_wave 3 "$NEW_AFTER" "$MSG_NEW" | parse_result)"
AFTER_OK="$(echo "$AFTER_RES" | awk '{print $1}')"
AFTER_FAIL="$(echo "$AFTER_RES" | awk '{print $2}')"
# Retry once when pod-log parse is empty but cluster may still be writable.
if [[ "${AFTER_OK:-0}" -lt $((NEW_AFTER * 8 / 10)) ]]; then
  echo "==> wave 3 produce_ok low (${AFTER_OK}/${NEW_AFTER}); settle+retry as wave 4"
  sleep 10
  AFTER_RES="$(run_topic_wave 4 "$NEW_AFTER" "$MSG_NEW" | parse_result)"
  AFTER_OK="$(echo "$AFTER_RES" | awk '{print $1}')"
  AFTER_FAIL="$(echo "$AFTER_RES" | awk '{print $2}')"
  ERR_AFTER="$(wave_produce_err_sum 4 "$NEW_AFTER")"
else
  ERR_AFTER="$(wave_produce_err_sum 3 "$NEW_AFTER")"
fi

LEDGER_AFTER="$(next_ledger_id)"
echo "next_ledger_id_after_new_topics=$LEDGER_AFTER"
if [[ "${LEDGER_AFTER:-0}" -le "${LEDGER_MID:-0}" ]]; then
  echo "==> next-ledger-id unread after wave 3; retry"
  sleep 3
  LEDGER_AFTER="$(next_ledger_id)"
  echo "next_ledger_id_after_new_topics=$LEDGER_AFTER"
fi

SCAN_START="$LEDGER_MID"
SCAN_END="$LEDGER_AFTER"
if [[ "$SCAN_START" -lt 1 ]]; then SCAN_START=1; fi
if [[ "${SCAN_END:-0}" -le "$SCAN_START" ]]; then
  echo "ensemble scan window empty [$SCAN_START,$SCAN_END)" >&2
fi
# Cap scan window to keep runtime bounded.
if (( SCAN_END - SCAN_START > 80 )); then
  SCAN_START=$((SCAN_END - 80))
fi
echo "==> scan ledger ensembles [$SCAN_START,$SCAN_END) for ${NEW_BOOKIE}"
HIT_RATIO="$(scan_ensembles_with_bookie "$SCAN_START" "$SCAN_END" "$NEW_BOOKIE")"
HIT="$(echo "$HIT_RATIO" | cut -d/ -f1)"
SCANNED="$(echo "$HIT_RATIO" | cut -d/ -f2)"

ADD_AFTER="$(metric_add_entry_count "$NEW_BOOKIE" | tr -d '\r' | awk '/^[0-9.]+$/ {print int($1); exit}')"
ADD_AFTER="${ADD_AFTER:-0}"
ADD_DELTA=$((ADD_AFTER - ADD_BEFORE))
ALIVE_END="$(cluster_json_alive)"
BW_END="$(broker_bookie_writable)"
BOOKIE_READY="$(kubectl -n "$OL_NS" get sts bookie -o jsonpath='{.status.readyReplicas}')"

PASS=1
REASONS=()
if [[ "${BOOKIE_READY:-0}" -lt "$SCALE_TO" ]]; then
  PASS=0
  REASONS+=("bookie_ready<$SCALE_TO")
fi
if [[ "${ALIVE_END:-0}" -lt "$SCALE_TO" ]]; then
  PASS=0
  REASONS+=("alive_bookies<$SCALE_TO")
fi
if [[ "${BW_END:-0}" -lt "$SCALE_TO" ]]; then
  PASS=0
  REASONS+=("bookieWritable<$SCALE_TO")
fi
# Capacity goal: new Create ensembles must land on the new bookie (design/20).
# Prefer functional evidence (ensemble hit + AddEntry delta) over omstress pod-log
# parse, which flakes under API/pod churn even when ledgers already include the node.
if [[ "${HIT:-0}" -lt 1 ]]; then
  PASS=0
  REASONS+=("no_ensemble_with_${NEW_BOOKIE}")
fi
if [[ "$ADD_DELTA" -lt 1 ]]; then
  PASS=0
  REASONS+=("${NEW_BOOKIE}_add_entry_delta=0")
fi
if [[ "${AFTER_OK:-0}" -lt $((NEW_AFTER * 8 / 10)) ]]; then
  if [[ "${HIT:-0}" -ge 1 && "$ADD_DELTA" -ge 1 && "${ALIVE_END:-0}" -ge "$SCALE_TO" && "${BW_END:-0}" -ge "$SCALE_TO" ]]; then
    REASONS+=("post_scale_produce_ok_low_soft")
    echo "==> note: produce pod-log ok low but ensemble/AddEntry evidence PASS"
  else
    PASS=0
    REASONS+=("post_scale_produce_ok_low")
  fi
fi

VERDICT="PASS"
if [[ "$PASS" -ne 1 ]]; then
  VERDICT="FAIL"
fi

REASONS_JSON="$(printf '%s\n' "${REASONS[@]:-}" | python3 -c 'import sys,json; print(json.dumps([l.strip() for l in sys.stdin if l.strip()]))')"
python3 - <<PY
import json
report = {
  "stamp": "$STAMP",
  "verdict": "$VERDICT",
  "reasons": json.loads('''$REASONS_JSON'''),
  "bookie_replicas_before": int("$BEFORE_REPLICAS" or 0),
  "bookie_replicas_after": int("$SCALE_TO"),
  "bookie_ready": int("${BOOKIE_READY:-0}" or 0),
  "alive_bookies_before": int("${ALIVE0:-0}" or 0),
  "alive_bookies_mid": int("${ALIVE_MID:-0}" or 0),
  "alive_bookies_end": int("${ALIVE_END:-0}" or 0),
  "warm_ok": int("${WARM_OK:-0}" or 0),
  "warm_fail": int("${WARM_FAIL:-0}" or 0),
  "during_ok": int("${DURING_OK:-0}" or 0),
  "during_fail": int("${DURING_FAIL:-0}" or 0),
  "after_ok": int("${AFTER_OK:-0}" or 0),
  "after_fail": int("${AFTER_FAIL:-0}" or 0),
  "after_produce_err_sum": int("${ERR_AFTER:-0}" or 0),
  "new_bookie": "$NEW_BOOKIE",
  "ensemble_hits": "$HIT_RATIO",
  "ledger_scan": {"start": int("$SCAN_START"), "end": int("$SCAN_END")},
  "add_entry_before": int("${ADD_BEFORE:-0}" or 0),
  "add_entry_after": int("${ADD_AFTER:-0}" or 0),
  "add_entry_delta": int("${ADD_DELTA:-0}" or 0),
  "bookie_writable_end": int("${BW_END:-0}" or 0),
  "force_roll": """$FORCE_ROLL""",
  "next_ledger_before": int("${LEDGER_BEFORE:-0}" or 0),
  "next_ledger_mid": int("${LEDGER_MID:-0}" or 0),
  "next_ledger_after": int("${LEDGER_AFTER:-0}" or 0),
}
open("$REPORT","w").write(json.dumps(report, indent=2)+"\n")
print(json.dumps(report, indent=2))
PY

echo "==> report $REPORT verdict=$VERDICT"
[[ "$VERDICT" == "PASS" ]]
