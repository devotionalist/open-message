#!/usr/bin/env bash
# Full flow: produce → wipe one bookie disk → wait AR enqueue/repair → verify refill + consume.
# Prefers wiping a non-leader bookie so Auditor edge detection fires; holds the pod down
# until under-replicated tasks are enqueued, then allows Ready for repair-in-place.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
NS_OM=open-message
NS_OL=open-message
AUTH="${OM_AUTH_TOKEN:-dev-token}"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OM_OUT_DIR:-$ROOT/tmp/ops-records}"
REPORT="$OUT_DIR/bookie-ar-flow-${STAMP}.md"
MSG_COUNT="${OM_MSG_COUNT:-60}"
TOPIC="public/default/ar-flow-${STAMP}"
PROXY_PORT="${OM_PROXY_PORT:-16660}"
B0_PORT="${OM_B0_PORT:-16661}"
B1_PORT="${OM_B1_PORT:-16662}"
CURL_POD="ar-flow-curl"
mkdir -p "$OUT_DIR"

PIDS=()
cleanup() {
  if declare -F netem_clear >/dev/null 2>&1; then
    netem_clear "$NS_OL" "${VICTIM:-bookie-1}" 2>/dev/null || true
  fi
  for p in "${PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done
  kubectl -n "$NS_OL" delete pod "$CURL_POD" --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

log() { echo "$1" | tee -a "$REPORT"; }
section() { log ""; log "## $1"; log ""; }

echo "# Bookie AR flow ${STAMP}" >"$REPORT"
log "Topic: \`$TOPIC\`  msgs=$MSG_COUNT"
log ""

ensure_curl_pod() {
  if kubectl -n "$NS_OL" get pod "$CURL_POD" >/dev/null 2>&1; then
    return 0
  fi
  kubectl -n "$NS_OL" run "$CURL_POD" --restart=Never --image=curlimages/curl:8.5.0 \
    --command -- sleep 3600 >/dev/null
  kubectl -n "$NS_OL" wait --for=condition=Ready "pod/${CURL_POD}" --timeout=120s >/dev/null
}

ar_curl() {
  local bookie="$1" path="$2"
  ensure_curl_pod
  kubectl -n "$NS_OL" exec "$CURL_POD" -- \
    curl -sfS --max-time 8 \
    "http://${bookie}.bookie.${NS_OL}.svc.cluster.local:3183${path}" 2>/dev/null \
    | tr -d '\r'
}

ar_metric() {
  local bookie="$1" name="$2"
  local raw
  raw=$(ar_curl "$bookie" /metrics 2>/dev/null || true)
  printf '%s\n' "$raw" | awk -v n="$name" '
    $1 == n { print $2+0; found=1; exit }
    END { if (!found) print 0 }
  '
}

ar_status_json() {
  ar_curl "$1" /api/v1/status 2>/dev/null || echo '{}'
}

leader_bookie() {
  for i in 0 1 2; do
    local j
    j=$(ar_status_json "bookie-$i" || true)
    if echo "$j" | grep -q '"auditor_leader":true'; then
      echo "bookie-$i"
      return 0
    fi
  done
  echo ""
}

pick_victim() {
  local leader="$1"
  for i in 0 1 2; do
    local id="bookie-$i"
    if [[ "$id" != "$leader" ]]; then
      echo "$id"
      return 0
    fi
  done
  echo "bookie-1"
}

pvc_host_path() {
  local pod="$1"
  local pvc="data-${pod}"
  local vol
  vol=$(kubectl -n "$NS_OL" get pvc "$pvc" -o jsonpath='{.spec.volumeName}')
  colima ssh -- sudo find /var/lib/rancher/k3s/storage -maxdepth 1 -type d -name "${vol}_*" 2>/dev/null | head -1
}

bookie_ledger_dirs() {
  local pod="$1"
  local path
  path=$(pvc_host_path "$pod")
  if [[ -z "$path" ]]; then
    echo 0
    return
  fi
  colima ssh -- sudo sh -c "ls -1 '${path}/ledgers' 2>/dev/null | wc -l" | tr -d '[:space:]'
}

wipe_bookie_pvc() {
  local pod="$1"
  local path
  path=$(pvc_host_path "$pod")
  if [[ -z "$path" ]]; then
    echo "PVC host path not found for $pod" >&2
    return 1
  fi
  echo "wiping $path"
  colima ssh -- sudo sh -c "rm -rf '${path}'/* '${path}'/.[!.]* '${path}'/..?* 2>/dev/null; du -sh '${path}'; ls '${path}' 2>/dev/null || true"
}

sum_metric_alive() {
  # Sum metric across currently Ready bookie pods (skip down victims).
  local name="$1" total=0 v
  for i in 0 1 2; do
    if ! kubectl -n "$NS_OL" get pod "bookie-$i" -o jsonpath='{.status.containerStatuses[?(@.name=="autorecovery")].ready}' 2>/dev/null | grep -q true; then
      continue
    fi
    v=$(ar_metric "bookie-$i" "$name" || echo 0)
    total=$(awk -v a="$total" -v b="${v:-0}" 'BEGIN{printf "%.0f", a+b}')
  done
  echo "$total"
}

echo "==> build omscenario"
cargo build --release -p omscenario

echo "==> port-forward proxy + brokers"
kubectl -n "$NS_OM" port-forward svc/proxy "${PROXY_PORT}:6650" >/tmp/om-ar-pf-proxy.log 2>&1 &
PIDS+=($!)
kubectl -n "$NS_OM" port-forward pod/broker-0 "${B0_PORT}:6650" >/tmp/om-ar-pf-b0.log 2>&1 &
PIDS+=($!)
kubectl -n "$NS_OM" port-forward pod/broker-1 "${B1_PORT}:6650" >/tmp/om-ar-pf-b1.log 2>&1 &
PIDS+=($!)
for port in "$PROXY_PORT" "$B0_PORT" "$B1_PORT"; do
  for _ in $(seq 1 40); do
    if nc -z 127.0.0.1 "$port" 2>/dev/null; then break; fi
    sleep 0.25
  done
done
sleep 1
ensure_curl_pod

section "0. Baseline AR"
LEADER_BEFORE=$(leader_bookie)
ENQ_BEFORE=$(sum_metric_alive openledger_ar_tasks_enqueued_total)
COPY_BEFORE=$(sum_metric_alive openledger_ar_copy_entries_total)
DONE_BEFORE=$(sum_metric_alive openledger_ar_tasks_completed_total)
VICTIM=$(pick_victim "$LEADER_BEFORE")
LEDGERS_BEFORE=$(bookie_ledger_dirs "$VICTIM")
log "| check | value |"
log "|---|---|"
log "| auditor leader | \`$LEADER_BEFORE\` |"
log "| wipe victim | \`$VICTIM\` |"
log "| enqueued total | $ENQ_BEFORE |"
log "| copy_entries total | $COPY_BEFORE |"
log "| completed total | $DONE_BEFORE |"
log "| victim ledger dirs | $LEDGERS_BEFORE |"

if [[ -z "$LEADER_BEFORE" ]]; then
  log ""
  log "**FAIL**: no auditor leader before fault"
  exit 1
fi

OWNER_MAP="proxy=127.0.0.1:${PROXY_PORT},broker-0=127.0.0.1:${B0_PORT},broker-1=127.0.0.1:${B1_PORT}"

section "1. Produce"
set +e
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$OWNER_MAP" \
OM_AUTH_TOKEN="$AUTH" \
OM_TOPIC="$TOPIC" \
OM_MSG_COUNT="$MSG_COUNT" \
OM_SCENARIO=P-ONLY \
  ./target/release/omscenario 2>&1 | tee /tmp/om-ar-produce.out
PROD_RC=${PIPESTATUS[0]}
set -e
log '```'
log "$(tail -40 /tmp/om-ar-produce.out)"
log '```'
if [[ "$PROD_RC" -ne 0 ]]; then
  log "**FAIL**: produce scenario rc=$PROD_RC"
  exit 1
fi
LEDGERS_AFTER_PROD=$(bookie_ledger_dirs "$VICTIM")
log "victim ledger dirs after produce: $LEDGERS_AFTER_PROD"

OL_ROOT="${OL_ROOT:-$ROOT/../open-ledger}"
# shellcheck source=/dev/null
source "$OL_ROOT/scripts/lib/k8s-netem.sh"

section "2. Partition ${VICTIM} (drop eth0 → registry expires) then wipe"
# Keep the pod process up but cut Oxia/registry heartbeats so Auditor sees a true
# loss. Rapid delete/recreate would re-register before the next auditor scan.
netem_apply_partition "$NS_OL" "$VICTIM"

ENQ_DURING=$ENQ_BEFORE
LEADER_DURING=""
HOLD_ROUNDS=36
for t in $(seq 1 "$HOLD_ROUNDS"); do
  LEADER_DURING=$(leader_bookie)
  ENQ_DURING=$(sum_metric_alive openledger_ar_tasks_enqueued_total)
  echo "partition t=${t} leader=$LEADER_DURING enq=$ENQ_DURING"
  if [[ -n "$LEADER_DURING" && "$ENQ_DURING" -gt "$ENQ_BEFORE" ]]; then
    break
  fi
  sleep 5
done

log "| check | value |"
log "|---|---|"
log "| leader during outage | \`$LEADER_DURING\` |"
log "| enqueued | $ENQ_BEFORE → $ENQ_DURING |"
ENQ_OK=0
if [[ "$ENQ_DURING" -gt "$ENQ_BEFORE" ]]; then ENQ_OK=1; fi
if [[ "$ENQ_OK" -eq 1 ]]; then
  log "| enqueue observed | **PASS** |"
else
  log "| enqueue observed | **FAIL** |"
fi

section "3. Wipe disk + recreate ${VICTIM} for repair-in-place"
netem_clear "$NS_OL" "$VICTIM" || true
kubectl -n "$NS_OL" delete pod "$VICTIM" --grace-period=0 --force --wait=false
for _ in $(seq 1 60); do
  phase=$(kubectl -n "$NS_OL" get pod "$VICTIM" -o jsonpath='{.status.phase}' 2>/dev/null || echo Gone)
  [[ "$phase" != "Running" ]] && break
  sleep 1
done
sleep 2
wipe_bookie_pvc "$VICTIM"
kubectl -n "$NS_OL" wait --for=condition=ready "pod/${VICTIM}" --timeout=240s || true
sleep 5
LEDGERS_EMPTY=$(bookie_ledger_dirs "$VICTIM")
log "victim ledger dirs just after Ready: $LEDGERS_EMPTY"
# Counters reset on pod recreate — baseline from the new victim process.
COPY_BASE=$(ar_metric "$VICTIM" openledger_ar_copy_entries_total)
DONE_BASE=$(ar_metric "$VICTIM" openledger_ar_tasks_completed_total)

COPY_AFTER=$COPY_BASE
DONE_AFTER=$DONE_BASE
LEDGERS_REPAIRED=$LEDGERS_EMPTY
for t in $(seq 1 60); do
  COPY_AFTER=$(ar_metric "$VICTIM" openledger_ar_copy_entries_total)
  DONE_AFTER=$(ar_metric "$VICTIM" openledger_ar_tasks_completed_total)
  LEDGERS_REPAIRED=$(bookie_ledger_dirs "$VICTIM")
  echo "repair t=${t} copy=$COPY_AFTER done=$DONE_AFTER ledgers=$LEDGERS_REPAIRED"
  if [[ "$COPY_AFTER" -gt "$COPY_BASE" && "$LEDGERS_REPAIRED" -gt 0 ]]; then
    break
  fi
  sleep 5
done
log "| check | value |"
log "|---|---|"
log "| victim copy_entries | $COPY_BASE → $COPY_AFTER |"
log "| victim completed | $DONE_BASE → $DONE_AFTER |"
log "| victim ledger dirs | $LEDGERS_EMPTY → $LEDGERS_REPAIRED |"
COPY_OK=0
[[ "$COPY_AFTER" -gt "$COPY_BASE" ]] && COPY_OK=1
REPAIR_OK=0
[[ "$LEDGERS_REPAIRED" -gt 0 ]] && REPAIR_OK=1
if [[ "$COPY_OK" -eq 1 ]]; then log "| AR copy | **PASS** |"; else log "| AR copy | **FAIL** |"; fi
if [[ "$REPAIR_OK" -eq 1 ]]; then log "| disk refill | **PASS** |"; else log "| disk refill | **FAIL** |"; fi

section "4. Consume pre-fault messages"
set +e
OM_SERVICE_URL="127.0.0.1:${PROXY_PORT}" \
OM_OWNER_MAP="$OWNER_MAP" \
OM_AUTH_TOKEN="$AUTH" \
OM_TOPIC="$TOPIC" \
OM_MSG_COUNT="$MSG_COUNT" \
OM_SCENARIO=C-ONLY \
  ./target/release/omscenario 2>&1 | tee /tmp/om-ar-consume.out
CONS_RC=${PIPESTATUS[0]}
set -e
log '```'
log "$(tail -40 /tmp/om-ar-consume.out)"
log '```'
CONS_OK=0
[[ "$CONS_RC" -eq 0 ]] && CONS_OK=1
if [[ "$CONS_OK" -eq 1 ]]; then log "consume: **PASS**"; else log "consume: **FAIL** rc=$CONS_RC"; fi

section "Verdict"
PASS_ALL=0
if [[ "$ENQ_OK" -eq 1 && "$COPY_OK" -eq 1 && "$REPAIR_OK" -eq 1 && "$CONS_OK" -eq 1 ]]; then
  PASS_ALL=1
fi
if [[ "$PASS_ALL" -eq 1 ]]; then
  log "**PASS**: wipe recovery enqueued, copied, refilled victim, consume OK"
  echo "REPORT=$REPORT"
  exit 0
fi
log "**FAIL**: see checks above"
echo "REPORT=$REPORT"
exit 1
