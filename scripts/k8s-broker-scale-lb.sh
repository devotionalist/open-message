#!/usr/bin/env bash
# Broker scale-out load-balance drill under multi-topic traffic (design/05).
#
# Warm NUM_BUNDLES ownership ranges with many topics, snapshot owned counts,
# scale the broker StatefulSet, keep produce traffic going, and wait for
# semi-auto unload to spread bundles onto the new broker.
#
# Env:
#   OM_NS                 k8s namespace (default open-message)
#   OM_AUTH_TOKEN         admin/produce token (default dev-token)
#   OM_TOPICS             distinct topics to warm (default 32)
#   OM_MSG_PER_TOPIC      produce count per topic (default 400)
#   OM_SCALE_TO           broker replicas after scale (default 3)
#   OM_WAIT_SECS          max seconds to wait for rebalance (default 180)
#   OM_OUT_DIR            report dir (default tmp/ops-records)
#   OM_TRAFFIC_PARALLEL   concurrent omstress pods (default 8)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

NS="${OM_NS:-open-message}"
AUTH="${OM_AUTH_TOKEN:-dev-token}"
export OM_AUTH_TOKEN="$AUTH"
TOPICS="${OM_TOPICS:-32}"
MSG_PER="${OM_MSG_PER_TOPIC:-400}"
SCALE_TO="${OM_SCALE_TO:-3}"
WAIT_SECS="${OM_WAIT_SECS:-180}"
PARALLEL="${OM_TRAFFIC_PARALLEL:-8}"
STAMP="$(date +%Y%m%d-%H%M%S)"
OUT_DIR="${OM_OUT_DIR:-$ROOT/tmp/ops-records}"
REPORT="$OUT_DIR/broker-scale-lb-${STAMP}.json"
mkdir -p "$OUT_DIR"

PREFIX="public/default/lb-${STAMP}"
# Pre-picked short names that hash across all 4 default bundles (FNV-1a).
# Combined with PREFIX index topics to raise multi-topic density per bundle.
BUNDLE_SEED_TOPICS=(lb-0 lb-10 lb-30 lb-130)
ADMIN_PORTS=()
PF_PIDS=()

cleanup_pf() {
  for p in "${PF_PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done
  PF_PIDS=()
  ADMIN_PORTS=()
}

cleanup_traffic() {
  kubectl -n "$NS" delete pod -l app=om-lb-traffic --wait=false --ignore-not-found >/dev/null 2>&1 || true
}

cleanup() {
  cleanup_pf
  cleanup_traffic
}
trap cleanup EXIT

start_admin_pf() {
  cleanup_pf
  local i=0
  local pod
  while IFS= read -r pod; do
    [[ -z "$pod" ]] && continue
    local port=$((19080 + i))
    kubectl -n "$NS" port-forward "pod/$pod" "${port}:8080" >/tmp/om-lb-pf-${pod}.log 2>&1 &
    PF_PIDS+=($!)
    ADMIN_PORTS+=("$port")
    i=$((i + 1))
  done < <(kubectl -n "$NS" get pods -l app=broker --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
  sleep 2
  if [[ ${#ADMIN_PORTS[@]} -eq 0 ]]; then
    echo "no running broker pods for admin port-forward" >&2
    exit 1
  fi
}

auth_curl() {
  curl -fsS -H "Authorization: Bearer ${AUTH}" "$@"
}

snapshot_stats() {
  local tmp
  tmp="$(mktemp)"
  local p
  for p in "${ADMIN_PORTS[@]}"; do
    if ! auth_curl "http://127.0.0.1:${p}/admin/v1/stats" >>"$tmp"; then
      echo "{\"error\":\"stats fetch failed\",\"port\":$p}" >>"$tmp"
    fi
    echo >>"$tmp"
  done
  OM_LB_SNAP_FILE="$tmp" python3 -c '
import json, os
path = os.environ["OM_LB_SNAP_FILE"]
rows = []
with open(path) as f:
    for line in f:
        line = line.strip()
        if line:
            rows.append(json.loads(line))
rows.sort(key=lambda x: x.get("brokerId", ""))
print(json.dumps(rows))
'
  rm -f "$tmp"
}

snapshot_brokers() {
  auth_curl "http://127.0.0.1:${ADMIN_PORTS[0]}/admin/v1/brokers"
}

snapshot_alerts() {
  local tmp
  tmp="$(mktemp)"
  local p
  for p in "${ADMIN_PORTS[@]}"; do
    if ! auth_curl "http://127.0.0.1:${p}/admin/v1/load/alerts" >>"$tmp"; then
      echo '[]' >>"$tmp"
    fi
    echo >>"$tmp"
  done
  OM_LB_SNAP_FILE="$tmp" python3 -c '
import json, os
path = os.environ["OM_LB_SNAP_FILE"]
out = []
with open(path) as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        body = json.loads(line)
        if isinstance(body, list):
            out.extend(body)
        elif isinstance(body, dict):
            out.extend(body.get("alerts") or body.get("items") or [body])
print(json.dumps(out))
'
  rm -f "$tmp"
}

owned_summary() {
  # Read JSON from stdin into an env var (avoid nested f-string quoting in bash -c).
  OM_LB_ROWS="$(cat)" python3 - <<'PY'
import json, os
rows = json.loads(os.environ["OM_LB_ROWS"])
parts = [
    "%s owned=%s topics=%s status=%s"
    % (r.get("brokerId"), r.get("owned"), r.get("topics"), r.get("status"))
    for r in rows
]
print(" | ".join(parts))
owns = [int(r.get("owned") or 0) for r in rows]
print(
    "owned_list="
    + ",".join(map(str, owns))
    + " sum=%d min=%d max=%d"
    % (sum(owns), min(owns) if owns else 0, max(owns) if owns else 0)
)
PY
}

is_balanced() {
  # Balanced when every Serving broker owns a bundle (once enough bundles exist)
  # and owned counts differ by at most 1.
  OM_LB_ROWS="$(cat)" python3 -c "import json,os,sys; rows=json.loads(os.environ['OM_LB_ROWS']); serving=[r for r in rows if r.get('status')=='Serving']; owns=[int(r.get('owned') or 0) for r in serving]; n=len(serving); total=sum(owns); ok=n>=2 and total>=1 and max(owns)-min(owns)<=1 and (min(owns)>=1 if total>=n else True); sys.exit(0 if ok else 1)"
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
    local pod="om-lb-${wave}-${i}"
    kubectl -n "$NS" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true
    kubectl -n "$NS" run "$pod" --restart=Never \
      --labels=app=om-lb-traffic,wave="${wave}" \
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
  # Wait for pods to finish (Succeeded/Failed)
  for i in $(seq "$start" $((start + count - 1))); do
    local pod="om-lb-${wave}-${i}"
    kubectl -n "$NS" wait --for=condition=Ready=false "pod/$pod" --timeout=180s >/dev/null 2>&1 || true
  done
}

run_seed_topics() {
  local wave="$1"
  local msg_count="$2"
  echo "==> seed topics covering all default bundles (wave=$wave)"
  local i=0
  local t
  for t in "${BUNDLE_SEED_TOPICS[@]}"; do
    local topic="public/default/${t}-${STAMP}"
    local pod="om-lb-seed-${wave}-${i}"
    kubectl -n "$NS" delete pod "$pod" --ignore-not-found --wait=false >/dev/null 2>&1 || true
    kubectl -n "$NS" run "$pod" --restart=Never \
      --labels=app=om-lb-traffic,wave="seed-${wave}" \
      --image=open-message:local --image-pull-policy=Never \
      --env=OM_SERVICE_URL=proxy.open-message.svc.cluster.local:6650 \
      --env=OM_TOPIC="$topic" \
      --env=OM_AUTH_TOKEN="$AUTH" \
      --env=OM_MSG_COUNT="$msg_count" \
      --env=OM_MSG_BYTES=128 \
      --env=OM_CONCURRENCY=2 \
      --env=OM_PIPELINE=16 \
      --env=OM_CONSUME=0 \
      --command -- /usr/local/bin/omstress >/dev/null 2>&1 || true
    i=$((i + 1))
  done
  i=0
  for t in "${BUNDLE_SEED_TOPICS[@]}"; do
    local pod="om-lb-seed-${wave}-${i}"
    # Prefer terminal phases without waiting 180s on Succeeded when already Failed.
    local deadline=$((SECONDS + 180))
    while (( SECONDS < deadline )); do
      local phase
      phase="$(kubectl -n "$NS" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || echo Missing)"
      case "$phase" in
        Succeeded|Failed|Missing) break ;;
      esac
      sleep 2
    done
    i=$((i + 1))
  done
}

run_topic_wave() {
  local wave="$1"
  local n="$2"
  local msg_count="$3"
  echo "==> traffic wave=$wave topics=$n msg/topic=$msg_count parallel=$PARALLEL"
  local offset=0
  while (( offset < n )); do
    local batch=$PARALLEL
    if (( offset + batch > n )); then
      batch=$((n - offset))
    fi
    run_topic_batch "$wave" "$offset" "$batch" "$msg_count"
    offset=$((offset + batch))
  done
  local ok=0
  local i
  for i in $(seq 0 $((n - 1))); do
    local pod="om-lb-${wave}-${i}"
    if kubectl -n "$NS" logs "$pod" 2>/dev/null | rg -q 'produce ok='; then
      ok=$((ok + 1))
    fi
  done
  echo "wave_done produce_ok_pods=$ok / $n"
}

echo "==> broker scale-out LB drill topics=$TOPICS scale_to=$SCALE_TO"
BEFORE_REPLICAS="$(kubectl -n "$NS" get sts broker -o jsonpath='{.spec.replicas}')"
echo "replicas_before=$BEFORE_REPLICAS"

start_admin_pf
echo "==> stats before warm"
SNAP0="$(snapshot_stats)"
echo "$SNAP0" | owned_summary

# First light all bundle ranges, then pile multi-topic density on top.
run_seed_topics 1 "$MSG_PER"
run_topic_wave 1 "$TOPICS" "$MSG_PER"
sleep 3
start_admin_pf
echo "==> stats after warm (before scale)"
SNAP_BEFORE="$(snapshot_stats)"
echo "$SNAP_BEFORE" | owned_summary
ALERTS_BEFORE="$(snapshot_alerts)"
OWNED_SUM_BEFORE="$(python3 -c "import json,sys; print(sum(int(r.get('owned') or 0) for r in json.loads(sys.argv[1])))" "$SNAP_BEFORE")"
echo "owned_sum_before_scale=$OWNED_SUM_BEFORE (expect 4 with default NUM_BUNDLES)"

echo "==> background trickle during scale (wave 2)"
(
  run_seed_topics 2 80 || true
  run_topic_wave 2 "$TOPICS" 150 || true
) >/tmp/om-lb-bg-wave.log 2>&1 &
BG_PID=$!

echo "==> scale broker StatefulSet ${BEFORE_REPLICAS} -> ${SCALE_TO}"
kubectl -n "$NS" scale sts/broker --replicas="$SCALE_TO"
kubectl -n "$NS" rollout status sts/broker --timeout=300s

start_admin_pf
echo "==> wait for Serving=$SCALE_TO and balanced ownership (max ${WAIT_SECS}s)"
BALANCED=0
SNAP_AFTER="[]"
DEADLINE=$((SECONDS + WAIT_SECS))
while (( SECONDS < DEADLINE )); do
  SNAP_AFTER="$(snapshot_stats)"
  echo -n "  poll: "
  echo "$SNAP_AFTER" | owned_summary | head -1
  SERVING="$(echo "$SNAP_AFTER" | python3 -c 'import json,sys; print(sum(1 for r in json.load(sys.stdin) if r.get("status")=="Serving"))')"
  if [[ "$SERVING" -ge "$SCALE_TO" ]] && echo "$SNAP_AFTER" | is_balanced; then
    BALANCED=1
    break
  fi
  sleep 5
done

wait "$BG_PID" 2>/dev/null || true
start_admin_pf
SNAP_AFTER="$(snapshot_stats)"
ALERTS_AFTER="$(snapshot_alerts)"
BROKERS_AFTER="$(snapshot_brokers)"

WORKDIR="$(mktemp -d)"
printf '%s' "$SNAP0" >"$WORKDIR/snap0.json"
printf '%s' "$SNAP_BEFORE" >"$WORKDIR/snap_before.json"
printf '%s' "$SNAP_AFTER" >"$WORKDIR/snap_after.json"
printf '%s' "$ALERTS_BEFORE" >"$WORKDIR/alerts_before.json"
printf '%s' "$ALERTS_AFTER" >"$WORKDIR/alerts_after.json"
printf '%s' "$BROKERS_AFTER" >"$WORKDIR/brokers_after.json"
OM_LB_WORKDIR="$WORKDIR" OM_LB_REPORT="$REPORT" \
OM_LB_STAMP="$STAMP" OM_LB_TOPICS="$TOPICS" OM_LB_MSG="$MSG_PER" \
OM_LB_BEFORE_REPLICAS="$BEFORE_REPLICAS" OM_LB_SCALE_TO="$SCALE_TO" \
OM_LB_BALANCED="$BALANCED" python3 -c '
import json, os
w = os.environ["OM_LB_WORKDIR"]
def load(name):
    with open(os.path.join(w, name)) as f:
        return json.load(f)
report = {
  "stamp": os.environ["OM_LB_STAMP"],
  "topics": int(os.environ["OM_LB_TOPICS"]),
  "msg_per_topic": int(os.environ["OM_LB_MSG"]),
  "replicas_before": int(os.environ["OM_LB_BEFORE_REPLICAS"]),
  "replicas_after": int(os.environ["OM_LB_SCALE_TO"]),
  "balanced": bool(int(os.environ["OM_LB_BALANCED"])),
  "stats_before_warm": load("snap0.json"),
  "stats_before_scale": load("snap_before.json"),
  "stats_after": load("snap_after.json"),
  "alerts_before": load("alerts_before.json"),
  "alerts_after": load("alerts_after.json"),
  "brokers_after": load("brokers_after.json"),
}
path = os.environ["OM_LB_REPORT"]
with open(path, "w") as f:
    json.dump(report, f, indent=2)
print("report", path)
print(json.dumps({
  "balanced": report["balanced"],
  "owned_before_scale": [(r.get("brokerId"), r.get("owned"), r.get("topics")) for r in report["stats_before_scale"]],
  "owned_after": [(r.get("brokerId"), r.get("owned"), r.get("topics")) for r in report["stats_after"]],
  "rebalance_alerts": [a for a in report["alerts_after"] if "unload" in str(a).lower() or "rebalance" in str(a).lower()],
}, indent=2))
'
rm -rf "$WORKDIR"

if [[ "$BALANCED" -ne 1 ]]; then
  echo "FAIL: ownership did not balance within ${WAIT_SECS}s"
  echo "$SNAP_AFTER" | owned_summary || true
  kubectl -n "$NS" logs broker-0 --tail=30 2>&1 | rg -i 'rebalance|unload|semi-auto' || true
  kubectl -n "$NS" logs broker-1 --tail=30 2>&1 | rg -i 'rebalance|unload|semi-auto' || true
  exit 1
fi
echo "PASS: broker scale-out load balance looks healthy"
exit 0
