#!/usr/bin/env bash
# Produce/consume with the official Go SDK while Proxy and Broker roll.
# Apps dial Proxy only. Traffic runs in-cluster so host port-forward is not on the path.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WS="$(cd "$ROOT/.." && pwd)"
NS=open-message
POD=om-roll-recover
TOPIC="public/default/roll-$(date +%s)"
AUTH="${OM_AUTH_TOKEN:-dev-token}"
ROLL_SECONDS="${ROLL_SECONDS:-600}"

export PATH="${HOME}/.local/bin:/usr/local/bin:/opt/homebrew/bin:/usr/local/Cellar/go/1.24.3/libexec/bin:${PATH}"

cleanup() {
  kubectl -n "$NS" delete pod "$POD" --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

pod_counts() {
  kubectl -n "$NS" exec "$POD" -- sh -c "awk '
    /PROGRESS/ || /DONE/ {
      for (i = 1; i <= NF; i++) {
        if (\$i ~ /^produced=/) { split(\$i, a, \"=\"); p = a[2] }
        if (\$i ~ /^consumed=/) { split(\$i, b, \"=\"); c = b[2] }
      }
    }
    END { printf \"%s %s\n\", p+0, c+0 }
  ' /tmp/roll.log"
}

wait_pod_progress() {
  local min_p="$1"
  local min_c="$2"
  local deadline=$((SECONDS + 70))
  while (( SECONDS < deadline )); do
    read -r p c <<<"$(pod_counts)"
    echo "    traffic produced=$p consumed=$c"
    if (( p >= min_p && c >= min_c )); then
      return 0
    fi
    if kubectl -n "$NS" exec "$POD" -- grep -q '^error:' /tmp/roll.log 2>/dev/null; then
      echo "traffic client failed:" >&2
      kubectl -n "$NS" exec "$POD" -- cat /tmp/roll.log >&2 || true
      return 1
    fi
    sleep 2
  done
  echo "traffic did not recover to produced>=$min_p consumed>=$min_c" >&2
  kubectl -n "$NS" exec "$POD" -- cat /tmp/roll.log >&2 || true
  return 1
}

echo "==> require 2 ready Proxy pods"
kubectl -n "$NS" rollout status deploy/proxy --timeout=120s
ready=$(kubectl -n "$NS" get deploy proxy -o jsonpath='{.status.readyReplicas}')
if [[ "${ready:-0}" -lt 2 ]]; then
  echo "proxy readyReplicas=$ready want >=2" >&2
  exit 1
fi

echo "==> build linux Go roll-recover client"
BIN=/tmp/om-roll-recover
(
  cd "$WS/open-message-client-go"
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o "$BIN" ./examples/roll-recover
)

kubectl -n "$NS" delete pod "$POD" --ignore-not-found >/dev/null 2>&1 || true
kubectl -n "$NS" run "$POD" --restart=Never \
  --image=open-message:local --image-pull-policy=Never \
  --command -- sleep "$ROLL_SECONDS"
kubectl -n "$NS" wait --for=condition=Ready "pod/${POD}" --timeout=60s
kubectl -n "$NS" cp "$BIN" "$POD:/tmp/om-roll-recover"
kubectl -n "$NS" exec "$POD" -- chmod +x /tmp/om-roll-recover

echo "==> start in-cluster produce/consume topic=$TOPIC"
kubectl -n "$NS" exec "$POD" -- sh -c "OM_SERVICE_URL=proxy.open-message.svc.cluster.local:6650 OM_TOPIC='$TOPIC' OM_SUB=roll-sub OM_AUTH_TOKEN='$AUTH' ROLL_SECONDS='$ROLL_SECONDS' nohup /tmp/om-roll-recover >/tmp/roll.log 2>&1 &"

echo "==> baseline traffic"
wait_pod_progress 5 5
read -r base_p base_c <<<"$(pod_counts)"
echo "baseline produced=$base_p consumed=$base_c"

echo "==> rolling restart Proxy"
kubectl -n "$NS" rollout restart deploy/proxy
kubectl -n "$NS" rollout status deploy/proxy --timeout=180s
wait_pod_progress $((base_p + 5)) $((base_c + 5))
read -r proxy_p proxy_c <<<"$(pod_counts)"
echo "after proxy roll produced=$proxy_p consumed=$proxy_c"

echo "==> rolling restart Broker"
kubectl -n "$NS" rollout restart statefulset/broker
kubectl -n "$NS" rollout status statefulset/broker --timeout=240s
wait_pod_progress $((proxy_p + 5)) $((proxy_c + 5))
read -r broker_p broker_c <<<"$(pod_counts)"
echo "after broker roll produced=$broker_p consumed=$broker_c"

if kubectl -n "$NS" exec "$POD" -- grep -q '^error:' /tmp/roll.log 2>/dev/null; then
  echo "roll-recover: FAIL" >&2
  kubectl -n "$NS" exec "$POD" -- cat /tmp/roll.log >&2
  exit 1
fi

echo "roll-recover: PASS"
