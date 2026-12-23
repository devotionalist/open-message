#!/usr/bin/env bash
set -euo pipefail
# colima often lives under ~/.local/bin (not always on non-interactive PATH).
export PATH="${HOME}/.local/bin:/usr/local/bin:/opt/homebrew/bin:${PATH}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PARENT="$(cd "$ROOT/.." && pwd)"
cd "$ROOT"

# Colima Docker cannot see macOS /tmp; keep the build context under the repo.
CTX="${OM_DOCKER_CTX:-$ROOT/tmp/om-docker-ctx-$$}"
cleanup() { rm -rf "$CTX"; }
trap cleanup EXIT

echo "==> stage docker context at $CTX"
mkdir -p "$CTX/open-message" "$CTX/open-ledger-client-rust"
rsync -a --delete \
  --exclude target --exclude .build --exclude .git --exclude tmp \
  "$ROOT/" "$CTX/open-message/"
rsync -a --delete \
  --exclude target --exclude .git \
  "$PARENT/open-ledger-client-rust/" "$CTX/open-ledger-client-rust/"

echo "==> docker image open-message:local (Rust + open-ledger-client-rust)"
docker build -f "$CTX/open-message/Dockerfile" -t open-message:local "$CTX"
echo "==> import into k3s (colima)"
docker save open-message:local | colima ssh -- sudo k3s ctr images import -

echo "==> apply Oxia HA + Bookie into namespace open-message"
# Use OM vendored manifests so a sibling standalone Oxia overlay cannot
# overwrite the 3-server Meta cluster.
OXIA_REBUILT=0
if kubectl -n open-message get sts oxia >/dev/null 2>&1; then
  if kubectl -n open-message get sts oxia -o jsonpath='{.spec.template.spec.containers[0].args}' | grep -q standalone; then
    echo "==> replace standalone Oxia with coordinator + 3 servers (Meta PVC rebuilt)"
    kubectl -n open-message delete sts oxia --wait=true --timeout=120s
    kubectl -n open-message delete pvc data-oxia-0 --ignore-not-found --wait=true
    OXIA_REBUILT=1
  fi
fi
kubectl apply -k "$ROOT/deploy/local-ol"
kubectl -n open-message rollout status deploy/oxia-coordinator --timeout=180s
kubectl -n open-message rollout status statefulset/oxia --timeout=240s
if [[ "$OXIA_REBUILT" == "1" ]]; then
  echo "==> Meta rebuilt; restart Bookie to re-register"
  kubectl -n open-message rollout restart statefulset/bookie
fi
kubectl -n open-message rollout status statefulset/bookie --timeout=240s
# Older OM deploys kept Oxia/Bookie in open-ledger. Overlay apply does not
# delete that live namespace, so drop it after workloads run in open-message.
if kubectl get ns open-ledger >/dev/null 2>&1; then
  echo "==> delete leftover namespace open-ledger"
  kubectl delete ns open-ledger --wait=true --timeout=180s
fi

echo "==> apply manifests"
kubectl apply -k "$ROOT/deploy/k8s"
kubectl -n open-message delete deploy,svc metakv console --ignore-not-found
# Same tag `open-message:local` needs an explicit restart to pick up the new digest.
kubectl -n open-message rollout restart statefulset/broker
kubectl -n open-message rollout restart deploy/proxy
kubectl -n open-message rollout status statefulset/broker --timeout=240s
kubectl -n open-message rollout status deploy/proxy --timeout=180s
kubectl -n open-message get pods -o wide
echo "ready"
