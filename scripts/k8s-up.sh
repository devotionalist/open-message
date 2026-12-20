#!/usr/bin/env bash
set -euo pipefail
# colima often lives under ~/.local/bin (not always on non-interactive PATH).
export PATH="${HOME}/.local/bin:/usr/local/bin:/opt/homebrew/bin:${PATH}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PARENT="$(cd "$ROOT/.." && pwd)"
cd "$ROOT"

CTX="${OM_DOCKER_CTX:-/tmp/om-docker-ctx-$$}"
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

echo "==> apply open-ledger into namespace open-message"
if [[ -d "$PARENT/open-ledger/deploy/overlays/open-message" ]]; then
  kubectl apply -k "$PARENT/open-ledger/deploy/overlays/open-message"
  kubectl -n open-message rollout status statefulset/oxia --timeout=180s
  kubectl -n open-message rollout status statefulset/bookie --timeout=240s
  # Older OM deploys kept Oxia/Bookie in open-ledger. Overlay apply does not
  # delete that live namespace, so drop it after workloads run in open-message.
  if kubectl get ns open-ledger >/dev/null 2>&1; then
    echo "==> delete leftover namespace open-ledger"
    kubectl delete ns open-ledger --wait=true --timeout=180s
  fi
else
  echo "skip OL overlay: $PARENT/open-ledger/deploy/overlays/open-message missing" >&2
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
