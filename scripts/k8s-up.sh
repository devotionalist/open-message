#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PARENT="$(cd "$ROOT/.." && pwd)"
cd "$ROOT"

CTX="${OM_DOCKER_CTX:-/tmp/om-docker-ctx-$$}"
cleanup() { rm -rf "$CTX"; }
trap cleanup EXIT

echo "==> stage docker context at $CTX"
mkdir -p "$CTX/open-message" "$CTX/open-ledger-client-rust" "$CTX/open-ledger/crates/open-ledger-wire"
rsync -a --delete \
  --exclude target --exclude .build --exclude .git --exclude tmp \
  --exclude node_modules --exclude web/console/dist \
  "$ROOT/" "$CTX/open-message/"
rsync -a --delete \
  --exclude target --exclude .git \
  "$PARENT/open-ledger-client-rust/" "$CTX/open-ledger-client-rust/"
rsync -a --delete \
  --exclude target --exclude .git \
  "$PARENT/open-ledger/crates/open-ledger-wire/" "$CTX/open-ledger/crates/open-ledger-wire/"

echo "==> docker image open-message:local (Rust + open-ledger-client-rust + open-ledger-wire)"
docker build -f "$CTX/open-message/Dockerfile" -t open-message:local "$CTX"
echo "==> import into k3s (colima)"
docker save open-message:local | colima ssh -- sudo k3s ctr images import -

echo "==> apply manifests"
kubectl apply -k "$ROOT/deploy/k8s"
kubectl -n open-message delete deploy,svc metakv --ignore-not-found
# Same tag `open-message:local` needs an explicit restart to pick up the new digest.
kubectl -n open-message rollout restart statefulset/broker
kubectl -n open-message rollout restart deploy/proxy
kubectl -n open-message rollout restart deploy/console
kubectl -n open-message rollout status statefulset/broker --timeout=240s
kubectl -n open-message rollout status deploy/proxy --timeout=180s
kubectl -n open-message rollout status deploy/console --timeout=180s
kubectl -n open-message get pods -o wide
echo "ready"
echo "console UI: kubectl -n open-message port-forward svc/console 8090:8090"
