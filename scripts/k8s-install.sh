#!/usr/bin/env bash
# One-click install of the open-message cluster from Docker Hub images.
# Requires an existing Kubernetes context and a default StorageClass (k3s: local-path).
set -euo pipefail
export PATH="${HOME}/.local/bin:/usr/local/bin:/opt/homebrew/bin:${PATH}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HUB_USER="${OM_HUB_USER:-jinopen}"
OM_TAG="${OM_IMAGE_TAG:-latest}"
OL_TAG="${OL_IMAGE_TAG:-latest}"
NS=open-message
SKIP_SMOKE="${OM_SKIP_SMOKE:-0}"

need() {
  command -v "$1" >/dev/null 2>&1 || {
    echo "missing command: $1" >&2
    exit 1
  }
}
need kubectl

if ! kubectl cluster-info >/dev/null 2>&1; then
  echo "kubectl cannot reach a cluster; set KUBECONFIG / current-context first" >&2
  exit 1
fi
if ! kubectl get storageclass local-path >/dev/null 2>&1 && ! kubectl get storageclass -o jsonpath='{range .items[?(@.metadata.annotations.storageclass\.kubernetes\.io/is-default-class=="true")]}{.metadata.name}{"\n"}{end}' | grep -q .; then
  echo "need StorageClass local-path or a default StorageClass for Oxia/Bookie PVCs" >&2
  exit 1
fi

OVERLAY="$(mktemp -d /tmp/om-hub-overlay-XXXXXX)"
cleanup() { rm -rf "$OVERLAY"; }
trap cleanup EXIT
cp -R "$ROOT/deploy/." "$OVERLAY/"

# Rewrite Hub user / tags without editing the committed overlay.
python3 - "$OVERLAY/hub/kustomization.yaml" "$HUB_USER" "$OM_TAG" "$OL_TAG" <<'PY'
import pathlib, sys
path, hub, om_tag, ol_tag = sys.argv[1:5]
text = pathlib.Path(path).read_text()
text = text.replace("jinopen/open-message", f"{hub}/open-message")
text = text.replace("jinopen/openledgerd", f"{hub}/openledgerd")
text = text.replace("jinopen/openledger-autorecovery", f"{hub}/openledger-autorecovery")
# newTag lines appear in image order: open-message, openledgerd, autorecovery
out = []
seen = 0
for line in text.splitlines(True):
    if line.strip().startswith("newTag:"):
        seen += 1
        tag = om_tag if seen == 1 else ol_tag
        indent = line[: len(line) - len(line.lstrip())]
        out.append(f"{indent}newTag: {tag}\n")
    else:
        out.append(line)
pathlib.Path(path).write_text("".join(out))
PY

# Standalone Oxia cannot be upgraded in place: data dirs differ from the
# 3-server cluster. Drop the old StatefulSet/PVC before applying HA manifests.
OXIA_REBUILT=0
if kubectl -n "$NS" get sts oxia >/dev/null 2>&1; then
  if kubectl -n "$NS" get sts oxia -o jsonpath='{.spec.template.spec.containers[0].args}' | grep -q standalone; then
    echo "==> replace standalone Oxia with coordinator + 3 servers (Meta PVC rebuilt)"
    kubectl -n "$NS" delete sts oxia --wait=true --timeout=120s
    kubectl -n "$NS" delete pvc data-oxia-0 --ignore-not-found --wait=true
    OXIA_REBUILT=1
  fi
fi

echo "==> apply Hub overlay (images ${HUB_USER}/*:${OM_TAG}/${OL_TAG})"
kubectl apply -k "$OVERLAY/hub"
kubectl -n "$NS" delete deploy,svc metakv console --ignore-not-found
if kubectl get ns open-ledger >/dev/null 2>&1; then
  echo "==> leftover namespace open-ledger still present; OM overlay does not delete it"
fi

echo "==> wait Meta / Bookie / Broker / Proxy"
kubectl -n "$NS" rollout status deploy/oxia-coordinator --timeout=180s
kubectl -n "$NS" rollout status statefulset/oxia --timeout=240s
if [[ "$OXIA_REBUILT" == "1" ]]; then
  echo "==> Meta rebuilt; restart Bookie / Broker / Proxy to re-register"
  kubectl -n "$NS" rollout restart statefulset/bookie
  kubectl -n "$NS" rollout restart statefulset/broker
  kubectl -n "$NS" rollout restart deploy/proxy
fi
kubectl -n "$NS" rollout status statefulset/bookie --timeout=300s
kubectl -n "$NS" rollout status statefulset/broker --timeout=240s
kubectl -n "$NS" rollout status deploy/proxy --timeout=180s
kubectl -n "$NS" get pods -o wide

if [[ "$SKIP_SMOKE" != "1" ]]; then
  TOPIC="public/default/install-$(date +%s)"
  kubectl -n "$NS" delete pod om-install-smoke --ignore-not-found >/dev/null 2>&1 || true
  echo "==> smoke produce/consume via Proxy (topic=$TOPIC)"
  kubectl -n "$NS" run om-install-smoke --rm -i --restart=Never \
    --image="${HUB_USER}/open-message:${OM_TAG}" --image-pull-policy=IfNotPresent \
    --env=OM_SERVICE_URL=proxy.open-message.svc.cluster.local:6650 \
    --env=OM_TOPIC="$TOPIC" \
    --env=OM_AUTH_TOKEN=dev-token \
    --command -- /usr/local/bin/omexample
  echo "customer-acceptance: PASS"
fi

echo "ready: Proxy ${NS}/proxy:6650  (apps must dial Proxy, not Broker)"
echo "  kubectl -n ${NS} port-forward svc/proxy 6650:6650"
