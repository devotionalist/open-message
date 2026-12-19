# Local K8s test deploy (hostPath CSI)

> Language: [中文](../../../zh/test/deploy/local-k8s.md) | **English**

Used for: **Chaos fault tests**, **ops drills with traffic**, **customer acceptance**.

One-shot deploy and acceptance:

```bash
./scripts/k8s-up.sh
./scripts/k8s-customer-accept.sh
# Client API gate: stress → under-traffic fault → under-traffic scale (design/31 §6A)
./scripts/k8s-client-api-gate.sh
# Proxy×2 roll + Broker roll: official SDK keeps produce/consume and auto-retries
./scripts/k8s-roll-recover.sh
```

**Metadata defaults to Oxia** (reuses the existing `oxia` Service in the `open-ledger` namespace):

| Env var | Default |
|---|---|
| `METADATA_BACKEND` | `oxia` |
| `OXIA_ADDR` | `oxia.open-ledger.svc.cluster.local:6648` |
| `OXIA_PREFIX` | `/om/` (isolated from OL `/open-ledger/...`) |

Optional:
- `METADATA_BACKEND=openkv` + `OPENKV_HTTP` / Gateway address (reuse local `openkv` namespace)
- Unit tests: `METADATA_BACKEND=memory` (**do not** also deploy metakv)

**open-ledger (wired by default)**:

| Env var | Default |
|---|---|
| `BOOKIE_ADDRS` | Cold-start **seed** (e.g. `bookie-0..2...:3181`); runtime Create candidates hot-refresh from OL registry `/open-ledger/bookies/` — bookie scale-out needs **no** Broker env patch/roll (design/20 §3.1) |
| `OL_OXIA_PREFIX` | `/open-ledger/` (LedgerMeta, isolated from `/om/`) |
| `OL_E` / `OL_QW` / `OL_QA` | `3` / `3` / `2` |
| `MIN_BOOKIES` / `MIN_BOOKIE_CREATE_RATIO_PCT` | `3` / `80` (Create requires writable ≥ max(E, min_bookies, ceil(highwater×80%)); [07 §4.1](../../develop/design/07-multitenancy.md)) |

`BOOKIE_ADDRS` is required (no in-process memory OL fallback).

Constraints (decided):

- Deploy target: **local Kubernetes** (kind / minikube / k3d / Docker Desktop K8s; pick one; docs default **kind**)
- Persistence: **CSI uses hostPath** (dev/test; not cloud disks)
- This environment does not default to complex cloud CSI beyond local-path (if using local-path provisioner, underlying still maps to hostPath)

---

## 1. Cluster topology (test)

```mermaid
flowchart TB
  subgraph kind [Local_K8s]
    Proxy[Deployment_proxy]
    Broker[StatefulSet_broker_x2+]
    Console[Deployment_console]
    Bookie[StatefulSet_bookie_or_openledgerd]
    MetaKV[Oxia_or_OpenKV]
    Chaos[Job_or_Pod_chaos_driver]
    Traffic[Pod_traffic_generator]
  end
  PVC[(PVC_hostpath)]
  Bookie --> PVC
  MetaKV --> PVC
  Broker -->|Get_Cas| MetaKV
  Console -->|Admin_proxy| Broker
  Console -->|NodeStore| MetaKV
```

| Component | Workload suggestion | Storage |
|---|---|---|
| Proxy | Deployment, **2 replicas** (`maxUnavailable: 0` during roll) | Stateless |
| Broker | StatefulSet, ≥2 | Optional emptyDir (no message disk) |
| Console | Deployment×1 (topology + Admin BFF; see [design/25](../../zh/develop/design/25-admin-api.md) §6) | Stateless; SPA baked into image |
| Bookie / openledgerd | StatefulSet, ≥2 (M1 may be 1) | **PVC → hostPath** (Journal + ledger; see open-ledger) |
| **Metadata (pick one)** | **Oxia (default)** or **OpenKV** Gateway+Meta+Storage | **PVC → hostPath** (see design/02 §9) |
| Chaos / Traffic | Job/Deployment | None |

Broker **no longer** runs a home-grown Meta Pod.  
- Default: `METADATA_BACKEND=oxia` + Oxia address  
- Optional: `METADATA_BACKEND=openkv` + OpenKV Gateway address (e.g. `:19000`)

---

## 2. hostPath / CSI conventions

### 2.1 Recommended approach A: manual PV + PVC (binding explicit)

Each disk-needing Pod corresponds to:

```text
PersistentVolume
  spec:
    storageClassName: manual-hostpath   # or ""
    capacity: 10Gi
    accessModes: [ReadWriteOnce]
    persistentVolumeReclaimPolicy: Retain
    hostPath:
      path: /var/open-message/<cluster>/<component>-<ordinal>
      type: DirectoryOrCreate
PersistentVolumeClaim
  volumeName: <matching PV>
  storageClassName: manual-hostpath
```

Node constraint: StatefulSet uses `nodeAffinity` / `nodeName` so **PVC and Pod share a node** (single-node kind is natural; multi-node kind must pin nodes).

### 2.2 Approach B: hostPath CSI driver / local-path-provisioner

- Install [hostpath CSI](https://github.com/kubernetes-csi/csi-driver-host-path) or Rancher **local-path-provisioner** (underlying hostPath).  
- StorageClass example:

```yaml
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: om-hostpath
provisioner: docker.io/hostpath          # or rancher.io/local-path
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
```

**Decided**: manifests and scripts default **StorageClass name = `om-hostpath`**; provisioner is hostPath CSI or equivalent local-path. Forbid test manifests depending on GCE/EBS/NFS.

### 2.3 Directory layout (on the host)

```text
/var/open-message/
  bookie-0/journal
  bookie-0/ledgers
  bookie-1/journal
  bookie-1/ledgers
  oxia-0/data          # default Meta: Oxia
  openkv/              # optional Meta: OpenKV storage/meta data dirs
```

Bookie / openledgerd mounts:

- `/data/journal` ← PVC  
- `/data/ledgers` ← PVC  

Oxia / OpenKV each mount data dirs per official or project manifests. **Journal and ledgers are separate dirs** (may share a disk).

---

## 3. Manifest directory (landed at implementation time)

```text
deploy/k8s/
  kind-config.yaml          # optional multi-node kind
  namespace.yaml
  storageclass-om-hostpath.yaml
  oxia/                  # default Meta backend
  openkv/                # optional Meta: OpenKV manifests / point at existing cluster
  bookie/statefulset.yaml   # or wire open-ledger openledgerd
  broker/statefulset.yaml   # METADATA_BACKEND=oxia|openkv + matching ADDR
  proxy/deployment.yaml
  console.yaml              # om-console BFF + SPA (:8090)
  traffic/generator.yaml
  chaos/rbac.yaml           # allow delete Pod / break network (use carefully)
  chaos/driver.yaml
  kustomization.yaml
```

---

## 4. Tie-in with tests

| Test | How to run |
|---|---|
| Unit | Still local `cargo test`, not on K8s |
| Chaos C* | Driver in-cluster or out-of-cluster kubeconfig; fault actions via API delete Pod / inject |
| Ops Drill O* | kubectl rollouts, scale StatefulSet, watch traffic Pod metrics |

Fault-injection examples (conceptual):

```text
kubectl delete pod bookie-0 -n open-message   # C6
kubectl delete pod broker-0 -n open-message   # C1
kubectl rollout restart sts/broker -n open-message  # needs Drain hook O1
```

Graceful restart: call Admin/Unload API or preStop hook Drain first, then delete Pod.

---

## 5. kind quick assumptions (doc default)

```bash
kind create cluster --name open-message --config deploy/k8s/kind-config.yaml
kubectl apply -k deploy/k8s/
# Install om-hostpath (hostpath CSI or local-path) before applying StatefulSet
```

Single-node kind is enough for M1; M2 quorum / kill Bookie suggests **≥2 workers** or at least **multi Bookie replicas on same node with different PVCs** (same-node Pod kill still tests process failure; node-level kill needs multi-node).

---

## 6. Acceptance

- Bookie/Meta data visible on host `/var/open-message/...`; data remains after Pod delete (Retain/PVC recreate can remount).  
- Chaos/drills do **not** depend on cloud CSI.  
- Test-env convention: local K8s + om-hostpath (consistent with this doc).  
- **Add Bookie replicas** (once visible in registry): **no** `BOOKIE_ADDRS` change / Broker rollout; new Create ensembles may include the new node (design/20 §3.1).  
- **Add Broker replicas** (once NodeStore Serving): **no** `DEFAULT_BROKER` change / Proxy rollout; Lookup/forward reaches the new Owner (design/14 §6.1).  


