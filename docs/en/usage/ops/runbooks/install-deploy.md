# Runbook: install and first deploy

> Language: [中文](../../../ops/runbooks/install-deploy.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §2–§3.

## 1. Symptoms and signals

New environment; or major-version reinstall.

## 2. Blast radius

Site-wide unavailable until smoke passes.

## 3. Immediate isolation

- Do not cut production traffic before smoke succeeds.  
- Do not skip Meta/Bookie Ready.

## 4. Steps

Prerequisites: an existing Kubernetes cluster (local Colima k3s is enough) that `kubectl` can reach; Oxia / Bookie need `local-path` or a default StorageClass. Apps dial Proxy only and must not dial Broker.

### 4.1 One-click install from Docker Hub

Images (linux/amd64, **cargo `--release`**, not a `target/debug` test build):

| Component | Image |
|---|---|
| Broker / Proxy / omctl / acceptance tools | `jinopen/open-message:latest` (also `:<git-sha>`) |
| Bookie | `jinopen/openledgerd:latest` |
| AutoRecovery | `jinopen/openledger-autorecovery:latest` |
| Meta | `oxia/oxia:latest` |

```bash
./scripts/k8s-install.sh
```

The script:

1. `kubectl apply -k` the Hub overlay (`deploy/hub`)  
2. Waits in 32 §3.1 order: Oxia coordinator and 3 data servers → Bookie → Broker → Proxy Ready  
3. Runs `omexample` from the Hub image: Produce → Consume → Ack through Proxy  

Overrides:

| Variable | Default |
|---|---|
| `OM_HUB_USER` | `jinopen` |
| `OM_IMAGE_TAG` / `OL_IMAGE_TAG` | `latest` |
| `OM_SKIP_SMOKE=1` | Skip smoke |

Publish local images to Hub:

```bash
./scripts/k8s-publish-images.sh
```

After local code changes, the developer loop stays `./scripts/k8s-up.sh` (local tags `*:local`, `imagePullPolicy: Never`).

### 4.2 Manual order (cross-check)

1. Complete the install checklist in 32 §2: images, disks, prefixes, secrets.  
2. Bring up in 32 §3.1 order: Meta → openledgerd → Broker → Proxy.  
3. Confirm each component is Ready.  
4. Smoke: Lookup → Produce → Consume → Ack.  
5. Confirm baseline metrics are visible (see [observability.md](../observability.md)).

Cluster entry:

```bash
kubectl -n open-message port-forward svc/proxy 6650:6650
# SDK ServiceURL = om://127.0.0.1:6650
```

## 5. Verification

- End-to-end produce/consume succeeds; script output contains `customer-acceptance: PASS`.  
- `kubectl -n open-message get pods`: `oxia-coordinator`, `oxia-0/1/2`, bookie / broker / proxy are Ready.  
- `index_ledger_missing_ol` (if present) is 0.

## 6. Aftermath

- Record version and topology in the local ops ledger or `tmp/ops-records/` (not into docs).
