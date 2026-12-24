# Operations spec: install · deploy · scale · drill · observability · recovery

> Language: [中文](../develop/design/32-operations.md) | **English**

Runbook directory: [README.md](../../zh/usage/ops/README.md).  
Drill requirements in §6; fault scenarios against [31](../../zh/test/31-test-strategy.md). Raw output goes to local `tmp/ops-records/`, not docs.  
Local test topology: [local-k8s.md](../../zh/test/deploy/local-k8s.md) (**not** production-equivalent: 3 Oxia servers on single-node Colima prove process failure only, not a cross-node fault domain).

**Purpose**: Turn HA/self-heal design into on-call executable steps; no runbook / no metrics / no Admin → cannot claim “production operable”.

---

## 1. Capability overview

| Capability | Problem | Main means | Related design |
|---|---|---|---|
| **Install** | One-time deps and config conventions | Checklist, images, StorageClass, prefix isolation | deploy, 02, 19, 27 |
| **Deploy** | Bring cluster to serving state | Component order, health checks, smoke send/recv | 09, 14, 25 |
| **Scale-out** | Raise concurrency without moving historical message bodies | Add Broker/Bookie/Meta shard/Proxy | 00 §5, 05, architecture §6 |
| **Scale-in** | Shrink without wild primary or lost acknowledgements | Migrate away then decommission; isolation-group floor | 05, 07, 09 |
| **Fault drill** | Prove people+system can recover | Playbook + continuous traffic | 15, 16, 31 |
| **Observability** | Find issues before users | Metrics/logs/traces/alerts→runbook | 15 §7, 27, 30 |
| **Fault recovery** | Detect→isolate→converge→resume | Runbook + Admin + self-heal paths | 00 §4, 12, 27, 28 §3.6 |
| **Backup/restore** | Return to a consistent point after DC/mistaken delete | Dual Meta + joint data restore | 27, 24 |
| **Change/upgrade** | Roll without long windows | Drain order, version skew, rollback | 09, 15, 27 |

---

## 2. Install

### 2.1 Deliverables

| Item | Requirement |
|---|---|
| Component list | Proxy, Broker (includes local Admin HTTP), openledgerd, AR sidecar, OM Meta (Oxia/OpenKV), OL Meta (same cluster OK with different prefix), ops CLI `omctl` |
| Images/versions | Release notes include OM↔OL compatibility matrix. Default Hub images: `jinopen/open-message`, `jinopen/openledgerd`, `jinopen/openledger-autorecovery`; Meta uses upstream `oxia/oxia`. One-click install: `scripts/k8s-install.sh` |
| Storage | Bookie/Meta need persistent volumes; Broker has **no** authoritative message disk |
| Network | Broker↔Bookie, Broker↔Meta, Client↔Proxy; port conventions |
| Config templates | `METADATA_BACKEND`, OL addresses, E/Qw/Qa defaults, lease TTL/renew |
| Secrets | Admin/Client token or mTLS; rotation procedure entry |

### 2.2 Install checklist

```text
[ ] StorageClass / PVC convention clear (test: om-hostpath; production: separate doc)
[ ] OM/OL Meta key prefix isolation (/open-message vs /open-ledger)
[ ] Image versions recorded in release notes
[ ] Min topology: Proxy×2, Broker×2, Bookie×(Qa requirement), Oxia coordinator×1 + data server×3 (RF=3)
```

---

## 3. Deploy

### 3.1 Suggested bring-up order

A local / OM cluster places Meta, Bookie, Broker, and Proxy in one Kubernetes namespace `open-message`. OL ledger Meta still uses Oxia prefix `/open-ledger/`, isolated from `/om/`. Do not create a separate `open-ledger` namespace.

```text
1. Meta healthy: Oxia coordinator Ready and 3 data servers Ready (RF=3)
2. openledgerd (+ AR) registered in OL Meta
3. Broker registers NodeStore; probes Meta + OL
4. Proxy; points at Broker service discovery
5. Smoke: Lookup → Produce → Consume → Ack
6. Reconciliation metrics: index_ledger_missing_ol = 0 (if task deployed)
```

### 3.2 Health and readiness

| Component | Ready condition (conceptual) |
|---|---|
| Meta | coordinator Ready; ≥2 Oxia servers Ready (RF=3 quorum); read/write probe OK |
| Bookie | cookie/disk writable; gRPC up; visible in registry |
| Broker | Meta+OL reachable; no “half-loaded external writes” |
| Proxy | Upstream reachable; frame validation on |

### 3.3 Forbid

- Non-Ready Brokers receiving Proxy traffic.  
- Using local-k8s/hostPath docs as multi-fault-domain production proof.  

---

## 4. Scale-out

| Face | Action | Expect | Do not |
|---|---|---|---|
| **Broker** | Add nodes → LoadManager/manual Unload migrates bundles | Parallelism rises with bundles; RTO seconds–tens of seconds | Move ledger bytes |
| **Bookie** | Register new bookie → new ledger/fragment usable | Historical CLOSED not moved by default | Expect old hot writes to fill new disks immediately |
| **Meta** | Add shard / split | Cross-key Cas throughput up; migrating keys briefly ErrRetry | Full-table Lookup scan |
| **Proxy** | Add replicas | Client LB; watch Lookup cache | Killing instances without drain as normal |
| **Partition/Bundle** | Add partition / split bundle | Write/consume parallelism | Instantly delete old partition data |

Details: [05](./05-routing-bundle.md), architecture §6. Drills: **O2, O4, O5, O6**.

---

## 5. Scale-in

| Face | Required order | Guardrails |
|---|---|---|
| **Broker** | Empty bundles → Drain → Unload → decommission | `max_bundles` not broken into single-point over-density by shrink; no wild primary |
| **Bookie** | Confirm no underreplicated dependency / AR done → deregister → decommission → `PUT .../bookies/create-highwater` down to the post-shrink writable count | Qa durability; do not remove disks while under-replicated; leaving high-water high keeps Create refused against the old cluster size |
| **Proxy** | Drain conns → leave LB → decommission | Prevent thundering herd |
| **Isolation group** | Alive ≥ `min_brokers_in_isolation_group` / `min_bookies_in_isolation_group` | Else refuse scale-in ([07 §4.1](./07-multitenancy.md)) |

Drill: **O3**. Scale-in failure criteria: lose acknowledgements, dual primary, group below floor.

---

## 6. Ops drill

### 6.1 Vs Chaos

| | Fault test C* | Ops drill O* |
|---|---|---|
| Lead | Automated inject + Verifier | **Humans follow runbook** (scripts OK as assist) |
| Goal | System behavior matches design | On-call executable, unambiguous steps |
| Traffic | Usually continuous | **Must be continuous** (TrafficGenerator stays up) |

### 6.2 Playbooks

Authoritative requirements: this §6 + [ops/README](../../zh/usage/ops/README.md) runbooks; includes dual Meta / Backup.

### 6.3 Report fields

Timeline, who executed actions, metric screenshots, pass/fail, tickets, whether runbook was updated.

---

## 7. Observability

### 7.1 Three pillars

| Pillar | Minimum |
|---|---|
| **Metrics** | RED (Rate/Errors/Duration) + control plane + storage |
| **Logs** | Structured; include requestId/topic/bundle/epoch; forbid payload on hot path. Broker / Proxy emit JSON by default (`RUST_LOG`); Bookie stays text unless `RUST_LOG_FORMAT=json` |
| **Traces** | Proxy→Broker→OL Client critical paths correlatable (by milestone). A non-empty `OTEL_EXPORTER_OTLP_ENDPOINT` exports spans over OTLP; default off. `OM_TOKIO_CONSOLE=1` / `OPENLEDGER_TOKIO_CONSOLE=1` serves tokio-console (needs `--cfg tokio_unstable`; workspace `.cargo/config.toml` already sets it); default listen `127.0.0.1:6669` (OM) / `127.0.0.1:6670` (Bookie) |

### 7.2 Metrics catalog (minimum set)

| Domain | Metrics (names flexible; semantics required) |
|---|---|
| Data plane | produce/consume QPS, error rate (by ErrorCode), p99 |
| Failover | `failover_duration_seconds`, `not_owner_total`, `lease_renew_fail` |
| Cursor | Flush lag, Cas conflicts |
| Meta | Cas QPS, ErrShardMoving, probe failures (series `om_meta_ops_total{op}` / `om_meta_latency_seconds{op}` / `om_meta_errors_total{op,code}` / `om_meta_up` / `om_meta_probe_fail_total`; `op` is `get`/`cas`/`delete`/`list`; `NotFound` is not an error) |
| OL/Bookie | Append latency, Fenced, underreplicated; Bookie `/metrics` also exports `openledger_tokio_*` runtime samples |
| Runtime | Broker `om_tokio_*`, Proxy `om_proxy_tokio_*`, Bookie `openledger_tokio_*`: workers / live tasks / global queue / busy seconds / park. Low cardinality; no topic labels |
| Reconciliation | `index_ledger_missing_ol`, `orphan_pending`/`orphan_deleted` |
| Proxy | Lookup refresh/hit/latency, upstream failures, conn count, Owner conns, per-`op` request/latency, reply `code` errors, producers/consumers, roster, RSS |
| Broker sessions | connections, producers/consumers, inflight produce, drain, per-`op` wire QPS/latency/errors, Ack/Nack/redeliver, produce/consume bytes, consume ReadEntry p99, unacked/prefetch, RSS |
| Load | bundles/broker, over-density alerts (`om_load_density_alert` is current over-cap state, not historical alert presence) |
| Tenant / namespace / topic | Separate `GET /metrics/topics`: `om_topic_*` / `om_ns_*` / `om_tenant_*` (including per-topic ledger chain length and OPEN tail); Admin `GET .../topics/{t}/stats`, `GET .../namespaces/{tenant}/{ns}/stats`, `GET .../tenants/{t}/stats`. Default `/metrics` still has none of these labels |

### 7.2.1 Prometheus scrape (decided)

| Process | Path | Format |
|---|---|---|
| Broker | `GET /metrics` on `OM_METRICS_ADDR` (default `:9091`; empty disables; no Bearer; cluster scrape only); dimension face `GET /metrics/topics` | Prometheus text |
| Proxy | `GET /metrics` on `OM_METRICS_ADDR` (default `:9090`) | Prometheus text |
| Bookie / AR | open-ledger `:3182` / `:3183`; each node reports only itself | already Prometheus |
| Oxia | Meta's own port | quorum / Cas; OM does not fake these |

Broker Admin stays on `ADMIN_ADDR` (`:8080`). Metrics listen on the same Broker process, separate port. `GET /admin/v1/stats` **stays JSON** for `omctl` snapshots. `/metrics` is **not** JSON. Admin does **not** serve `/metrics`.

Why this scrape face: scrape load and Admin Bearer stay off the same socket, so Prometheus and `omctl` can be firewalled independently. Rejected: OL-style sidecar scrape (OM counters live in Broker memory; an extra process adds a hop with no new authority); keeping `/metrics` on Admin `:8080`. Cost: one more Broker listen and NetworkPolicy port. Acceptance: Broker `/metrics` on `:9091` lists `om_broker_*`; Admin `:8080/metrics` is 404.

Default `/metrics` labels are only `code`, `reason`, and `op` (`op` = wire `Header.type`, low cardinality). Do **not** use `topic` / `ledgerId` / `subscription` as default labels.

Tenant / namespace / topic dimensions use a separate scrape: `GET /metrics/topics` with labels `tenant`, `namespace`, and `topic` (no `ledgerId` / `subscription`). Each Broker reports topics it has seen, plus topics whose bundles it still owns after unload (backlog comes from durable cursors so namespace/tenant `backlog_messages` does not drop to 0). Grafana sums by those labels. This scrape job must set `honor_labels`, otherwise Kubernetes scrape relabel overwrites OM `namespace` with the cluster namespace name. Admin JSON fills throughput, `backlogMessages`, and cursors: `omctl topics stats` (logical names sum physical partitions), `omctl namespaces stats`, `omctl tenants stats`. `/metrics/topics` also exports `om_topic_backlog_messages`, namespace/tenant consume bytes, and per-topic ledger chain length / CLOSED count / OPEN id / OPEN LAC / OPEN entries (`om_topic_ledgers`, `om_topic_closed_ledgers`, `om_topic_open_ledger_id`, `om_topic_open_lac`, `om_topic_open_entries`; namespace/tenant rollups `om_ns_ledgers` / `om_tenant_ledgers`). OPEN id is the gauge value. The full `ledgerId` list and `subscription` stay on-demand Admin.

Reconciliation gauges (`om_index_ledger_missing_ol`, `om_orphan_pending`) are published by the full reconcile job after its first successful pass; Broker **must not** emit `0` as a stand-in. underreplicated is scraped from OL; Broker does not duplicate it.

Series names follow the Prometheus constants in `crates/om-admin` (for example `om_produce_requests_total`, `om_failover_duration_seconds`, `om_proxy_connections`). The full landed series, dashboard, and alert catalog is [observability.md](../../usage/ops/observability.md).

K8s: Broker / Proxy pods carry `prometheus.io/scrape` annotations (Broker scrape port `9091`); Prometheus Operator scrapes OM `:9091` / `:9090` and the existing OL ports via ServiceMonitors in `deploy/k8s/monitoring`.

### 7.3 Alerts

Every alert must have: **severity, threshold, duration, runbook link, escalation owner**.  
Alerts without a runbook must not enter the production on-call table. The rule table is [observability.md](../../usage/ops/observability.md) §9; the local cluster keeps those rules on the Prometheus ConfigMap in the independent `monitoring` namespace and does not install Prometheus into `open-message`.

---

## 8. Fault recovery

### 8.1 Common flow

```text
Detect (alert/probe) → Isolate (ban writes/drain traffic/forbid reckless deletes) → Converge (self-heal or runbook) → Resume verification → Postmortem
```

Against [00 §4](./00-principles.md).

### 8.2 Runbook matrix (must be written)

| Runbook | Trigger | Core actions |
|---|---|---|
| `om-meta-outage` | OM Meta unavailable | Stop Cas-dependent changes; restore quorum; forbid pretending failover finished |
| `ol-meta-outage` | OL Meta unavailable | Ban ledger rollover/Recover; OPEN cautious; reconcile after restore |
| `dual-meta-outage` | Dual down | Control plane stop; data plane stop writes after leases expire; joint restore order |
| `broker-drain-unload` | Change/hotspot | Drain→Unload→Acquire |
| `standby-promote` | Warm standby promote | Detection predicate→Promote→Fence; forbid skipping Fence |
| `owner-crash` | Cold failover | Wait detection/Acquire; watch failover_duration |
| `bookie-down` | Disk loss/decommission | AR/underreplicated; Qa risk |
| `orphan-gc` | Disk leak | MarkOrphan; forbid sampling deletes |
| `trim` / `offload` | Space/cold tier | Owner unlinks Index then OL Delete ([41](./41-trim.md)); Offload forbids deleting hot without verify |
| `backup-restore` | DR | See §9 |

Structure per book: [ops/README](../../zh/usage/ops/README.md).

### 8.3 Forbidden actions (global)

- Successful external writes before Fence completes.  
- SSH-editing Bookie disks pretending to be Recover.  
- Restoring one Meta face as full DR.  
- Sampling Index export for orphan deletes.  

---

## 9. Backup / Restore

| Object | Backup | Restore notes |
|---|---|---|
| OM Meta | Snapshot/export (Ownership/Index/Cursor/Node) | Align generation with OL |
| OL Meta | LedgerMeta/registry/AR queue | Consistent with Bookie bytes |
| Bookie disks / cold objects | Volume snapshot or object versions | Offload state machine |
| Config/secrets | Separate custody | Rotation |

**Joint restore order (principle)**: Meta quorum and version compatibility first → reconcile Index↔OL → then attach traffic; forbid restoring only one Meta.  
Drill: **O14**; design gaps → audit 28 ops dimension.

---

## 10. Change and rolling upgrade

```text
1. Read compatibility matrix (OM↔OL↔Meta)
2. Proxy drain / scale-out
3. Broker: Drain → Unload → roll (forbid default kill -9)
4. openledgerd / AR (watch underreplicated)
5. Meta backend (last or per vendor procedure; announce window separately)
Rollback: write success collapses, reconciliation red, failover storm → stop roll, prior version, open incident
```

---

## 11. Milestones and production claims

| Stage | Ops minimum delivery |
|---|---|
| M1 | Install/deploy docs; O1–O3; basic metrics; Drain runbook |
| M2 | Scale O2–O6; alert→runbook; dual-Meta reconciliation metrics; O11–O12 drafts |
| M3 | Standby/AR/Offload runbooks; Backup-Restore; O10/O13/O14; isolation-group min capacity enforced |

**Production HA**: Qa≥2 + AR SLO + backup drillable + isolation-group guardrails (consistent with [28 §7](./28-design-audit-requirements.md)).

---

## 12. Related docs

| Doc | Purpose |
|---|---|
| [README.md](../../zh/usage/ops/README.md) | Runbook directory |
| [25](./25-admin-api.md) | Ops API |
| [27](./27-dual-meta-ops.md) | Dual Meta |
| [15](./15-availability-failover-window.md) / [16](./16-warm-standby.md) | Availability / warm standby |
| [05](./05-routing-bundle.md) | LoadManager scale |
| [31](../../zh/test/31-test-strategy.md) | Split with Chaos |
| [00](./00-principles.md) | Self-heal layer checklist |
| [42](./42-dev-test-release.md) | Versioning, compatibility matrix, and release steps |
