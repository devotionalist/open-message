# Operations manuals hub

> Language: [中文](../../../zh/usage/ops/README.md) | **English**

Category: **Usage** (on-call). Hub: [README.md](../../zh/README.md).  
Design requirements: [operations spec](../../zh/develop/design/32-operations.md).  
Local test topology (not production): [local K8s](../../zh/test/deploy/local-k8s.md).

## Ops CLI (`omctl`)

Scripts and on-call use published Admin HTTP and Broker `/metrics` ([Admin API](../../zh/develop/design/25-admin-api.md) §7). Apps / SDKs **still dial Proxy only**.

```bash
cargo run -p omctl -- --admin http://127.0.0.1:8080 --token "$AUTH_TOKEN" health
cargo run -p omctl -- brokers
cargo run -p omctl -- namespaces create public default --min-bookies 3
cargo run -p omctl -- --metrics http://127.0.0.1:9091 metrics
cargo run -p omctl -- tenants stats public
cargo run -p omctl -- namespaces stats public default
cargo run -p omctl -- topics stats public/default/orders
# --output json is the default; non-2xx exits non-zero

# K8s: port-forward Broker Admin / metrics, then run omctl
kubectl -n open-message port-forward svc/broker 8080:8080
kubectl -n open-message port-forward svc/broker 9091:9091
```

## Runbook index

Suggested paths: `docs/zh/usage/ops/runbooks/<name>.md`.

| Runbook | Status | Notes |
|---|---|---|
| [runbooks/install-deploy.md](./runbooks/install-deploy.md) | Landed | Hub one-click install and first deploy |
| [runbooks/scale-out.md](./runbooks/scale-out.md) | Skeleton | Broker/Bookie/Meta/Proxy scale-out |
| [runbooks/scale-in.md](./runbooks/scale-in.md) | Skeleton | Scale-in order and guardrails |
| [runbooks/om-meta-outage.md](./runbooks/om-meta-outage.md) | Skeleton | OM Meta outage |
| [runbooks/ol-meta-outage.md](./runbooks/ol-meta-outage.md) | Skeleton | OL Meta outage |
| [runbooks/dual-meta-outage.md](./runbooks/dual-meta-outage.md) | Skeleton | Dual Meta |
| [runbooks/broker-drain-unload.md](./runbooks/broker-drain-unload.md) | Skeleton | Drain/Unload |
| [runbooks/standby-promote.md](./runbooks/standby-promote.md) | Skeleton | Warm standby promote |
| [runbooks/owner-crash.md](./runbooks/owner-crash.md) | Skeleton | Owner crash cold failover |
| [runbooks/bookie-down.md](./runbooks/bookie-down.md) | Skeleton | Bookie failure |
| [runbooks/orphan-gc.md](./runbooks/orphan-gc.md) | Skeleton | Orphan |
| [runbooks/trim-offload.md](./runbooks/trim-offload.md) | Skeleton | Trim / Offload |
| [runbooks/backup-restore.md](./runbooks/backup-restore.md) | Skeleton | Backup/restore |
| [runbooks/rolling-upgrade.md](./runbooks/rolling-upgrade.md) | Skeleton | Rolling upgrade |
| [observability.md](./observability.md) | Scrape landed | Full `/metrics` series, Grafana dashboards, and alert catalog |

Raw drill output default: `tmp/ops-records/` (gitignored, not in the docs tree). Harden conclusions into the matching runbook / [observability](./observability.md).

**Rule**: every alert must link to one runbook above; no runbook ⇒ not on the production on-call board.  
**Production-grade**: skeletons may placeholder; before milestone exit / production HA, raise to executable ([36-production-grade-bar.md](../../zh/develop/design/36-production-grade-bar.md) §3).
