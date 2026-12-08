# Operations manuals hub

> Language: [中文](../../ops/README.md) | **English**

**Layer L5.** Docs hub: [../README.md](../README.md).  
Spec (L4): [../design/32-operations.md](../design/32-operations.md).  
Test topology (not production): [../deploy/local-k8s.md](../deploy/local-k8s.md).

## Console (topology + Admin)

Local ops Web entry (design: [../design/25-admin-api.md](../design/25-admin-api.md) §6):

```bash
# Local: build SPA then start BFF (default :8090)
(cd web/console && npm ci && npm run build)
cargo run -p console
# Env: METADATA_* / OXIA_*, OM_CONSOLE_BROKER_ADMIN, optional OM_CONSOLE_TOKEN / PROXY_URLS / BOOKIE_ADDRS

# K8s (via ./scripts/k8s-up.sh): deploy/k8s/console.yaml
kubectl -n open-message port-forward svc/console 8090:8090
# Open http://127.0.0.1:8090
# Local manifests omit OM_CONSOLE_TOKEN (Browser→BFF open); Broker Admin uses OM_CONSOLE_UPSTREAM_TOKEN=dev-token
```

## Runbook index (must follow 32 / operator structure)

Suggested paths: `docs/ops/runbooks/<name>.md`.

| Runbook | Status | Notes |
|---|---|---|
| [runbooks/install-deploy.md](./runbooks/install-deploy.md) | Skeleton | Install and first deploy |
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
| [observability.md](./observability.md) | Skeleton | Metrics and alert catalog |

Raw drill output default: `tmp/ops-records/` (gitignored, not in the docs tree). Harden conclusions into the matching runbook / [observability](./observability.md).

**Rule**: every alert must link to one runbook above; no runbook ⇒ not on the production on-call board.  
**Production-grade**: skeletons may placeholder; before milestone exit / production HA, raise to executable ([../design/36-production-grade-bar.md](../design/36-production-grade-bar.md) §3).
