# Runbook: backup and restore

> Language: [中文](../../../ops/runbooks/backup-restore.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §9. Drill: O14.

## 1. Symptoms

DR drill or real Meta/config loss.

## 2. Blast radius

Restore window: site-wide or control-plane unavailable.

## 3. Immediate isolation

- Declare maintenance window; stop writes (if data plane still up but Meta must roll back).  
- **Forbidden**: restore only OM or only OL then open writes immediately.

## 4. Steps

1. Take the latest consistent backup (OM Meta + OL Meta + aligned config versions).  
2. Restore Meta; verify prefixes/cluster name.  
3. Dual-Meta reconcile; handle Orphan/gaps.  
4. Bring up Broker/Proxy; smoke.  
5. Bookie data: restore per backup policy (snapshot/multi-replica) or rely on surviving replicas.

## 5. Verification

- Reconcile clean; E2E; key topics readable.

## 6. Aftermath

- Whether RPO/RTO met; adjust backup frequency.
