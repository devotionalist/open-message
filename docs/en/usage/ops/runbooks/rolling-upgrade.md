# Runbook: rolling upgrade

> Language: [中文](../../../ops/runbooks/rolling-upgrade.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §10.

## 1. Symptoms

Planned release.

## 2. Blast radius

Per-node Drain window; protocol/Schema incompatibility is a global risk.

## 3. Immediate isolation

- Confirm version compatibility matrix (Broker↔OL↔Meta↔Proxy).  
- Incompatible: maintenance window; do not mixed-run.

## 4. Steps

1. Canary one node: Drain → upgrade → regression.  
2. Roll by plane: Proxy → Broker → openledgerd → (Meta per product).  
3. Watch error rate/failover each batch.  
4. On failure: **roll back that plane**; do not force-push.

## 5. Verification

- All versions consistent; smoke; no dual-primary / reconcile alerts.

## 6. Aftermath

- Change record; update compatibility matrix.
