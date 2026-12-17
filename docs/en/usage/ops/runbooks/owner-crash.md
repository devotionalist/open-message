# Runbook: Owner crash (cold failover)

> Language: [中文](../../../ops/runbooks/owner-crash.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2. Design: [15](../../../zh/develop/design/15-availability-failover-window.md), [09](../../../zh/develop/design/09-broker-lifecycle.md), [11](../../../zh/develop/design/11-ledger-recovery-deep.md). Drill: O7.

## 1. Symptoms

Owner process gone; lease expired; clients NotOwner/timeout.

## 2. Blast radius

That bundle's writes stall until a new primary; without Standby this is cold failover.

## 3. Immediate isolation

- Confirm it is not a network blip (avoid mistaken dual-primary kill).  
- Watch lease / epoch.

## 4. Steps

1. Wait for lease expiry or Admin force Unload (per policy).  
2. New Broker grabs ownership + Recover (OL is authoritative).  
3. Prefer Promote path if Standby exists.  
4. Reconcile Index vs open ledger.

## 5. Verification

- New owner; already-acked messages readable; no dual-write.

## 6. Aftermath

- Whether failover duration exceeded SLO; whether Standby is needed.
