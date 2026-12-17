# Runbook: warm standby promote

> Language: [中文](../../../ops/runbooks/standby-promote.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2. Design: [16](../../../zh/develop/design/16-warm-standby.md), [15](../../../zh/develop/design/15-availability-failover-window.md), [06](../../../zh/develop/design/06-fencing-consistency.md).

## 1. Symptoms

Primary failed or intentional Promote; failover latency alert.

## 2. Blast radius

Briefly unwritable; **Promote ≠ wait full TTL**.

## 3. Immediate isolation

- Confirm old primary is unservable or already Fenced/Unloaded.  
- Do not run cold failover and Promote on the same bundle in parallel.

## 4. Steps

1. Confirm Standby health and CursorStore state.  
2. Trigger Promote (automatic or Admin).  
3. Observe new epoch / writable.  
4. Forbid old primary writing back with the old epoch.

## 5. Verification

- Produce/Consume recover; failover histogram within SLO.

## 6. Aftermath

- Record whether auto Promote fired; compare with drill O7.
