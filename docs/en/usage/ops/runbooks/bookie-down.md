# Runbook: Bookie down

> Language: [中文](../../../ops/runbooks/bookie-down.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2. Design: [03](../../../zh/develop/design/03-autorecovery.md), [11](../../../zh/develop/design/11-ledger-recovery-deep.md).

## 1. Symptoms

Bookie down / bad disk; `ol_underreplicated_ledgers` > 0; write timeouts.

## 2. Blast radius

Writes that cannot meet Qa fail; already-written data needs AR.

## 3. Immediate isolation

- Remove the failed Bookie from Ensemble candidates (if not automatic).  
- **When Qa is unmet, forbid hard-continuing writes** (let clients retry / roll ledger).

## 4. Steps

1. Confirm node and disk.  
2. Trigger / wait for AutoRecovery.  
3. Watch underreplicated → 0.  
4. If permanently offline, follow Bookie scale-in runbook (guardrails).

## 5. Verification

- underreplicated=0; Produce P99 recovers; no loss of already-acked.

## 6. Aftermath

- Disk/machine replacement; capacity and isolation-group retrospective.
