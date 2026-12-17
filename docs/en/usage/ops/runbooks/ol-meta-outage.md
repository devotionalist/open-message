# Runbook: OL Meta outage

> Language: [中文](../../../ops/runbooks/ol-meta-outage.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2; dual Meta: [27](../../../zh/develop/design/27-dual-meta-ops.md).

## 1. Symptoms

Create/Fence/Recover/AR failures; `ol_meta_*` probe failed; write Unavailable.

## 2. Blast radius

New ledger / Recover / replica repair may stall; reading already-sealed data may still work depending on path.

## 3. Immediate isolation

- Pause large Offload/Orphan jobs.  
- Do not touch OM Meta at the same time.

## 4. Steps

1. Confirm OL Meta probes and openledgerd error codes.  
2. Recover per Meta product runbook.  
3. Confirm underreplicated and Recover queues drain.  
4. Reconcile with OM Index (`index_ledger_missing_ol`).

## 5. Verification

- Produce recovers; no new durability alerts; reconcile clean.

## 6. Aftermath

- Root cause; whether MarkOrphan needs manual intervention.
