# Runbook: Trim / Offload

> Language: [中文](../../../ops/runbooks/trim-offload.md) | **English**

Spec: [32-operations.md](../../../develop/design/32-operations.md) §8.2. Design: [41](../../../develop/design/41-trim.md) owner trim, [24](../../../develop/design/24-offload.md).

## 1. Symptoms

Disk full, retention expired, cold data pending unload.

## 2. Blast radius

Aggressive Trim makes history unreadable; Offload failures keep consuming disk.

## 3. Immediate isolation

- Disk emergency: **expand disk / add Bookie first**, then Trim.  
- If Offload target is unavailable, pause jobs.

## 4. Steps

1. Confirm **every** durable cursor has passed the CLOSED prefix and namespace retention has elapsed. With no durable subscription the owner **does not** auto-delete.  
2. Owner automatic Trim: Cas-unlink `LedgerIndex`, then `Client.Delete`; Delete failure becomes MarkOrphan. Watch `trimDeleted` / `ledgerRolls` on `/admin/v1/stats`.  
3. To reclaim disk sooner, wait for the next `OM_TRIM_EVERY_MS` tick (default 10s). Consumed data still on OPEN rolls first (size default 100000, or fully-acked roll).  
4. Offload: write OffloadLocation → verify readable → then delete hot replicas (design order). Do not delete hot copies before verify.  
5. Watch disk and read latency.

## 5. Verification

- Subscription readability; Offload objects exist and Meta is consistent.

## 6. Aftermath

- Whether policy was too aggressive; capacity planning.
