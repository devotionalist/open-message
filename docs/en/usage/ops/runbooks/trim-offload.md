# Runbook: Trim / Offload

> Language: [中文](../../../ops/runbooks/trim-offload.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md) §8.2. Design: [01](../../../zh/develop/design/01-ledger.md) Trim, [24](../../../zh/develop/design/24-offload.md).

## 1. Symptoms

Disk full, retention expired, cold data pending unload.

## 2. Blast radius

Aggressive Trim makes history unreadable; Offload failures keep consuming disk.

## 3. Immediate isolation

- Disk emergency: **expand disk / add Bookie first**, then Trim.  
- If Offload target is unavailable, pause jobs.

## 4. Steps

1. Confirm Cursor/retention watermark allows Trim.  
2. Run Trim (Admin/automatic).  
3. Offload: write OffloadLocation → verify readable → then delete hot replicas (design order).  
4. Watch disk and read latency.

## 5. Verification

- Subscription readability; Offload objects exist and Meta is consistent.

## 6. Aftermath

- Whether policy was too aggressive; capacity planning.
