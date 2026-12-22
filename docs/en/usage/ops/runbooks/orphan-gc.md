# Runbook: Orphan GC (follow-along)

> Language: [中文](../../../ops/runbooks/orphan-gc.md) | **English**

## Principles

- **Forbidden**: sample Index export then delete disk data directly.  
- Main path: `MarkOrphan` → full Index∪prepared reconcile → OL GC (default grace 1h, leader every 60s).
- Attached ledgers and successors published under `/om/prep/` must not be deleted.

## Automatic path

1. Confirm the AutoRecovery leader: `openledger_ar_auditor_leader == 1`.
2. Read leader logs for `orphan GC tick` (`listed` / `reaped` / `skipped`).
3. Broker logs `orphan reconcile marked unreferenced ledgers`; after the first success `/metrics` exposes `om_orphan_pending` and `om_index_ledger_missing_ol`.
4. OPEN LedgerMeta rows missing `created_at_ms` are stamped by reconcile first, then MarkOrphaned after grace.
5. `oxia client list` uses an unbounded end `-e ''` and then a prefix filter. A shallow end such as `prefix~` returns an empty list under slash-aware order.

## Manual per-topic mark (still available)

```bash
TOKEN=dev-token
kubectl -n open-message exec broker-0 -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  --header="Content-Type: application/json" \
  --post-data='{"candidates":[999001,999002]}' \
  http://127.0.0.1:8080/admin/v1/topics/public/default/demo/orphans/reconcile
```

Verification: response `marked`; attached ledgers do not appear in orphans; `orphan/` count drops after grace.
