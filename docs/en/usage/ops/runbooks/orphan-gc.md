# Runbook: Orphan GC (follow-along)

> Language: [中文](../../../ops/runbooks/orphan-gc.md) | **English**

## Principles

- **Forbidden**: sample Index export then delete disk data directly.  
- Main path: `MarkOrphan` → full reconcile → OL GC.

## Steps

```bash
TOKEN=dev-token
# reconcile-mark suspected unlinked ledger candidates
kubectl -n open-message exec broker-0 -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  --header="Content-Type: application/json" \
  --post-data='{"candidates":[999001,999002]}' \
  http://127.0.0.1:8080/admin/v1/topics/public/default/demo/orphans/reconcile
```

Verification: response `marked`; `om_orphan_marked_total` increases in `/metrics`; linked ledgers do not appear in orphans.
