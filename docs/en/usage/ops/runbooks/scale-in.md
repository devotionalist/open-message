# Runbook: scale-in Broker (follow-along)

> Language: [中文](../../../ops/runbooks/scale-in.md) | **English**

## Steps

1. Check isolation guardrails:
```bash
TOKEN=dev-token
kubectl -n open-message exec broker-0 -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8080/admin/v1/brokers/scale-in-check?ns=default&after=1"
# allowed=false forbids scaling to 1 (when min_brokers≥2)
```
2. `POST /admin/v1/brokers/drain` on the target node.  
3. Confirm bundles appear in other nodes' `stats`.  
4. `kubectl -n open-message scale statefulset/broker --replicas=N` (N≥min).  
5. Verify no rogue owners; traffic recovers.

Planned Bookie scale-in: after AR completes and nodes are gone, on each Broker (or via Console):

```bash
kubectl -n open-message exec broker-0 -- wget -qO- \
  --method=PUT \
  --header="Authorization: Bearer $TOKEN" \
  --header="Content-Type: application/json" \
  --body-data='{"writableHighwater":N}' \
  "http://127.0.0.1:8080/admin/v1/bookies/create-highwater"
```

`N` is the post-shrink writable Bookie count and must not be below live `bookieWritable`. Leaving high-water high keeps the Create floor sized to the old cluster.
