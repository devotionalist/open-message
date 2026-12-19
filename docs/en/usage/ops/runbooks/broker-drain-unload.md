# Runbook: Broker Drain / Unload (follow-along)

> Language: [中文](../../../ops/runbooks/broker-drain-unload.md) | **English**

Spec: [32-operations.md](../../../zh/develop/design/32-operations.md). Design: [09](../../../zh/develop/design/09-broker-lifecycle.md), [25](../../../zh/develop/design/25-admin-api.md).

**Level**: production-grade (Admin landed).

## 1. Prerequisites

```bash
NS=open-message
TOKEN=dev-token   # or real cluster token
BROKER=broker-0   # StatefulSet pod
kubectl -n $NS get pods -l app=broker
```

## 2. Steps

```bash
# Drain (refuse new Acquire; Unload all bundles)
kubectl -n $NS exec deploy/proxy -- true  # confirm ingress still up
kubectl -n $NS exec $BROKER -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  --post-data='' http://127.0.0.1:8080/admin/v1/brokers/drain

# or single-bundle Unload
kubectl -n $NS exec $BROKER -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  --post-data='' \
  http://127.0.0.1:8080/admin/v1/namespaces/public/default/bundles/00000000-ffffffff/unload

# observe
kubectl -n $NS exec broker-1 -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  http://127.0.0.1:8080/admin/v1/stats
```

## 3. Verification

- New Owner `stats.owned` rises; old node `status=draining` or owned=0.  
- Clients briefly see `NotOwner` then recover after re-Lookup (SDK retries by default).  
- `om_failover_duration_seconds` / `om_failover_total` observable in `/metrics`.

## 4. Rollback

For a drained node: restarting the Pod re-Registers; do not batch Unload while Meta is unavailable.
