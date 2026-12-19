# Runbook：缩容 Broker（可照做）

> Language: **中文** | [English](../../../en/usage/ops/runbooks/scale-in.md)

## 步骤

1. 查隔离护栏：
```bash
TOKEN=dev-token
kubectl -n open-message exec broker-0 -- wget -qO- \
  --header="Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8080/admin/v1/brokers/scale-in-check?ns=default&after=1"
# allowed=false 则禁止缩到 1（当 min_brokers≥2）
```
2. 对目标节点 `POST /admin/v1/brokers/drain`。  
3. 确认 bundle 已在其他节点 `stats`。  
4. `kubectl -n open-message scale statefulset/broker --replicas=N`（N≥min）。  
5. 验证无野主、流量恢复。

Bookie 计划内缩容：AR 完成并下线后，对各 Broker（或经 Console）执行：

```bash
kubectl -n open-message exec broker-0 -- wget -qO- \
  --method=PUT \
  --header="Authorization: Bearer $TOKEN" \
  --header="Content-Type: application/json" \
  --body-data='{"writableHighwater":N}' \
  "http://127.0.0.1:8080/admin/v1/bookies/create-highwater"
```

`N` 为缩容后可写 Bookie 数，且不得小于当前 `bookieWritable`。不降 high-water 时 Create 仍按旧集群规模设门槛。
