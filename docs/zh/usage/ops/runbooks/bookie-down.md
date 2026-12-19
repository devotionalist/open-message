# Runbook：Bookie 故障

> Language: **中文** | [English](../../../en/usage/ops/runbooks/bookie-down.md)

规格：[32-operations.md](../../../develop/design/32-operations.md) §8.2。设计：[03](../../../develop/design/03-autorecovery.md)、[11](../../../develop/design/11-ledger-recovery-deep.md)、[20 §3.1](../../../develop/design/20-broker-openledger-contract.md)（候选池热更新）。

## 1. 症状

Bookie 宕机/磁盘坏；`ol_underreplicated_ledgers` > 0；写超时。

## 2. 影响面

未满足 Qa 的写失败；已写数据需 AR。

## 3. 立即隔离

- **Create 候选自动收敛**：进程挂 → registry ephemeral 消失；磁盘满/`--readonly` → `Readonly`。Broker reconcile 将其移出 `writable`（conn 可保留给 OPEN ledger）。**不必**人工改 `BOOKIE_ADDRS` 或滚动 Broker。  
- **Qa 不足时禁止继续硬写**（让客户端重试/换 ledger）。  
- **Create 准入**：可写数低于 `max(E, min_bookies, ceil(highwater×ratio))` 时不再新建 ledger（默认 ratio 80%）。仍满足 Qa 的 OPEN 本继续写。看 Broker `stats` 的 `bookieWritable` / `bookieWritableHighwater` / `bookieCreateFloor`。

## 4. 步骤

1. 确认节点与盘；确认 registry / Broker `bookieWritable` 已不再含故障节点。  
2. 触发/等待 AutoRecovery。  
3. 观察 underreplicated → 0。  
4. 长期下线则走缩容 Bookie 步骤（护栏）；缩容完成后 `PUT /admin/v1/bookies/create-highwater` 把 `writableHighwater` 降到当前可写数。人工只处理 AR / 缩容，不手改 Broker seed env。

## 5. 验证

- underreplicated=0；Produce P99 恢复；无丢已确认。

## 6. 事后

- 盘/机替换；容量与隔离组复盘。
