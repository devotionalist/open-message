# 订阅与 Cursor 细章

> Language: **中文** | [English](../../../en/develop/design/04-cursor-subscription.md)

主文档：§15。通则：[00-principles.md](./00-principles.md)。  
**分发模式 / Dispatcher**（Exclusive·Failover·Shared·Key_Shared）：[18-dispatch-modes.md](./18-dispatch-modes.md)。

## 1. 为何合理

- Cursor 外置 → Broker 挂了消费位点不丢（自愈基础）。  
- M1 只做 Exclusive + Cumulative → 状态机简单、易证正确。  
- 预留 `individualAcks` → Shared 时不必改存储模型。  
- 刷盘与消息 QPS 解耦 → Meta 可扩容、不被 ack 打爆。

## 2. 数据模型

```text
Subscription {
  topic, name, type: Exclusive|Failover|Shared|KeyShared,
  createdAt
}

Cursor {
  topic, subscription,
  markDelete: Position{ledgerId, entryId},  // 前缀已确认
  individualAcks: AckSet,                  // M1 空；稀疏位图/区间
  version,
  lastPersistAt
}

Position 全序: (ledgerId, entryId) 按 LedgerIndex 链序 + entryId
```

AckSet 演进（M3）：按 **user ledger** 分条持久化（防单 value 膨胀），定期把连续前缀合并进 markDelete。

## 3. 正常路径

### 3.1 Exclusive + Cumulative（M1）

1. Subscribe → 若无 cursor，初始 `markDelete = latest LAC`（或 earliest）。  
2. Dispatcher 从 markDelete 下一位置读。  
3. AckCumulative(pos)：CAS 仅允许位置前移。  
4. 持久化可合并：内存先推进；每个订阅按 `OM_CURSOR_FLUSH_MS`（默认 1000ms）限速刷 Meta。

### 3.2 Failover（M2）

- 多 Consumer 挂同一 sub；Broker 选 active（连接序/优先级）。  
- Active 挂 → 另一实例接管；cursor 仍是一份。  
- ackTimeout：未确认超时后从累计 mark 按序重投给当前 active，不切 standby（[18](./18-dispatch-modes.md)）。

### 3.3 Shared / Key_Shared（M3）

- 多消费者分发；individual ack；同 key 有序（Key_Shared）。  
- packed entry 按 `batchIndex` 个别确认；全部下标确认后才把该 `(ledgerId, entryId)` 记入 `individualAcks`。部分确认留在 Broker 内存，崩溃后整 entry 至少一次重投。  
- 生产端 Key_Shared 必须 key-based batch 或关 batch。  
- 选路、重投、key 迁移封锁见 [18-dispatch-modes.md](./18-dispatch-modes.md)。

## 4. 故障与自愈

| 故障 | 自愈 |
|---|---|
| Broker 崩溃 | 新 owner 读 CursorStore；从 markDelete 后至少一次投递 |
| 刷盘前崩溃 | 最多重复已「内存 ack 未刷盘」区间 → at-least-once |
| CAS 冲突 | 重读；取较大位点（cumulative 单调） |
| Consumer 挂 | Exclusive：等待重连；Failover：切 active；未 ack 重投 |
| Cursor 空洞膨胀（M3） | 按 ledger 拆分；超阈值拒绝 individual / 触发告警 |
| 全订阅越过 ledger | Trim 任务 Delete CLOSED ledger + 更新 Index |

**禁止**：仅内存 cursor 无持久 → 无法自愈。

## 5. 扩容

- Cursor 按 `topic` 分片；加 Meta shard → 不同 topic 的 ack 并发 ↑。  
- 同 topic 多 sub 同片：便于 trim 扫描该 topic 全部 cursor。  
- 分区 topic：每 partition 独立 cursor 命名空间 → 消费并行随分区数升。

## 6. 与积压 / 删除

- Backlog ≈ 从各 cursor 到 LAC 的最大差距。  
- 删除 ledger 条件：所有 cursor.markDelete 越过 **且** retention 到期。Owner 自动调度见 [41](./41-trim.md)。  
- TTL：到期消息可强制推进逻辑确认。Broker 在 Produce 时把 `publishTimeMs` 写入 ledger 消息头。Dispatcher 在投递前若整条 entry 都已超过 namespace `ttlMs`，则跳过投递并强制 Ack（Shared 走 individual，其它模式走 cumulative）。Trim 扫描对已 load 的 topic 每个 durable cursor 每轮最多向前推进 64 条到期 entry。没有时间戳的旧 entry 不到期。未 load 的 topic 要等下次 load 才过期。

## 7. 不变量

1. markDelete 单调不回退。  
2. 投递位点 ≥ markDelete 之后。  
3. 持久 cursor 丢失窗口只导致重复，不导致「已确认被删后又对别的 sub 不可见」以外的跨订阅异常。  
4. **Shared（M3）**：`CasAdvance` 的 markDelete **不得跳过**仍存在于 `individualAcks` 的空洞；Meta 持久化须 **原子**包含 `{markDelete, individualAcks}`。Unload **必须**刷整份 CursorValue。违反则 trim 可永久丢未 ack 消息。  

## 8. 阶段

- M1：Exclusive + Cumulative + 合并刷盘。  
- M2：Failover + ack timeout。  
- M3：Shared/Key_Shared + individual + 按 ledger 拆 ack 存储。

### 8.1 实现状态

- `ensure_cursor` + Subscribe `seed_read_head(markDelete)`；`initialPosition` Earliest|Latest。Earliest 必须先按 Index **重读** ledger 链，再取链头 `(first, -1)`；不得用可能缺前驱的本地缓存当链头。
- Ack → CursorFlusher 按订阅限速刷盘（默认每 sub 1000ms 一次；扫描 50ms；每轮最多 1024 个脏订阅；跨 sub 并发默认 64；`OM_CURSOR_FLUSH_*`）。cursor CAS 随活跃订阅数增长，不随 Ack QPS 线性涨。Unload/Drain/trim `flush_now` 忽略限速。  
- 每个 coalesce 窗口内，同一 `(topic, sub)` 的 cumulative + individual 走 **`cas_flush_acks` 一次主 cursor CAS**；仅对 **dirty ledger** 拆写/删除 `cur/…/{sub}/l/{ledgerId}`（M3）。CAS / 传输失败时把同一 job **重新入队**，下一轮再刷；cursor 已被删除则 `cas_flush` 返回 Ok，不再重建。刷盘用的账本链：Owner 已 load 时取 ManagedLedger 内存 `ledger_ids`，各本 last/closed 走 LedgerMeta 进程缓存。  
- Shared：`cas_advance` / `cas_flush_acks` **禁跳** individual 空洞。连续前缀合并进 `markDelete`；当前 ledger **CLOSED**（OL Meta；`IN_RECOVERY` 不算 CLOSED）且 mark 到达成功读到的 `lastEntryId` 后，按 Index **链序**跳到下一本再继续合并。`lastEntryId` 查询失败时 compact 不得跨本。空 CLOSED（`lastEntryId=-1`）仅当 mark 为 `-1` 且 entry 0 确认不存在时可跳；entry 0 仍可读、或读失败但未确认不存在时 compact 不得跨本。  
- `individualAcks` 落盘为按 ledger 的闭区间 `[{ledgerId, ranges:[[start,end],…]}]`；读路径仍接受旧的 `[{ledgerId, entryId},…]` 列表，下次 compact / flush 改写成区间。  
- Subscribe 与 trim 扫描会对已有 cursor 做 `cas_compact_cursor`（合并 + 改写编码）。  
- CloseConsumer / 断连 **保留** durable cursor，以便同名订阅重连。显式删除订阅：`DELETE .../topics/{topic}/subscriptions/{sub}`（`omctl topics delete-subscription`）停本地 dispatcher 并删主 cursor 与 `/l/` 拆分 key。  
- 删 topic（含 force）同时删该物理 topic 下全部 `cur/`，避免同名重建继承旧位点。  
- Wire `Nack` → 重投队列；Broker 递增并回传 `redelivery`，**不**因超限写 `{topic}-dlq`。客户端 DLQ 见 [18 §5.1](./18-dispatch-modes.md)。
