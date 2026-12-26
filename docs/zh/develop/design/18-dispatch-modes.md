# 消费分发设计：常规消息分发模式

> Language: **中文** | [English](../../../en/develop/design/18-dispatch-modes.md)

通则：[00-principles.md](./00-principles.md)。游标细节：[04-cursor-subscription.md](./04-cursor-subscription.md)。背压：[08-client-backpressure.md](./08-client-backpressure.md)。

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | 业务要 pub-sub / 队列 / 主备 / 按 key 有序，但不应四套存储 |
| 选型 | 同一 ManagedLedger + 多 subscription + Dispatcher 四模式 |
| 放弃 | 每模式一份消息副本；Shared 用 cumulative 跳洞 |
| 代价 | Shared/Key_Shared 实现与位点复杂度（M3） |
| 验收 | 18 各模式表；Shared Cas 禁跳 individualAcks 空洞 |

## 1. 目标

在 **同一套日志（ManagedLedger）** 上支持业界常规分发模式，而不是为每种模式单独存一份消息：

| 业务说法 | 本系统机制 |
|---|---|
| 发布订阅（多订阅组各收全量） | 同一 topic **多个 subscription**，各组独立 cursor |
| 点对点 / 竞争队列 | **Shared** 订阅：多 Consumer 抢同一 cursor |
| 单消费者独占 | **Exclusive** |
| 主备消费 | **Failover** |
| 按 key 有序并行 | **Key_Shared** |
| 分区内全局有序 | 单分区 + Exclusive/Failover；或 Key_Shared 单 key |

**已定**：四种订阅类型均为一等能力；实现分期，但 **Dispatcher 架构按四模式设计**，避免 Shared 时推翻。

## 2. 总览架构

```mermaid
flowchart TB
  ML[ManagedLedger_log]
  subgraph subA [Subscription_A]
    CA[Cursor_A]
    DA[Dispatcher_A]
    C1[Consumer]
  end
  subgraph subB [Subscription_B_Shared]
    CB[Cursor_B]
    DB[Dispatcher_B]
    C2[Consumer]
    C3[Consumer]
  end
  ML --> CA
  ML --> CB
  CA --> DA --> C1
  CB --> DB
  DB --> C2
  DB --> C3
```

- **Topic / Partition**：一份日志。  
- **Subscription**：一组消费语义 + **一条权威 Cursor**（Metadata）。  
- **Dispatcher**：Owner Broker 内存组件，按类型把 entry 派给挂在该 sub 上的 Consumer。  
- **Consumer**：连接 + `Flow(permits)` 背压。

## 3. 四种模式详设

### 3.1 Exclusive（独占）

| 项 | 约定 |
|---|---|
| 消费者数 | 仅 1；第二个 Subscribe → 拒 |
| 顺序 | 该分区日志全局顺序投递 |
| Ack | **Cumulative**（可个别实现成对最新位点 cumulative） |
| 位点 | 单 cursor；markDelete 前移 |
| 故障 | Consumer 断 → 等重连；Broker 切主 → 新主从 CursorStore 续 |
| ackTimeout | 未确认超过 `OM_ACK_TIMEOUT_MS`：停推，从累计 mark **按序**重投给**同一**消费者；不要求新的 Flow；不是 Ack |

适用：严格单活处理、简单流水线。

### 3.2 Failover（主备）

| 项 | 约定 |
|---|---|
| 消费者数 | ≥1；仅 **active** 收消息，其余 standby |
| Active 选举 | 连接顺序 / 显式 priority（数值小优先）；Owner 内存维护 |
| 顺序 | 与 Exclusive 相同（全局有序） |
| Ack | Cumulative |
| 故障 | Active 断 → 选下一 standby，从同一 cursor 续；未 ack 重投 |
| ackTimeout | 与 Exclusive 相同：按序重投给**当前 active**；处理超时**不**切 standby |

适用：有序 + 消费端 HA。

```mermaid
stateDiagram-v2
  [*] --> NoConsumer
  NoConsumer --> ActiveAssigned: first_or_highest_priority
  ActiveAssigned --> ActiveAssigned: standby_join
  ActiveAssigned --> FailoverSwitch: active_disconnect
  FailoverSwitch --> ActiveAssigned: pick_next
```

### 3.3 Shared（共享 / 竞争队列）

| 项 | 约定 |
|---|---|
| 消费者数 | ≥1，均可收 |
| 分发策略 | 默认 **轮询**（尊重各 Consumer permits）；可选最少未确认优先 |
| 顺序 | **无全局顺序**；同消息只给一个 Consumer |
| Ack | **Individual**（必须）；禁止 cumulative |
| 位点 | 单 cursor：`markDelete` + `individualAcks` 空洞；连续前缀合并 |
| 重投 | Nack / ackTimeout → 可给**另一** Consumer（整段 packed entry；`ackSet` 跳过已确认下标） |
| 故障 | Consumer 断 → 其未 ack 进入 pending 重投队列 |

适用：任务队列、水平扩消费能力。

```mermaid
sequenceDiagram
  participant D as Dispatcher_Shared
  participant C1 as Consumer1
  participant C2 as Consumer2
  participant Cur as Cursor

  D->>C1: Message(id=10) permits
  D->>C2: Message(id=11)
  C1->>D: Ack(10)
  D->>Cur: individualAck(10) then maybe advance markDelete
  C2->>D: Nack(11)
  D->>C1: Redeliver(11)
```

### 3.4 Key_Shared（按 Key 粘性）

| 项 | 约定 |
|---|---|
| 消费者数 | ≥1 |
| 路由 | `hash(orderingKey or partitionKey) → consumer`（一致性哈希或范围）；两者皆空则回退 `hash(payload)` |
| 顺序 | **同 key 有序**；跨 key 可并行 |
| Ack | Individual |
| 生产约束 | **禁止默认乱序 batch**；须关闭 batch 或 **KEY_BASED batching** |
| 再均衡 | Consumer 增减 → 部分 key 迁移；迁移期该 key **暂停投递**直到旧 Consumer 未确认清空或超时（防双投乱序） |

适用：按用户/订单 ID 有序处理且要并行。

```mermaid
flowchart LR
  E[Entry_with_key] --> H[hash_key]
  H --> R[key_range_table]
  R --> C1[Consumer1]
  R --> C2[Consumer2]
```

## 4. Dispatcher 内部结构

```text
Dispatcher {
  subscriptionName, mode
  consumers: map[consumerId]→{ permits, inflight, priority, assignedKeyRanges? }
  cursor: CursorHandle          // 权威刷盘走 CursorStore
  readPos: Position             // 下一条待读
  redelivery: Queue/PriorityQ   // Shared/KeyShared nack/timeout
  keyRouter: KeySharedRouter?   // 仅 Key_Shared
}
```

### 4.1 统一调度循环（概念）

```text
loop:
  if redelivery not empty: prefer redelivery (respect mode routing)
  else if any consumer has permits:
    read batch from ManagedLedger at readPos (≤ LAC)
    for each entry:
      target = selectConsumer(mode, entry)
      if target == nil: break or skip (Key_Shared blocked key)
      send if target.permits > 0 else hold
      target.permits -= unpackedCount; target.inflight++
      readPos++
      # packed OMB1/OMB2: one Message frame; client unpacks
  block on Flow / Ack / attach
```

### 4.2 selectConsumer

| mode | 规则 |
|---|---|
| Exclusive | 唯一 consumer |
| Failover | active consumer |
| Shared | round-robin among permits>0 |
| Key_Shared | router(key)；若该 key 在迁移封锁集则不投 |

## 5. Ack / 重投 / 死信（跨模式）

| 机制 | Exclusive/Failover | Shared / Key_Shared |
|---|---|---|
| Cumulative ack | 支持 | **禁止** |
| Individual ack | 可选（实现可只 cumulative） | **必须** |
| Nack | 可致乱序（有序模式慎用） | 进入 redelivery |
| ackTimeout | 从累计 mark 按序重投给同一消费者 / 当前 active；**不**当 Ack，**不**因超时切 Failover | 单条重投，可给另一 Consumer |
| DLQ / Retry letter | **默认关闭**。消费端显式开启后，由 **客户端 SDK** 在重投超过 `maxRedeliverCount` 时把原消息写入事先创建的 DLQ topic，再 Ack 原订阅。Broker **不**自动建 DLQ topic、**不**在 Nack 超限时写死信 | 同左 |

### 5.1 客户端 DLQ（已定）

| 项 | 约定 |
|---|---|
| 默认 | **关闭**。未开启时 Nack / ackTimeout **一直重投** |
| 开启条件 | 消费端显式打开 DLQ，且必须配置 **已存在** 的 `dlqTopic` 与 `dlqSubscription` |
| 建 topic | DLQ topic **必须先由运维/Admin 创建**。开启 DLQ 时 Subscribe / Producer 带 `requireExisting=true`；topic 不存在 → `TopicNotFound`，**禁止**因 DLQ 自动建 topic |
| 订阅 DLQ | 开启时 SDK **必须** Subscribe `dlqTopic` + `dlqSubscription`（Earliest），以落下 durable cursor；随后可 Close 该临时 consumer。之后由业务自己的 DLQ Consumer 用同一 subscription 消费并 Ack |
| 谁写 DLQ | **客户端 SDK**（对齐 Pulsar）：收到 `Message.redelivery > maxRedeliverCount` 时，用内部 Producer 把原 header+payload 写入 `dlqTopic`；成功后 Ack 原消息；失败则 **不 Ack** |
| 上限 | 开启时 `maxRedeliverCount` 缺省 **16**。`redelivery` 由 Broker 在每次 Nack/ackTimeout 后递增并随 `Message` 回传 |
| Broker | **不**写 `{topic}-dlq`，**不**因超限丢弃或停投 |

未处理的 DLQ 消息留在 DLQ topic 的订阅 backlog 上，对应 ledger 在该 cursor 越过前不能 trim。无人订阅则 OM trim **不删**（与 Pulsar「无订阅可能丢」不同）。

**为何合理**

1. **问题**：毒消息若无限重投，会堵住有序订阅或反复占用 Shared 消费者；若 Broker 默认写固定 `{topic}-dlq`，未建 topic / 未订阅时行为含糊，且与「失败先重投」绑死。  
2. **选型**：默认关；开启则客户端写事先创建的 DLQ topic，并先订阅以留下 cursor。  
3. **放弃**：Broker 在 Nack 超限时自动写 `{topic}-dlq`；未配置 topic 名时猜默认名。  
4. **代价**：业务要先建 DLQ topic、开 SDK 开关、再单独消费 DLQ；SDK 须实现超限拦截。  
5. **验收**：默认关时 Nack 超过 16 次仍重投；开启但 DLQ topic 未建 → Subscribe/Producer `TopicNotFound`；开启且 topic+subscription 就绪后，超限消息出现在 DLQ，原订阅可继续。

**Cursor 刷盘**：Shared 下 individual 更频繁 → **合并写 + 按 ledger 拆 AckSet**（防 Meta 膨胀），见 04 / PIP-81 思路。
**洞安全（已定）**：markDelete 只升到「individual 连续前缀」；Meta Cas 拒跳洞；见 [04](./04-cursor-subscription.md) §7.4。

## 6. 与「常规模式」对照表

| 用户期望 | 配置建议 |
|---|---|
| 广播给多组业务 | 多 subscription 名（每组 Exclusive/Failover/Shared 自选） |
| 一组内负载均衡 | 一 subscription + Shared |
| 一组内主备 | Failover |
| 严格全局顺序 | 单分区 + Exclusive/Failover；关乱序 batch |
| 按用户顺序 | Key_Shared + orderingKey；生产 KEY_BASED batch |
| 多分区扩展吞吐 | Partitioned topic；每分区独立 Dispatcher |

## 7. 故障与自愈

| 故障 | 行为 |
|---|---|
| Consumer 断（Shared） | 未 ack → redelivery 给他人 |
| Consumer 断（Key_Shared） | 其 key 范围改派；先等未确认或超时 |
| Active 断（Failover） | 切 standby，同 cursor |
| ackTimeout（Exclusive / Failover） | 从累计 mark 按序重投给同一消费者 / 当前 active；不切 standby |
| Broker 切主 | 新主重建 Dispatcher；从 CursorStore 恢复；inflight 全重投（at-least-once） |
| 慢消费者 | permits=0 不再派；Shared 不影响他人 |

## 8. 扩容

- **加 Consumer（Shared/Key_Shared）**：瞬时再均衡；吞吐↑。  
- **加分区**：逻辑并行↑；与订阅模式正交。  
- **加 Broker**：随 bundle 迁走整个 Dispatcher 内存态；cursor 仍在 Meta。

## 9. 实现分期（与总计划对齐）

| 阶段 | 分发能力 |
|---|---|
| **M1** | Exclusive + Cumulative + permits |
| **M2** | Failover + Nack/ackTimeout + **客户端 DLQ（默认关）**；SDK 重试 |
| **M3** | **Shared + Key_Shared** + individual ack 完整 + key 迁移封锁 |

四种模式 **全部交付**；M1/M2 的 Dispatcher 预留 `mode`，按里程碑填齐，不从范围删除。

### 9.1 实现状态（Broker）

- **TopicRuntime** 持有 `ManagedLedger` + `subs: Map<subName, SubscriptionRuntime>`（对齐 Pulsar PersistentTopic）。
- **SubscriptionRuntime** = 固定 `mode` + 一个 **Dispatcher**（对齐 PersistentSubscription）；Exclusive busy **按 subscription**，不是按 topic。
- Subscribe：`ensure_cursor` 从 CursorStore 恢复 / 按 `initialPosition`（Earliest|Latest）创建；`seed_read_head(markDelete)`。
- Produce：`poke` 该 topic 下 **全部** subscription dispatcher。
- Dispatcher 对 packed entry **整批**投递一条 `Message`（payload=`OMB1`/`OMB2`），由客户端拆包；permits 按拆开条数扣。Shared 对 packed 消息按 `batchIndex` 确认，整 entry 全部下标 Ack 后才离开 pending。
- Dispatcher 对托管账本做有界预取（默认 500 条 / 5MiB，`OM_DISPATCH_PREFETCH` / `OM_DISPATCH_PREFETCH_BYTES`）。读路径先查 Broker 级 EntryCache（`OM_ENTRY_CACHE_BYTES`，默认 64MiB），miss 时走异步 `ReadEntries` 范围读；同一 topic 的多订阅共享 cache，避免重复 Bookie 读。单次范围读按剩余预取字节和 3MiB RPC 窗口收紧，避免一次拉 500 条大 entry 撑爆 Bookie / gRPC 帧；范围读失败则回退单条 `ReadEntry`。
- Append 在 Qa 成功后 write-through EntryCache。Cache 不是耐久权威，trim/delete 后丢弃对应 ledger 键。
- 消费热路径的 E=1 hint 读 ManagedLedger 内存中的 `e1_wait` 缓存，不再每轮 `get_index`。OPEN ledger 的 `lastEntryId` 在 writer LAC `>= 0` 且无空洞时直接用 writer 内存，跳过 OL Meta get。
- **ackTimeout**（`OM_ACK_TIMEOUT_MS`，默认 30000；`0` 关闭）：Shared / Key_Shared 对超时未确认 entry 单条重投；Exclusive / Failover 把读头回绕到内存累计 mark，按日志顺序重投给同一消费者或当前 active。有序重投不要求新的 Flow（首次投递已扣 permits）。超时不是确认，Failover 不因处理超时切主。Shared / Key_Shared 重投时若再次 `ReadEntry` 失败，该 entry 须留在 pending，下一轮 sweep 重试；不得丢掉未确认位点。
- Dispatcher 预取：`lastEntryId` 查询失败时停止本轮，不得把失败当成空本跳到后继。空本（`last=-1`）仅当 OL 报告 CLOSED 且 entry 0 确认不存在才允许跨本；entry 0 仍可读、或读失败但未确认不存在（quorum/传输失败）时停止本轮、不得跳过。`OPEN` / `IN_RECOVERY` 等待 Recover 或新 append。
- OL 读走异步 `read_entries_async` / `read_entry_async`（与 `append_entry_async` 同路径）；禁止消费热路径 `spawn_blocking` 同步读。Consumer 连接按 `OM_CONSUME_WRITE_BATCH`（默认 32）合并 Message 帧写出。
- Wire `Nack` → dispatcher 重投队列；mode 冲突 → `IncompatibleSubscriptionMode`。
- DLQ：Broker 只累计并回传 `redelivery`；写 DLQ / Ack 原消息由开启了 DLQ 的 SDK 完成。详见 §5.1。

## 10. 不变量

1. 同一 subscription 下，同一 MessageID **成功投递语义**：Shared/Key_Shared 未 ack 前可重投；ack 后不再投（正常路径）。  
2. 多 subscription 互不影响 cursor。  
3. Key_Shared：同 key 不会并发投给两个 Consumer（迁移封锁期除外的双投禁止）。  
4. 分发不写消息体；只写 CursorStore（合并）。  

## 11. 验收

1. 两 subscription 同时消费，各自独立位点。  
2. Shared 三 Consumer，消息无重复 ack 成功；杀其一，未 ack 被另一人收到。  
3. Failover 杀 active，standby 续上且有序。  
4. Key_Shared：同 key 顺序；扩 Consumer 后无同 key 并行双处理（封锁有效）。  
5. 切主后无丢确认前缀；允许未 ack 重复。  
