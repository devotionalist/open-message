# Metadata 细章（分片 · CAS · 租约 · 高并发）

> Language: **中文** | [English](../../../en/develop/design/02-metadata.md)

主文档：§5、§13。通则：[00-principles.md](./00-principles.md)。  
**范围（已定）**：本章只描述 **open-message 业务元数据**。单本 **LedgerMeta / Bookie 注册 / AutoRecovery** 由 [open-ledger](../../../open-ledger/) 自管，见 [19-open-ledger-integration.md](./19-open-ledger-integration.md)。

## 1. 为何合理

- 权威状态外置 → Broker 无状态可迁。  
- **按 key 分片** → 扩容提升**异 key 并发**。  
- **LedgerIndex 只存 ledgerId 链**（小 value）；账本详情在 open-ledger，避免与存储 Meta 双写。  
- Lookup/cursor 与消息 QPS 解耦 → 业务 Meta 不先被打爆。  
- **生产 Meta 仅 Oxia**（单测可用 `memory`）：**放弃 OpenKV**，避免同时维护两套 Meta gRPC 栈；Oxia 为唯一生产后端。

## 2. 子系统与分片

每条记录外加公共信封字段 **`version`（Cas 单调 +1）**；下表 Value 为业务载荷。完整类型见 §2.1。

| Store | Key | Value 要点 | 分片 |
|---|---|---|---|
| **OwnershipStore** | `own/{tenant}/{ns}/{bundleId}` | `brokerId`；`brokerAddr`；`epoch`；`leaseExpireAt`；`isolationGroup?` | hash(bundleId) |
| **LedgerIndex** | `idx/{tenant}/{ns}/{topic}` | `ledgerIds[]`；`openLedgerId?`；`openStateHint?`（非权威，权威 state 在 open-ledger）；`truncatedBefore?`；`fullyAckedAt?`；**`version`≡chainVersion** | hash(topic) |
| **CursorStore** | `cur/{tenant}/{ns}/{topic}/{sub}` | `markDelete`：`{ledgerId, entryId}`；`individualAcks` | hash(**topic**) |
| **NodeStore** | `node/broker/{id}` | Broker：`addr`；`status`；`lastHeartbeatAt`；`isolationGroups[]`；`labels?`（**不含 Bookie**；Bookie 注册在 open-ledger） | **单分片 / 固定小集** |
| **TenantStore** | `tenant/{tenant}` | `adminRoles[]`；`allowedClusters[]`；`resourceQuotaBytes?`（design/07 M1） | hash(tenant) |
| **NamespacePolicyStore** | `ns/policy/{tenant}/{ns}` | `retentionMs`；`backlogBytes`；`persistence{E,Qw,Qa}`；`publishRate*`；`dispatchRateMsg`；`ttlMs`；`minBrokers`/`minBookies`；`isolationGroup` | hash(tenant/ns) |
| **SchemaStore** | `sch/{tenant}/{ns}/{topic}` | `versions[]`；`compatibility` | hash(topic) |
| **RoutingTable** | `meta/routing` | `epoch`；`numShards`；`shards[]` | 协调分片 / 固定配置片 |
| **BookieCreateCapacity** | `meta/bookie-create` | `writableHighwater`（Create 准入高水位，[07 §4.1](./07-multitenancy.md)） | 单 key |

**不在本仓**：`ledgers/{ledgerId}` LedgerMeta、bookie registry、underreplicated 队列 → **open-ledger Metadata**。

路由：`shardId = hash(partitionKey) mod N` 或 consistent hash；节点缓存 `routingEpoch`，遇 `ErrWrongShard` 拉新表。

## 2.1 数据结构（权威定义）

Metadata 整体是 **分片 KV**：每条记录 `(key, value, version)`，通过 `Cas(key, expectVersion, newValue)` 更新。下面是各 Store 的 **key / value** 形态（逻辑模型；编码可为 Protobuf/JSON，实现另定）。

### 通用信封

```text
Record<T> {
  key:     string          // 见各 Store；也是 partition key（或由其导出）
  value:   T
  version: uint64          // 每次成功 Cas +1；期望版本不匹配则冲突
}
```

### OwnershipStore

```text
Key:   "own/{tenant}/{namespace}/{bundleId}"
       // bundleId 建议编码为 hexRange，如 "00000000-7fffffff"

Value: OwnershipRecord {
  brokerId:      string     // Primary 节点唯一 ID
  brokerAddr:    string     // host:port，便于 Lookup 返回
  epoch:         uint64     // fencing token；Acquire/Promote 成功 +1
  leaseExpireAt: int64      // Metadata 服务端时间 UnixMilli
  lastRenewAt:   int64?     // 最近一次成功 Renew（Meta 服务端时间）；供 Standby 早探测
  isolationGroup: string?   // 可选，多租户隔离
  standby: StandbyInfo? {   // M3 Warm Standby；缺省 = 仅冷切主（见 16）
    brokerId:   string
    brokerAddr: string
    syncEpoch:  uint64
    ready:      bool
    assignedAt: int64
  }
}

// 空闲：key 不存在，或显式
Value empty: { brokerId: "", epoch: 0, leaseExpireAt: 0 }
```

API 增量（与 [16](./16-warm-standby.md) 同一 CAS 面）：`AssignStandby` / `ClearStandby` / `PromoteStandby`；冷路径仍 `TryAcquire`（过期或 Unload）。

### LedgerIndex（topic → 账本链，value 保持小）

```text
Key:   "idx/{tenant}/{namespace}/{topic}"
       // 分区 topic 使用物理名，如 "my-topic-partition-3"

Value: LedgerIndexValue {
  ledgerIds:     uint64[]   // 有序；历史 + 当前
  openLedgerId:  uint64?    // 当前可写；无则 null（恢复中/空 topic）
  // 可选摘要，避免每次读 Meta：
  openStateHint: OPEN|IN_RECOVERY|CLOSED|NONE
  truncatedBefore: uint64?  // 已 trim 掉的前缀 ledgerId 下界（可选）
  fullyAckedAt: map[ledgerId]unixMs?  // 全 durable cursor 首次越过该 CLOSED 本的时刻（retention 时钟）
}
// Record.version 即 chainVersion
```

### LedgerMeta（不在本仓）

单本账本详情（E/Qw/Qa、state、fragments、lastEntryId、**OffloadLocation**…）由 **open-ledger** 持久化并 CAS。  
**OffloadLocation 只挂 open-ledger LedgerMeta**，本仓 LedgerIndex **不存**。  
Broker 经 open-ledger Client 创建/关闭/恢复；**禁止**在 open-message Metadata 再写一份。见 [20-broker-openledger-contract.md](./20-broker-openledger-contract.md)。

### CursorStore

```text
Key:   "cur/{tenant}/{namespace}/{topic}/{subscription}"

Value: CursorValue {
  markDelete: Position      // cumulative 前缀位点
  individualAcks: AckSet    // M1 空；M3 启用
  // 落盘：[{ledgerId, ranges:[[start,end], …]}, …]  // 闭区间；兼容读旧 [{ledgerId, entryId}, …]
}

Position {
  ledgerId: uint64
  entryId:  int64           // -1 表示「该 ledger 之前全部确认」类哨兵，可选
}
```

分片键取 **topic**（忽略 subscription 后缀），保证同 topic 多订阅落同片，便于 trim 扫描。

### NodeStore（仅 Broker；小表，单分片）

```text
Key:   "node/broker/{brokerId}"

Value BrokerNode {
  addr: string
  status: ALIVE|DRAINING|DEAD
  lastHeartbeatAt: int64      // Meta 服务端时间
  isolationGroups: string[]
  labels: map<string,string>  // 可选容量标签
}
```

Bookie 注册 / 磁盘水位 / READONLY → **open-ledger** registry（选 ensemble 由 open-ledger Client 完成）。

### SchemaStore（L3：Admin 可注册/查询；默认不强制校验 Produce）

```text
Key:   "schema/{tenant}/{namespace}/{topic}"   // om_metadata::schema_key

Value: SchemaValue {
  typeName: string,   // e.g. Bytes | Json | Avro
  data:     string,   // definition as provided by Admin
  version:  uint64    // monotonic on put
}

Admin:
  PUT /admin/v1/topics/{tenant}/{ns}/{topic}/schema?type=…&data=…
  GET /admin/v1/topics/{tenant}/{ns}/{topic}/schema
```

兼容策略（BACKWARD/…）与 Produce 强制校验：**未启用**（避免破坏现有客户端）；另开里程碑。

### 路由表（集群级配置，非业务热点）

```text
Key:   "meta/routing"         // 放协调分片或固定配置分片

Value: RoutingTable {
  epoch:     uint64
  numShards: int
  shards:    []{ shardId, peers[]addr, keyRange_or_slots }
}
```

### 逻辑关系（非外键，靠约定）

```mermaid
flowchart LR
  Own[OwnershipStore] -.->|schedules| Topics
  Idx[LedgerIndex] -->|ledgerId_refs| OL[open-ledger_LedgerMeta]
  Cur[CursorStore] -->|Position.ledgerId| OL
  Own -->|brokerId| Br[NodeStore_broker]
```

**不存**：消息 payload、journal、**LedgerMeta / Bookie registry / AR 队列**（open-ledger）、Bookie 本地 entry。

## 3. 单分片并发模型

- 每 shard = 独立复制组（Raft-like）；**同 key 线性化，异 key 并行**。  
- API：`Get` / `Cas(expectVersion)` / `Delete`。  
- `expectVersion == 0` 表示 create-if-absent。Oxia 分片上第一条记录的 `version_id` 可以是 `0`，适配层对外暴露 `version_id + 1`，避免把已存在记录的更新误当成创建。  
- 禁止跨 key 事务；跨 key 用有序步骤 + 幂等补偿。

### 3.1 滚本算法（已定：预创建后继 → 挂链切写 → 旧本排空后自动 Close，禁止跨系统单 CAS）

**为何不用「一次 CasCloseAndAppend」**

| 方案 | 结论 |
|---|---|
| 单 CAS 同时改「关旧本 + 挂新本」 | 只在 **LedgerMeta 与 Index 同一套 KV** 时可能；现已拆成 open-ledger Meta + 本仓 Index，**无法跨系统原子** |
| **预创建 → 挂链切写 → 旧本排空后 Close + 补偿** | **已定**：正确性靠「Index 为逻辑真相、未挂链 ledger 可 GC」；Create 与 Close 都不堵新写入 |

**预先创建（已定）**：Owner 在当前 OPEN 本仍可写时，后台 `OL.Create` 下一本后继。后继 **不**写入 Index，也 **不**接受 Append。禁止把 Create 放到写路径上才做。Idle topic（OPEN 尚无 entry）**不**预创建，避免每 topic 常驻一本未挂链后继。Owner 把当前后继 id 发布到 `/om/prep/{tenant}/{ns}/{topic}`，供全量对账当作活引用；挂链或 Unload 后删除该键。

**正常路径（优雅滚本）**

```text
前置：本 Broker 仍是 Owner；当前 openLedgerId = L_old
预操作（L_old 仍可写）：L_new = OL.Create(E,Qw,Qa,…)   // 仅 OL；Index 仍 open=L_old

切换（达到滚本条件即执行，不等旧本 Close）：
1. Cas LedgerIndex(topic, ver):
     ledgerIds.append(L_new)
     openLedgerId = L_new
   成功后 **立即**向 L_new 赋新 entryId / Append
2. L_old 不再接受新写；已在途 Append 继续完成
3. L_old in-flight 排空后 OL.Close(L_old)   // 后台自动；权威在 open-ledger
4. 后台预创建再下一本
```

挂链必须先于向 L_new 的成功 Receipt，否则消费侧按 Index 找不到新本。旧本 Close **不得**挡在新本写入之前。

**切主滚本**：先 `OL.Fence+Recover(L_old)`（钉尾），再 Create 新本并 Cas 挂链。旧 Owner 内存里未挂链的预创建本 **不得挂回**（见 [22](./22-orphan-gc.md)）；不要假设旧 Writer 还会 Close。

**并发**：同 topic 滚本只允许 Owner 执行；Cas 冲突则重读 Index——若 `openLedgerId` 已是别人挂上的新本，则本轮滚本结束，改用该本写。同一 Owner 上对该物理 topic 的首次 Produce / Subscribe **必须 singleflight load**：后到者等待同一次 `ManagedLedger` load 完成，禁止并行 `Fence+Recover` 当前 OPEN 本。并行 load 会把在途写 Fenced 并滚到后继本，消费 Earliest 若只看见后继就会丢前缀。挂链成功后本地 ledger 链必须按 Index 重读，不得只把新 id 推到可能缺前驱的缓存上。

**失败补偿**

| 失败点 | 状态 | 自愈 |
|---|---|---|
| 预创建失败 | L_old 仍 OPEN 可写 | 重试预创建；**不**挂链、**不**切写 |
| Create 准入拒绝（可写 Bookie 低于 high-water 比例门槛） | 故障前已预创建的后继仍未挂链 | **不**挂链、**不**切写；L_old 仍满足 Qa 则继续写，否则 produce 失败并由客户端重试。禁止把故障前预创建本铺到剩余 Bookie 上（[07 §4.1](./07-multitenancy.md)） |
| 挂链返回失败 | 结果可能已提交（超时/丢响应） | **必须重读 Index**：若 `openLedgerId` 已是 L_new → 视为成功并切写；若仍是 L_old → 继续写 L_old 并重试 Cas；重读也失败 → 本轮不切写，下次滚本幂等挂链 |
| 挂链确认未成功 | L_new 存在但未挂链；L_old 仍接新写 | **重试 Cas**；永久失败 → **MarkOrphan(L_new)** + [22](./22-orphan-gc.md)；继续写 L_old |
| 挂链成功 | 新写已切到 L_new | 后台排空并 Close L_old；预创建下一本 |
| L_old Close 失败 | L_old 仍 OPEN/IN_RECOVERY，Index 已 open=L_new | 重试 Close/Recover；**不**回切 open 到 L_old |
| Unload 时仍有未挂链预创建本 | 该本不在 Index | **MarkOrphan** |
| Unload 时仍有 draining 旧本 | 旧本可能仍 OPEN | 排空后 Close |

**不变量**

1. `LedgerIndex.openLedgerId` 至多一个；为 null 仅允许短暂恢复窗。  
2. Index 中每个 id **必须**能在 open-ledger 查到对应 LedgerMeta（最终）；允许短暂「OL 有、Index 无」（预创建未挂链 / orphan）。  
3. **禁止** Index 指向尚未 Create 成功的 id。  
4. 已 Receipt 的 entry 只依赖其所在 ledger 在 open-ledger 的持久尾；L_old 在途写完成前可以仍为 OPEN。  
5. 预创建后继在挂链前不得当作 `openLedgerId` 写入。  
6. 同一时刻至多一本接受**新** entryId；draining 旧本只完成已赋号的在途写。

## 4. Ownership 租约

```text
TryAcquire(bundle, brokerId, leaseTTL):
  if missing OR now>leaseExpire OR (same broker renew):
    CAS epoch' = epoch+1 (or 1), leaseExpire=now+TTL
  else deny

Renew(bundle, brokerId, epoch, leaseTTL):
  CAS only if brokerId+epoch match

Unload(bundle, brokerId, epoch):
  CAS clear if match
```

- 心跳续约周期 ≪ TTL（如 renew=3s, TTL=15s）。  
- 检测宕机：TTL 过期 → 他者 Acquire（L2 自愈）。  
- 时钟：以 **Metadata 分片服务端时间** 比较 leaseExpire。

## 5. 故障与自愈

| 故障 | 检测 | 隔离 | 收敛 | 续服 |
|---|---|---|---|---|
| 分片 leader 切换 | 客户端超时 | — | 重试 Cas/Get | 自动 |
| 分片迁移动中 | `ErrShardMoving` / `ErrWrongShard` | 写短暂拒 | 更新 routingEpoch 再试 | 自动 |
| Ownership 双主竞态 | CAS | 仅一者成功 | epoch 单调 | 败者停写 |
| Broker 持有过期 epoch | 写时校验 / Meta Renew 失败 | 本地 fence topic | Unload 或自杀该 bundle | 他者 Acquire |
| Meta 脑裂（实现必须防） | raft 选举 | 旧 leader 任期失效 | 单 leader | — |
| Orphan ledger | GC | — | Delete 无索引引用且 CLOSED/超时未挂链 | 后台；细则 [22-orphan-gc.md](./22-orphan-gc.md) |

**雪崩防护**：Client/Broker 对 Meta 使用指数退避 + jitter；`ErrShardMoving` 不立即打满重试。

## 6. 扩容（抬高并发的正确姿势）

```mermaid
sequenceDiagram
  participant Ops
  participant Coord as MetaCoordinator
  participant A as ShardA
  participant B as ShardB
  Ops->>Coord: Split(A, keyRange)
  Coord->>B: CreateShard
  Coord->>A: BeginMove(range)
  Note over A: affected keys return ErrShardMoving
  Coord->>B: BulkCopy(range)
  Coord->>Coord: Publish routingEpoch+1
  Coord->>A: Drop(range)
  Coord->>A: EndMove
```

| 扩容手段 | 写并发 | 读并发 |
|---|---|---|
| **加分片 + split** | ↑（目标手段） | ↑ |
| 单分片加 follower | 基本不变 | ↑ |
| 只加空闲机器不 split | 不变 | 不变 |

验收：均匀随机 key 的 Cas QPS 随 shard 数近似上升；迁移期间无关 key 的 P99 不明显恶化。

## 7. 热路径降载（否则无法扩到高消息并发）

### 7.0 澄清：不是每条消息都写 Metadata

**结论：否。** Produce / Consume 的热路径写的是 **LedgerStore（Bookie）**，不是 Metadata。

| 操作 | 每条消息是否写 Metadata？ | 实际写哪里 |
|---|---|---|
| **Produce（Push/Send）** | **否** | 只 `Append` 到当前 OPEN ledger 的 Bookie（Qa 确认）；MessageID 在内存分配 |
| **Consume（推送/拉取读）** | **否** | 从 EntryCache 或 Bookie `Read` |
| **Ack** | **默认否（逐条）** | 先更新 Broker 内存 cursor；每个订阅按默认 1000ms 限速 `CasAdvance` CursorStore |
| Lookup / 建连 | 偶尔读 Ownership（可缓存） | 不写，或仅续约心跳 |

**Produce 才会写 Metadata 的时机（远低于消息 QPS）**：

- 滚本：当前本仍可写时预先 Create 后继；切换时 Cas 挂链并立刻写新本；旧本排空后自动 Close  
- 写失败换 fragment：由 **open-ledger Client** 更新其 LedgerMeta（Broker 不写）  
- 幂等开启（`PERSIST_IDEM`）：每个 producer 首次 hydrate 读一次 `idem/…`；之后内存去重；Receipt 前按 producer 合并 Cas，禁止每条 Send 各做一次 Meta get + Cas  

- Owner 变更 / Recover：Fence 相关 Meta 状态  

**Consume/Ack 写 Metadata 的时机**：

- Cursor 按订阅限速刷盘：每个 `(topic, sub)` 默认最快 **1000ms** 写一次 CursorStore（`OM_CURSOR_FLUSH_MS`）；扫描周期 50ms，每轮最多刷 `OM_CURSOR_FLUSH_MAX`（默认 1024）个脏订阅。禁止用 Broker 全局 50ms/256 条把大量脏订阅同时打成 CAS。  
- 同一刷盘内每 `(topic, sub)` **一次**主 cursor CAS（`cas_flush_acks` 合并 cumulative + individual）；individual 另按 ledger 拆 key，value 同样是区间 AckSet  
- Shared 刷盘带上账本链与各本 `lastEntryId`：Owner 已 load 时用内存 `ledger_ids`，禁止每次刷盘 `get_index`；CLOSED 本的 last/state 走 Close/load 预热后的 LedgerMeta 缓存。连续 ack 合并进 `markDelete`，CLOSED 本确认完后跨本继续合并；Subscribe / trim 也会 compact 已有 cursor  
- 订阅创建、Unload 前强制 flush  

若做成「每 Produce/每 Ack 都同步 Cas Metadata」，Meta 会先于 Bookie 成为瓶颈，**违反 §7 目标与扩容模型**——视为设计缺陷。

### 7.0.1 「消费到哪里了」记在哪

用户问的消费进度 ≠ 消息正文。

| 记什么 | 记在哪 | 形态 |
|---|---|---|
| **消费进度（权威）** | Metadata **CursorStore** | `markDelete = (ledgerId, entryId)`，按 `(topic, subscription)` 一条记录 |
| **消费进度（热）** | Owner Broker **内存** | 先推进，再合并刷到 CursorStore |
| **消息正文** | **Bookie / Ledger** | 不因 ack 被「搬家」；位点越过且 retention 允许后整本 ledger 删除 |

```text
CursorStore key:  cur/{tenant}/{ns}/{topic}/{subscription}
value:            { markDelete: { ledgerId, entryId }, version, ... }

含义: 该订阅已确认消费完 markDelete 及之前；下次从下一条开始推。
```

- 换 Broker / 进程重启：新 owner **读 CursorStore** 恢复进度（可能重复一小段未刷盘 ack → at-least-once）。  
- 同一 topic 多个 subscription = 多条 cursor，互不影响。  
- M1 只做 cumulative；individual 空洞预留在同一条 Cursor 记录里（见 §2.1）。

### 7.1 降载手段

1. Broker **Owner 缓存**（TTL ≤ lease 剩余）。  
2. Owner 上 **LedgerIndex 本地镜像**（以 chainVersion 校验）。  
3. Cursor **合并刷盘**（禁止默认每 ack 同步写 Meta）。  
4. 目标：`Meta写QPS << 消息QPS`（通常差几个数量级）。

## 8. 不变量

1. 任意 API 含 partition key；Lookup 禁止全集群扫描。  
2. 同 bundle 至多一个有效 (brokerId, epoch)。  
3. 某 topic 至多一个 openLedgerId 在 Index 中。  
4. LedgerMeta 与 Index 最终一致（允许短暂 orphan，由 GC 收）。  

## 9. 底层存储选型（已定）

Metadata **对外**永远是分片 KV + `Cas(version)`。  
**对内生产后端仅 Oxia（已定）**；单测可用进程内 `memory`。**OpenKV 已放弃**（避免双 Meta gRPC 栈）。

| 后端 | 配置 | 地位 |
|---|---|---|
| **Apache Oxia** | `METADATA_BACKEND=oxia` | **默认 / 唯一生产后端** |
| `memory` | `METADATA_BACKEND=memory` | **仅单测** |
| **OpenKV** | — | **已拒绝**；不再支持 |

不再以自研 Pebble/Raft Meta 为主路径。

### 9.1 统一适配层

```text
Broker / Proxy
    │  Get / Cas(key, expectVer) / Delete
    ▼
Metadata 适配层（本仓 · 同一 Store 接口）
    │
    ├── oxia   → Apache Oxia client（version / compare-and-put）
    └── memory → 进程内 map + per-key version（仅单测）
```

| 我们负责 | 后端负责 |
|---|---|
| key 编码、各 Store 语义、滚本多步补偿 | 分片、持久、副本 HA |
| Ownership 租约（value 内 `leaseExpireAt` + Cas；TTL 仅辅助） | 提供 Cas + Get |
| `METADATA_BACKEND=oxia\|memory`；生产禁止 `memory` | Watch（有则接 Standby） |

生产后端（Oxia）须验收：

| 能力 | 用途 |
|---|---|
| 按 key 版本 CAS | Ownership、滚本、cursor |
| 分片扩展后异 key 写并行 | 加节点抬 Meta 并发 |
| 低延迟 Get；Cas 后可读自己的写 | Lookup / Fence |
| 持久 + HA | 权威 Meta |

### 9.2 Oxia（唯一生产）

| 项 | 约定 |
|---|---|
| 为何唯一生产 | 为大规模 meta 设计；与 Pulsar 元数据演进同向；**放弃 OpenKV** 以免双 Meta gRPC 栈 |
| 客户端 | 官方 / 社区 Oxia client。session 死亡（`session no longer exists`）时桥线程重建 client 并重试该请求一次 |
| 加分 | Watch、session/TTL（抢主权威仍 Cas + epoch） |
| 数据面 HA | **3** 个 data server；namespace `default` 的 `replicationFactor=3`、`initialShardCount=3`。任一 server 丢失后仍可 Get/Cas |
| Coordinator | 独立 Deployment **1** 副本。集群配置放 ConfigMap；集群状态用 `--metadata=configmap` 持久化，重启后可恢复。官方 Kubernetes 资源模型即单 coordinator。数据 Get/Cas 在 server 副本上，不经 coordinator |
| 客户端拨号 | 仍用 headless `oxia.<ns>.svc.cluster.local:6648`。Service 只选 data server，不选 coordinator |
| 禁止当生产拓扑 | `oxia standalone` / 单 server。standalone 数据目录与 cluster `/data/db`+`/data/wal` 不兼容，切换须重建 Meta PVC 并让 Bookie / Broker 重新登记 |

Coordinator 本阶段不是 raft 三副本：coordinator 重启窗口内已分配 shard 的读写可继续，新的 shard 调度要等 coordinator 回来。多故障域（跨节点）由生产集群节点数保证；单节点 Colima 只能验证进程级 HA，见 [32](./32-operations.md) 与 local-k8s。

### 9.3 本地部署

- 默认 profile：部署 **Oxia HA**（coordinator×1 + server×3，RF=3）；`METADATA_BACKEND=oxia`。  
- 单测：`METADATA_BACKEND=memory`（不部署 Meta 集群）。  
- 数据盘跟 Oxia server 走（hostPath / PVC）。客户端地址保持 `OXIA_ADDR=oxia.open-message.svc.cluster.local:6648`。细则见 [deploy/local-k8s.md](../../test/deploy/local-k8s.md)。

### 9.4 不选作主路径 / 终态

| 引擎 | 地位 |
|---|---|
| **OpenKV** | **已拒绝**（避免双 Meta gRPC 栈） |
| 自研 Pebble + 每分片 Raft Meta | **不作为主路径** |
| 进程内 map | **仅单测** |
| ZK / 单 etcd 堆全量业务 meta | 不作终态 |
| MySQL / Redis Cluster 当权威 Meta | 不作终态 |
| open-ledger / Bookie | **消息体**，不是 Meta |

**Bookie Journal ≠ Meta**：消息在 open-ledger；Meta 只存小 KV（生产 = Oxia；单测 = memory）。

## 10. 阶段

- **M0**：Metadata 接口 + `memory`；**Oxia 适配骨架**。  
- **M1**：默认 **Oxia**；本仓 Cas：**Ownership / LedgerIndex / Cursor / BrokerNode**（**无** LedgerMeta）。  
- **M2+**：Oxia 分片扩容；Watch 接 Standby（见 F3.7）；与 Warm Standby 同里程碑。