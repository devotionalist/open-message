# Ledger Trim 调度（OM）

> Language: **中文** | [English](../../../en/develop/design/41-trim.md)

上游：[01](./01-ledger.md)、[04](./04-cursor-subscription.md)、[07](./07-multitenancy.md)、[19](./19-open-ledger-integration.md)、[22](./22-orphan-gc.md)、[24](./24-offload.md)。  
合理性模板：[37](./37-design-rationale.md)。

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | 消费完成后 CLOSED ledger 仍占 Bookie 盘；无调度则只能人工删 |
| 选型 | **调度在 OM Broker（topic Owner）**：读 Index / Cursor / retention；先摘 Index 再 `Client.Delete` |
| 放弃 | 把调度放进 OL（OL 不解释 topic/订阅）；Broker 自扫 Bookie 盘；先 Delete 再摘 Index |
| 代价 | 滚本后才有 CLOSED 前缀；retention>0 需持久 `fullyAckedAt`；摘链成功 Delete 失败走 orphan |
| 验收 | 无订阅不删；任一 cursor 未越过不删；OPEN 不删；Index 先于 OL Delete；单测见 `trim` / `unlink_trim_prefix` |
| 条数滚本 | 默认 **100000** 条（`OM_ROLL_MAX_ENTRIES`）。更少会频繁 Create/挂链；不滚则 OPEN 尾部无界，Recover 成本升（[15](./15-availability-failover-window.md) D）。`0` 关闭条数滚本，仍可由全 ack / 时间滚本关本。已接受：OPEN 上未满 10 万条的已消费数据要等滚本后才 trim |

## 1. 已定边界

| 角色 | 做 | 不做 |
|---|---|---|
| **OM Broker Owner** | 周期扫描 owned topic；判定资格；Cas 摘 `LedgerIndex`；调 OL Delete | 扫 Bookie 目录；删 OPEN；无 durable 订阅时删 |
| **OM Meta** | Index 链、`truncatedBefore`、`fullyAckedAt`；Cursor markDelete | 存 entry 字节 |
| **OL Client / Bookie** | `Delete` / 失败后 `MarkOrphan` | 读 `/om/` Cursor 或决定 retention |
| **Nondurable reader** | — | 不进入 trim 闸门（[40](./40-nondurable-reader.md)） |

## 2. 资格

一本 ledger 可 trim，当且仅当：

1. 它是 Index 链上 **OPEN 之前** 的前缀成员；
2. OL LedgerMeta 为 **CLOSED**（权威；不用 Index hint；须能解码当前与旧版 Oxia JSON，见 [19](./19-open-ledger-integration.md)）；
3. 该 topic **至少有一个** durable cursor，且 **每一个仍存在的** `markDelete` 已越过该本（链序比较；空 CLOSED 的 `lastEntryId=-1` 时 mark 落在该本且 `entryId>=-1` 视为越过）。`lastEntryId` 必须来自成功的 OL 查询；查询失败或账本非 CLOSED 时停在该本，不得把失败当成空本 `-1` 去判定「已越过」。若查询得到 `-1` 但 entry 0 仍可读，或 entry 0 读失败且未确认不存在，同样停在该本。废弃订阅必须先 `DELETE .../subscriptions/{sub}` 删掉 cursor，否则会继续挡住 trim；
4. namespace `retention_ms<=0`（未设：确认后即可删），或 `now >= fullyAckedAt + retention_ms`。

`fullyAckedAt` 在首次观察到「全 cursor 越过」时写入 Index，避免 Broker 重启重置保留时钟。

## 3. 步骤（单 topic）

```text
Owner tick
  → flush Cursor
  → 必要时滚本：
       条数 `OM_ROLL_MAX_ENTRIES` 默认 100000（0=关）
       时间 `ROLL_EVERY` 秒（0=关）
       或 OPEN 非空且全部 durable cursor 已越过该 OPEN（关本后才可 trim）
  → Serving 路径 Recover 链上残留 OPEN（不含当前可写 open），并重试滚本后未 Close 的旧本
  → 无 durable 订阅？停
  → 对 CLOSED 前缀：先 fence+recover 仍 OPEN 的链头，再逐本：CLOSED？全 cursor 越过？retention？
  → 再读一遍 cursor；任一落后则停
  → Cas Index 摘前缀（禁止含 OPEN）
  → Client.Delete；失败则 MarkOrphan
  → 刷新本地 ledger 链；Dispatcher 若 mark 落在已删本则从新链头继续
```

顺序固定：**先 Index 摘链，再 OL Delete**。反过来会留下 Index 指向已删本（`index_ledger_missing_ol`）。

## 4. 滚本

Trim 只删 CLOSED。OPEN 本上的已消费数据要先 Close。Owner 在同一 tick：

- 当前 OPEN `lastEntryId+1 >= OM_ROLL_MAX_ENTRIES`（`0` 关闭条数滚本）→ 挂上**已预先创建**的后继并立刻切写；旧本排空在途后自动 Close（禁止关本后再现场 Create）。Close 失败则后台按 50ms…1s 退避一直重试，直到成功或本机 fence；
- 或 `ROLL_EVERY>0` 且距上次滚本已超过该秒数、且 OPEN 非空；
- 或该 topic 至少有一个 durable cursor，且每一个都已越过当前非空 OPEN。OPEN 关本后下一轮才进入 CLOSED 前缀。

## 5. 配置

| Env | 默认 | 含义 |
|---|---|---|
| `OM_TRIM_EVERY_MS` | 10000 | Owner 扫描周期 |
| `OM_ROLL_MAX_ENTRIES` | 100000 | 条数滚本；0 关闭 |
| `ROLL_EVERY` | 未设 / 0 | 时间滚本秒数 |

指标：`trimDeleted`、`ledgerRolls`（`/admin/v1/stats`）。每 topic 的链长、CLOSED 数、OPEN 条数在 `/metrics/topics`（`om_topic_ledgers` / `om_topic_closed_ledgers` / `om_topic_open_entries`）。

## 6. 阶段

- 本版：自动 trim 调度 + 条数/时间滚本。Offload 状态机仍见 [24](./24-offload.md)（未校验不得删热）。
