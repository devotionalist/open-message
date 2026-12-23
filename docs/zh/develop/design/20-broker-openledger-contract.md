# Broker ↔ open-ledger 集成契约（已定）

> Language: **中文** | [English](../../../en/develop/design/20-broker-openledger-contract.md)

上游权责：[19-open-ledger-integration.md](./19-open-ledger-integration.md)。  
open-ledger API：其仓库 `docs/design.md`（Bookie API + Client quorum）。  
合理性模板：[37](./37-design-rationale.md)。

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | 两仓边界若只靠口头 → ledgerId/ensemble/错误/Orphan 必漂 |
| 选型 | 书面契约：发号/选盘/Offload/MarkOrphan/错误映射均钉死 |
| 放弃 | Broker 本地发号；Broker 维护 bookie 列表写 Meta |
| 代价 | Client 适配层必须齐 API |
| 验收 | 20 §7 |

## 1. 调用关系

```text
ManagedLedger (open-message)
    │  open-ledger Client（Go 适配或官方 client）
    ├── Create / Close / Fence / Recover / AddEntry / Read / Delete
    ├── MarkOrphan(ledgerId)   // 滚本/挂链永久失败；见 22；写 OL Meta orphan 标记
    │       → 写/读 **open-ledger Metadata**（LedgerMeta）+ Bookie gRPC
    └── 成功后再 Cas 本仓 LedgerIndex（仅 id 链）
```

**已定**：Client API **必须**暴露 `MarkOrphan`；Broker **禁止**自扫 Bookie 目录删盘。

Broker **不**直连拼装 quorum；一律走 Client。Bookie 进程是 **openledgerd**（非本仓 `cmd/bookie`）。

## 2. ledgerId 谁发号（已定）

| 角色 | 职责 |
|---|---|
| **open-ledger Client** | 分配集群内唯一 `ledgerId`（实现：Client 调 OL Meta 的发号器 / snowflake / 序列键，细则在 open-ledger） |
| **Broker** | **不**本地生成权威 id；Create 成功后拿到 `ledgerId` 再写入 LedgerIndex |

禁止 Broker 与 OL 各发各的号导致冲突。

## 3. ensemble 谁选（已定）

| 角色 | 职责 |
|---|---|
| **open-ledger Client** | 根据 E/Qw/Qa、bookie registry、亲和/隔离标签（若有）选择 ensemble；写进 **OL LedgerMeta.fragments** |
| **Broker** | 只传策略意图（如 namespace 的 persistency E/Qw/Qa、isolation 偏好）；**不**自己维护 bookie 列表写 Meta |

写失败换 fragment：Client 换 ensemble 并 CAS **OL LedgerMeta**；Broker 无感知细节，只见 AddEntry 错误/重试结果。

### 3.1 Bookie 候选池热更新（已定）

**问题**：若 Create 候选池冻在进程启动的 `BOOKIE_ADDRS`，扩容 Bookie 必须滚动 Broker，运维面差且与「Client 按 registry 选盘」分叉。

**选型**：运行期 SoT = **OL Bookie Registry**（Oxia ephemeral：`/open-ledger/bookies/{id}`）。`BOOKIE_ADDRS`（+ 可选 `BOOKIE_IDS`）仅 **bootstrap seed**。

**Registry payload（已定）**：

| 字段 | 含义 |
|---|---|
| `bookie_id` / `address` | 身份与 gRPC 地址 |
| `state` | `Writable`（可进新 ensemble）/ `Readonly`（可读/修复源，不进 Create） |
| `disk_free_bytes` / `disk_total_bytes` | 水位；AR 可按 `--disk-full-pct` 自动标 Readonly |
| `isolation_groups[]` | 空 = 服务所有组；非空则仅匹配组；Broker 用 `OL_ISOLATION_GROUP` 过滤 |

Client：`open_ledger_client::BookieRegistry::list_alive` / `list_writable`（实现可在 OM Oxia 适配层）。

**平滑约束（对用户无感）**：

| 规则 | 含义 |
|---|---|
| 热路径不 dial | `dial_bookie` 只在启动 / reconcile 后台；produce/consume 不阻塞 |
| 原子快照 | 读路径完整 `conns` + `writable_ids` |
| 只增可写、成功才上线 | dial 成功且 `Writable`（+ isolation）才进 Create 候选 |
| 摘除不砍连接 | 失联/Readonly → 只移出 writable；保留连接给 OPEN ledger。失联含 TCP 探活失败：Oxia ephemeral 在 session 超时前可能仍列出已死 Bookie，不得仅凭 registry 键仍在就把该节点留在 Create 可写集 |
| 扫空 / 扫失败 | **不**清空池；warn + 沿用上一快照 |
| 地址变更 | 新地址 dial 成功后再换 `Arc` |
| 已有 ensemble | 不改 OPEN fragment；不搬 CLOSED |

调和：**Oxia notifications watch**（前缀 `/open-ledger/bookies/`）+ 周期 list 兜底（`OL_BOOKIE_RECONCILE_SECS`，默认 5）。Create 准入见 [07 §4.1](./07-multitenancy.md)：可写数须 ≥ `max(E, Qa, min_bookies, ceil(highwater×ratio))`，否则 `Unavailable`。

**运维**：scale bookie → registry 可见 → **无需**改 Broker env / 滚动；磁盘满或 `--readonly` → 自动退出新选点池。

#### 时序：扩容 Bookie（用户无感）

```mermaid
sequenceDiagram
  autonumber
  participant Ops
  participant Bn as NewBookie
  participant Reg as OL_BookieRegistry
  participant Watch as Oxia_watch
  participant Pool as BookiePool_on_Broker
  participant ML as ManagedLedger

  Ops->>Bn: start openledgerd
  Bn->>Reg: ephemeral put /bookies/Bn
  Watch-->>Pool: ping
  Pool->>Reg: list_alive
  Pool->>Bn: dial_bookie (background)
  Note over Pool: writable += Bn
  ML->>Pool: Create picks ensemble incl Bn
```

#### 时序：Readonly / 磁盘满

```mermaid
sequenceDiagram
  autonumber
  participant Bn as Bookie
  participant Reg as OL_BookieRegistry
  participant Pool as BookiePool

  Bn->>Reg: state=Readonly (disk watermark)
  Pool->>Reg: list_alive / watch ping
  Note over Pool: writable -= Bn; conns keep for OPEN
  Note over Pool: new Create skips Bn
```

#### 时序：Registry 短暂空/失败（blip）

```mermaid
sequenceDiagram
  autonumber
  participant Pool as BookiePool
  participant Reg as OL_BookieRegistry

  Pool->>Reg: list_alive
  Reg-->>Pool: empty or error
  Note over Pool: warn; keep prior writable+conns
  Pool->>Reg: retry (watch or period)
  Reg-->>Pool: rows
  Pool->>Pool: reconcile_registry
```

#### 冷启动与失败面

| 情况 | 行为 |
|---|---|
| Seed dial 成功、registry 尚空 | 用 seed 作 writable；registry 出现后扩池 |
| Seed 不足 E、registry 滞后 | Create → `Unavailable`（退避）；调和后恢复 |
| 可写 &lt; Create 门槛（E / min_bookies / high-water 比例；隔离组过窄 / 多数 Readonly / 多节点宕机） | Create → `Unavailable`；不清空已有 conn；仍满足 Qa 的 OPEN 本继续写 |
| Registry list 失败 / 扫空 | **不**清空池；warn + 上一快照 |
| 已有 OPEN / CLOSED ledger | **不改** fragment；历史不动 |

**禁止**：把 `BOOKIE_ADDRS` 当成全集；扩容靠改 Broker env + 滚动。流程索引见 [13](./13-flows-and-diagrams.md) **BK-pool**。

## 4. OffloadLocation 挂哪（已定）

| 字段 | 位置 |
|---|---|
| **OffloadLocation** | **open-ledger LedgerMeta**（仅 CLOSED） |
| LedgerIndex | **不存** OffloadLocation |

读路径：Broker 经 Client Read；若已 offload，由 **open-ledger 读路径**回源（或 Client 返回需冷读），Broker 不解析对象 URI。  
上传任务：M3 在 open-ledger 或旁路 worker 写 OL LedgerMeta；见 [24-offload.md](./24-offload.md)。  
Orphan：Create 未挂链 → [22-orphan-gc.md](./22-orphan-gc.md)。

## 5. 错误映射（Broker 可见）

| open-ledger / Client | Broker → Client（线协议） | 含义 |
|---|---|---|
| Fenced | `Fenced` / 可重试类 | **同 Owner**：按 [03](./03-autorecovery.md) 迷你滚本；**非 Owner**：Lookup |
| Sealed / closed | 触发滚本 | 应换本 |
| Not enough Qa / timeout | `Timeout` / `Unavailable` | 不确定；幂等见 [23](./23-producer-idempotency.md) |
| Conflict entry | `Internal` / 不可静默成功 | 同 id 不同 payload |
| Meta Cas 冲突 | Client 内重试；透出则 `Unavailable` | |
| Bookie 不足 / IN_RECOVERY 卡住 | `Unavailable` | 退避 Recover；见 [11](./11-ledger-recovery-deep.md) §3.1 |
| 选不出 ensemble | `Unavailable` | |

Receipt **仅**在 Client 确认 Qa durable 后返回；Broker 不得提前 Receipt。  
**可读性**：Qa Receipt 不要求本端已等齐连续 LAC；Writer 侧仍推进 contiguous LAC，消费读到 LAC 追上即可（空洞填平后可见，对齐 pipeline）。  
**失败 append 不得跳号**：未达 Qa 的 entry 必须用**同一 entryId** 重试（[10](./10-ledger-write-path.md)）。禁止失败后占用该 id 再给后续 Send 分配更大 id，否则 LAC 永久停在空洞前，已 Receipt 的后续 entry 对消费不可见，Close/trim 会按短 LAC 丢掉尾巴。若 pipeline 已分配更大 id，空洞留在 pending 并后台填平；Close 在 pending 未清空或 completed 越过 LAC 时不得按短 LAC 封账。
**LAC 未知不得当空本**：Writer/Meta 的 `last_entry_id=-1` 只表示尚未确认尾；Close 在 LAC 仍为 `-1` 时必须 Fence+Recover 扫描 Bookie 尾，禁止把已有 durable entry 封成 CLOSED `-1`。读路径在 hint 仍为 `-1` 时同样按 Bookie 连续可读 entry 恢复尾，避免 Receipt 已返回却被 Dispatcher 跳过。Writer 槽的 `-1` 不得覆盖 Meta 已写入的 `last_entry_id>=0`。缓存的空尾探测（`-1`）不得在 TTL 内直接返回，必须重新扫描 Bookie。  
**Qa 早返回**：`append_entry_async`（及 sync `append_entry`）在 Qa 个 journal ack 到达后即可返回，**不必 join 写集中剩余慢副本**；未完成的 Qw RPC 在后台继续，并用 `OPENLEDGER_QW_TAIL`（默认 `max(128, 4×CPU)`，**信号量 permits**，不是 OS 线程）限制仍在飞行的 fanout 数，避免早返回打爆 Bookie。Recover / fence 路径仍 join 全员。

**Produce 并发模型（open-ledger-client）**：Broker 热路径 `RemoteOl::append` → `append_entry_async`，在 **调用方 Tokio runtime** 上 `await` Bookie gRPC（无 `Handle::block_on`、无 mega OS pipe/rpc 池）。并发上限由既有 `OM_SEND_PIPELINE` × 连接数 + Produce `AsyncPool` 承载。`OPENLEDGER_PIPE_WORKERS` / `OPENLEDGER_RPC_WORKERS` 仅服务 sync 桥（`PipelineWriter` / 测试），**默认与硬上限均为 `2×CPU`**（策略：专用 OS 池不超过 CPU 两倍）；本地 K8s **不再**设置这两项。Broker/proxy 进程 Tokio：`worker_threads=1×CPU`，`max_blocking_threads=2×CPU`（限制 `spawn_blocking` 膨胀）。`OPENLEDGER_QW_TAIL` 是信号量 permits（可按压测量级如 `512`），不是 OS 线程。

## 6. 进程与端口（部署）

| 进程 | 仓 | 说明 |
|---|---|---|
| `openledgerd` | open-ledger | Bookie gRPC（默认如 `:3181`） |
| `openledger-autorecovery` | open-ledger | AR sidecar |
| `broker` | open-message | 仅 Client 连上述地址 |
| Oxia（或其它） | 可共享集群 | **key 前缀隔离** OM vs OL |

## 7. 验收

1. 本仓无 `led/` LedgerMeta key；无 `cmd/bookie`。  
2. Create 返回的 ledgerId 写入 Index 前后一致。  
3. 杀 Bookie：Broker 只见 Client 错误；AR 不在 Broker 内。  
4. Index Cas 永久放弃挂链后必调 `MarkOrphan`；OL Meta 可见 orphan 标记；无 Broker 本地删副本旁路。  
5. 扩容 Bookie：registry 可见后，**不滚动** Broker 即可使新 Create ensemble 含新节点；调和过程无 produce 中断（§3.1）。  

