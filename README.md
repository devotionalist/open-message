# open-message

[![ci](https://github.com/devotionalist/open-message/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/devotionalist/open-message/actions/workflows/ci.yml?query=branch%3Amaster)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

> Language: **中文** | **[English](./README-en.md)**

面向**超大规模、高并发、高可用、高吞吐**的存算分离消息系统（Rust · Apache-2.0）。

## 它解决什么问题

### 1. 流量翻倍，加机器却要先搬几 TB 历史数据

当消息和计算绑在同一台机器的本地盘上，扩容就意味着把旧分区重新均衡到新节点：数据量越大搬迁越久，IO 被占满，还只能挑业务低峰期做。

open-message 把消息体放在独立的存储层（open-ledger Bookie），Broker 不存消息、只持有 topic 的所有权。扩容时新节点注册后直接承接新的写入，历史消息原地不动。

### 2. 半夜节点宕机，值班同学要手工恢复

当系统的「高可用」意味着主节点挂了要有人登上去拷数据、改配置、重启，每次故障都是一次人工介入。

open-message 的常见故障（Broker 崩溃、Bookie 单盘故障、Meta 分片切换）由集群自动收敛：租约过期 → 新节点接管 → Fence → Recover → 恢复服务。只有数据中心级灾难或元数据损坏才需要人工。

### 3. 集群扩缩容、滚动升级，业务方要跟着改配置

当你下发「今晚下线 3 台 Broker，请各业务更新连接地址」时，每一次运维变更都变成一次跨团队协调。

open-message 的应用只连一个 Proxy 地址（`om://host:port`）。Broker 扩缩、Drain、Unload 对应用透明，SDK 遇到 `NotOwner` / 超时会自动重新 Lookup 并重试，运维变更不需要业务改代码。

### 4. 明明收到了发送成功，消息却丢了

当写入端在内存里就返回成功，或只等单个副本落盘就 ack，机器一挂数据就没了。

open-message 只在至少 Qa 个 Bookie 的 Journal 落盘后才返回 Receipt（K8s 默认 Qa=2，即挂 1 台不丢已确认消息）；坏盘后由 AutoRecovery 自动补副本。

### 5. 主备切换后，日志出现了两个版本

当旧主在网络分区后「诈尸」继续接受写入，新主也在写，恢复后两边日志分叉、顺序对不上。

open-message 用租约 + epoch + Fence 保证同一时刻至多一个 Owner 能写：切换时先隔离旧主、Recover 出唯一的日志尾，再开新 ledger 续写。切换窗口存在（秒到数十秒），但不会出现双主分叉。

### 6. 元数据层成了整个集群的天花板

当所有 topic 的元数据压在单个协调服务上，分区数一多就卡住，再加计算节点也没用。

open-message 的业务元数据放在可分片的 KV（Oxia）上，不同 key 的写入并行；Meta 吃紧时加 shard 即可。

### 7. 消费跟不上生产，加消费者却没有变快

当单个订阅只能被一个消费者消费时，堆积再多也只能干等。

open-message 提供 Exclusive / Failover / Shared / Key_Shared 四种订阅模式：要提速用 Shared（多消费者并行）或加分区；要保序用 Exclusive / Failover；Key_Shared 兼顾同 key 有序与并行。

### 8. 接入一个消息系统，要先读懂它的架构文档

当接入指南里全是内部概念，业务方不得不先理解协调、选举、副本，才能发出第一条消息。

open-message 的应用开发者只需读 [docs/user](./docs/user/README.md) 和官方 SDK 即可完成收发；语义上诚实承诺：默认 at-least-once，不宣称 exactly-once。

**能力主张（合同见 [34](./docs/design/34-architecture-goals.md)）**

| | |
|---|---|
| **水平无限扩容** | 加 Broker / Bookie / Meta shard / 分区 → 并行度上升；**不搬历史消息体** |
| **无感扩缩** | Drain / Unload / 滚动：业务不改代码；SDK 消化 `NotOwner` / 超时 |
| **数据一致性** | 已 Receipt 耐久到 Qa；Ownership 线性化；切主尾唯一，禁双主分叉 |
| **数据存储** | 消息体在 open-ledger；业务 Meta 在 Oxia；LedgerMeta/AR 由 OL 自管 |
| **故障自恢复** | 单点宕机停在 L0–L2 自愈；日常不依赖人工搬盘 |

| 层 | 权威落点 |
|---|---|
| 消息体 | [open-ledger](https://github.com/devotionalist/open-ledger) Bookie（Journal + ledger） |
| 业务元数据 | Oxia `/om/`（Ownership · LedgerIndex · Cursor · 策略） |
| LedgerMeta / AR | open-ledger Metadata `/open-ledger/`（与 OM 前缀隔离） |
| 生产入口 | Proxy（`om://host:port`）；Broker 对应用透明 |

默认 **at-least-once**；跨切主精确一次见 [23](./docs/design/23-producer-idempotency.md)。**不加未压测的 QPS 口号**。

---

## 核心能力

### 1. 水平无限扩容

并发度随资源近似水平扩展——加节点即抬并行面，**禁止把搬迁历史消息体当作扩容必经路径**。

- **Broker**：多 bundle / 多 Owner；Unload 把流量接到新节点
- **Bookie**：注册即服务**新** ledger / fragment；CLOSED 历史默认不动
- **Meta**：加 shard 抬异 key CAS 并行
- **消费**：Shared / Key_Shared / 加分区抬消费并行
- **热点**：拆 partition · split bundle · 打散 key——**不是**搬盘
- **半自动负载**：least-loaded 选主 + 密度告警 / 半自动 Unload（LoadManager）
- **边界（诚实）**：单 bundle 写并发有上限；单 Meta key 写不随机器线性；跨分区全局有序 ≠ 无限并行

### 2. 无感扩缩

「无感」= 应用默认路径**无需人工介入、无需改代码**；不是零错误帧。计划内变更由 Proxy + SDK 消化。

| 面 | 扩容 | 缩容 |
|---|---|---|
| **Broker** | 注册 → Unload 迁 bundle → 新 Owner 接流 | Drain → Unload 清 owned → `scale-in-check` → 下线 |
| **Bookie** | 注册；新 ledger/fragment 落新节点 | 摘候选 + AutoRecovery；不靠搬 CLOSED |
| **Meta（Oxia）** | 加 shard / 扩副本 | 窗口内允许 ErrRetry；禁假装切主完成 |
| **Proxy** | 加副本 + 入口 LB；**同一 service URL** | 摘副本；未确认 Send 可重试恢复 |
| **Console** | 扩副本 | 更新 `OM_CONSOLE_BROKER_ADMIN` 后滚动 |

- 客户端对 `NotOwner` / `Timeout` / 断连：**Lookup → 换后端 → 有限退避重试**（Go / Rust SDK）
- 统一入口连 Proxy；Broker 地址对应用透明
- 手册：[扩容](./docs/ops/runbooks/scale-out.md) · [缩容](./docs/ops/runbooks/scale-in.md) · [Drain/Unload](./docs/ops/runbooks/broker-drain-unload.md)

### 3. 数据一致性

按对象分档「强」，禁止口号化全局线性化。

| 对象 | 合同 |
|---|---|
| **已 Receipt 的 Produce** | 耐久在 Qa；容忍丢 Qa−1 盘不丢已确认 |
| **Ownership** | 租约 + Meta CAS + epoch；**至多一主** |
| **Ledger 尾** | Fence → Recover → 全局同一 `lastEntryId`；禁双主分叉日志 |
| **同 Owner 消息序** | 单 writer 全序 |
| **Cursor** | 持久位点；崩溃窗口允许重复投递 |
| **Lookup 缓存** | 允许短暂陈旧，靠 NotOwner 纠正 |

硬禁：未 Recover 完成对外成功写；双 Owner 同时 Append；对外宣称超过里程碑的 exactly-once。

### 4. 数据存储

语义对齐 BookKeeper；实现仓 [open-ledger](https://github.com/devotionalist/open-ledger)。细章：[01](./docs/design/01-ledger.md) · [17](./docs/design/17-storage-vs-bookkeeper.md) · [19](./docs/design/19-open-ledger-integration.md)。

- **Append-only Ledger**：CLOSED 不可变；`MessageID=(ledgerId,entryId)` 生命周期唯一
- **ManagedLedger**：Broker 只编 topic → ledger id 链；单本 Meta / ensemble / fragment 由 OL 自管
- **E / Qw / Qa**：并行写 Qw、等 Qa；Receipt 前须 ≥Qa 个 Bookie **Journal 落盘**（Broker **无**消息 WAL）
- **LAC**：仅 `entryId ≤ LAC` 可读
- **换 ensemble**：写路径单盘失败可换 fragment；已 Qa 确认不丢
- **策略**：`persistence{E,Qw,Qa}`、retention / backlog；调耐久只影响**新** ledger
- **Offload（M3）**：仅 CLOSED 卸对象存储；热路径禁直写；location 只在 OL（[24](./docs/design/24-offload.md)）

### 5. 节点故障自恢复

常见故障停在 **L0–L2 自愈**（[00 §2](./docs/design/00-principles.md)）；日常依赖人工搬盘 = 设计失败。

| 故障面 | 自愈路径 | 用户观感 |
|---|---|---|
| **Broker Owner 崩溃** | 租约过期 → 他者 Acquire → Fence → Recover → 新 ledger | 该 bundle 短暂不可写后自动续服 |
| **计划内下线** | Drain → Unload CAS → 他者 Acquire | SDK 近无感重试 |
| **Bookie 单挂（Qa 仍满足）** | 写继续；AutoRecovery 补副本；新写可用新盘 | 已 Receipt 不丢 |
| **写路径单 bookie 失败** | 换 ensemble / fragment 重试未确认 entry | 未确认可重试 |
| **Meta 分片切换** | ErrRetry / 法定人数恢复；禁假装切主完成 | Lookup / 租约恢复后继续 |
| **旧主诈尸** | epoch / Fence 拒绝旧写 | 防双主分叉 |

演练：`faultdrill`、本地 K8s fault drill（[32](./docs/design/32-operations.md)）。

### 消息与订阅

- Topic / 队列语义；订阅 **Exclusive · Failover · Shared · Key_Shared**（按里程碑）
- 官方 SDK：**Go** / **Rust**（Produce · Consume · Ack；默认可重试码集对齐）
- 多租户与配额：tenant / namespace；Admin HTTP + Console；stats / metrics

---

## 组件

| 二进制 | 作用 |
|---|---|
| `broker` | Oxia Meta + OM 协议 + Admin + open-ledger Client |
| `proxy` | 生产入口；多 Broker bootstrap |
| `om-console` | 运维 Console（拓扑 + Admin BFF；[25 §6](./docs/design/25-admin-api.md)） |
| `faultdrill` | Admin Drain 演练 |
| `omexample` / `omstress` | 验收示例 / 压测 |

---

## 快速体验

```bash
./scripts/local-example.sh   # memory Meta：Broker + Proxy + Produce→Consume→Ack
```

期望输出含 `customer-acceptance: PASS`。

手动三终端（Broker `:6651`，Proxy `:6650`）：

```bash
METADATA_BACKEND=memory LISTEN_ADDR=127.0.0.1:6651 ADVERTISE_ADDR=127.0.0.1:6651 \
  RUST_LOG=info cargo run -p broker
LISTEN_ADDR=0.0.0.0:6650 DEFAULT_BROKER=127.0.0.1:6651 cargo run -p proxy
OM_SERVICE_URL=127.0.0.1:6650 cargo run -p omexample
```

---

## 构建与运行

依赖：sibling checkout [open-ledger-client-rust](https://github.com/devotionalist/open-ledger-client-rust)。

```bash
cargo build --release
cargo test
```

| 变量 | 默认 / 说明 |
|---|---|
| `METADATA_BACKEND` | `oxia`（本地示例可 `memory`） |
| `OXIA_ADDR` / `OXIA_PREFIX` | Oxia；前缀默认 `/om/` |
| `BOOKIE_ADDRS` / `OL_OXIA_PREFIX` | 远程 OL（必填；无内存后端） |
| `OM_CURSOR_FLUSH_MS` / `OM_CURSOR_FLUSH_MAX` / `OM_CURSOR_FLUSH_CONCURRENCY` | Cursor Meta 合并：间隔 ms（50）/ 积压阈值（256）/ 跨 sub 并发 CAS（16） |
| `OL_E` / `OL_QW` / `OL_QA` | ManagedLedger quorum（k8s 默认 3/2/2） |
| `LISTEN_ADDR` / `ADMIN_ADDR` / `AUTH_TOKEN` | Broker 监听与 Admin |

本地 K8s：

```bash
./scripts/k8s-up.sh
./scripts/k8s-customer-accept.sh
./scripts/k8s-stress.sh
./scripts/k8s-fault-drill.sh
```

---

## 官方客户端

| 语言 | 仓库 |
|---|---|
| Go | [open-message-client-go](https://github.com/devotionalist/open-message-client-go) |
| Rust | [open-message-client-rust](https://github.com/devotionalist/open-message-client-rust) |

`ServiceURL`：生产用 Proxy 绝对地址，如 `om://proxy.example:6650`（拨号剥 scheme → TCP `proxy.example:6650`）。  
一键验收：`./scripts/sdk-accept-all.sh`（[docs/user/sdk-go.md](./docs/user/sdk-go.md)）。

---

## 文档

| | |
|---|---|
| 中文权威 | [docs/README.md](./docs/README.md) |
| English mirror | [docs/en/README.md](./docs/en/README.md)（中文为设计不变量权威） |
| 架构目标 / 硬约束 | [34](./docs/design/34-architecture-goals.md) · [00](./docs/design/00-principles.md) |
| 可跑示例 | [examples/README.md](./examples/README.md) |

---

## 使用的企业

| 企业 | 说明 |
|---|---|
| [极风文档](./docs/enterprise/jifeng-docs.md) | 演示账号与离线版下载 |

---

## License

Apache License 2.0 — see [LICENSE](./LICENSE).
