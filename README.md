# open-message

[![ci](https://github.com/devotionalist/open-message/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/devotionalist/open-message/actions/workflows/ci.yml?query=branch%3Amaster)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

面向**超大规模、高并发、高可用、高吞吐**的存算分离消息系统（Rust · Apache-2.0）。

| 层 | 权威落点 |
|---|---|
| 消息体 | [open-ledger](https://github.com/devotionalist/open-ledger) Bookie（Journal + ledger） |
| 业务元数据 | Oxia `/om/`（Ownership · LedgerIndex · Cursor · 策略） |
| LedgerMeta / AR | open-ledger Metadata `/open-ledger/`（与 OM 前缀隔离） |
| 生产入口 | Proxy（`om://host:port`）；Broker 对应用透明 |

验收边界以 [架构目标](./docs/design/34-architecture-goals.md) 为准；**不加未压测的 QPS 口号**。默认 **at-least-once**；跨切主精确一次见 [23](./docs/design/23-producer-idempotency.md)。

---

## 核心能力

呈现方式对标 [Apache Pulsar Main features](https://github.com/apache/pulsar#main-features)；细节见设计细章。

### 消息存储

语义对齐 BookKeeper；实现仓 [open-ledger](https://github.com/devotionalist/open-ledger)。细章：[01](./docs/design/01-ledger.md) · [17](./docs/design/17-storage-vs-bookkeeper.md) · [19](./docs/design/19-open-ledger-integration.md)。

- **Append-only Ledger**：CLOSED 不可变；`MessageID=(ledgerId,entryId)` 生命周期内唯一
- **ManagedLedger**：Broker 只编排 topic → ledger id 链；单本 Meta / ensemble / fragment 由 OL 自管
- **E / Qw / Qa**：并行写 Qw、等 Qa；Receipt 前须 ≥Qa 个 Bookie **Journal 落盘**（Broker 无消息 WAL）
- **LAC**：仅 `entryId ≤ LAC` 可读；读 sticky 或任意持有副本
- **Fence → Recover → 新本**：切主后尾唯一 `lastEntryId`，再开 OPEN ledger
- **AutoRecovery**：underreplicated 由存储侧补副本；加盘只打**新** ledger/fragment，不搬 CLOSED 历史
- **换 ensemble**：单 bookie 写失败可换 fragment 重试未确认 entry；已 Qa 不丢
- **策略**：namespace `persistence{E,Qw,Qa}`、retention / backlog；调耐久只影响新 ledger
- **Offload（M3）**：仅 CLOSED 卸对象存储；热路径禁直写；location 只在 OL（[24](./docs/design/24-offload.md)）

### 一致性

- **已 Receipt**：耐久在 Qa；容忍丢 Qa−1 盘不丢已确认
- **Ownership**：租约 + Meta CAS + epoch；至多一主，禁止双主分叉
- **同 Owner 全序**：单 writer；跨切主精确一次按幂等里程碑诚实分期
- **Cursor**：持久位点；崩溃窗口允许重复投递

### 吞吐与扩展

- **四面并行**：Broker（多 Owner）· Meta（多 key/shard）· Bookie（多 ledger）· 消费（Shared / 分区）
- **不搬历史消息体**：加节点抬并行度；热点靠拆 partition / split bundle / 打散 key
- **半自动负载**：least-loaded 选主 + 密度告警 / 半自动 Unload（LoadManager）
- **背压**：Producer pending / Flow permits；Proxy Lookup 缓存 + NotOwner 纠偏
- **不承诺**：单 bundle 无限写并发；单 Meta key 写 QPS 随机器线性；跨分区全局有序且无限并行

### 扩容 / 缩容

| 面 | 扩容 | 缩容 |
|---|---|---|
| **Broker** | 注册 → Unload 迁 bundle → 新 Owner 接流 | Drain → Unload 清 owned → `scale-in-check` → 下线 |
| **Bookie** | 注册；**新** ledger/fragment 可落新节点 | 摘候选 + AutoRecovery；不靠搬 CLOSED 历史 |
| **Meta（Oxia）** | 加 shard / 扩副本，抬异 key CAS 并行 | 窗口内允许 ErrRetry；禁假装切主完成 |
| **Proxy** | 加副本 + 入口 LB；客户端仍用同一 service URL | 摘副本；未确认 Send 按可重试语义恢复 |
| **Console** | 扩副本；Admin BFF 指向当前 Broker 集 | 更新 `OM_CONSOLE_BROKER_ADMIN` 后滚动 |

手册：[扩容](./docs/ops/runbooks/scale-out.md) · [缩容](./docs/ops/runbooks/scale-in.md) · [Drain/Unload](./docs/ops/runbooks/broker-drain-unload.md)

### 高可用与近无感

- **计划内**：Drain / 滚动 / 扩缩 → SDK 对 `NotOwner` / 超时 **Lookup → 重连重试**
- **崩溃切主**：短暂不可写后自动 Acquire；允许超时帧，业务无需改代码
- **统一入口**：连 Proxy；Broker 地址对应用透明
- **多租户**：tenant / namespace 策略；Admin HTTP + Console
- **可观测**：stats / metrics、`faultdrill`、本地 K8s 验收

### 消息与订阅

- Topic / 队列语义；订阅 **Exclusive · Failover · Shared · Key_Shared**（按里程碑）
- 官方 SDK：**Go** / **Rust**（Produce · Consume · Ack；默认可重试码集对齐）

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
| `BOOKIE_ADDRS` / `OL_OXIA_PREFIX` | 远程 OL；未设则进程内 MemoryOl |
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

## License

Apache License 2.0 — see [LICENSE](./LICENSE).
