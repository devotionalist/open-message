# open-message

[![ci](https://github.com/devotionalist/open-message/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/devotionalist/open-message/actions/workflows/ci.yml?query=branch%3Amaster)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

面向**超大规模、高并发、高可用、高吞吐**的存算分离消息系统。  
Broker **无消息权威盘**；消息体在 **open-ledger**（Bookie）；业务元数据在 **Oxia**（`/om/`，与 OL LedgerMeta `/open-ledger/` 隔离）。

**实现语言：Rust**（Cargo workspace） · **License：Apache-2.0**

| 文档 | 链接 |
|---|---|
| 中文权威 | [docs/README.md](./docs/README.md) |
| English mirror | [docs/en/README.md](./docs/en/README.md) |
| 架构目标 | [docs/design/34-architecture-goals.md](./docs/design/34-architecture-goals.md) |
| 硬约束 | [docs/design/00-principles.md](./docs/design/00-principles.md) |
| 可跑示例 | [examples/README.md](./examples/README.md) |

English docs under `docs/en/` mirror Chinese paths; Chinese remains authoritative for design invariants.

---

## 核心能力

对标 [Apache Pulsar Main features](https://github.com/apache/pulsar#main-features) 的呈现方式；细节与验收边界以 [架构目标](./docs/design/34-architecture-goals.md) 为准（**不加未压测的 QPS 口号**）。

### 存算分离与水平扩展

- **Broker 无消息权威盘**：消息体在 open-ledger（Bookie）；业务元数据在 Oxia（`/om/`）
- **按面扩容、不搬历史消息体**：加节点抬并行度；新 ledger / 新 bundle 打新资源
- **多 bundle / 分区并行**：异 bundle 生产、Shared / Key_Shared 消费抬吞吐
- **半自动负载**：least-loaded 选主 + 密度告警 / 半自动 Unload（LoadManager）

### 消息存储（open-ledger）

语义对齐 BookKeeper；实现为独立仓 [open-ledger](https://github.com/devotionalist/open-ledger)（Bookie / Journal / LedgerMeta / AutoRecovery）。细章见 [01](./docs/design/01-ledger.md) · [17](./docs/design/17-storage-vs-bookkeeper.md) · [19](./docs/design/19-open-ledger-integration.md)。

- **Append-only Ledger**：CLOSED 不可变；`MessageID=(ledgerId,entryId)` 生命周期内唯一不复用
- **ManagedLedger 链**：Broker 只编排 topic → ledger id 链（Index）；单本 LedgerMeta / ensemble / fragment 由 OL 自管
- **E / Qw / Qa**：并行写 Qw、等 Qa 确认；Receipt 前 entry 须已在 ≥Qa 个 Bookie **Journal 落盘**（Broker 不做消息 WAL）
- **LAC 可读**：仅 `entryId ≤ LAC` 对外可读；读走 sticky / 任意持有副本
- **Fence → Recover → 新本**：切主或遇 Fenced 后尾唯一 `lastEntryId`，再开新 OPEN ledger
- **AutoRecovery**：underreplicated 由存储侧补副本；加 Bookie 只服务**新** ledger/fragment，不强制搬 CLOSED 历史
- **换 ensemble**：写路径单 bookie 失败可换 fragment 重试未确认 entry；已 Qa 确认不丢
- **策略可配**：namespace `persistence{E,Qw,Qa}`、retention / backlog；提高耐久只影响**新** ledger
- **Offload（设计 / M3）**：仅 CLOSED 卸对象存储；热路径禁直写；location 只在 OL LedgerMeta（见 [24](./docs/design/24-offload.md)）

### 各节点扩容 / 缩容

| 面 | 扩容 | 缩容 |
|---|---|---|
| **Broker** | 加节点 → 注册 → Unload 迁 bundle → 流量落到新 Owner | Drain → Unload 清 owned → `scale-in-check` → 下线 |
| **Bookie** | 注册新盘；**新** ledger/fragment 可落到新节点 | 摘候选 + AutoRecovery；不靠搬 CLOSED 历史当缩容 |
| **Meta（Oxia）** | 按后端加 shard / 扩副本，抬异 key CAS 并行 | 按后端缩容；窗口内允许 ErrRetry，禁假装切主完成 |
| **Proxy** | 加副本 + 入口 LB；客户端仍用同一 service URL | 摘副本；未确认 Send 按可重试语义恢复 |
| **Console** | 随部署扩副本；Admin BFF 指向当前 Broker 集 | 更新 `OM_CONSOLE_BROKER_ADMIN` 后滚动 |

运维手册：[扩容](./docs/ops/runbooks/scale-out.md) · [缩容](./docs/ops/runbooks/scale-in.md) · [Drain/Unload](./docs/ops/runbooks/broker-drain-unload.md)。

### 数据一致性

- **已 Receipt 的 Produce**：耐久到 quorum（Qa）；容忍丢 Qa−1 盘不丢已确认写入
- **Ownership 线性化**：租约 + Meta CAS + epoch；至多一主，禁止双主分叉日志
- **切主尾唯一**：Fence → Recover → 新 ledger；旧 epoch 写失败
- **同 Owner 消息序**：单 writer 全序；跨切主精确一次按幂等里程碑诚实分期（默认 **at-least-once**）
- **Cursor**：持久消费位点；崩溃允许重复投递

### 吞吐量与并发

- **四面并行**：Broker（多 Owner）· Meta（多 key / shard）· Bookie（多 ledger）· 消费（Shared / 分区）
- **热点治理**：拆 partition / split bundle / 打散 key——**不是**搬盘
- **背压与流水线**：Producer pending / Flow permits；Proxy Lookup 缓存 + NotOwner 纠偏
- **不承诺**：单 bundle 内无限写并发；单 Meta key 写 QPS 随机器线性；跨分区全局有序且无限并行

### 高可用与对用户近无感

- **计划内变更**：Drain / 滚动 / 扩缩 → SDK（Go/Rust）对 `NotOwner` / 超时 **Lookup → 重连重试**
- **崩溃切主**：短暂不可写该 bundle 后自动 Acquire；允许超时帧，不要求业务改代码
- **统一入口**：生产连 **Proxy**（`om://host:port`）；Broker 地址对应用透明
- **多租户与配额**：tenant / namespace 策略；Admin HTTP + Console 运维面
- **可观测**：stats / metrics、故障演练（`faultdrill`）、本地 K8s 验收脚本

### 客户端

- 官方 **Go** / **Rust** SDK：Produce · Consume · Ack；默认可重试码集与 Go 对齐
- Topic / 队列语义；订阅模式 Exclusive · Failover · Shared · Key_Shared（按实现里程碑）

---

## 快速体验

一键（本机 memory Meta：起 Broker + Proxy，跑 Produce→Consume→Ack）：

```bash
./scripts/local-example.sh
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

## 构建与测试

```bash
# OL client: sibling checkout of https://github.com/devotionalist/open-ledger-client-rust
cargo build --release
cargo test
```

二进制：`broker` / `proxy` / `om-console` / `faultdrill` / `omexample` / `omstress`。

---

## 运行（开发）

| 变量 | 默认 |
|---|---|
| `METADATA_BACKEND` | `oxia`（单测 / 本地示例可设 `memory`） |
| `OXIA_ADDR` / `OXIA_PREFIX` | Oxia 地址与 OM 前缀，默认 `/om/` |
| `BOOKIE_ADDRS` / `OL_OXIA_PREFIX` | 远程 open-ledger；未设时用进程内 MemoryOl |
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
| Go | [github.com/devotionalist/open-message-client-go](https://github.com/devotionalist/open-message-client-go) |
| Rust | [github.com/devotionalist/open-message-client-rust](https://github.com/devotionalist/open-message-client-rust) |

连接入口（`ServiceURL` / `service_url`）：生产用 **Proxy** 绝对地址，形如 `om://proxy.example:6650`（SDK 拨号时剥掉 scheme，等价 TCP `proxy.example:6650`）。  
Go / Rust 一键验收：`./scripts/sdk-accept-all.sh`（见 [docs/user/sdk-go.md](./docs/user/sdk-go.md)）。

---

## 组件

| 二进制 | 作用 |
|---|---|
| `broker` | Broker（Oxia Meta + OM 协议 + Admin + OL） |
| `proxy` | 生产入口；多 Broker bootstrap |
| `om-console` | 运维 Console（拓扑 + Admin BFF；见 [25 §6](./docs/design/25-admin-api.md)） |
| `faultdrill` | Admin Drain 演练 |
| `omexample` | Produce→Consume→Ack 验收示例 |

**不超文档承诺**：默认 **at-least-once**；跨切主精确一次见 [23](./docs/design/23-producer-idempotency.md)。

---

## License

Apache License 2.0 — see [LICENSE](./LICENSE).
