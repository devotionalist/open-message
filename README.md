# open-message

面向**超大规模、高并发、高可用、高吞吐**的存算分离消息系统。  
Broker **无消息权威盘**；消息体在 **open-ledger**（Bookie）；业务元数据在 **Oxia**（`/om/`，与 OL LedgerMeta `/open-ledger/` 隔离）。

**实现语言：Rust**（Cargo workspace）。  
**文档（中文权威）**：[docs/README.md](./docs/README.md)  
**Docs (English mirror)**：[docs/en/README.md](./docs/en/README.md)  
**目标合同**：[docs/design/34-architecture-goals.md](./docs/design/34-architecture-goals.md) · [EN](./docs/en/design/34-architecture-goals.md)  
**硬约束**：[docs/design/00-principles.md](./docs/design/00-principles.md) · [EN](./docs/en/design/00-principles.md)

English docs under `docs/en/` mirror Chinese paths; Chinese remains authoritative for design invariants.

---

## 构建与测试

```bash
# OL client: sibling checkout of https://github.com/devotionalist/open-ledger-client-rust
cargo build --release
cargo test
```

二进制：`broker` / `proxy` / `faultdrill` / `omexample` / `omstress`。

---

## 运行（开发）

```bash
METADATA_BACKEND=memory RUST_LOG=info cargo run -p broker
# 另开
LISTEN_ADDR=0.0.0.0:6650 DEFAULT_BROKER=127.0.0.1:6650 cargo run -p proxy
BROKER=127.0.0.1:6650 cargo run -p omexample
```

| 变量 | 默认 |
|---|---|
| `METADATA_BACKEND` | `oxia`（单测可设 `memory`） |
| `OXIA_ADDR` / `OXIA_PREFIX` | Oxia 地址与 OM 前缀，默认 `/om/` |
| `BOOKIE_ADDRS` / `OL_OXIA_PREFIX` | 远程 open-ledger（GrpcBookie + Oxia LedgerMeta，默认前缀 `/open-ledger/`）；未设 `BOOKIE_ADDRS` 时用进程内 MemoryOl |
| `OL_E` / `OL_QW` / `OL_QA` | ManagedLedger quorum（k8s 默认 3/2/2） |
| `LISTEN_ADDR` / `ADMIN_ADDR` / `AUTH_TOKEN` | Broker 监听与 Admin |

k8s：

```bash
./scripts/k8s-up.sh
./scripts/k8s-customer-accept.sh
./scripts/k8s-stress.sh          # 单 partition produce 基线 → tmp/ops-records/
./scripts/k8s-fault-drill.sh
```

---

## 官方客户端

| 语言 | 路径 |
|---|---|
| Go | [`../open-message-client-go`](../open-message-client-go) |
| Java | [`../open-message-client-java`](../open-message-client-java) |
| Rust | [`../open-message-client-rust`](../open-message-client-rust) |
| TypeScript | [`../open-message-client-typescript`](../open-message-client-typescript) |

---

## 组件

| 二进制 | 作用 |
|---|---|
| `broker` | Broker（Oxia Meta + OM 协议 + Admin + OL） |
| `proxy` | 生产入口；多 Broker bootstrap |
| `om-console` | 运维 Console（拓扑 + Admin BFF；见 [25 §6](./docs/design/25-admin-api.md)） |
| `faultdrill` | Admin Drain 演练 |
| `omexample` | 客户验收示例 |

**不超文档承诺**：默认 **at-least-once**；跨切主精确一次见 [23](./docs/design/23-producer-idempotency.md)。
