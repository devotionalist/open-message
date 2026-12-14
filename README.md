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
