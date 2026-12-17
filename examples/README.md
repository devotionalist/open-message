# Examples

> Language: **中文** | [English](../docs/en/usage/user/getting-started.md)

本仓内置可跑通的 **Produce → Consume → Ack** 示例（OM wire，不依赖外部 SDK）。

## 最快路径（本机 memory Meta）

```bash
# 终端 1 — Broker（:6651）
METADATA_BACKEND=memory LISTEN_ADDR=127.0.0.1:6651 ADVERTISE_ADDR=127.0.0.1:6651 \
  RUST_LOG=info cargo run -p broker

# 终端 2 — Proxy（:6650 入口）
LISTEN_ADDR=0.0.0.0:6650 DEFAULT_BROKER=127.0.0.1:6651 cargo run -p proxy

# 终端 3 — 示例（也可直连 Broker:6651）
OM_SERVICE_URL=127.0.0.1:6650 cargo run -p omexample
```

期望输出含 `customer-acceptance: PASS`。

一键脚本（后台起 Broker/Proxy，跑完杀进程）：

```bash
./scripts/local-example.sh
```

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `OM_SERVICE_URL` / `BROKER` | `127.0.0.1:6650` | Proxy 或 Broker 地址 |
| `OM_TOPIC` | `public/default/demo` | topic |
| `OM_AUTH_TOKEN` | （空） | 与 Broker `AUTH_TOKEN` 对齐 |
| `OM_SUBSCRIPTION` | `demo-sub` | 订阅名 |

## 源码

| 路径 | 说明 |
|---|---|
| [`bins/omexample`](../bins/omexample) | Connect → Producer/Send → Subscribe/Flow → Message → Ack |
| 官方 SDK 示例 | [Go](https://github.com/devotionalist/open-message-client-go) / [Rust](https://github.com/devotionalist/open-message-client-rust) 的 `examples/produce-consume*` |


本地 K8s：`./scripts/k8s-up.sh` 后 `./scripts/k8s-customer-accept.sh`。
