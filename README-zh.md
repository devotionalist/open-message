# open-message

![ci](https://github.com/devotionalist/open-message/actions/workflows/ci.yml/badge.svg?branch=master)
![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)

> Language: **中文** | [English](./README.md)

存算分离的消息系统（Rust · Apache-2.0）。计算分两级：Proxy 做入口与路由，Broker 做 Topic 所有权与收发分发；消息体在 [open-ledger](https://github.com/devotionalist/open-ledger)，业务元数据在 Oxia。

应用只连 **Proxy**。默认 **at-least-once**。

---

## 架构

```text
App / SDK  →  Proxy   →  Broker  →  Oxia（Ownership / Index / Cursor）
                                              ↘  open-ledger Bookie（Journal + Ledger）
```


| 层           | 职责                                         |
| ----------- | ------------------------------------------ |
| Proxy       | 用户只配一个服务地址；多台 Proxy 同时接流；逻辑 topic 路由；无消息状态 |
| Broker      | Topic Owner、Produce / Consume 分发；不落盘消息体    |
| Oxia `/om/` | 租约、账本链、消费位点、策略                             |
| Bookie      | 多副本 append-only 账本；LedgerMeta / 补副本由 OL 自管 |
| SDK         | Go / Rust；Lookup、重试、Ack                    |


Proxy 、Broker 无状态：扩容和切主只迁 ownership，不搬历史消息体。

---



## 功能

- **收发**：Produce 以 SendReceipt 为准；Consume + Ack / Nack / Flow 背压
- **订阅**：Exclusive · Failover · Shared · Key_Shared；多订阅互不影响
- **分区与路由**：逻辑 topic 分到物理分区；按 key 或轮询。运维可在线加分区，应用仍只认逻辑 topic
- **多租户**：tenant / namespace；配额与 retention
- **投递语义**：至少一次；崩溃窗口允许重复。幂等按里程碑交付，默认不是 exactly-once
- **鉴权**：token

官方客户端：[Go](https://github.com/devotionalist/open-message-client-go) · [Rust](https://github.com/devotionalist/open-message-client-rust)

用户说明：[docs/zh/usage/user/](./docs/zh/usage/user/)

---



## 运维

- **安装**：Hub 镜像一键拉起（Oxia HA + Bookie + Broker + Proxy）
- **在线扩容**：Proxy / Broker / Bookie / Oxia 都可加节点，topic 也可在线加分区；不中断服务、不搬历史消息体。Broker 走 Unload 接流；Bookie 注册后服务新账本；Oxia 加 shard；多台 Proxy 同时对外服务，应用仍只配这一个地址；Proxy 会自动把流量打到新分区。分区只增不减。窗口内 SDK 重试即可
- **故障自愈**：单 Proxy 挂掉由其余副本接流，SDK 重连，K8s 拉起该实例；Broker Owner 崩溃后租约过期，另一台 Broker 接管该 bundle：拦住旧主继续写，恢复账本尾，然后继续服务；单 Bookie 故障在 Qa 仍满足时可继续写，并由 AutoRecovery 补副本。窗口内允许短暂重试
- **计划内变更**：滚动 / Drain 由 SDK 重试消化；业务不用改代码
- **观测**：Prometheus `/metrics`、Grafana 看板、`omctl` 看 stats
- **入口**：Admin / `omctl` 只给运维；应用仍然只拨 Proxy

手册：[安装](./docs/zh/usage/ops/runbooks/install-deploy.md) · [扩容](./docs/zh/usage/ops/runbooks/scale-out.md) · [缩容](./docs/zh/usage/ops/runbooks/scale-in.md) · [观测](./docs/zh/usage/ops/observability.md) · [运维入口](./docs/zh/usage/ops/)

---



## 快速开始

前置：Kubernetes 集群（本机可用 Colima k3s），`kubectl` 能连上；需要 `local-path` 或默认 StorageClass。

```bash
./scripts/k8s-install.sh
```

脚本用 Hub 镜像拉起 Oxia HA、Bookie、Broker、Proxy，并经 Proxy 做一次收发验收。应用 `ServiceURL` 必须是 Proxy，例如 `om://proxy.example:6650`。

```bash
kubectl -n open-message port-forward svc/proxy 6650:6650
# SDK ServiceURL = om://127.0.0.1:6650
```

完整步骤见 [安装手册](./docs/zh/usage/ops/runbooks/install-deploy.md)。

---



## 文档


|      |                                                                                                   |
| ---- | ------------------------------------------------------------------------------------------------- |
| 使用   | [用户](./docs/zh/usage/user/) · [运维](./docs/zh/usage/ops/)                                          |
| 架构   | [总览](./docs/zh/develop/architecture.md) · [目标](./docs/zh/develop/design/34-architecture-goals.md) |
| 全部文档 | [中文](./docs/zh/README.md) · [English](./docs/en/README.md)                                        |




## 使用的企业


| 企业                                                | 说明         |
| ------------------------------------------------- | ---------- |
| [极风文档](./docs/zh/usage/enterprise/jifeng-docs.md) | 演示账号与离线版下载 |




## License

Apache License 2.0 — [LICENSE](./LICENSE)