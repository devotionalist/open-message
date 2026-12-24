# open-message 文档

> Language: **中文** | [English](../en/README.md)

语言选择：[../README.md](../README.md)。仓库总览：[../../README.md](../../README.md)。  
中文为设计与承诺权威；英文镜像在同级 [`../en/`](../en/README.md)。

文档**按目录**分成三类：

| 目录 | 给谁 | 内容 |
|---|---|---|
| [develop/](./develop/) | 改代码、做架构 | 架构与设计 |
| [test/](./test/) | 写测试、跑门禁 | 测试策略与带流量清单、本地拓扑 |
| [usage/](./usage/) | 写应用、运维值班 | 使用说明、运维手册、企业文档 |

组织约定见 [语言入口](../README.md)。

---

## develop/ · 开发文档

| 文档 | 讲什么 |
|---|---|
| [架构总览](./develop/architecture.md) | 系统长什么样、主路径 |
| [设计原则](./develop/design/00-principles.md) | 硬约束 |
| [架构目标](./develop/design/34-architecture-goals.md) | 高可用、高并发、强一致、用户无感 |
| [组件角色](./develop/design/35-component-roles.md) | 各组件做什么 |
| [流程与图](./develop/design/13-flows-and-diagrams.md) | 全流程 |
| [工程实现质量](./develop/design/30-engineering-quality.md) | 实现要求 |
| [开发测试发布规范](./develop/design/42-dev-test-release.md) | OM / OL / 相关库怎么改、怎么测、怎么发 |
| [生产级标准](./develop/design/36-production-grade-bar.md) | 何时可宣称生产级 |
| [设计章目录](./develop/design/README.md) | 全部设计细章（按主题） |

运维**设计**要求（不是操作步骤）：[运维规格](./develop/design/32-operations.md)。

---

## test/ · 测试文档

| 文档 | 讲什么 |
|---|---|
| [测试策略](./test/31-test-strategy.md) | 分层怎么测 |
| [带流量测试清单](./test/31-under-traffic-matrix.md) | 接口 / 压力 / 故障 / 运维 case（人话） |
| [本地 K8s 拓扑](./test/deploy/local-k8s.md) | 本机测试集群（非生产等价） |

```bash
OM_SKIP_BUILD=1 DRILL_DURATION=4m OM_MSG_COUNT=4000 ./scripts/k8s-client-api-gate.sh
```

报告在 `tmp/ops-records/`（不入库）。

---

## usage/ · 使用文档

### 写应用

| 文档 | 讲什么 |
|---|---|
| [使用说明入口](./usage/user/README.md) | 导航 |
| [快速开始](./usage/user/getting-started.md) | 连上、发一条、收一条 |
| [生产](./usage/user/produce.md) / [消费](./usage/user/consume.md) | 发收细节 |
| [错误与重试](./usage/user/errors-and-retries.md) | 重试与切主 |
| [投递语义](./usage/user/delivery-semantics.md) | 诚实承诺 |
| [SDK](./usage/user/sdk-go.md) | Go / Rust |
| [对外说明规格](./develop/design/33-customer-usage.md) | 对外文档要写到什么程度 |

### 运维值班

| 文档 | 讲什么 |
|---|---|
| [运维手册入口](./usage/ops/README.md) | Runbook 列表 |
| [可观测性](./usage/ops/observability.md) | 指标与日志 |
| [安装](./usage/ops/runbooks/install-deploy.md) · [扩容](./usage/ops/runbooks/scale-out.md) | 常见操作 |

### 企业协作

| 文档 | 讲什么 |
|---|---|
| [企业文档](./usage/enterprise/README.md) | 协作材料 |
| [极风文档](./usage/enterprise/jifeng-docs.md) | 极风采用说明 |

---

## 改文档时

1. 新文放进 `develop/` / `test/` / `usage/` 对应目录，并挂到本页。  
2. 链接用标题，少用编号互指。  
3. 同步 `docs/en/` 同相对路径。  
4. 过程产物不要进 `docs/`。
