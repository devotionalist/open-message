# 开发、测试与发布规范

> Language: **中文** | [English](../../../en/develop/design/42-dev-test-release.md)

本文件是 **open-message（OM）、open-ledger（OL）以及全部相关库** 的产品级流程门禁。  
实现四性见 [30](./30-engineering-quality.md)；OM 测试分层见 [31](../../test/31-test-strategy.md)；OL 仓内开发见 [open-ledger development.md](https://github.com/devotionalist/open-ledger/blob/main/docs/zh/development.md)。  
冲突时：运行不变量以 00 / 各细章为准；本文件管「怎么改、怎么测、怎么发」。

---

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | OM 与 OL 分仓，官方 SDK 再分仓。没有统一的版本、兼容矩阵和发布顺序，安装脚本会把互不匹配的镜像和客户端拼在一起 |
| 选型 | 采用 SemVer；Git tag `vX.Y.Z`；每次 GA 发布写 OM↔OL↔SDK↔Meta 兼容矩阵；存储与消息面耦合发布；RC 验证后再升 GA。做法对照 Kafka 兼容矩阵、Pulsar 钉 BookKeeper 版本、etcd/Tokio 的 SemVer 与补丁纪律、Kubernetes 的 RC 与组件 skew |
| 放弃 | 各仓各发 `latest`、无矩阵；trunk 直接当生产版本；已发布 tag 覆盖重打 |
| 代价 | 一次产品发版要同时核对多仓 HEAD、镜像 digest 和客户端 tag |
| 验收 | 发布说明含矩阵与 digest；`X.Y.Z` 镜像 tag 不可变；默认分支 CI 绿；客户承诺不超过 [23](./23-producer-idempotency.md) / [33](./33-customer-usage.md) |

---

## 1. 范围：仓库与制品

### 1.1 已公开仓库

| 角色 | 仓库 | 默认分支 | 本规范要求的制品 |
|---|---|---|---|
| 消息面 | [open-message](https://github.com/devotionalist/open-message) | `main` | Git tag、GitHub Release、Hub `jinopen/open-message` |
| 账本主存 | [open-ledger](https://github.com/devotionalist/open-ledger) | `main` | Git tag、GitHub Release、Hub `jinopen/openledgerd`、`jinopen/openledger-autorecovery` |
| OM 官方 SDK | [open-message-client-go](https://github.com/devotionalist/open-message-client-go) | `main` | Git tag `vX.Y.Z`（Go module） |
| OM 官方 SDK | [open-message-client-rust](https://github.com/devotionalist/open-message-client-rust) | `main` | Git tag；`Cargo.toml` 版本与 tag 一致 |
| OL 客户端 | [open-ledger-client-go](https://github.com/devotionalist/open-ledger-client-go) | `main` | Git tag `vX.Y.Z` |
| OL 客户端 | [open-ledger-client-rust](https://github.com/devotionalist/open-ledger-client-rust) | `main` | Git tag；crate 版本与 tag 一致 |

官方 SDK 与 OL 客户端只支持 **Go / Rust**。Java / TypeScript 客户端不在本产品支持范围内：不要求公开仓、CI、tag 或兼容矩阵行。工作区里若仍有这些本地目录，视为范围外草稿，不得对外宣称已发布。

Meta 当前用上游 `oxia/oxia`。发布说明必须写清实际拉取的 tag 或 digest。工作区里的 `open-meta` 本地树不是已公开的 OM/OL 产品库。

### 1.2 范围外草稿

| 路径 | 状态 |
|---|---|
| `open-message-client-java`、`open-message-client-typescript` | 不支持。不得写入官方 SDK 或兼容矩阵 |
| `open-ledger-client-java`、`open-ledger-client-ts` | 不支持。不得写入 OL 客户端矩阵 |

### 1.3 版本号落点

| 制品 | 版本字段 | Git tag |
|---|---|---|
| OM / OL Rust workspace | `[workspace.package] version` | `vX.Y.Z` |
| Rust 客户端 | `[package] version` | `vX.Y.Z` |
| Go 客户端 | 无独立版本文件；以 tag 为准 | `vX.Y.Z` |
| Hub 镜像 | 无 crate 版本；镜像 tag | 与对应服务仓同一 `X.Y.Z` |

SemVer 字符串是 `X.Y.Z`。Git tag 使用常见前缀 `vX.Y.Z`。Wire 帧里的 `ver`（当前为 `1`，见 [21](./21-wire-protocol.md)）是**协议版本**，与产品 `X.Y.Z` 分开编号。

---

## 2. 开发规范

### 2.1 分支

| 分支 | 用途 |
|---|---|
| 默认分支 `main` | 全部相关仓统一。日常开发。必须保持可构建、默认可测绿 |
| `release-X.Y` | 仅在需要同时维护两条产品线时切开。`0.x` 且只支持最新 GA 时可以不切；补丁打在默认分支再 tag |
| 功能分支 / PR 分支 | 短寿命。合入前 rebase 或 merge 默认分支 |

`1.0` 之后若同时支持两个 minor，按 etcd：新功能进默认分支，向仍受支持的 `release-X.Y` 只回移植缺陷与安全修复。

### 2.2 设计先行

1. 改协议、投递语义、OM↔OL 契约、客户承诺：先改 `docs/zh/develop/design/*`（及英文镜像），再改代码。
2. 设计不完整时开缺口（对照 L1/L2/L3），禁止在实现里发明语义。
3. 新结论写入设计正文。聊天记录不是权威。
4. 客户文档与 [23](./23-producer-idempotency.md)、[33](./33-customer-usage.md)、[user/](../../usage/user/) 对齐。默认投递是 **at-least-once**。

### 2.3 代码

| 规则 | 要求 |
|---|---|
| 语言 | 源码标识符、注释、日志模板用英文。`docs/` 可用中文 |
| 合同字符串 | 协议 type、错误码、JSON 键、HTTP 路径、状态字面量用命名常量，禁止散落魔法字符串 |
| 方法文档 | 公共与非平凡私有方法写清目的、步骤、入出、失败与不变量 |
| OM 实现 | 对照 [30](./30-engineering-quality.md) §5 PR 检查单 |
| OL 实现 | 对照 OL `development.md`：journal fsync、Conflict/Fenced、clippy `-D warnings` |
| SDK | 只连 Proxy；重试与错误分类对齐 [21](./21-wire-protocol.md)。SDK 不得依赖集群内部 Admin 键 |

### 2.4 提交与 PR

- 提交说明用英文完整句，写清**为什么**改。与本仓现有历史一致。
- 一次 PR 只做一件可审的事。etcd 建议的「小 PR 优于超大 PR」适用于本产品。
- PR 必须带：动机、设计章或缺口编号、测试证据。
- 默认分支禁止直接推未审的破坏性改动。发布 tag 由发布人打。
- 未要求时不提交。诊断目录、本地二进制、`tmp/ops-records/` 不入库。

### 2.5 评审

至少核对：

```text
[ ] 设计/缺口已更新，或确认无语义变化
[ ] 默认分支 CI 将要跑的测试在本地已绿
[ ] 无魔法字符串、无非英文标识符（触及面）
[ ] 客户承诺未超过里程碑
[ ] 跨仓：若改了公开 API / 线协议 / OL 客户端，列出需要一起发的仓
```

### 2.6 本机构建与集群镜像

- 宿主机可以跑 `cargo test`、Go 单测。
- **Linux 二进制与 k8s 镜像**在 Colima VM 的 Docker 里编。复用已有 cargo / apt / 基础镜像缓存。禁止为日常重建去 prune 缓存或基础镜像。
- 镜像构建入口：`scripts/k8s-publish-images.sh`。打进镜像的必须是 `cargo --release` 产物。
- 工具链：GitHub CI 当前用 `dtolnay/rust-toolchain@stable`；镜像编译当前用 `rust:1.99-bookworm`。变更工具链必须写进发布说明。尚未公布独立 MSRV。

### 2.7 跨仓依赖

发布顺序（被依赖者先发，对照 Tokio「path 依赖必须在发布前换成已发布版本」）：

```text
1. open-ledger（服务 + 其进程内语义）
2. 若 OL 公开客户端 API 有变：open-ledger-client-go / rust
3. open-message（Broker 依赖 open-ledger-client-rust）
4. 若 OM 线协议或 SDK 行为有变：open-message-client-go / rust
5. 打 Hub 镜像、写兼容矩阵、发 GitHub Release
```

开发期允许 path / sibling checkout。正式发布的 OM 镜像必须能从**已 tag 的** OL 客户端与 OL 服务构建，禁止把未提交的兄弟仓工作区打进 GA 镜像。

---

## 3. 测试规范

下层失败不得用上层「碰巧绿」掩盖。权威分层：OM 用 [31](../../test/31-test-strategy.md)；OL 用 [test-taxonomy.md](https://github.com/devotionalist/open-ledger/blob/main/docs/zh/deploy/test-taxonomy.md)。

### 3.1 各库最低门禁

| 仓库 | PR / 合入默认分支（`.github/workflows/ci.yml`） | 产品 GA 之前另要 |
|---|---|---|
| open-message | `cargo test` 指定包 + 构建 bins。触及协议/Broker/Proxy 时补 [31](../../test/31-test-strategy.md) 规定的 PR 冒烟 | `scripts/k8s-client-api-gate.sh`；[31 §6.0](../../test/31-test-strategy.md) 固定形状吞吐记一笔；兼容矩阵里的 SDK 对 Proxy 做 Produce→Consume→Ack |
| open-ledger | `cargo fmt --all -- --check`；`cargo clippy --workspace --all-targets -- -D warnings`；`cargo test --workspace` | OL 故障矩阵中本里程碑要求的带流量项；Bookie + AR 镜像可拉起 |
| open-message-client-go | `go test ./...`；`go test -race ./...` | 对 GA Proxy：Lookup、Produce、Consume、Ack |
| open-message-client-rust | `cargo test` | 同上 |
| open-ledger-client-go | `go test ./...`（不含 `-tags=integration`） | 对 GA Bookie：append / read / fence / recover 至少一条集成路径 |
| open-ledger-client-rust | `cargo test` | 同上 |

已公开的六个产品仓各自跑上表 CI。Java / TypeScript 客户端不在支持范围，不设 CI 门禁。集成测试（Go `-tags=integration`、集群脚本）属于 RC / GA，不是 PR 默认 CI。**产品 GA 不得只凭 OM CI 绿**。

### 3.2 何时跑到哪一层

| 时机 | 必须 |
|---|---|
| 每个 PR | 该仓单元（及 OM 已规定的流程冒烟） |
| 合入默认分支 | 该仓 CI 或本地等价命令绿 |
| 产品 RC | OM 集成冒烟（经 Proxy）；OL Bookie Ready；矩阵内 SDK 收发 |
| 产品 GA | RC 门禁 + 客户接口带流量门禁（G-API）+ 发布说明矩阵 |
| 补丁 | 回归失败用例 + 该仓单元；若补丁触及写路径或 Recover，加对应故障项 |

压力数字只与 [31 §6.0](../../test/31-test-strategy.md) 固定形状对比。本地 Colima 单节点 hostPath **不是**多故障域生产证明。

### 3.3 诚实

- 未 Receipt 的发送结果是不确定，测试不得把它写成成功或已确认丢失。
- 默认 at-least-once；跨切主去重按 [23](./23-producer-idempotency.md) 阶段，测错阶段即失败。
- 覆盖率、手工点一次、只压 Produce，都不能单独当作发布证据。

---

## 4. 版本与兼容

### 4.1 `0.y.z`（当前）

SemVer：主版本 0 表示初始开发，公共 API 尚未承诺稳定。本产品仍执行更严的内部纪律：

| 变化 | 版本 |
|---|---|
| 只修缺陷、文档、不改变对外行为 | `0.Y.Z+1` |
| 新功能，或有意的不兼容变更 | `0.Y+1.0`，并在矩阵写明是否需要同步升级 SDK / OL |
| 线协议 `ver` 递增，或删除旧客户端仍在用的帧 | 必须升 minor（`0.x`）并写迁移；`1.0` 之后走 major |

`1.0.0` 的条件：客户 SDK API 与线协议准备好按 SemVer 承诺；兼容窗口写入用户文档。在此之前禁止把 `0.x` 写成「稳定 API」。

### 4.2 兼容矩阵（每次 GA 必填）

发布说明必须有这一张表，对应 [32 §2.1](./32-operations.md)：

| 组件 | 版本 / digest |
|---|---|
| open-message | `X.Y.Z` + git SHA + `jinopen/open-message:X.Y.Z` digest |
| open-ledger | `X.Y.Z` + git SHA + bookie / AR digest |
| OM SDK Go / Rust | tag 或明确写「本产品版未切 SDK tag，兼容提交 SHA」 |
| OL client（若本版要求） | 同上 |
| Meta | `oxia/oxia` tag 或 digest |
| 线协议 `ver` | 当前支持的帧版本 |
| 投递承诺 | 与 [user/delivery-semantics.md](../../usage/user/delivery-semantics.md) 一致 |

允许的 skew 必须写明。未写明的组合视为**不支持混跑**。滚动升级顺序见 [32 §10](./32-operations.md) 与 [rolling-upgrade.md](../../usage/ops/runbooks/rolling-upgrade.md)。

### 4.3 支持窗口

| 阶段 | 支持 |
|---|---|
| `0.x` | 只支持**最新** GA minor。更早的 `0.x` 不提供补丁承诺 |
| `1.0` 之后 | 支持当前 minor 与上一个 minor；补丁只进仍受支持的线 |

安全修复可以破例为旧线发一版，发布说明必须写明。

### 4.4 制品不可变

已发布的 `vX.Y.Z` 与 Hub `X.Y.Z` **禁止覆盖**。修问题发新 PATCH。`:latest` 与 `:git-sha` 可以移动或新增，但生产安装应钉 `X.Y.Z` 或 digest。

---

## 5. 发布规范

### 5.1 产品版本与仓版本

产品对外版本（安装文档、Release 标题）以 **open-message 的 `X.Y.Z`** 为准。同一次产品 GA，open-ledger 使用**同一个** `X.Y.Z`。SDK 与 OL client 使用自己的 SemVer，但必须出现在该产品版的矩阵里。

### 5.2 RC

`0.Y.0` 与任何改线协议 / OL 契约的版本：

1. 默认分支冻结该版本范围，只收阻断修复。
2. 打 `vX.Y.Z-rc.N`（各相关仓），镜像 `X.Y.Z-rc.N`。
3. 用 RC 镜像跑 §3.2 的 RC/GA 门禁。
4. 失败则 `rc.(N+1)`。禁止把失败的 RC 改 tag 冒充 GA。
5. 通过后打 GA `vX.Y.Z`，镜像改为 `X.Y.Z`，并更新 `latest`。

只含缺陷修复、且矩阵声明 SDK/OL 契约不变的 PATCH，可以不做 RC，但仍要跑该仓单元 + Proxy 冒烟。

第一次打出的 `0.1.0` 未走 RC，随后已撤回。从下一版起执行本节。

### 5.3 GA 步骤

```text
1. 确认各仓默认分支干净、拟发布 SHA 已在 origin
2. 按 §2.7 顺序确认依赖仓已 tag
3. 跑 §3.2 GA 门禁，记录放在 tmp/ops-records/（不进 docs）
4. 构建并推送 linux/amd64 --release 镜像；记录 digest
5. 各仓打 annotated tag vX.Y.Z 并 push
6. GitHub Release：说明、矩阵、digest、安装命令（钉 X.Y.Z）、已知限制
7. 需要时把安装默认从 latest 改为该 X.Y.Z（另开变更，不改已发布 tag）
```

安装示例：

```bash
OM_IMAGE_TAG=X.Y.Z OL_IMAGE_TAG=X.Y.Z ./scripts/k8s-install.sh
```

### 5.4 镜像 tag

| tag | 含义 |
|---|---|
| `X.Y.Z` | 不可变 GA |
| `X.Y.Z-rc.N` | 候选，不可当生产默认 |
| `<git-sha>` | 不可变构建指针 |
| `latest` | 指向当前 GA，可移动；文档须同时给出钉版本的装法 |

架构目前只发 **linux/amd64**。增加架构必须先改发布说明与安装文档。

### 5.5 发布说明最低内容

- 本版目的（新能力或修复）
- 兼容矩阵（§4.2）
- 升级与回滚要点（指向滚动升级 runbook）
- 投递语义与里程碑（禁止超称 exactly-once）
- 已知限制与未纳入本版的仓

### 5.6 补丁

1. 修复先进入默认分支。
2. 若已切 `release-X.Y`，cherry-pick 到该分支。
3. 版本只加 PATCH。
4. 矩阵更新 OL / SDK 若它们也发了补丁；若未发，写明仍用上一 GA 的 SDK tag。

### 5.7 回滚

写成功率下降、对账红、切主风暴：停止滚动，回到矩阵中的上一 GA 镜像 digest，按 [32 §10](./32-operations.md) 开事故记录。禁止用移动 `latest` 代替回滚记录。

---

## 6. `0.1.0` 撤回（2026-12-24）

第一次打出的 `0.1.0` 未达到本章 GA 条款，已按发布人要求撤回 GitHub 侧制品。后续发版必须按本章重新走 RC 与 GA，版本号仍从当时未占用的号重新发布。

| 项 | 现状 |
|---|---|
| open-message / open-ledger GitHub | `v0.1.0` tag 与 Release 已删除 |
| Hub `0.1.0` tag | 删除请求被拒：当前 Hub 凭据只有 push，没有 delete。`jinopen/open-message:0.1.0`、`jinopen/openledgerd:0.1.0`、`jinopen/openledger-autorecovery:0.1.0` 仍在 |
| Hub `latest` 与 git-sha | 仍指向撤回前同一 digest，未删 |
| 官方 OM SDK | Go / Rust 仓已公开，从未打 `v0.1.0` |
| OL Go / Rust 客户端 | 仓已公开，从未打 tag |
| Java / TypeScript 客户端 | 不在产品支持范围 |
| RC | 已打 `v0.1.0-rc.1`（六仓 + Hub `0.1.0-rc.1`）；`:latest` 未移动。本机 RC 门禁记录在 `tmp/ops-records/` |
| 各仓 CI | 公开产品仓均有 `.github/workflows/ci.yml`，默认分支 CI 绿 |
| 安装默认 | `scripts/k8s-install.sh` 仍默认 `latest` |

---

## 7. 检查单

### 7.1 开发合入

```text
[ ] 默认分支可构建
[ ] 该仓 §3.1 单元命令绿
[ ] 设计或客户文档已同步（若语义有变）
[ ] 跨仓影响已列出
```

### 7.2 产品 GA

```text
[ ] §2.7 发布顺序完成
[ ] §3.2 GA 门禁通过，记录在 tmp/ops-records/
[ ] 镜像 digest 已写入 Release
[ ] 兼容矩阵含 OM / OL / SDK / Meta / 协议 ver / 投递承诺
[ ] X.Y.Z tag 与镜像 tag 已推，且未覆盖旧版
[ ] 安装说明给出钉 X.Y.Z 的命令
[ ] 36 §6 架构师/发布人总检已勾
```

---

## 8. 相关文档

| 文档 | 用途 |
|---|---|
| [30](./30-engineering-quality.md) | 实现四性与 PR 检查单 |
| [31](../../test/31-test-strategy.md) | OM 五层测试与 G-API |
| [32](./32-operations.md) | 安装、滚动升级、兼容矩阵要求 |
| [33](./33-customer-usage.md) | 对外承诺 |
| [36](./36-production-grade-bar.md) | 生产级与发布人总检 |
| [27](./27-dual-meta-ops.md) | 耦合发布纪律 |
| [21](./21-wire-protocol.md) | 线协议版本 |
| [23](./23-producer-idempotency.md) | 投递与幂等阶段 |
| [install-deploy.md](../../usage/ops/runbooks/install-deploy.md) | 安装入口 |
| [rolling-upgrade.md](../../usage/ops/runbooks/rolling-upgrade.md) | 滚动升级 |
