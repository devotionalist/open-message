# 测试策略：单元 · 流程 · 集成 · 故障 · 压力

> Language: **中文** | [English](../../en/test/31-test-strategy.md)

故障/压力落点：`test/chaos`、`test/opsdrill`、`test/stress`；剧本要求见下文与 [32](../develop/design/32-operations.md)。  
部署面：[local-k8s.md](./deploy/local-k8s.md)。  
工程四性：[30-engineering-quality.md](../develop/design/30-engineering-quality.md)。

**目的**：用五层测试把设计不变量变成可失败断言；禁止「手动看一眼」代替门禁。

---

## 1. 分层总览

| 层级 | 英文 | 验什么 | 环境 | 门禁 |
|---|---|---|---|---|
| **单元测试** | Unit | 单包/单状态机正确性 | 本机；Fake Meta/OL | PR 必绿 |
| **流程测试** | Flow / Scenario | 多组件编排路径（无真实集群） | 本机进程内或轻量 compose | PR 核心路径；其余 Nightly |
| **集成测试** | Integration | 真实/近真实依赖联调 | 本地 K8s（hostPath）或 docker | M1+ 冒烟；里程碑全量 |
| **故障测试** | Fault / Chaos | 注入故障后 safety+liveness | K8s + FaultInjector | 见 C* 矩阵 |
| **压力测试** | Stress / Load | 吞吐、延迟、资源、背压、天花板 | 专用压测环境 | 里程碑基线；回归对比 |

```text
Unit → Flow → Integration → Fault
                ↘ Stress（可并行独立流水线）
```

下层失败不得用上层「碰巧绿」掩盖。

---

## 2. 单元测试（Unit）

### 2.1 范围

- `om-metadata`、`om-ol`、`om-broker`、`om-wire` 协议编解码。  
- 表驱动；覆盖正常 + **负面**（CAS 冲突、Fence 后写、滚本步骤失败）。

### 2.2 规则

| 要求 | 禁止 |
|---|---|
| Fake/Memory Meta、Fake OL Client | 单测打真实外网/共享集群 |
| 可注入 Clock、Id 生成器 | 依赖墙钟 sleep 当同步原语（偶发） |
| 断言精确：版本、错误码、LAC、MessageID | 只 assert nil error |
| race（Go）关键包开启 | 忽略 data race |

### 2.3 最低覆盖主题

按 crate 覆盖 `om-*` 与 `crates/om-tests` 强制主题。另强制：

- 未达 Qa → 不 Receipt / 不推进 LAC  
- Cursor CasAdvance 禁止回退；Shared 跳洞 Cas 须失败（M3）  
- MarkOrphan / 滚本 Cas 幂等重入  
- Trim：无订阅不删；任一 cursor 未越过不删；OPEN 不进前缀；Index 先于 OL Delete；retention 未到期不删（[41](../develop/design/41-trim.md)）
- Create 准入：high-water=6、ratio=80% 时 writable=5 允许、writable=4 拒绝；high-water 不随可写收缩自动下降（[07 §4.1](../develop/design/07-multitenancy.md)）
- Namespace `MinBookies` Admin 更新后，本机 quota 缓存变化，已加载 topic 下一次 Create 读该缓存，无需 Unload；未设置或 ≤0 时不额外抬高 Create 门槛
- loom：`crates/om-loom` 穷举 mark-delete CAS 交错，禁止回退。默认 `cargo test` 不跑该模型；跑法：`RUSTFLAGS='--cfg tokio_unstable --cfg loom' cargo test -p om-loom --test cursor`
- turmoil：`crates/om-wire/tests/turmoil_partition.rs` 在模拟 TCP 分区后，未完成帧的 `read_frame` 必须失败

### 2.4 门禁

```text
cargo test -p om-wire -p om-broker -p om-proxy -p om-metadata -p om-ol -p om-tests
覆盖率：核心 crate M1 ≥70%（metadata / broker managed / ol 适配）
```

---

## 3. 流程测试（Flow）

### 3.1 定义

**不启完整 K8s**，但跨多个内部组件，按设计时序跑通端到端业务路径（可用 in-process Broker + Memory Meta + Memory/OL Fake）。

### 3.2 必测流程（与 [13](../develop/design/13-flows-and-diagrams.md) 对齐）

| ID | 流程 | 断言要点 |
|---|---|---|
| F-P1 | Lookup → Produce → Receipt | MessageID 单调；Qa 语义（Fake 可配） |
| F-C1 | Subscribe → Flow → Message → AckCumulative | Cursor 前移；重启后续读 |
| F-U1 | Drain → Unload → 他者 Acquire → Produce | 旧节点 NotOwner；新节点可写 |
| F-R1 | 杀 Writer 语义 → Recover → 新 ledger → 续写 | 已 Receipt 可读；尾唯一 |
| F-O1 | 滚本（预创建后继 / 挂链切写 / 旧本排空后 Close） | Index 唯一 open；后继挂链前不在链上；新写不等旧本 Close |
| F-I1 | 同 Owner 幂等重发（M2） | 同 seq 同 MessageID |
| F-D1 | Exclusive 切换 / Failover（按里程碑） | 单活；cursor 一份 |

### 3.3 门禁

- PR：F-P1、F-C1、F-U1 冒烟。  
- 里程碑：上表范围内全绿。

---

## 4. 集成测试（Integration）

### 4.1 定义

真实（或契约级真实）依赖：**Oxia 或 OpenKV**、**openledgerd**、多 Broker、可选 Proxy；部署在 **本地 K8s + om-hostpath**。

### 4.2 场景

| ID | 场景 | 通过标准 |
|---|---|---|
| I1 | 双 Broker 集群 Produce/Consume | 端到端收发稳定 ≥1–5 min |
| I2 | 经 Proxy 收发 | Client 不感知 Broker 地址 |
| I3 | Meta 后端切换配置（若里程碑含） | 同用例绿 |
| I4 | 多 Bookie Qa≥2 写读 | 杀一副本后已确认仍可读（接故障测） |
| I5 | Admin Unload | 与设计 25/09 一致 |

### 4.3 规则

- 清单与脚本可重复；禁止「手工点集群」。  
- hostPath **不能**代替多故障域耐久证明——报告须注明局限。

### 4.4 门禁

- M1：I1 冒烟。  
- M2+：I1–I2；I4 与 C6 联动。

---

## 5. 故障测试（Fault / Chaos）

### 5.1 定义

在**持续流量**下注入故障，验证 safety（不丢已确认、无双写）与 liveness（恢复后可服务）。

### 5.2 脚手架

`TrafficGenerator` + `Verifier` + `FaultInjector` + `ScenarioRunner`（见 `test/chaos`、`cmd/faultdrill`）。

### 5.3 矩阵

权威场景：本文故障层 + [27](../develop/design/27-dual-meta-ops.md) 双 Meta 分面；实现落 `test/chaos`。

| 补充断言 | 说明 |
|---|---|
| 幂等 | C* 中 M2：同 Owner；跨 kill 不重复仅 M3 |
| Orphan | 打断滚本步骤 3 → MarkOrphan；挂链本不被 GC |
| 早 Promote | 租约墙钟未过 + 探测成立 → 升主；旧主停写（M3） |

### 5.4 Verifier（硬规则）

1. **Safety**：所有 SendReceipt ⊆ 故障后可读集合。  
2. **Liveness**：故障结束后 T 秒内成功率恢复阈值。  
3. **Fence**：诈尸零双成功 Receipt。  
4. **Accepted risk**：未 Receipt 可丢或重复——不得当失败，除非声称更强。

### 5.5 门禁

- PR：C1、C3、C5 冒烟（可缩短）。  
- Nightly：全矩阵（含已启用的 C13–C15）。  
- 里程碑退出：对应 ★/◆ 全绿或书面豁免。

---

## 6. 压力测试（Stress / Load）

### 6.0 吞吐基线（固定形状）

对标吞吐基线时必须用同一形状，禁止拿默认 `k8s-stress.sh`（单条 Send、单分区、2 万条）去比。BatchSend 条数/字节上限对齐 Pulsar（最多 1000 条、128 KiB）；linger 与 SDK 默认一致，为 **10 ms**。

| 项 | 固定值 |
|---|---|
| 条数 | **1000000** |
| 大小 | **256 B** |
| 发送 | **BatchSend**，最多 **1000** 条 / **128 KiB**，`linger` **10 ms** |
| 分区 | **3** |
| 并发 | `conc=8`，`pipeline=32` |
| 入口 | **Proxy**（in-cluster `omstress`） |
| 消费 | 默认 **produce + consume 抽干**（`OM_CONSUME=1`）；**8** 个 Shared consumer（`OM_CONSUME_CONCURRENCY=8`） |

入口：`scripts/k8s-stress-baseline.sh`。  
`scripts/k8s-stress.sh` 与 `k8s-client-api-gate.sh` 仍是门禁短压测（正确性 / 抽干），不是这条吞吐基线。

### 6.1 定义

在目标拓扑上加压，验证**性能与背压行为**符合 [30](../develop/design/30-engineering-quality.md) / 设计天花板，而非「打挂即过」。

### 6.2 画像

| 维度 | 建议 |
|---|---|
| 单 partition 写 | 找饱和点：p99 延迟、Broker CPU、Bookie journal |
| 多 partition | 验证近似线性（受 bundle/Broker 数限制） |
| 慢消费 | permits=0；积压；内存不 OOM（有界） |
| Meta | 消息 QPS ↑ 时 Meta Cas QPS **不**同比线性（合并刷） |
| Proxy | 连接数与 Lookup 刷新；无惊群打满 Meta |
| 长稳 | ≥30–120 min；无 FD/泄漏单调涨 |

### 6.3 通过标准（须记基线）

```text
记录：版本、拓扑、Qa、消息大小、并发
指标：吞吐、p50/p99、错误率、CPU/RSS、Meta Cas QPS、underreplicated
回归：同拓扑下相对基线退化超阈值（如 p99 +50% 且无说明）→ 失败
```

### 6.4 禁止

- 用压测掩盖正确性（压测中也须抽检 Receipt ⊆ 可读）。  
- 把单 partition 打满解释为「集群不能扩展」（须同时跑多 partition 对照）。  
- 无资源上限的「能跑多久算多久」而无泄漏断言。

### 6.5 门禁

- M1：单节点基线记录（本地 `tmp/ops-records/` 或 CI artifact，不进 docs）。  
- M2+：多 Broker + Proxy 基线；慢消费背压用例。  
- 发布：对比上一基线。

---

## 6A. 客户端接口带流量门禁（强制）

**已定**：凡 **暴露给客户端的 wire 接口**（`om_wire::types`：Connect / Lookup / Producer / Send / Subscribe / Flow / Message / Ack* / Nack 及对应成功/错误帧；订阅四模式），标「客户可用」前必须按固定顺序跑通三类**带流量**验证，缺一类不得冻结。

**压力硬约束**：压力测试必须在**完整 API 接口测试**覆盖下完成——§1 所列连接/查找/生产/消费/确认/四模式/Nack/背压须在压力阶段全部通过；禁止「只压 Produce」或「只压 Exclusive 一条路径」当作压力通过。

| 顺序 | 类别 | 验什么 | 脚本入口 |
|---|---|---|---|
| 1 | **完整 API + 压力** | 完整客户 wire API 面在高并发下正确；吞吐/延迟/错误率基线；含 produce **与** consume | `scripts/k8s-scenario-matrix.sh`（完整 modes）+ `scripts/k8s-stress.sh`（`OM_CONSUME=1`）；二者同属压力阶段，缺一不可 |
| 2 | **故障** | 持续流量下杀 Broker/Bookie 后 safety（Receipt ⊆ 可读）+ liveness | `scripts/k8s-fault-drill.sh`（`faultdrill` 双路径） |
| 3 | **运维扩容** | 持续流量下 Broker / Bookie 扩容，客户端无感或可恢复；新容量吃到流量 | `scripts/k8s-broker-scale-lb.sh` + `scripts/k8s-bookie-scale-out.sh` |

**一键编排**：`scripts/k8s-client-api-gate.sh`（顺序执行上表；报告 `tmp/ops-records/client-api-gate-*.json`）。

**Case 权威清单（四类：API 接口 / 压力 / 故障 / 运维；明文 case / 是否已测）**：[31-under-traffic-matrix.md](./31-under-traffic-matrix.md)。  
矩阵含 P0 边界（鉴权失败、未注册发送、模式冲突、Latest/Earliest、Shared 跳洞、三消费者、同 Key 有序、同 Owner 幂等）与延后（需注入 / 里程碑）行；`omscenario` 默认 `OM_SCENARIO=all` 覆盖可自动化 P0。  
**文档优先**：先改矩阵正文，再改门禁/脚本；压力必须建立在完整 API 接口测试之上（见该文接口/压力节）。

### 6A.1 为何合理

1. **问题**：仅冒烟或仅单测绿，无法证明客户路径在负载、故障、容量变化下仍可用。  
2. **顺序**：先在完整 API 面上加压，暴露正确性/天花板；再故障验证恢复；最后运维扩容验证不打断客户面（扩容失败时压力/故障结论仍有效）。  
3. **放弃**：放弃「只测 Produce」与「压力与 API 脱钩」——压力必须建立在完整 API 接口测试之上；消费帧（Subscribe/Flow/Ack/Nack）与四模式同属压力阶段。  
4. **代价**：本地 K8s hostPath 不能代替多故障域；报告须注明局限（同 §5）。  
5. **验收**：门禁脚本总评 PASS；压力阶段 = 完整 API 矩阵绿 **且** produce+consume 抽干绿；故障窗内可恢复且扩容后新节点有流量。

### 6A.2 接口 → 覆盖映射（最低）

| 客户面 | 完整 API + 压力（同阶段） | 故障 | 运维扩容 |
|---|---|---|---|
| Connect / Lookup / Producer / Send / Receipt | omscenario + omstress | faultdrill | bookie/broker scale 流量波 |
| Subscribe / Flow / Message / AckCumulative | omscenario + omstress `OM_CONSUME=1` | faultdrill consume | 扩容后 consume 抽检（gate 内） |
| Exclusive / Failover / Shared / Key_Shared / Nack | **必须** omscenario 完整 modes（压力阶段组成部分） | 矩阵冒烟（gate 内 post-fault） | 矩阵冒烟（gate 内 post-scale） |
| Ping/Pong | 长连接保活（stress/fault 会话） | 同左 | 同左 |

Admin HTTP **不是**客户 SDK 面；不纳入本门禁（走 O* / Admin 演练）。本仓 `om-admin` 合同单测冻结路径。`omctl` 在本仓构建，只依赖该合同，目标是 Broker Admin 地址。

---

## 7. 场景 ID 命名与映射

```text
U-*   单元（包内）
F-*   流程
I-*   集成
C-*   故障（与本文 / test/chaos 统一）
S-*   压力
O-*   运维演练（运维角主签；测试可自动化抽检）
G-API 客户端接口带流量门禁（§6A；编排 S→C→O）
```

每条设计验收项须映射到至少一 ID；**带流量 case 维护表**见 [31-under-traffic-matrix.md](./31-under-traffic-matrix.md)。

---

## 8. 与角色握手

| 角色 | 测试如何卡住 |
|---|---|
| 架构 | 不可测 / 断言歧义 → 缺口单 |
| 开发 | 缺单测补偿路径 → 功能未完成 |
| 运维 | 演练≠只 kill → 改 O* |
| 客户 | 示例路径进 F-*/I* |
| 审计 | Critical 无回归用例 → 门禁风险 |

生产级测试门禁见 [36](../develop/design/36-production-grade-bar.md)。

---

## 9. 相关文档

| 文档 | 用途 |
|---|---|
| [12](../develop/design/12-cross-failure-scenarios.md) | 组合故障语义 |
| [13](../develop/design/13-flows-and-diagrams.md) | 流程金样 |
| [15](../develop/design/15-availability-failover-window.md) | 可用性窗口断言边界 |
| [23](../develop/design/23-producer-idempotency.md) | 幂等阶段勿测错 |
| [30](../develop/design/30-engineering-quality.md) | 性能/HA 实现侧 |
| [32](../develop/design/32-operations.md) | 运维规格；O* 与 C* 分工 |
| [README.md](../usage/ops/README.md) | Runbook 落盘 |
| [31-under-traffic-matrix.md](./31-under-traffic-matrix.md) | 带流量测试类型/case/是否已测 |
| [36-production-grade-bar.md](../develop/design/36-production-grade-bar.md) | 里程碑/生产级门禁 |
| [42-dev-test-release.md](../develop/design/42-dev-test-release.md) | 各库 PR / RC / GA 测试门禁 |
