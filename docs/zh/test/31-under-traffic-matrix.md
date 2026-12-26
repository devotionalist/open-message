# 带流量测试清单

> Language: **中文** | [English](../../en/test/31-under-traffic-matrix.md)

配套策略：[31-test-strategy.md](./31-test-strategy.md)。

本文只回答三件事：**测什么、期望怎样、最近测过没有**。  
不使用内部脚本编号；命令放在文末「怎么跑」。

---

## 怎么读

测试分成四类，顺序固定：

1. **接口测试** — 客户能用的每条协议路径，行为是否正确  
2. **压力测试** — 在接口都覆盖的前提下加压  
3. **故障测试** — 流量还在时杀节点、看是否恢复、成功回执能否最终被消费  
4. **运维测试** — 扩容、重启 Proxy / Meta 等动作后客户是否还能收发  

三条硬规则：

- 每条都必须**带着真实收发流量**测，不能拿单测顶替。  
- 压力必须建立在**完整接口测试**之上，不能只压「写入」或只压一种订阅模式。  
- 是否通过以本地报告目录 `tmp/ops-records/` 为准（聊天不算数）。

状态含义：

| 状态 | 意思 |
|---|---|
| 已通过 | 最近一次按目标脚本跑通 |
| 不稳定 | 最近既有通过也有失败 |
| 未做 | 已有或计划自动化，尚未绿跑 / 故意跳过 |
| 未做（需注入） | 依赖可控故障注入器，本轮不实现 |
| 未做（里程碑） | 绑定 M3+ 等更强语义，未到阶段不算缺口 |
| 辅助 | 可本地调参，不计入门禁通过 |

自动化落点：`bins/omscenario`（`OM_SCENARIO`）+ `scripts/k8s-scenario-matrix.sh` + `scripts/k8s-fault-drill.sh` + 扩容脚本。

---

## 一、接口测试

**在测什么**：客户端**经 Proxy**连上集群后，建连、查找 Owner、生产、订阅、授信、收消息、确认/拒绝、四种订阅模式、负面边界与幂等是否符合设计（用户路径禁止直连 Broker）。

**最近结论（2026-12-17）**：`modes` 25/25、fault 运维项、以及总门禁 G-API **已通过**（`client-api-gate-20261217-153632.json`；Bookie 扩容 `bookie-scale-out-20261217-154141.json`）。M3 / 半写 / 分面注入专项 **已通过**（`inject-verify-20261217-173057.md`：`C-M3X`/`C-Combo`/`C-Roll`/`C-Facet-OM`/`C-Facet-OL`）。Broker 已启用 `OM_ACK_TIMEOUT_MS=3000`、`PERSIST_IDEM`；`OM_FAULT_INJECT` 默认关闭，跑半写/分面注入前由矩阵脚本临时打开。

### 1.1 建连与查找

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| 建连成功后能做业务 | 正确鉴权建连 → 查找 Owner → 生产或消费 | 已通过 |
| 经 Proxy 收发 | 客户端只连 Proxy，完成查找、生产、消费抽干 | 已通过 |
| 查找返回可连的 Owner | 查到地址后连上并能发出成功回执 | 已通过 |
| Owner 挂了能重新查找 | 流量中杀掉 Owner，客户端重新查找后继续写读 | 已通过 |
| 长连接还能继续用 | 会话跑一段时间后仍能发、能收 | 已通过 |
| 错误 token 建连应鉴权失败 | 错误 `authToken` → `AuthFailed`，不得 Connected 后业务成功（`M-A1`） | 已通过 |

### 1.2 生产

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| 注册生产者后发送成功 | 注册 → 连续发送；每条成功都有回执 | 已通过 |
| 多个生产者一起写 | 至少两个生产者并发写，消费者能抽干成功发出的消息 | 已通过 |
| 未注册生产者就发送应明确报错 | 跳过 Producer，直接 Send → `SendError`，不得 `SendReceipt`（`M-A2`） | 已通过 |
| 同 Owner 幂等重发同 MessageID | 命名生产者 + `enableIdempotency`；同 `sequenceId` 再发 → 同一 ledger/entry（`M-I1`，设计 23 M2） | 已通过 |
| 不可写时应返回发送错误 | 仲裁不可写 / 未达 Qa → `SendError`，不得假成功回执 | 未做（需注入） |
| 无名 / 关闭幂等 = at-least-once | 不启幂等时重复 seq 允许新 MessageID（`M-I2`） | 已通过 |

### 1.3 消费与确认

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| 订阅后授信、收消息、累积确认 | 先写入 → 独占订阅 → 授信 → 累积确认直到抽干 | 已通过 |
| 拒绝后会重投 | 共享模式下拒绝一条，应再次收到（重投计数增加） | 已通过 |
| 慢消费：先不授信再授信 | 不授信时不应狂推；授信后应能抽干 | 已通过 |
| 消息内容与发送一致 | 已知内容发出，消费侧比对一致 | 已通过 |
| 新订阅 Latest vs Earliest | Latest 只收订阅后新消息；Earliest 能看到积压（`M-A4`） | 已通过 |
| Shared 逐条确认且禁止累积跳洞 | 留洞后累积不得清掉未确认；Nack 洞位仍可重投（`M-S4`） | 已通过 |
| ackTimeout 重投（非仅 Nack） | 不 Ack，等 `OM_ACK_TIMEOUT_MS` 后应重投（`M-S7`） | 已通过 |

### 1.4 四种订阅模式

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| 独占：一个消费者按序收完 | 单生产者 + 独占消费者，按序收完全部 | 已通过 |
| 独占：第二个消费者应被拒绝 | 同名订阅再挂一个独占 → 应忙线拒绝；原消费者仍可读 | 已通过 |
| 主备：只有主收消息 | 两个主备消费者同时在线，只有主收到 | 已通过 |
| 主备：主掉线后备顶上 | 断开主后，备升主并继续收完 | 已通过 |
| 共享：两人合计收完 | 两个共享消费者合计覆盖全部消息 | 已通过 |
| 共享：踢掉一个后另一个继续 | 断开其中一个，另一个收完剩余 | 已通过 |
| 共享：三人成功确认恰好一次 | 三消费者；MessageID 在成功确认集合中唯一；踢一人后仍覆盖全集（`M-S5`） | 已通过 |
| 共享：一人慢不得拖死他人 | 一人 `permits=0`，另一人仍可继续收（`M-S6`） | 已通过 |
| 按 Key 共享：按范围分桶 | 两人各绑一段哈希范围，只收自己那段 | 已通过 |
| 按 Key 共享：中途再加人 | 生产过程中再挂第三个消费者，不挂死，总量仍抽干 | 已通过 |
| 按 Key 共享：同 Key 有序且不并行 | 同 payload 哈希键只投一人且 entry 有序（`M-K3`） | 已通过 |
| 两套独立订阅互不影响 | 同一批生产，独占订阅与共享订阅各自抽干、位点独立 | 已通过 |
| 订阅模式冲突应拒绝 | 先 Exclusive 再 Shared 同名 → `IncompatibleSubscriptionMode`（`M-A3`） | 已通过 |

---

## 二、压力测试

**在测什么**：接口面已经覆盖的前提下，提高并发/消息量，看是否仍正确，并记录吞吐与延迟。

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| 加压时整套接口仍全部通过 | 先/同时跑通上面全部订阅与收发 case，再提高消息量，不得跳过模式 | 已通过 |
| 高并发写入 + 独占消费抽干 | 单主题高压写入；独占消费者抽干全部成功回执对应的消息 | 已通过 |
| 更高并发下共享 + 拒绝重投 | Shared + Nack 路径（`M-ST1`） | 已通过 |
| 大量并发查找不把元数据打满 | 并发 Lookup 全成功（`M-L1`） | 已通过 |
| 加压中动态加 Shared / Key_Shared | 生产中途加人，最终 unique 覆盖（`M-ST2`） | 已通过 |
| 只压写入看 QPS | 仅调参看吞吐 | 辅助（不能单独算压力通过） |
| 吞吐基线（固定形状） | 100 万条 / 256B / BatchSend 最多 1000 条且 128 KiB / 3 分区 / conc=8 / pipeline=32 / linger 10ms / 8 个 Shared consumer / 经 Proxy；脚本 `scripts/k8s-stress-baseline.sh`。默认 `k8s-stress.sh` 不算这条基线 | 辅助（吞吐基线） |

**压力小结**：门禁要求的「完整接口 + 读写抽干」与上表 Shared/Nack、Lookup、动态加人专项均已通过。

---

## 三、故障测试

**在测什么**：流量还在时注入故障，看能否恢复；凡拿到成功回执的消息，最终都应能被消费到。

### 3.1 持续流量演练

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| 无故障基线 | 一段时间持续写、持续读 | 已通过 |
| 杀掉当前 Owner Broker | 故障后写入恢复、消费追上 | 已通过 |
| 杀掉一台 Bookie | 杀当前 OPEN ledger ensemble 中的一台；Qa=2 仍可写；已成功回执最终可读 | 已通过 |
| 杀掉两台 Bookie | 先追平消费，再恢复写入并杀当前 ensemble 中两台；未 Ready 窗口应看到 produce 降级；恢复后写入探针成功；不得出现假成功回执 | 已通过 |
| 成功回执都能被消费到 | 整场累计：成功回执集合 ⊆ 最终消费集合 | 已通过 |
| 故障中客户端重连 | 不断重试后最终恢复，不永久卡死 | 已通过 |
| 专杀非 Owner Broker 对照 | 杀非 Owner；流量基本无感（`C-BN`） | 已通过 |
| 切主后已确认前缀不丢 | Owner 杀后已 Ack 前缀不回退；历史仍可读（`C-AP`） | 已通过 |
| Owner 杀后 M2 重发允许重复 | 跨 Owner 重发同 seq 允许新 MessageID（`C-M2X`，设计 23 M2） | 已通过 |
| Owner 杀后 M3 重发不重复 | 跨 Owner 同 seq 必须同一 MessageID（`C-M3X`，`PERSIST_IDEM`） | 已通过 |
| 半写崩溃、滚本中途打断 | Index CAS 失败注入 → MarkOrphan、无假成功（`C-Combo` / `C-Roll`） | 已通过 |
| Broker Meta / 账本 Meta 分面故障 | OM/OL 分面不可用注入后拒写，恢复可写（`C-Facet-OM` / `C-Facet-OL`） | 已通过 |
| Warm Standby 升主带流量 | AssignStandby → Promote 后冒烟通过（`C-WS`） | 已通过 |
| Unload / Drain 后客户端恢复 | Admin drain/unload 后冒烟通过（`C-UL`） | 已通过 |

### 3.2 杀节点后短流量检查

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| 删掉 broker-0 恢复后再收发 | Pod Ready 后短流量抽干 | 已通过 |
| 删掉 broker-1 恢复后再收发 | 同上 | 已通过 |
| 回收 Proxy 后再收发 | Proxy 重建后短流量抽干 | 已通过 |
| 删掉一台 Bookie 恢复后再收发 | Ready 后短流量 | 已通过 |
| 删掉两台 Bookie 恢复后可写 | Ready 后生产冒烟 | 已通过 |
| 重启元数据（Oxia）后再收发 | Ready 后短流量抽干 | 已通过 |

---

## 四、运维测试

**在测什么**：扩容、缩容、回收组件之后，客户流量是否还能用，新容量是否吃到流量。

| 测什么 | 怎么做、期望什么 | 状态 |
|---|---|---|
| Broker 扩容，背景写入不中断 | 扩到目标副本；扩容中持续写；扩后多主题写入成功 | 已通过 |
| Bookie 扩容，新账本落到新盘 | 扩容后新账本应出现在新 Bookie 上（`k8s-bookie-scale-out` + registry heal） | 已通过 |
| 扩容后读写抽检 | 扩容后短压：写入并独占消费抽干 | 已通过 |
| 扩容后接口冒烟 | 至少再跑：独占抽干、共享分摊、拒绝重投 | 已通过 |
| 回收 Proxy / 重启元数据 | 见上一节短流量检查 | 已通过 |
| Broker 缩容 / Drain→Unload | 缩容后客户端可恢复（`O-SI`） | 已通过 |
| 滚动重启全部 Broker | 逐个删 Pod，中间冒烟通过（`O-ROLL`） | 已通过 |
| Proxy×2 滚动重启、Broker 滚动重启 | 官方 SDK 集群内持续生产+消费；滚动期间自动重试，滚动后计数继续上涨 | 已通过 |

---

## 五、总门禁（四类一次跑完）

| 测什么 | 期望 | 状态 |
|---|---|---|
| 按顺序跑：接口 → 压力 → 故障 → 运维 | 总报告必须硬通过；「带缺口通过」不算 | 已通过 |

说明（2026-12-17）：总门禁硬通过见 `tmp/ops-records/client-api-gate-20261217-153632.json`。稳定手段：`k8s-heal-bookie-registry.sh`（Oxia session 僵死后回收 Ready 但不在 Writable 的 Bookie）、故障后加长 catch-up、扩容/故障后冒烟重试。

---

## 延后（需注入 / 里程碑，不把上文刷红）

| 项 | 依赖 |
|---|---|
| 不可写路径假成功防护（Bookie/仲裁） | Bookie/仲裁级注入（异于 Index CAS） |
| 客户端 DLQ | 默认关；先建 DLQ topic + 订阅；超限由 SDK 写入（设计 18 §5.1） |

---

## 怎么跑

一键（推荐，顺序已含四类）：

```bash
OM_SKIP_BUILD=1 DRILL_DURATION=4m OM_MSG_COUNT=4000 ./scripts/k8s-client-api-gate.sh
```

拆开跑：

```bash
# 接口：四种订阅模式 + P0 边界（OM_SCENARIO=all）
OM_MATRIX_SECTION=modes ./scripts/k8s-scenario-matrix.sh

# 压力：写入 + 消费抽干（门禁短压测，不是 8 万 qps 基线）
OM_STRESS_MODE=incluster OM_CONSUME=1 ./scripts/k8s-stress.sh

# 吞吐基线：100 万 / 256B / batch 最多 1000 条且 128 KiB / 3 分区 / conc=8 / pipeline=32 / linger 10ms / Proxy
./scripts/k8s-stress-baseline.sh

# 故障：持续流量演练
OM_SKIP_BUILD=1 ./scripts/k8s-fault-drill.sh

# 故障：杀节点后短检查（含非 Owner 对照若已启用）
OM_MATRIX_SECTION=fault ./scripts/k8s-scenario-matrix.sh

# 运维：Broker / Bookie 扩容
./scripts/k8s-broker-scale-lb.sh
./scripts/k8s-bookie-scale-out.sh

# 运维：Proxy×2 + Broker 滚动，官方 SDK 自动重试
./scripts/k8s-roll-recover.sh
```

报告落在 `tmp/ops-records/`。

---

## 维护约定

1. 新能力先用**人话**写进「测什么」表，再写脚本。  
2. 脚本跑绿了，把状态改成「已通过」，并记下报告日期。  
3. 「延后」落地后挪进上面四类正文，不要继续堆在缺口里充数。  
4. 策略口径变更时同步 [31-test-strategy.md](./31-test-strategy.md) 的客户端门禁一节。
