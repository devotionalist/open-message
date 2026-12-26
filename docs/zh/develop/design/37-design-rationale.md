# 设计合理性说明（强制）

> Language: **中文** | [English](../../../en/develop/design/37-design-rationale.md)

**已定**：凡**角色设计、流程设计、组件设计、功能设计**，必须在权威文档中给出**合理性说明**；无说明不得冻结、不得标生产级完成（[36](./36-production-grade-bar.md)）。  
聊天里的「因为……」不算数，须落入 `docs/zh/develop/design/*` / `architecture` / `docs/user`（对外语义）对应落点。

审计维：[28 §3.1](./28-design-audit-requirements.md)。  
对照目标：[34](./34-architecture-goals.md)；硬约束：[00](./00-principles.md)。

---

## 0. 适用范围

| 类别 | 什么算「一项设计」 | 合理性落在哪 |
|---|---|---|
| **职责边界** | 组件/流程谁做谁不做 | [35](./35-component-roles.md)；跨角门禁见 L4 |
| **角色（组件内）** | Proxy、Owner、Standby、AR、各 Store… | [35](./35-component-roles.md) 每角色含「为何存在」；细章可加深 |
| **流程** | [13](./13-flows-and-diagrams.md) 目录表每一 ID | 本节或对应细章「为何合理」+ 图 |
| **组件** | Broker、Meta、Bookie、SDK… | 组件细章 §「为何合理」；摘要可在 35 |
| **功能** | 细章能力（幂等、Offload、四模式…） | 该细章 §「为何合理」；跨章能力在 29 问题→解法表 |

---

## 1. 合理性说明最低模板（必须可勾选）

每项设计正文中须能回答（标题可用「为何合理」或等价小节）：

```text
1. 要解决的问题（若不做，谁痛、什么坏）
2. 为何选此方案（对齐 00 硬约束 / 34 四目标中的哪几条）
3. 显式放弃的替代方案（至少 1 个）及放弃理由
4. 代价与已接受风险（窗口、重复、运维负担等）
5. 如何验收「合理成立」（测/演练/不变量；可指向场景 ID）
```

**不合格示例**：只写「参考 Pulsar」无问题；只写机制无代价；无放弃方案。

**合格直觉**：读者不看实现也能判断「为什么不是双主 / 为什么不搬盘 / 为什么 Proxy 必做」。

---

## 2. 四类对象的特化要求

### 2.1 角色设计

| 角色类 | 必答 |
|---|---|
| 组件角色 | 若不设该角色，职责会错误落到谁？禁止边是什么？ |

### 2.2 流程设计

| 必答 |
|---|
| 该流程守护哪条不变量（单主、Qa、尾唯一、at-least-once…）？ |
| 失败半步如何补偿（对应 00 §4）？ |
| 对用户观感（无感/可重试）如何交代（34 §4 / 33）？ |

### 2.3 组件设计

| 必答 |
|---|
| 权威状态在哪？为何不在别处？ |
| 扩容时并行度如何升、是否搬历史消息体（00 §5）？ |
| 与 OM/OL 边界是否违反 [19](./19-open-ledger-integration.md)？ |

### 2.4 功能设计

| 必答 |
|---|
| 归属里程碑与对外承诺是否诚实（尤其幂等）？ |
| 与已有功能正交还是重叠？重叠如何消解？ |
| 缺省关闭时系统是否仍满足硬约束？ |

---

## 3. 与现有文档的关系

| 已有习惯 | 地位 |
|---|---|
| 细章 `## 1. 为何合理`（01–09 等） | **保留并视为达标模板**；新章必须同等或更强 |
| [29](./29-architecture-spec-catalog.md) 问题→解法表 | 功能/问题级摘要；**不替代**细章完整五问 |
| [13](./13-flows-and-diagrams.md) | 每流程 ID 须有合理性指针（本节或细章） |
| [35](./35-component-roles.md) | 每组件角色须有「为何存在」一句以上 |

缺失「为何合理」的旧章：列为审计 Important，补齐前不得宣称该章生产级冻结。

---

## 4. 门禁

| 门禁 | 条件 |
|---|---|
| 设计冻结 | 范围内每项角色/流程/组件/功能均有合理性说明（本模板五问） |
| 审计 28 §3.1 | 无说明 = 合理性维发现项 |
| 生产级 36 | 「完整」含合理性；仅机制罗列不算生产级设计 |
| 新增 PR（设计） | 检查单含「已写为何合理 / 已列放弃方案」 |

---

## 5. 架构师自检

```text
[ ] 新组件角色 → 35 含合理性
[ ] 新流程 → 13 挂号 + 为何此序/此补偿
[ ] 新组件 → 细章或 35 含权威落点理由
[ ] 新功能 → 细章五问 + 29 表行（若新问题）
[ ] 放弃方案已写；代价已写；验收指针已写
```

缺对应 L4 门禁 → 不得宣称生产级，见 [36](./36-production-grade-bar.md)。

---

## 6. 组件角色合理性（摘要，细则 [35](./35-component-roles.md)）

| 角色 | 若不设 | 为何此职能 | 放弃方案 |
|---|---|---|---|
| **Proxy** | 地址风暴；公网难直连 Owner；**加分区要对用户无感** | 统一入口 + **分区路由扇出**；无持久消息、不赋序 | 「无状态就不需要网关」；「哑透传即可」；「分区路由放 SDK、加分区重建 Producer」 |
| **Owner** | 双写分叉 | 单 writer 排序+Qa Receipt | 多活同时成功写 |
| **Standby** | 冷切窗口长 | 预热缩短 RTO；仍 Fence | 双 Primary |
| **ManagedLedger** | 业务与存储纠缠 | 只编排链+赋序；Meta 在 OL | Broker 自管 LedgerMeta |
| **OL Client/Bookie/AR** | 无耐久闭环 | 存储权威与补副本 | Broker 内再造 AR |
| **Ownership/Index/Cursor Store** | 状态随进程丢 | 外置可迁可分片 | Broker 本地权威盘 |
| **Dispatcher** | 四模式无法统一 | 同日志多订阅语义 | 每模式一份存储 |
| **Dispatcher per subscription**（非 per topic） | 多 sub 无法独立积压/模式；Exclusive busy 误伤整 topic | 一份 ML × N cursor；对齐 Pulsar PersistentSubscription；mode 固定在 sub 创建 | Topic 级单 Dispatcher（实现捷径，语义错误） |
| **SDK** | 用户自写重试易错 | 默认重试+幂等字段 | 裸协议当默认 |
| **Admin/LoadManager** | 只能杀进程迁主 | 受控 Unload/密度；**Admin HTTP 只挂 Broker** | SSH 改 Meta；独立 Admin 服务再反代回 Broker |
| **`om-admin` 合同 crate** | Proxy/CLI 各抄一份路径，改一处漏一处 | 路径/JSON/query 只在一处发布；Broker 实现、其余只消费；crate 不是集群服务 | 各客户端依赖 `om-broker` 内部；把 crate 当成独立 Admin 进程 |
| **`omctl`** | 值班只能手写 curl；脚本不稳定 | 已发布 Admin 的脚本客户端；本仓工具 crate，目标 Broker Admin | CLI 直写 Meta；把 Admin 服务从 Broker 拆走 |

---

## 7. 流程合理性（摘要，图见 [13](./13-flows-and-diagrams.md)）

| ID | 流程 | 守护什么 | 为何此序 | 放弃方案 |
|---|---|---|---|---|
| P1 | Produce | Qa 后才 Receipt | Lookup→Owner→Append→Qa；同 topic 首次 load singleflight | 未达 Qa 先成功；并行 load 互 Fence 当前 OPEN 本 |
| C1 | Consume+Ack | 位点外置；permits 背压 | Flow 后推送；Ack 刷 Cursor | 无许可狂推 |
| F1 | 冷切主 | 至多一主；尾唯一 | 租约→Acquire→Fence→Recover→Ready | 旧主继续写成功 |
| F2 | Drain/Unload | 计划内近无感 | 先停写再放权 | 默认 kill -9 |
| R1 | Fence+Recover | 全局同一 lastEntryId | OL 算法权威 | Broker 猜 Bookie 本地尾 |
| L1 | 滚本 | 跨系统非原子可补偿；Create/Close 不堵新写入 | 预创建后继 → 挂 Index 切写 → 旧本排空 Close | 先 Close 再切写；关本后才 Create；跨 OM+OL 单 CAS |
| PX | Proxy 路径 | 用户无感入口 | 缓存 Lookup+转发 | 业务枚举 Broker |
| ID | 幂等 | 重试不重复（分阶段） | seq 去重；热路径内存窗口；M3 按 producer 合并 Cas 进 Meta | 默认宣称 exactly-once；每条 Send 同步 get+Cas |
| WS | Promote | 缩窗口仍单主 | 早探测+CAS+Fence | 等满 TTL 或跳 Fence |
| OR | MarkOrphan | 防盘泄漏且不误删 | 显式标记+grace | 抽样 Index 就删 |
| OF | Offload | 热路径不写对象存储 | CLOSED 后卸；location 在 OL | 主写对象存储 |
| TR | Trim | 已消费 CLOSED 可回收且不误删未 ack | Owner 判定→摘 Index→OL Delete | OL 读 Cursor；先 Delete 再摘链 |
| DM | 双 Meta 对账 | 非原子世界可发现缺口 | 全量引用 diff | 假装两套 Meta 原子 |
| UX | 用户无感 | 应用不人工修集群 | SDK 重试+Proxy | 要求业务改 Owner IP |
| S1–S3/SI | 扩缩容 | 加节点抬并发不搬历史 | 迁 ownership / 新 ledger | 搬历史消息体 |
| BK-pool | Bookie 候选与 Create 准入 | 扩容无感；多节点故障不把新本铺满剩余盘 | registry 热更新 + high-water 比例门槛 | 只按 writable≥E 建本；故障后立刻迁全集群写 |

---

## 8. 功能合理性（与 [29](./29-architecture-spec-catalog.md) 对齐）

功能级「问题→为何如此解」以 **29 §2** 为目录；每行对应细章必须有完整五问（或本章 §1 模板）。  
新增功能：先补 29 一行 + 细章「为何合理」，再实现。

**细章已有 `## 1. 为何合理` 的**（01–09 等）：视为达标，审计抽查五问是否齐全。  
**仅有「为何需要 / 目标」的**（如 14、15、23）：须在下一次改章时升格为五问模板，或显式引用本章对应行。

### 8.1 BatchSend（客户端攒批 → 多消息一 entry）

1. **问题**：每条 `Send` 一帧时 header/调度开销大；Kafka 用 client batch 抬吞吐；OM 仅靠 pipeline + journal 组提交时消息 QPS 仍受 Bookie Append 次数限制。  
2. **选型**：`BatchSend` → N 条进 **一个** entry（`OMB1` payload），一次 Append，Receipt 带 `batchIndex`。消费对齐 Pulsar：Broker 整批投递 packed entry，客户端拆包；Ack 合并并带 `batchIndex`。  
3. **放弃**：BatchSend → N×Append（实测消息 QPS 几乎不涨）；OL 层 batch `AddEntry` RPC（仍 N 次 journal 应用，收益远小于 entry 打包）；Broker 把 packed entry 拆成 N 条 `Message` 再逐条下发（线上帧数回到消息条数）。  
4. **代价与风险**：客户端必须拆包并按 `batchIndex` Ack；失败整 entry 重试；Key_Shared 本阶段按整 entry / 首条子消息哈希（未做 KEY_BASED 分条）；幂等混合命中 → `InvalidFrame`。部分 batch Ack 只在 Broker 内存，崩溃后整 entry 至少一次重投。默认 linger **10ms**（满 1000 条或 128 KiB 提前刷出），用略增的单条延迟换更满的 BatchSend。  
5. **验收**：`omstress` `OM_BATCH_*`；同 lid/eid + `batchIndex`；`OM_CONSUME=1` 条数对齐；见 21 / produce。

### 8.2 消息头与 properties（打标全链路透传）

1. **问题**：业务打标、追踪、租户标识若只放 payload 或 hop 级 `request_id`，消费、重投、DLQ 无法统一拿到同一组标识；`partitionKey` 若只用于当次 Proxy 路由，落盘后丢失。  
2. **选型**：业务消息 = 消息头（`partitionKey` / `orderingKey` / `properties`）+ payload；SDK → Proxy 复制 → Broker 随 ledger 持久化 → `Message` 投递。BatchSend **每条**自带头。  
3. **放弃**：只改 payload 私有编码；把 properties 做成 Prometheus label；本阶段做消费侧按 property 过滤。  
4. **代价**：JSON header 与 OMH1/OMB2 信封；须兼容旧 raw / OMB1；properties 有上限，超限 `InvalidFrame`。  
5. **验收**：见 [21 §4.2.1 / §10](./21-wire-protocol.md)；用户文档 [produce](../../usage/user/produce.md) / [consume](../../usage/user/consume.md)。

### 8.3 OM 集群同一 Kubernetes 命名空间

1. **问题**：Bookie / Oxia 放在 `open-ledger`、Broker / Proxy 放在 `open-message` 时，OM 部署要记两套 ns、DNS、脚本默认值，运维入口分裂。  
2. **选型**：OM 集群统一 `open-message`。OL 账本 Meta 仍用 Oxia 前缀 `/open-ledger/`，与 `/om/` 隔离（[19](./19-open-ledger-integration.md)）。open-ledger 单独部署仍可用自己的 `open-ledger` 命名空间。  
3. **放弃**：继续双命名空间；把 Oxia 前缀改成跟 K8s ns 同名。  
4. **代价**：已有集群要把 PVC 重绑到新命名空间；Bookie 注册地址从 `*.open-ledger.svc` 换成 `*.open-message.svc`。  
5. **验收**：`kubectl get ns` 无业务依赖的 `open-ledger`；`OXIA_ADDR=oxia.open-message.svc.cluster.local:6648`；produce/consume 冒烟通过。

### 8.3.1 有序模式 ackTimeout 按累计位点回绕

1. **问题**：Exclusive / Failover 消费者连着却不 Ack 时，若 Broker 不重投，分区会一直卡住；若按 Shared 那样单条抽起重投，会破坏分区内顺序。  
2. **选型**：超时后停推，从内存累计 mark 按日志顺序重投给同一消费者或当前 active。权威在 [18](./18-dispatch-modes.md)。  
3. **放弃**：有序模式不做超时；超时即切 Failover standby；把超时当成 Ack。  
4. **代价**：处理慢于超时会重复投递（at-least-once）；业务须幂等。  
5. **验收**：Exclusive 不 Ack 等到超时后按原顺序再收到且 `redelivery>=1`；Failover 重投仍到原 active，standby 不收。

### 8.3.2 Cursor 按订阅限速刷盘

1. **问题**：若 Broker 每 50ms 或满 256 条就把所有脏 cursor 做一次 CAS，订阅一多且同时 Ack 时，Meta 写 QPS 随活跃订阅数放大，Oxia 先于 Bookie 成为瓶颈。  
2. **选型**：Ack 仍只改内存；每个 `(topic, sub)` 默认最快 1000ms 落盘一次；后台 50ms 扫描，每轮最多 1024 个到期订阅，并发默认 64。首次落盘按 key 哈希错开，避免大量订阅同一秒对齐。权威在 [02 §7](./02-metadata.md)、[04](./04-cursor-subscription.md)。  
3. **放弃**：继续全局 50ms / 256 条；每 Ack 同步写 Meta；只把间隔改成 500ms 但仍用全局条数提前刷。  
4. **代价**：Broker 在刷盘前崩溃时，重复投递窗口从约 50ms 增至约 1s；业务仍按至少一次幂等。Unload / Drain / trim 强制刷盘。  
5. **验收**：同一订阅 1s 内多次 Ack 只合并成有限次 CAS；`flush_now` 立即落盘；文档默认值与 `OM_CURSOR_FLUSH_*` 一致。

### 8.4 客户端 DLQ（默认关，先建 topic）

1. **问题**：毒消息若无限重投，有序订阅会卡住；Broker 默认写 `{topic}-dlq` 则未建 topic / 未订阅时行为含糊。  
2. **选型**：DLQ 默认关；开启则客户端写事先创建的 DLQ topic，并先订阅以留下 durable cursor。权威在 [18 §5.1](./18-dispatch-modes.md)。  
3. **放弃**：Broker 在 Nack 超限时自动写死信；未配置 topic 时猜默认名。  
4. **代价**：业务先建 DLQ topic、开 SDK 开关、单独消费 DLQ；未 Ack 的 DLQ 积压会挡住 trim。  
5. **验收**：默认关 Nack>16 仍重投；topic 未建 → `TopicNotFound`；就绪后超限出现在 DLQ，原订阅继续。

### 8.5 Broker 指标口（同进程、独立端口）

1. **问题**：Prometheus 与 Admin `:8080` 共用会把无鉴权 scrape 和 Bearer 运维流量混在同一 socket，防火墙也无法分开。仿 OL sidecar 仍要读 Broker 内存计数。
2. **选型**：同一 Broker 进程另开 `OM_METRICS_ADDR`（默认 `:9091`）。Admin 继续只做 JSON 运维。权威在 [32 §7.2.1](./32-operations.md)。
3. **放弃**：继续把 `/metrics` 挂在 Admin；用 sidecar 或独立进程 scrape（无新权威；工作进程挂了仍拿不到新计数）。
4. **代价**：Broker 多一个端口、Service 口与 NetworkPolicy；`omctl metrics` 改打 `--metrics` / `OM_METRICS_URL`。
5. **验收**：`:9091` 的 `/metrics` 列出 Broker 系列；Admin `:8080/metrics` 为 404；`OM_METRICS_ADDR` 为空则关闭监听。

### 8.6 按线协议 `op` 拆监控点

1. **问题**：只看 produce QPS / Lookup 失败时，值班分不清是 Send、Ack、Subscribe 还是 Flow 在抖，Proxy 与 Broker 也对不齐。  
2. **选型**：Broker `om_wire_requests_total{op}` / `om_wire_latency_seconds{op}` / `om_wire_errors_total{op,code}`；Proxy 对等的 request/latency 与 `om_proxy_errors_total{op,code}`。`op` 取值仅限线协议 `Header.type`。会话 gauge 报连接 / producer / consumer / unacked。权威在 [32 §7.2](./32-operations.md)。  
3. **放弃**：把 `topic` / `subscription` 做成默认 label；只保留 produce 总量。  
4. **代价**：系列数随协议操作与错误码增加，但仍是低基数。  
5. **验收**：Broker `/metrics` 列出 `om_wire_errors_total{op="Send"}` 与 `om_consume_latency_seconds`；Proxy 列出 `om_proxy_errors_total`；Bookie 列出 `openledger_bookie_disk_free_bytes`。

### 8.7 Meta 客户端监控点

1. **问题**：值班只能从 Oxia 服务端看 QPS，Broker 侧 Cas 失败、`ErrShardMoving`、心跳探活失败对不上 runbook 的 `om_meta_*`。  
2. **选型**：Broker 在 RawStore 外包一层计量：`om_meta_ops_total{op}` / `om_meta_latency_seconds{op}` / `om_meta_errors_total{op,code}`；NodeStore 心跳成功/失败写 `om_meta_up` 与 `om_meta_probe_fail_total`。Oxia `ShardMoved` 映射为 metadata `ShardMoving`。权威在 [32 §7.2](./32-operations.md)。  
3. **放弃**：给每个 typed API 单独打点；把 Meta key / topic 做成 label；把 `NotFound` 算作 Meta 故障。  
4. **代价**：每次 Meta 调用多一次直方图观察；系列随 `op`×`code` 增加但仍低基数。  
5. **验收**：Broker `/metrics` 列出 `om_meta_ops_total{op="cas"}` 与 `om_meta_up`；Oxia 看板用 histogram p99，而不是把 histogram 名当瞬时值。

### 8.8 租户 / namespace / topic 维度监控

1. **问题**：进程级 RED 看不出是哪个租户或 topic 在抖；把 topic 做成默认 `/metrics` label 会把 scrape 基数打爆。  
2. **选型**：默认 `/metrics` 仍低基数。另开 `GET /metrics/topics`，label 只用 `tenant` / `namespace` / `topic`。Admin 补 `topics stats`、`namespaces stats`、`tenants stats`（含吞吐计数、unacked、`backlogMessages`、cursor mark、配额 backlog）。权威在 [32 §7.2](./32-operations.md)。  
3. **放弃**：默认 scrape 带 topic；把 `ledgerId` / `subscription` 做成 Prometheus label；每 topic 直方图。  
4. **代价**：多一个 scrape path；系列数随本机 topic 数涨。  
5. **验收**：`:9091/metrics` 仍无 `om_topic_*`；`:9091/metrics/topics` 列出 `om_topic_produce_ok_total{tenant,namespace,topic}`；`omctl tenants stats public` 返回 namespace 汇总，且集群合并后嵌套 `namespaces[].scope` 为 `cluster`。

### 8.9 Proxy 消费路径转发 Nack

1. **问题**：客户只连 Proxy。Nack 若落到 bootstrap 且不改写上游 `consumerId`，Broker 找不到 consumer，Shared 洞位无法重投（`M-S4` 在 Proxy 路径失败）。  
2. **选型**：Proxy 把 `Nack` 与 `Ack` 走同一 ledger→Owner 路由；`ledgerId` 从顶层、`cumulative`、`individual[]` 提取；跨分区 individual 批按 Owner 拆开。权威在 [14](./14-proxy.md)。  
3. **放弃**：Nack 广播到所有分区（会打到无关 Owner）；要求客户端直连 Broker。  
4. **代价**：Proxy 多记 Message 的 ledger→Owner 映射。  
5. **验收**：经 Proxy 的 Shared Nack 使对应物理分区 `om_topic_nack_total` 增加，且 `M-S4` 通过。

### 8.10 运行时诊断（吞吐帮助有限）

1. **问题**：256B 吞吐天花板在 Bookie journal fsync 与单 writer，不在网卡。值班仍需要看见 Tokio 卡住、payload 拷贝、以及并发/分区交错，但不能把诊断面做成默认高基数 scrape。  
2. **选型**：默认 `/metrics` 增加无 label 的 Tokio 运行时系列；tokio-console 与 OTLP 默认关；OM 数据面 payload 用 `bytes::Bytes` 降低 Proxy 透传 clone；loom 覆盖 mark-delete CAS，turmoil 覆盖帧读分区。权威在 [32 §7](./32-operations.md) 与 [31](../../test/31-test-strategy.md)。  
3. **放弃**：用 RDMA/DPDK 替换现有 TCP；把 console / OTLP 默认打开；把 runtime 系列打上 topic。  
4. **代价**：工作区启用 `tokio_unstable`；console / OTLP 多一组可选依赖；Bytes 改动触及 wire / Broker / Proxy。  
5. **验收**：Broker `/metrics` 列出 `om_tokio_workers`；未设 `OM_TOKIO_CONSOLE` 与 `OTEL_EXPORTER_OTLP_ENDPOINT` 时进程仍只打日志；`cargo test -p om-wire --test turmoil_partition` 通过。

### 8.11 Oxia 三副本 Meta

1. **问题**：`oxia standalone` 只有一个 Meta 进程。杀掉 `oxia-0` 后 Ownership / Cursor / Bookie registry 全部不可用，不满足 02「持久 + HA」和 32「Meta 法定人数」。  
2. **选型**：按 Oxia 官方 Kubernetes 模型部署 coordinator×1 + data server×3，`replicationFactor=3`、`initialShardCount=3`。客户端仍拨 `oxia:6648`。Coordinator 状态用 ConfigMap。权威在 [02 §9.2](./02-metadata.md)。  
3. **放弃**：继续 standalone；RF=1 只加空副本；把 coordinator 放进 `oxia` Service 让客户端误连 admin 口。  
4. **代价**：standalone PVC 不能原地升级，切换会丢现有 Meta，Bookie / Broker 须重新登记；本阶段 coordinator 仍是 1 副本；单节点 Colima 不能当作跨节点 HA 证据。  
5. **验收**：`oxia-coordinator` 与 `oxia-0/1/2` Ready；`oxia admin dataserver list` 见 3 节点；删掉一个 server 后经 Proxy 冒烟仍 PASS。

Oxia 分片第一条记录的 `version_id` 可以为 `0`。适配层对外使用 `version_id + 1`，因为本仓 `Cas(expect=0)` 表示 create-if-absent。否则已存在记录无法再更新，NodeStore 心跳会一直 `version conflict`。

### 8.12 shared-log compact 后重载内存槽

1. **问题**：`shared-log` Delete 会把仍存活的 entry 改写到新 log。若先删旧文件或内存槽仍指向旧 `(log_id, offset)`，读剩余 ledger 得到 `ENOENT`，Recover 失败，账本停在 `IN_RECOVERY`，消费少条。权威在 [19](./19-open-ledger-integration.md)。  
2. **选型**：compact 改写期间保留旧 log；同一进程从 RocksDB 重载剩余 ledger 的磁盘坐标后，再删旧文件。Add 落盘坐标与 compact 互斥，避免槽写回过期 `(log_id, offset)`。  
3. **放弃**：每次读都去 RocksDB；compact 后强制重启 Bookie；把 `ENOENT` 当成空本继续消费。  
4. **代价**：Delete 路径多一次 Rocks 扫描与槽替换；unlink 前短暂挡住新的 positioned read。  
5. **验收**：同一进程 Delete 一本后立刻读另一本已有 entry 成功，无需 reopen；并发读在 Delete compact 期间仍成功。

### 8.13 lastEntryId 失败不得当成空本

1. **问题**：把 OL `lastEntryId` 失败映射成 `-1` 后，Dispatcher / Shared compact / trim 会把未读完的 `IN_RECOVERY` 或读失败账本当成已确认空本，cursor 跳到后继，少消费或误删。权威在 [11 §3.1](./11-ledger-recovery-deep.md)、[18](./18-dispatch-modes.md)、[41](./41-trim.md)、[04](./04-cursor-subscription.md)。  
2. **选型**：查询失败则本轮停止（消费等待、trim 不删、compact 不跨本）。空尾仅当 OL Meta 为 CLOSED 且 entry 0 确认不存在才允许跳过；entry 0 读失败但未确认不存在同样停止。Shared ackTimeout 重投读失败时 pending 留下重试。  
3. **放弃**：失败当 `-1` 继续；用 Index `openLedgerId` 代替 OL CLOSED。  
4. **代价**：Bookie 短暂不可读时消费停在该本，直到读成功或 Recover 完成。  
5. **验收**：`IN_RECOVERY` 前缀账本不会被 cursor compact 跳过；trim 在 `lastEntryId` 失败时不 unlink；M-S7 在重投读失败后仍能再次投递。

### 8.14 失败 append 不得留下永久空洞

1. **问题**：`RemoteOl::append` 先分配 entryId，失败后不重试同一 id、也不回绕 `next_entry`。双 Bookie 故障窗口里连续 Send 失败会留下永久空洞；其后成功的 Receipt 落在空洞之后，contiguous LAC 不再前进，消费停在短 LAC，全 ack 滚本再按该 LAC Close/trim，已 Receipt 尾巴被删。权威在 [10](./10-ledger-write-path.md)、[20](./20-broker-openledger-contract.md)。  
2. **选型**：同一 entryId 退避重试；若仍失败且该 id 还是最后分配号则回绕；pipeline 已发出更大 id 则 pending 保留并后台填洞。Close 在 completed 越过 LAC 时走 Recover，不得按短 LAC 封账。  
3. **放弃**：失败即跳号；Close 只信卡住的 Writer LAC。  
4. **代价**：故障窗口内单次 Send 可能重试数秒；pipeline 空洞期间 Close 等待填平。  
5. **验收**：Bookie 恢复后，故障前已 Receipt 与恢复后新 Receipt 都能被 Exclusive 消费；trim 不得在 cursor 未越过真实尾巴时删本。

---

## 9. 相关文档

| 文档 | 用途 |
|---|---|
| [00](./00-principles.md) | 硬约束与检查清单 |
| [28](./28-design-audit-requirements.md) | 合理性维审计 |
| [29](./29-architecture-spec-catalog.md) | 问题→解法目录 |
| [13](./13-flows-and-diagrams.md) | 流程与图 |
| [35](./35-component-roles.md) | 组件角色 |
| [34](./34-architecture-goals.md) | 目标对齐 |
| [36](./36-production-grade-bar.md) | 生产级含设计完整性 |
