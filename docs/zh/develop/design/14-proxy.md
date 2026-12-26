# Proxy 细章

> Language: **中文** | [English](../../../en/develop/design/14-proxy.md)

通则：[00-principles.md](./00-principles.md)。关联：[05-routing-bundle.md](./05-routing-bundle.md)、[08-client-backpressure.md](./08-client-backpressure.md)、[13-flows-and-diagrams.md](./13-flows-and-diagrams.md)。

## 1. 为何合理（含「为何需要」）

| 问 | 答 |
|---|---|
| 问题 | ① Client 不能枚举全部 Broker；② 分区扩容要对**用户无感**、对**运维友好**——纯透传 Proxy 解决不了② |
| 选型 | Proxy = **统一入口 + 分区路由 + Owner 扇出转发**；无持久消息、不赋序 |
| 放弃 | 「无状态就不需要网关」；「只做字节透传的哑 Proxy」；「分区路由放在 SDK、加分区要重建 Producer」；Proxy 赋序/落盘 |
| 代价 | 多一跳；Proxy CPU/会话状态↑；缓存陈旧靠 NotOwner 纠正 |
| 验收 | Client **只配 Proxy URL + 逻辑 topic** 可收发；运维加分区后**无需改应用/重建 Producer** 即可打到新分区（生产路径） |

Broker 无消息数据状态，但 **数据面仍必须打到物理分区的 owner**。

**已定（硬约束）**：应用 / SDK **禁止**直连 Broker 数据面；**必须**经 Proxy（或 LB→Proxy）。Broker `:6650` 仅供 Proxy（及同集群内部组件）拨入，不对用户暴露。

结论：**Proxy 是唯一用户入口，且必须「聪明」**。无状态解决扩容不搬数据；Proxy 解决地址爆炸 + **分区对用户隐藏、对运维可见**。

## 2. 职责边界

```mermaid
flowchart LR
  C[Client] --> LB[LoadBalancer_optional]
  LB --> P1[Proxy]
  LB --> P2[Proxy]
  P1 -->|part_meta_N| Meta[(Metadata)]
  P1 -->|Lookup_per_partition| Meta
  P1 -->|fanout| O0[Owner_p0]
  P1 -->|fanout| O1[Owner_p1]
  O0 --> BK[(Bookies)]
  O1 --> BK
```

| Proxy **做** | Proxy **不做** |
|---|---|
| 接受 Client 长连接（单一 service URL） | 持久化消息、cursor、ownership 权威 |
| 读 `part/` 得 N；key/`RR` 选物理 `{topic}-partition-{i}` | 成为第二个排序 writer（禁止本地赋序落盘） |
| 每物理分区维护到 Owner 的上游；Produce/Consume/Ack **扇出转发** | 替代 Bookie |
| 感知 N↑（watch/轮询 Admin 或 Meta），热扩上游 | 要求 Client 重建 Producer 才认新分区（生产默认路径禁止） |
| TLS 终结、可选认证透传 / 校验 | 永久本地会话状态（进程可丢，Client 重连即可） |
| Owner 变更时重 Lookup 并切该分区上游 | 跨逻辑 topic 的业务聚合 |

Proxy **无持久消息状态**；可水平加实例，前面挂 LB。会话内可有**可丢的**路由/上游连接缓存。

## 3. 数据面时序（经 Proxy · 逻辑 topic）

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant P as Proxy
  participant Meta as Metadata
  participant O0 as Owner_p0
  participant O1 as Owner_p1

  C->>P: Connect(om://proxy:6650)
  C->>P: Producer(logical_topic)
  P->>Meta: get part/ N
  P->>Meta: Lookup logical-partition-0..N-1
  P->>O0: Producer(physical_0)
  P->>O1: Producer(physical_1)
  P-->>C: ProducerSuccess

  C->>P: Send / SendWithKey
  Note over P: route key%N or RR
  P->>O1: forward Send
  O1-->>P: SendReceipt
  P-->>C: SendReceipt

  Note over Meta: Ops PUT partitions n=N+1
  P->>Meta: refresh part/
  P->>Meta: Lookup new partition
  Note over P: open upstream; no Client recreate
```

对 Client：**只看见 Proxy + 逻辑 topic**；分区、Owner、切主由 Proxy 消化（或返回可重试错误，Client 重试同一 Proxy）。

### 3.1 分区路由（已定）

| 项 | 约定 |
|---|---|
| 物理名 | 永远 `{logical}-partition-{i}`（默认 N=1） |
| 生产路由 | 有 key → `FNV-1a32(key)%N`；无 key → RR（batching 时 linger 粘滞）。Send 用 body `partitionKey`；BatchSend 用帧级 `partitionKey`，否则当 `messages[]` 每条 key 相同则用该 key |
| 消息头 | **透传** `partitionKey` / `orderingKey` / `properties`；只改写 topic / producerId / consumerId；不拆 packed `Message`、不解析业务消息体 |
| requireExisting | Producer / Subscribe 的 `requireExisting` **原样转发**；Broker `TopicNotFound` 回给 Client |
| 扇出 | **一个 Client 会话** → Proxy 内 **N 条 Owner 上游** |
| 加分区 | 运维 `PUT .../partitions?n=N`；Proxy 感知后开新上游；**应用无感** |
| 缩分区 | v1 禁止 |
| 消费 | Subscribe 逻辑名；Proxy 订 N 路、合并推送、**Flow 许可按路上游各记一份**（非 ÷N，避免抽干被最慢分片串行化）、按来源 Ack / Nack（`ledgerId` 可来自顶层、`cumulative` 或 `individual[]`；跨分区的 individual 批按 Owner 拆开） |
| Close | Client `CloseProducer` / `CloseConsumer`：Proxy 按会话表对每个上游 id 转发 Close，再回 Success；缺 id 仍 Success |
| 用户直连 Broker | **禁止**（数据面） |

## 4. 唯一用户入口

| | 约定 |
|---|---|
| Client `ServiceURL` | **仅** Proxy（或 LB→Proxy） |
| 分区 / Owner | Proxy 内完成；Client 不感知 Broker 地址 |
| 网络 | Client ↔ Proxy；Proxy ↔ Broker（内网） |
| 扩 Broker / 加分区 | Client 无感 |
| Admin HTTP | Broker 本机运维面（`omctl` / CI）；**不是**消息数据面入口 |
| 单测 / CI | 可用 loopback 假 Broker 夹具；**不**构成对用户开放的直连模式 |

**已定**：取消「直连 Broker」产品双模式。

## 5. 故障与自愈

| 故障 | 自愈 |
|---|---|
| 单 Proxy 挂 | LB 切到其它 Proxy；Client 重连；无消息丢失（未 Receipt 重试） |
| Owner 挂 | Proxy 收到错误 → 刷新 Lookup → 转发新 owner（Client 侧仅重试未 Receipt） |
| Proxy 缓存旧 owner | NotOwner → 失效缓存 → 重 Lookup |
| Meta 抖动 | Lookup 退避；已建立的转发连接可继续直至 owner 变更 |

## 6. 扩容

- **加 Proxy**：无状态复制；LB 加后端。  
- **加 Broker**：Proxy 侧 Lookup 自然指向新 owner，Client 不改配置；**Broker roster 热更新**见 §6.1（**无需**滚动 Proxy）。  
- Proxy CPU/带宽是新瓶颈面 → 与 Broker 独立扩。

### 6.1 Broker roster 热更新（已定；同构 Bookie 池）

**问题**：若 bootstrap 冻在进程启动的 `DEFAULT_BROKER` 静态列表，扩容 Broker 必须逐个重启 Proxy。

**选型**：与 [20 §3.1](./20-broker-openledger-contract.md) Bookie 池同构——

| Bookie 池 | Proxy Broker roster |
|---|---|
| SoT: OL `/open-ledger/bookies/` | SoT: OM NodeStore `node/broker/{id}`（经任意已知 Broker Admin `GET /admin/v1/brokers`；取 `addr` 且 `status=Serving`） |
| Seed: `BOOKIE_ADDRS` | Seed: `DEFAULT_BROKER`（K8s 可用 headless `broker...svc:6650` **仅作 seed / DNS 展开**，非权威全集） |
| Watch + period | **Oxia notifications watch**（前缀 `{OXIA_PREFIX}node/broker/`）+ 周期 list 兜底（`OM_BROKER_REFRESH_SECS`，默认 5）；与 Bookie 同构 |
| 热路径不 dial 发现 | `dial_bootstrap` / Owner dial 只用 roster 快照；refresh 在后台更新 |
| 扫空 / 失败不清空 | Admin / DNS 失败 → 保留上一 roster |
| 摘除平滑 | 非 Serving → 移出 bootstrap 候选；已建 Owner 转发靠 NotOwner + Lookup 自愈 |

**明确不做**：以 headless DNS 为唯一 SoT（无 Serving / Drain / heartbeat 语义）；扩容靠改 Proxy env 后滚动。`OXIA_ADDR` 未配置时退化为仅周期 refresh（开发/单测）。

```mermaid
sequenceDiagram
  autonumber
  participant Ops
  participant Bnew as NewBroker
  participant NS as NodeStore_Oxia
  participant Watch as Proxy_oxia_watch
  participant Px as Proxy_roster
  participant C as Client

  Ops->>Bnew: scale STS
  Bnew->>NS: Register Serving
  Watch-->>Px: ping
  Px->>Bnew: GET /admin/v1/brokers
  Bnew-->>Px: addrs Serving
  Note over Px: roster publish
  Note over Px: period list is fallback
  C->>Px: Lookup topic on Bnew
  Px->>Bnew: forward
```

**验收**：`kubectl scale sts/broker` 后 **不重启 Proxy**，新 Owner Lookup/转发可达。

## 7. 安全

- 外网只暴露 Proxy（TLS / mTLS）。  
- Broker/Bookie/Meta 监听内网。  
- 认证可在 Proxy 校验后把 principal 传给 Broker（M2+）。

## 8. 不变量

1. Proxy 不得在本地对消息赋序并当作成功（成功仅当 owner 返回 Receipt）。  
2. **每个物理分区**仍单一 owner 排序；Proxy 只做路由/扇出，不合并多分区写序。  
3. Proxy 崩溃不丢已确认数据；未确认由 Client 重试。  
4. Client **不**需要知道 N、物理分区名或 Broker 地址。  
5. 用户数据面 **不得**绕过 Proxy 直连 Broker。

## 9. 阶段

| 阶段 | 交付 |
|---|---|
| M1 | 协议语义（历史可曾直连调试；**不再作为产品选项**） |
| M2 | Proxy 转发 + owner 缓存 + LB；**哑透传可跑通** |
| M2.1 | **分区元数据感知 + 生产扇出路由**；Client 逻辑 Producer 单连接（**已落地**） |
| M2.2 | 消费侧合并 Subscribe / Flow / Ack（**已落地**） |
| M3 | 认证透传、多协议、可观测；Broker 数据面网络策略加固（NetworkPolicy 等） |

**实现状态（对照代码）**：M2 哑转发已有；**M2.1/M2.2 已落地**（扇出 + 合并）。**加分区热扩**：Send/Flow 懒探测 Admin N（1s TTL）+ **`part/` Oxia watch** 立即失效缓存；N↑ 开新上游，无需重建 Producer/Consumer。Lookup 对客户端回写 **Proxy**。K8s：Broker Service 仅 headless/内网；用户入口为 Proxy。SDK/`ServiceURL` **只指向 Proxy**。Proxy 在 `OM_METRICS_ADDR`（默认 `:9090`）暴露 Prometheus `/metrics`（连接数、Lookup、上游失败、花名册/分区探测失败）；应用不刮此口。Send / BatchSend / Message 的消息头（`partitionKey` / `orderingKey` / `properties`）透传，不解析业务消息体。

## 10. 文档关系修正

Proxy **必做：唯一用户入口 + 分区路由**。纯透传、用户直连 Broker 均不满足契约。  
与 Broker 共用帧格式：[21-wire-protocol.md](./21-wire-protocol.md)；分区物理模型：[05](./05-routing-bundle.md)。
