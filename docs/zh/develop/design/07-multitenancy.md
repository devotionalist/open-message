# 多租户 / 配额 / 隔离 细章

> Language: **中文** | [English](../../../en/develop/design/07-multitenancy.md)

主文档：§18。通则：[00-principles.md](./00-principles.md)。

## 1. 为何合理

- 策略落在 Namespace → 避免按 topic 人工配置爆炸。  
- 配额在 Broker 强制 → 坏邻居不能拖死共享 Meta/Bookie。  
- 隔离组 → 强租户可独占计算/存储池，同时仍享账本模型扩容红利。

## 2. 模型

```text
Tenant
  policies: adminRoles, allowedClusters, resourceQuota?
  Namespace
    policies: retention, backlogQuota, persistence(E,Qw,Qa),
              publishRate, dispatchRate, ttl,
              auth(produce/consume roles),
              brokerIsolationGroup?, bookieAffinityGroup?
    Bundle* → Topics / Partitions
```

策略解析：Topic 未覆盖字段 → 继承 Namespace → 集群默认。

## 3. 配额与行为

| 策略 | 度量 | 超额 |
|---|---|---|
| backlog quota (size/time) | 订阅积压（produce 计入字节；该物理 entry 首次 Ack 扣回，重复 Ack 不双扣）。Broker 内存只保留 namespace 字节计数，外加按 `(topic, ledger)` 的 entry 大小向量，供首次 Ack 扣回；累积 Ack 按 ledger 释放，不按消息建全局 HashMap | hold / exception / 丢最旧 backlog（谨慎） |
| publish rate | msg/s, byte/s | 拒 Send 或延迟 |
| dispatch rate | 分发速率 | 减慢 Dispatcher |
| retention | 已确认保留 | 到期可 trim ledger |
| ttl | 未确认消息寿命（`ttlMs`） | 到期可强制逻辑确认（Dispatcher 跳过投递并 Ack；trim 扫描推进 durable mark） |
| persistence | 新 ledger 的 E/Qw/Qa | 创建时生效 |

**自愈**：超配额不能卡死 Meta；拒绝在 Broker 数据面完成，并打度量。

## 4. 隔离

| 类型 | 机制 | 故障域 |
|---|---|---|
| Broker 组 | Acquire 仅允许组内 broker | 计算邻干扰 |
| Bookie 亲和 | 新 ensemble 只从组内选 | 存储邻干扰 |

扩容：向组内加 broker/bookie 即可；**不跨组搬历史 ledger**（组扩容同样走新 ledger）。

### 4.1 缩容 / 容量护栏（已定）

配置键（Namespace 或集群默认；实现名可变，**语义不可缺**）：

| 键 | 含义 | 默认（设计） |
|---|---|---|
| `min_brokers_in_isolation_group` | 组内允许服务的最少 Broker | `2`（单组演示可配 `1`，**不得**标生产 HA） |
| `min_bookies_in_isolation_group` | 组内可选 ensemble 的最少 Bookie | `max(Qa, 2)` |
| `writableHighwater` | 本集群见过的最大可写 Bookie 数（Meta `meta/bookie-create`） | 随 Create 池升高；计划内缩容由 Admin 下调 |
| `MIN_BOOKIE_CREATE_RATIO_PCT` | Create 所需可写数占 high-water 的百分比 | `80`（`0` 关闭比例，仍保留 E/Qa/min_bookies） |

**执法**：

1. Admin/LoadManager **缩容**或摘节点前：若操作后存活 &lt; min → **拒绝**并告警。  
2. Acquire：组内无足够 Ready Broker 时不得把 owner 派到组外（除非显式 `failover-to-default`，默认关）。  
3. 新 ledger：Client 选 ensemble 时，可写候选须 ≥ `max(E, Qa, min_bookies, namespace minBookies, ceil(writableHighwater × ratio))`，否则 `Unavailable`。不降级偷用组外盘（默认）。  
4. Create 被拒时：**不**把新 ensemble 铺到剩余节点。当前 OPEN 本若仍满足 Qa 则继续写；size/time 滚本跳过。Fenced / load 必须 Create 时失败并让客户端重试。  
5. high-water 只升不自动降，避免 Broker 在故障后重启把剩余可写数当成全集群。计划内 Bookie 缩容完成后 `PUT /admin/v1/bookies/create-highwater`。  
6. Namespace `MinBookies` 由 Admin `PUT .../namespaces/{tenant}/{ns}`（或 `/policies`）写入 Meta，并更新接到该请求的 Broker 的 quota 策略缓存。Create / 预创建 / 滚本读本机缓存，无需 Unload。其他 Broker 在启动与 trim 扫描时从 Meta 回填缓存（默认 trim 周期约 10s）。未设置或 `MinBookies≤0`（含缓存未命中）不额外抬高门槛，Create 仍走 E / 集群 `MIN_BOOKIES` / 比例。集群 `MIN_BOOKIES` 仍是进程启动配置。

**为何合理**：只按 `writable ≥ E` 建本时，6 台挂 2 台仍会在剩余 4 台上铺新 ledger，写 + AR 补副本叠到幸存者，可能拖垮集群。比例门槛让「挂得太多」时停止新本，把容量留给仍能满足 Qa 的旧本与修复。放弃「故障后立刻把全集群写迁到剩余节点」。代价：多节点故障期间新 topic load / AR fence 后滚本可能暂时不可写。验收：6 台 high-water、80% 时剩 5 台可 Create、剩 4 台 Create `Unavailable`；旧本 Qa 仍满足则 produce 继续。

与 [32](./32-operations.md) 缩容护栏、ops `scale-in` runbook 对齐。

## 5. 故障与自愈

| 故障 | 自愈 |
|---|---|
| 租户打满 backlog | 按策略拒写/驱赶；告警；不拖垮他租户（需隔离或限流） |
| 隔离组内 broker 全挂 | 若允许 failover-to-default 则降级（**默认否**，避免穿透）；否则该 NS 只读/不可用直至组内恢复 |
| 策略 Meta 不可读 | Broker 使用上次缓存策略 + 保守默认限流；禁止「无限制放行」 |

## 6. 扩容

- 租户增多：Namespace/Bundle 元数据走 Meta 分片。  
- 单租户流量升：加 partition + 加 bundle + 组内加节点。  
- ResourceGroup（可选，M3）：跨 namespace 聚合配额账本。

## 7. 不变量

1. 鉴权失败不得 Produce/Consume。  
2. 隔离组外节点不得成为该 NS bundle owner（Acquire 校验）。  
3. 配额拒绝不破坏已确认消息耐久。  

## 8. 阶段

- M1：tenant/ns 字符串 + 默认 persistence/retention 结构。  
- M2：backlog + rate + 基础 auth。  
- M3：isolation 组 + resource group。
