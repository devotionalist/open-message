# Admin / 控制面 API（薄章）

> Language: **中文** | [English](../../../en/develop/design/25-admin-api.md)

上游：[05-routing-bundle.md](./05-routing-bundle.md)、[09-broker-lifecycle.md](./09-broker-lifecycle.md)、[07-multitenancy.md](./07-multitenancy.md)。

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | 运维/CI 需要受控 Unload、建 topic；不能靠 SSH 改 Meta |
| 选型 | 独立 **HTTP Admin**；LoadManager↔Broker 用 Admin HTTP 转发（与 [05](./05-routing-bundle.md) 一致）；鉴权独立 |
| 放弃 | Admin 走 Client 热路径帧；只改本地图假迁主；**专用 LoadManager gRPC** |
| 代价 | 多一套 API 面 |
| 验收 | Unload 后旧主拒写；无 token 拒绝 |

## 1. 通道

| 通道 | 用途 |
|---|---|
| HTTP Admin（Broker 或独立 admin） | 运维、CI、控制台、Load 转发 |
| Client / Bookie 热路径 | **不**走 Admin；见 [21](./21-wire-protocol.md)、OL `bookie-wire` |

**不**走 Client 二进制热路径帧（[21](./21-wire-protocol.md)）；Admin 鉴权独立（mTLS / token）。Meta（Oxia）协议 **不动**。

## 2. 资源面（最小集）

| API | 语义 |
|---|---|
| `PUT /admin/v1/tenants/{t}` | 建租户 |
| `DELETE /admin/v1/tenants/{t}` | 删租户（有下属 ns/topic 时 409；`?force=true` 级联） |
| `PUT .../namespaces/{tenant}/{ns}` | 策略：persistence E/Qw/Qa、retention、quota、`MinBookies`（写入 Meta 与本机 quota 缓存；Create 读缓存，[07 §4.1](./07-multitenancy.md)） |
| `DELETE .../namespaces/{tenant}/{ns}` | 删 ns（有 topic/ownership 时 409；`?force=true` 级联） |
| `PUT .../topics/{topic}` | 建逻辑 topic（默认 N=1，物理 `{topic}-partition-0`） |
| `PUT .../topics/{topic}/partitions?n=N` | 持久化分区元数据并 ensure `{topic}-partition-{0..N-1}`（N≥1）；禁止缩小 N |
| `GET .../topics/{topic}/partitions` | 读分区数 `{ "partitions": N }`（缺省/未写 meta 为 `1`） |
| `DELETE .../topics/{topic}` | 删逻辑 topic 下全部物理分区 Index，并清 `part/`；也可直接删 `{topic}-partition-{i}` |
| `GET .../topics/{topic}/stats` | 吞吐摘要、积压、owner、链长（不含全量 ledger 列表） |
| `GET .../topics/{topic}/internalStats` | 单 topic 有序 `ledgers[]`（Pulsar stats-internal；按需） |
| `GET .../brokers` | NodeStore 列表 |
| `POST .../bundles/{id}/unload` | 优雅 Unload |
| `POST .../bundles/{id}/load?broker=` | 指定迁入（可选） |
| `GET .../ledgers/orphans` | 协作 [22](./22-orphan-gc.md) 报告 |
| `POST .../ledgers/{id}/delete` | 运维强制删（危险；需二次确认） |

Lookup **不属于** Admin；Client/Proxy 走线协议 Lookup。

## 3. 与 Ownership

Unload/Load **必须**走 Ownership CAS + epoch；Admin 不得「只改本地图」宣称迁主成功。

## 4. 阶段

| 阶段 | 交付 |
|---|---|
| M1 | unload/load、topic CRUD 最小 HTTP |
| M2 | stats、配额、orphan/MarkOrphan、**bundle 密度**、LoadManager HTTP 转发 |
| M3 | offload 触发、Standby assign/promote 查询 |

## 5. 验收

1. Unload 后旧 Owner 拒写；Lookup 指向新 Owner。  
2. 无 token 拒绝 Admin。  
3. 删 topic 不留下永远 OPEN 的 Index 尾。  

---

## 6. Console（Web UI + BFF）

人读拓扑与点选运维入口；**不**替代 Broker Admin 语义权威。实现：`crates/om-console` + `bins/om-console`（二进制 `om-console`）+ `web/console`（[35](./35-component-roles.md) §6）。

### 6.1 鉴权

| 规则 | 说明 |
|---|---|
| Browser → BFF | 可选 `OM_CONSOLE_TOKEN`；设置则要求 `Authorization: Bearer …` |
| BFF → Broker Admin | **原样转发**浏览器带来的 Bearer（与 Broker `AUTH_TOKEN` 对齐） |
| 禁止 | 浏览器直连各 Broker Admin（CORS / 多源 token） |

### 6.2 BFF 聚合 API

| API | 语义 |
|---|---|
| `GET /api/v1/topology` | 拓扑 JSON：Meta NodeStore 经纪人 + 可选 env 装饰的 Proxy/Bookie/Oxia |
| `GET /api/v1/capabilities` | `{ implemented, gaps }`：驱动 UI，禁止对 gap 发假请求 |
| `GET /api/v1/catalog` | 资源目录：Meta 租户 / ns 策略 / bundle 归属 / topic Index（**不以 Broker 为维度**） |
| `ANY /api/v1/brokers/{brokerId}/admin/{*path}` | 反代到该 Broker Admin HTTP（写操作由 UI 选 Owner / 迁入目标，不要求运维先选 Broker） |

Console 导航：**Ledger 不是一级资源**；链在 Topic Internal；`Orphan` 页仅 MarkOrphan 列表 + 强制删除（可从 Topic 链点入）。

BrokerNode 只存线协议 `addr`，**不含** Admin HTTP；v1 **必须**配置 `OM_CONSOLE_BROKER_ADMIN=id=http://host:8080,...`。

### 6.3 实现 vs §2（Console capabilities）

| §2 / 运维面 | 现状 |
|---|---|
| Unload（ns/bundle） | **已实现** |
| Standby assign / promote | **已实现** |
| health / stats / metrics / load alerts / drain / scale-in-check | **已实现** |
| `GET/PUT /admin/v1/bookies/create-highwater` | **已实现**（Create 高水位；PUT 不得低于当前 `bookieWritable`；计划内 Bookie 缩容后下调，[07 §4.1](./07-multitenancy.md)） |
| `PUT` / `DELETE` tenants | **已实现**（Meta `tenant/{t}`；DELETE 空租户；`?force=true` 级联删 topic/own/ns policy） |
| `PUT` / `DELETE` namespaces | **已实现**（Durable `ns/policy/{tenant}/{ns}`；DELETE 空 ns；`?force=true` 级联 topic/ownership；`MinBookies` 写入后本机 Create 读 quota 缓存；其他 Broker 随 trim 回填，无需 Unload） |
| `PUT/DELETE` topics | **已实现**（PUT=ensure/load；DELETE 关开本+删 Index；链非空须 `.../force` 或先 trim） |
| Topic partitions ensure / GET meta / orphan reconcile | **已实现**（Meta `part/`；PUT 禁 shrink） |
| `GET .../topics/{topic}/stats` | **已实现**（owner + 链长 + open LAC + 本地 load；非完整吞吐直方图；**不含**全量 `ledgerIds`） |
| `GET .../topics/{topic}/internalStats` | **已实现**（按需返回有序 `ledgers[]`；entries/size 待 OL 暴露） |
| `GET /api/v1/catalog` topics | **摘要**：`ledgerCount` + `openLedgerId`（对齐 Pulsar list，不内嵌全链） |
| `GET .../brokers` | **已实现**（NodeStore）；Console 拓扑仍可 Meta 合成 |
| `POST .../load` | **已实现**（本机 Acquire）；`?broker=` → **Admin HTTP 转发**到目标机本地 load（NodeStore `admin_http`；防环头 `X-OM-Load-Forwarded`） |
| Topic PUT 选主 | **已实现**：非 least-loaded → **409** JSON `preferredBroker` / `preferredAddr`（Console 可 hop 重试） |
| `GET .../ledgers/orphans` | **已实现**（OL MarkOrphan 列表） |
| `POST .../ledgers/{id}/delete` | **已实现**（`?confirm=delete`；经 OL Client Delete，禁扫盘） |

`GET /api/v1/capabilities` 的 `gaps` 在 §2 最小集落地后为空；跨机 Load / 自动 orphan 对账仍属后续里程碑，**不得**在 UI 冒充已交付。自动 trim 调度见 [41](./41-trim.md)。
