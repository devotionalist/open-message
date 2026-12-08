# Admin / 控制面 API（薄章）

> Language: **中文** | [English](../en/design/25-admin-api.md)

上游：[05-routing-bundle.md](./05-routing-bundle.md)、[09-broker-lifecycle.md](./09-broker-lifecycle.md)、[07-multitenancy.md](./07-multitenancy.md)。

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | 运维/CI 需要受控 Unload、建 topic；不能靠 SSH 改 Meta |
| 选型 | 独立 HTTP Admin + M2 LoadManager gRPC；鉴权独立 |
| 放弃 | Admin 走 Client 热路径帧；只改本地图假迁主 |
| 代价 | 多一套 API 面 |
| 验收 | Unload 后旧主拒写；无 token 拒绝 |

## 1. 通道

| 通道 | 用途 |
|---|---|
| HTTP Admin（Broker 或独立 admin） | 运维、CI、控制台 |
| 内部 gRPC（**M2 必做**） | LoadManager ↔ Broker（[05](./05-routing-bundle.md) §6） |

**不**走 Client 二进制热路径帧（[21](./21-wire-protocol.md)）；Admin 鉴权独立（mTLS / token）。

## 2. 资源面（最小集）

| API | 语义 |
|---|---|
| `PUT /admin/v1/tenants/{t}` | 建租户 |
| `PUT .../namespaces/{ns}` | 策略：persistence E/Qw/Qa、retention、quota |
| `PUT .../topics/{topic}` | 建逻辑 topic / partitions |
| `DELETE .../topics/{topic}` | 关闭写 → 等 cursor → trim → 删 Index |
| `GET .../topics/{topic}/stats` | 吞吐、积压、owner |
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
| M2 | stats、配额、orphan/MarkOrphan、**bundle 密度**、LoadManager RPC |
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
| `ANY /api/v1/brokers/{brokerId}/admin/{*path}` | 反代到该 Broker Admin HTTP（基址来自 `OM_CONSOLE_BROKER_ADMIN` 映射） |

BrokerNode 只存线协议 `addr`，**不含** Admin HTTP；v1 **必须**配置 `OM_CONSOLE_BROKER_ADMIN=id=http://host:8080,...`。

### 6.3 实现 vs §2（Console capabilities）

| §2 / 运维面 | 现状 |
|---|---|
| Unload（ns/bundle） | **已实现** |
| Standby assign / promote | **已实现** |
| health / stats / metrics / load alerts / drain / scale-in-check | **已实现** |
| `PUT` tenants | **已实现**（Meta `tenant/{t}`；design/07 M1） |
| `PUT` namespaces（含 persistence/retention/quota） | **已实现**（Durable `ns/policy/{ns}` + 内存限流镜像；新 ledger 用 ns persistence，否则进程默认 quorum） |
| `PUT/DELETE` topics | **已实现**（PUT=ensure/load；DELETE 关开本+删 Index；链非空须 `.../force` 或先 trim） |
| Topic partitions ensure / orphan reconcile | **已实现** |
| `GET .../topics/{topic}/stats` | **已实现**（owner + Index + 本地 load/LAC；非完整吞吐直方图） |
| `GET .../brokers` | **已实现**（NodeStore）；Console 拓扑仍可 Meta 合成 |
| `POST .../load` | **已实现**（本机 Acquire）；`?broker=` 指向他机 → **409**（跨机 LoadManager 属 M2） |
| `GET .../ledgers/orphans` | **已实现**（OL MarkOrphan 列表） |
| `POST .../ledgers/{id}/delete` | **已实现**（`?confirm=delete`；经 OL Client Delete，禁扫盘） |

`GET /api/v1/capabilities` 的 `gaps` 在 §2 最小集落地后为空；跨机 Load / 自动 orphan 对账 / trim 调度仍属后续里程碑，**不得**在 UI 冒充已交付。
