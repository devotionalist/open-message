# Admin / 控制面 API（薄章）

> Language: **中文** | [English](../../../en/develop/design/25-admin-api.md)

上游：[05-routing-bundle.md](./05-routing-bundle.md)、[09-broker-lifecycle.md](./09-broker-lifecycle.md)、[07-multitenancy.md](./07-multitenancy.md)。

## 0. 为何合理

| 问 | 答 |
|---|---|
| 问题 | 运维/CI 需要受控 Unload、建 topic；不能靠 SSH 改 Meta |
| 选型 | **Admin HTTP 服务只挂在 Broker 进程**（`ADMIN_ADDR`）；与 Client 热路径帧分离；LoadManager↔Broker 用 Admin HTTP 转发（与 [05](./05-routing-bundle.md) 一致）；鉴权独立。`crates/om-admin` 只发布合同与客户端，**不是**集群服务 |
| 放弃 | Admin 走 Client 热路径帧；只改本地图假迁主；**专用 LoadManager gRPC**；为 `omctl` / Proxy 再立独立 Admin 服务（Unload/drain/本机 stats 都要回到 Broker，多一跳无新权威） |
| 代价 | 多一套 API 面；运维要能打到各 Broker Admin |
| 验收 | Unload 后旧主拒写；无 token 拒绝 |

## 1. 通道

| 通道 | 用途 |
|---|---|
| HTTP Admin（**仅** Broker 进程） | 运维、CI、`omctl`、Load 转发 |
| Client / Bookie 热路径 | **不**走 Admin；见 [21](./21-wire-protocol.md)、OL `bookie-wire` |

**已定**：集群里没有单独的 Admin 进程。每个 Broker 在 `ADMIN_ADDR` 提供本机 Admin HTTP；跨机 Load 由对端 Broker Admin 转发。`omctl` / Proxy / CI 的目标都是 Broker Admin 地址。

**不**走 Client 二进制热路径帧（[21](./21-wire-protocol.md)）；Admin 鉴权独立（mTLS / token）。Meta（Oxia）协议 **不动**。

**已发布合同**：路径 / JSON / query / 鉴权头以 `crates/om-admin` 为唯一权威。Broker 实现该合同；Proxy、`omctl` **只**依赖这份合同，**禁止**依赖 `om-broker` 内部。应用 / SDK 仍只拨 Proxy，`Connect` 不配置 Admin URL，禁止把 Admin 当消息入口。`GET /metrics` 为 Prometheus 文本，挂在 `OM_METRICS_ADDR`（默认 `:9091`；无 Admin Bearer，仅集群 scrape）；Admin **不**提供 `/metrics`。`GET /admin/v1/stats` 仍为 JSON。

改路径或字段名即破坏运维合同，须同步 `om-admin`、Broker、Proxy、`omctl` 与本文。

## 2. 资源面（最小集）

| API | 语义 |
|---|---|
| `PUT /admin/v1/tenants/{t}` | 建租户 |
| `DELETE /admin/v1/tenants/{t}` | 删租户（有下属 ns/topic 时 409；`?force=true` 级联） |
| `PUT .../namespaces/{tenant}/{ns}` | 策略：persistence E/Qw/Qa、retention、quota、`MinBookies`（写入 Meta 与本机 quota 缓存；Create 读缓存，[07 §4.1](./07-multitenancy.md)） |
| `DELETE .../namespaces/{tenant}/{ns}` | 删 ns（有 topic/ownership 时 409；`?force=true` 级联） |
| `PUT .../topics/{topic}` | 建逻辑 topic（默认 N=1，物理 `{topic}-partition-0`） |
| `PUT .../topics/{topic}/partitions?n=N` | 持久化分区元数据并 ensure `{topic}-partition-{0..N-1}`（N≥1）；禁止缩小 N。各物理分区可 hop 到其 bundle owner |
| `GET .../topics/{topic}/partitions` | 读分区数 `{ "partitions": N }`（缺省/未写 meta 为 `1`） |
| `DELETE .../topics/{topic}` | 删逻辑 topic 下全部物理分区 Index，并清 `part/`、该 topic 的 `cur/`、schema 与 `idem/`。`force` 时对链上每本先 `OL Delete`，失败再 `MarkOrphan`。也可直接删 `{topic}-partition-{i}` |
| `DELETE .../topics/{topic}/subscriptions/{sub}` | 删除 durable 订阅：停本地 dispatcher，删主 cursor 与按 ledger 拆分的 AckSet。CloseConsumer **不**走这条路径 |
| `GET .../topics/{topic}/stats` | 吞吐摘要、`backlogMessages`、owner、链长、cursor mark 与每订阅积压（不含全量 ledger 列表）。逻辑名汇总 `{topic}-partition-{i}`；物理分区名只报该 shard |
| `GET /admin/v1/namespaces/{tenant}/{ns}/stats` | 本 ns 的 topic 列表与 RED 汇总、配额 backlog；默认向其他 Serving Broker 合并 |
| `GET /admin/v1/tenants/{tenant}/stats` | 本租户 namespace 汇总；默认集群合并（含嵌套 `namespaces[].scope=cluster`） |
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

## 6. 实现 vs §2

Admin HTTP **服务只由 Broker 提供**。值班与脚本入口是 `omctl`（§7），路径以 `om-admin` 为准。

| §2 / 运维面 | 现状 |
|---|---|
| Unload（ns/bundle） | **已实现** |
| Standby assign / promote | **已实现** |
| health / stats / load alerts / drain / scale-in-check | **已实现**（`/admin/v1/stats` 仍为 JSON） |
| `GET /metrics` | **已实现**，挂在 Broker `OM_METRICS_ADDR`（Prometheus 文本；不在 Admin） |
| `GET /metrics/topics` | **已实现**，同指标口；`tenant`/`namespace`/`topic` label；含每 topic ledger 链长 / OPEN id / OPEN LAC |
| `GET/PUT /admin/v1/bookies/create-highwater` | **已实现**（Create 高水位；PUT 不得低于当前 `bookieWritable`；计划内 Bookie 缩容后下调，[07 §4.1](./07-multitenancy.md)） |
| `PUT` / `DELETE` tenants | **已实现**（Meta `tenant/{t}`；DELETE 空租户；`?force=true` 级联删 topic/own/ns policy） |
| `PUT` / `DELETE` namespaces | **已实现**（Durable `ns/policy/{tenant}/{ns}`；DELETE 空 ns；`?force=true` 级联 topic/ownership；`MinBookies` 写入后本机 Create 读 quota 缓存；其他 Broker 随 trim 回填，无需 Unload） |
| `PUT/DELETE` topics | **已实现**（PUT=ensure/load；DELETE 关开本+删 Index、cursor、schema、idem；`force` 时 OL Delete 链上 ledger，失败 MarkOrphan；链非空须 `.../force` 或先 trim） |
| `DELETE .../subscriptions/{sub}` | **已实现**（删 durable cursor；逻辑名展开物理分区） |
| Topic partitions ensure / GET meta / orphan reconcile | **已实现**（Meta `part/`；PUT 禁 shrink） |
| `GET .../topics/{topic}/stats` | **已实现**（owner + 链长 + open LAC + 本地 load + produce/consume 计数 + unacked + `backlogMessages` + cursor mark 与每订阅积压；逻辑名汇总 `{topic}-partition-{i}`；非完整吞吐直方图；**不含**全量 `ledgerIds`；非 Owner 且未 load 时转发 Owner Admin） |
| `GET .../namespaces/{tenant}/{ns}/stats` | **已实现**（topic 列表与 RED；`?local=true` 只报本机） |
| `GET .../tenants/{tenant}/stats` | **已实现**（namespace 汇总；`?local=true` 只报本机；集群合并后顶层与嵌套 namespace 的 `scope` 均为 `cluster`） |
| `GET .../topics/{topic}/internalStats` | **已实现**（按需返回有序 `ledgers[]`；逻辑名展开物理分区；entries/size 待 OL 暴露） |
| `GET .../brokers` | **已实现**（NodeStore） |
| `POST .../load` | **已实现**（本机 Acquire）；`?broker=` → **Admin HTTP 转发**到目标机本地 load（NodeStore `admin_http`；防环头 `X-OM-Load-Forwarded`） |
| Topic PUT 选主 | **已实现**：非 least-loaded → **409** JSON `preferredBroker` / `preferredAddr`（客户端可 hop 重试）。多分区创建由接收 Broker 按物理分区转发到 owner |
| `GET .../ledgers/orphans` | **已实现**（OL MarkOrphan 列表） |
| `POST .../ledgers/{id}/delete` | **已实现**（`?confirm=delete`；经 OL Client Delete，禁扫盘） |

跨机 Load 仍属后续。Broker 启动后周期做全量 Index∪prep 对账并 MarkOrphan 超 grace 且无引用的 OL 本；Admin 按 topic 的 candidate reconcile 仍保留。自动 trim 调度见 [41](./41-trim.md)。

---

## 7. Ops CLI（`omctl`）

脚本与值班用的运维客户端；打已发布 Admin HTTP，以及 Broker `/metrics`。本仓工具 crate `bins/omctl`，依赖 `om-admin`，目标是 Broker Admin 地址与指标口。

| 项 | 约定 |
|---|---|
| 二进制 | `omctl`（`bins/omctl`） |
| 目标 | `--admin` 或 `OM_ADMIN_URL`，默认 `http://127.0.0.1:8080`；`omctl metrics` 用 `--metrics` 或 `OM_METRICS_URL`，默认 `http://127.0.0.1:9091` |
| 鉴权 | `--token` 或 `AUTH_TOKEN`，Bearer 与 Broker 相同；metrics scrape 无 Bearer |
| 输出 | `--output json`（默认）或 `text`；非 2xx 打印 body 并以非零退出 |
| 范围 | health/stats、brokers、drain、scale-in-check、租户/命名空间/策略（含 `MinBookies`）、topic、subscription 删除、bundle、create-highwater、orphan、debug fault；`metrics` 打印 Prometheus 文本 |
| 禁止 | SSH 改 Meta；拨 Broker 数据面；发明未发布 Admin 路径；当作应用 SDK |

示例：

```bash
omctl --admin http://127.0.0.1:8080 --token "$AUTH_TOKEN" health
omctl --metrics http://127.0.0.1:9091 metrics
omctl namespaces create public default --min-bookies 3 --persistence-e 3 --persistence-qw 3 --persistence-qa 2
omctl topics stats public/default/orders
omctl namespaces stats public default
omctl tenants stats public
omctl bookies set-create-highwater --writable-highwater 6
```
