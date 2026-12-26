# 可观测性目录

> Language: **中文** | [English](../../../en/usage/ops/observability.md)

规格：[32-operations.md](../../develop/design/32-operations.md) §7。  
实现打点对齐开发 [30](../../develop/design/30-engineering-quality.md)。  
OM 系列名以 `crates/om-admin` Prometheus 常量为准。OL 系列名以 open-ledger `openledgerd` / `openledger-autorecovery` 的 `/metrics` 为准。

本文是**已落地全量目录**：抓取、标签、每条系列、Grafana 看板、告警规则。设计 32 §7.2 仍是最低语义集。

## 1. 抓取

| 目标 | 地址 | Job（本地集群） | 说明 |
|---|---|---|---|
| Broker | `:9091/metrics`（`OM_METRICS_ADDR`） | `open-message-broker` | Prometheus 文本；无 Bearer；与 Admin `:8080` 同进程 |
| Broker 维度 | `:9091/metrics/topics` | `open-message-broker-topics` | `tenant` / `namespace` / `topic`；每 Broker 报本机见过的 topic，以及本机仍持有 Ownership 但已卸载的 topic 积压。该 job 必须 `honor_labels`，避免 K8s scrape 把 `namespace` 盖成集群命名空间名 |
| Proxy | `:9090/metrics`（`OM_METRICS_ADDR`） | `open-message-proxy` | Prometheus 文本 |
| Bookie | open-ledger `:3182/metrics` | `openledger-bookie` | 每节点只报本机 |
| AutoRecovery | open-ledger `:3183/metrics` | `openledger-autorecovery` | 每 sidecar 只报本机；欠副本用 `max(openledger_ar_underreplicated_seen)` |
| Oxia | Meta `:8080/metrics` | `oxia` | 法定人数 / Cas / WAL；OM 不伪造 |

`omctl stats` 仍读 `/admin/v1/stats` JSON。`omctl metrics` 从 `--metrics` / `OM_METRICS_URL`（默认 `http://127.0.0.1:9091`）打印 Broker `/metrics` 文本。Admin `:8080` 不提供 `/metrics`。

租户 / namespace / topic 快照走 Admin：

```bash
omctl topics stats public/default/orders   # 逻辑名汇总 orders-partition-*
omctl namespaces stats public default
omctl tenants stats public
```

`?local=true` 只报当前 Broker；默认会向其他 Serving Broker 合并计数。

K8s：Broker / Proxy Pod 带 `prometheus.io/scrape` 注解。Prometheus Operator 用 `kubectl apply -k deploy/k8s/monitoring` 抓 OM `:9091` / `:9090` 以及既有 OL bookie `:3182`、AR `:3183`。Grafana 看板 JSON 在 `deploy/k8s/grafana/`。告警规则源文件是 `deploy/k8s/monitoring/rules.yml`，装到独立 `monitoring` 命名空间的 Prometheus。本地 NodePort：Grafana `30091`，Prometheus `30090`。

直方图在 scrape 上展开为 `*_bucket` / `*_sum` / `*_count`。OM 延迟桶（秒）：`0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`。

## 2. 标签

| 系列族 | 标签 | 取值 |
|---|---|---|
| OM 默认 `/metrics` | `code` / `reason` / `op` | 错误码；`reason=load`；wire `Header.type` 或 Meta `get`/`cas`/`delete`/`list` |
| OM `/metrics/topics` | `tenant` / `namespace` / `topic` | topic 系列带三层；namespace 系列带 `tenant`+`namespace`；tenant 系列只带 `tenant` |
| Bookie RPC | `method` / `result` / `error_kind` / `direction` | `method`：`AddEntry` `CreateLedger` `DeleteLedger` `FenceLedger` `ListEntries` `ReadEntries` `ReadEntry` `RecoveryAddEntry`；`result`：`ok` / `error`；`direction`：`in` / `out` |
| AR heartbeat | `result` | `ok` / `error` |
| Oxia gRPC | `grpc_method` / `grpc_code` | Oxia 自带 |

**禁止**把 `topic` / `ledgerId` / `subscription` 做成默认 `/metrics` label。`ledgerId` / `subscription` 明细仍走 Admin。租户 / namespace / topic 的时间序列只出现在 `/metrics/topics`。

预置 wire `op`：`Connect` `Ping` `Lookup` `Producer` `Send` `BatchSend` `Subscribe` `Flow` `Ack` `AckCumulative` `Nack` `CloseProducer` `CloseConsumer`。  
Broker 预置错误 `code`：`NotOwner` `Fenced` `Unavailable` `QuotaExceeded` `InvalidFrame` `AuthFailed` `ConsumerBusy` `ProducerBusy` `TopicNotFound` `UnsupportedVersion` `IncompatibleSubscriptionMode`。  
Proxy 错误 `op` 是 reply type：`Connected` `LookupResponse` `ProducerSuccess` `SendError` `BatchSendError` `SubscribeSuccess` `AckResponse` `CloseProducerSuccess` `CloseConsumerSuccess`；另有 `Timeout`。  
Meta `code`：`VersionConflict` `CasRejected` `ShardMoving` `Unavailable`。`NotFound` 只计 op，不计错误。

## 3. Broker 系列（`:9091`）

| 名 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `om_broker_up` | gauge | — | 进程在提供 `/metrics` 时为 1 |
| `om_broker_ready` | gauge | — | 状态 Serving 为 1 |
| `om_broker_draining` | gauge | — | 状态 Draining 为 1 |
| `om_owned_bundles` | gauge | — | 本 Broker 持有的 namespace bundle 数 |
| `om_topics` | gauge | — | 本机已加载 topic 数 |
| `om_broker_connections` | gauge | — | 数据面 TCP 会话 |
| `om_broker_producers` | gauge | — | 打开的 producer |
| `om_broker_consumers` | gauge | — | 打开的 consumer |
| `om_broker_inflight_produce` | gauge | — | 进行中的 produce |
| `om_broker_subscriptions` | gauge | — | 已加载 subscription dispatcher |
| `om_broker_unacked` | gauge | — | Shared/Key_Shared 未确认 pending |
| `om_broker_prefetch` | gauge | — | 预取待派发 ledger entry |
| `om_broker_rss_bytes` | gauge | — | 进程 RSS；非 Linux 为 0 |
| `om_tokio_workers` | gauge | — | Tokio worker 线程数 |
| `om_tokio_live_tasks` | gauge | — | 当前 runtime 存活 task 数 |
| `om_tokio_global_queue_depth` | gauge | — | Tokio 全局注入队列深度 |
| `om_tokio_busy_seconds_total` | counter | — | worker 累计忙碌秒 |
| `om_tokio_park_total` | counter | — | worker park 次数 |
| `om_load_density_alert` | gauge | — | 本机当前 load 的 topic 数超过密度上限为 1；卸负载/再均衡后若已低于上限则回 0。历史告警仍在 Admin `/load/alerts` |
| `om_produce_requests_total` | counter | — | 进入 owner 路径的 produce |
| `om_produce_errors_total` | counter | `code` | produce 失败 |
| `om_produce_latency_seconds` | histogram | — | produce 延迟 |
| `om_produce_bytes_total` | counter | — | 接受的 produce payload 字节 |
| `om_batch_send_total` | counter | — | 进入 produce 的 BatchSend |
| `om_quota_exceeded_total` | counter | — | 配额拒绝 |
| `om_idempotent_hit_total` | counter | — | 幂等 produce 命中 |
| `om_consume_messages_total` | counter | — | 写给 consumer 的拆包后业务消息条数 |
| `om_consume_bytes_total` | counter | — | consume payload 字节 |
| `om_consume_latency_seconds` | histogram | — | consume 路径 ReadEntry 延迟 |
| `om_consume_read_errors_total` | counter | — | ReadEntry 失败或超时 |
| `om_entry_cache_hits_total` | counter | — | EntryCache 命中 |
| `om_entry_cache_misses_total` | counter | — | EntryCache 未命中 |
| `om_entry_cache_bytes` | gauge | — | EntryCache 当前 payload 字节 |
| `om_entry_cache_entries` | gauge | — | EntryCache 当前条目数 |
| `om_ack_total` | counter | — | Ack 帧 |
| `om_nack_total` | counter | — | Nack 帧 |
| `om_redeliver_total` | counter | — | `redelivery>0` 的投递 |
| `om_wire_requests_total` | counter | `op` | 收到的 wire 帧 |
| `om_wire_latency_seconds` | histogram | `op` | wire handler 延迟 |
| `om_wire_errors_total` | counter | `op`,`code` | 带 `broker_err` 的回复 |
| `om_not_owner_total` | counter | — | ensure-owner 得到 NotOwner |
| `om_fenced_total` | counter | — | OL Fenced 观察 |
| `om_failover_duration_seconds` | histogram | — | managed-ledger load 时长 |
| `om_failover_total` | counter | `reason` | 打开写路径的 load；当前 `reason=load` |
| `om_lease_renew_fail_total` | counter | — | 持有 bundle 续租失败 |
| `om_cursor_flush_pending` | gauge | — | 等待 Meta flush 的 cursor ack |
| `om_cursor_cas_conflict_total` | counter | — | Cursor Meta flush CAS 失败 |
| `om_ledger_rolls_total` | counter | — | 成功 roll |
| `om_trim_deleted_total` | counter | — | trim 删除的 CLOSED ledger |
| `om_orphan_marked_total` | counter | — | MarkOrphan 成功 |
| `om_bookie_known` | gauge | — | 已拨号 bookie 连接 |
| `om_bookie_writable` | gauge | — | 可 Create 的 bookie 数 |
| `om_bookie_writable_highwater` | gauge | — | 可写 bookie 高水位 |
| `om_bookie_create_floor` | gauge | — | Create 所需最少可写 bookie |
| `om_create_refused_total` | counter | — | Create 被准入拒绝 |
| `om_ol_append_latency_seconds` | histogram | — | managed-ledger append 延迟 |
| `om_ol_append_errors_total` | counter | — | append 错误 |
| `om_meta_ops_total` | counter | `op` | RawStore get/cas/delete/list |
| `om_meta_latency_seconds` | histogram | `op` | RawStore 延迟 |
| `om_meta_errors_total` | counter | `op`,`code` | RawStore 失败（不含 NotFound） |
| `om_meta_up` | gauge | — | 最近一次 NodeStore 心跳成功为 1 |
| `om_meta_probe_fail_total` | counter | — | NodeStore 心跳探活失败 |

## 3.1 Broker 维度系列（`:9091/metrics/topics`）

每 Broker 只输出本机 meters 或已 load 的 topic。集群图用 `sum by (tenant)` / `sum by (tenant,namespace)` / `sum by (tenant,namespace,topic)`。

| 名 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `om_topic_produce_ok_total` | counter | `tenant`,`namespace`,`topic` | 该 topic 成功 produce |
| `om_topic_produce_err_total` | counter | 同上 | 该 topic 失败 produce |
| `om_topic_produce_bytes_total` | counter | 同上 | 接受的 produce 字节 |
| `om_topic_consume_messages_total` | counter | 同上 | 写给 consumer 的拆包后业务消息条数 |
| `om_topic_consume_bytes_total` | counter | 同上 | consume 字节 |
| `om_topic_ack_total` | counter | 同上 | Ack |
| `om_topic_nack_total` | counter | 同上 | Nack |
| `om_topic_redeliver_total` | counter | 同上 | 重投 |
| `om_topic_idempotent_hit_total` | counter | 同上 | 幂等命中 |
| `om_topic_quota_exceeded_total` | counter | 同上 | 配额拒绝 |
| `om_topic_loaded` | gauge | 同上 | 本机已 load 为 1 |
| `om_topic_ready` | gauge | 同上 | managed ledger ready 为 1 |
| `om_topic_subscriptions` | gauge | 同上 | 已 load 的 subscription dispatcher |
| `om_topic_unacked` | gauge | 同上 | Shared/Key_Shared 未确认 |
| `om_topic_prefetch` | gauge | 同上 | 预取待派发 |
| `om_topic_backlog_messages` | gauge | 同上 | 该 topic 最慢订阅相对 LAC 的积压条数；Grafana 用 `max by` |
| `om_topic_ledgers` | gauge | 同上 | Index 链上仍挂着的 ledger 数；Grafana 用 `max by` |
| `om_topic_closed_ledgers` | gauge | 同上 | 链上非 OPEN 的 ledger 数（尚未 trim 的 CLOSED 前缀） |
| `om_topic_open_ledger_id` | gauge | 同上 | 当前 OPEN ledger id；无 OPEN 为 0。值是 id，**不是** `ledgerId` label |
| `om_topic_open_lac` | gauge | 同上 | OPEN 最后确认 entry id；未知/空本/无 OPEN 为 `-1` |
| `om_topic_open_entries` | gauge | 同上 | OPEN 条数（`lac+1`；未知或空为 0）。对照 `OM_ROLL_MAX_ENTRIES`（默认 100000） |
| `om_ns_topics` | gauge | `tenant`,`namespace` | 本机该 ns 的 topic 数 |
| `om_ns_backlog_bytes` | gauge | 同上 | 本机 namespace 配额积压字节（produce 增加，该物理 entry 首次 Ack 扣回） |
| `om_ns_backlog_limit_bytes` | gauge | 同上 | backlog 配额；0 表示不限 |
| `om_ns_backlog_messages` | gauge | 同上 | ns 内 topic 积压条数合计 |
| `om_ns_ledgers` | gauge | 同上 | ns 内 topic Index ledger 数合计 |
| `om_ns_produce_ok_total` | counter | 同上 | ns 内 produce 成功合计 |
| `om_ns_produce_err_total` | counter | 同上 | ns 内 produce 失败合计 |
| `om_ns_produce_bytes_total` | counter | 同上 | ns 内 produce 字节合计 |
| `om_ns_consume_messages_total` | counter | 同上 | ns 内 consume 合计 |
| `om_ns_consume_bytes_total` | counter | 同上 | ns 内 consume 字节合计 |
| `om_ns_unacked` | gauge | 同上 | ns 内 unacked 合计 |
| `om_tenant_namespaces` | gauge | `tenant` | 本机该租户出现过的 namespace 数 |
| `om_tenant_topics` | gauge | `tenant` | 本机该租户 topic 数 |
| `om_tenant_produce_ok_total` | counter | `tenant` | 租户 produce 成功合计 |
| `om_tenant_produce_err_total` | counter | `tenant` | 租户 produce 失败合计 |
| `om_tenant_produce_bytes_total` | counter | `tenant` | 租户 produce 字节合计 |
| `om_tenant_consume_messages_total` | counter | `tenant` | 租户 consume 合计 |
| `om_tenant_consume_bytes_total` | counter | `tenant` | 租户 consume 字节合计 |
| `om_tenant_unacked` | gauge | `tenant` | 租户 unacked 合计 |
| `om_tenant_backlog_messages` | gauge | `tenant` | 租户积压条数合计 |
| `om_tenant_ledgers` | gauge | `tenant` | 租户 Index ledger 数合计 |

## 4. Proxy 系列（`:9090`）

| 名 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `om_proxy_up` | gauge | — | 进程在提供 `/metrics` 时为 1 |
| `om_proxy_connections` | gauge | — | 客户端 TCP 会话 |
| `om_proxy_producers` | gauge | — | 客户端 producer |
| `om_proxy_consumers` | gauge | — | 客户端 consumer |
| `om_proxy_roster_brokers` | gauge | — | 当前 roster 中的 Broker 数 |
| `om_proxy_lookup_cache_entries` | gauge | — | topic→Owner 缓存条数 |
| `om_proxy_owner_connections` | gauge | — | Proxy→Broker Owner 会话 |
| `om_proxy_rss_bytes` | gauge | — | 进程 RSS；非 Linux 为 0 |
| `om_proxy_tokio_workers` | gauge | — | Tokio worker 线程数 |
| `om_proxy_tokio_live_tasks` | gauge | — | 当前 runtime 存活 task 数 |
| `om_proxy_tokio_global_queue_depth` | gauge | — | Tokio 全局注入队列深度 |
| `om_proxy_tokio_busy_seconds_total` | counter | — | worker 累计忙碌秒 |
| `om_proxy_tokio_park_total` | counter | — | worker park 次数 |
| `om_proxy_requests_total` | counter | `op` | 客户端帧 |
| `om_proxy_request_latency_seconds` | histogram | `op` | 客户端 op 延迟 |
| `om_proxy_errors_total` | counter | `op`,`code` | Owner/bootstrap 回复中的 `broker_err` |
| `om_proxy_forward_latency_seconds` | histogram | — | Owner 转发写延迟 |
| `om_proxy_lookup_refresh_total` | counter | — | Lookup 缓存未命中后的刷新 |
| `om_proxy_lookup_cache_hit_total` | counter | — | Lookup 缓存命中 |
| `om_proxy_lookup_latency_seconds` | histogram | — | 未命中 Lookup 延迟 |
| `om_proxy_lookup_fail_total` | counter | — | Owner Lookup 失败 |
| `om_proxy_upstream_errors_total` | counter | — | Owner 拨号 / 转发 / 往返失败 |
| `om_proxy_roster_refresh_fail_total` | counter | — | roster 刷新读不到 NodeStore |
| `om_proxy_partition_probe_fail_total` | counter | — | 分区数 Admin 探活全部失败 |

## 5. Bookie 系列（`:3182`）

| 名 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `openledger_bookie_rpc_total` | counter | `method`,`result` | 完成的 gRPC |
| `openledger_bookie_rpc_errors_total` | counter | `method`,`error_kind` | 返回错误的 gRPC |
| `openledger_bookie_rpc_duration_seconds` | histogram | `method` | gRPC handler 延迟 |
| `openledger_bookie_rpc_bytes_total` | counter | `method`,`direction` | 读写 payload 字节 |
| `openledger_bookie_journal_bytes` | gauge | — | journal 持久化长度 |
| `openledger_bookie_ledgers` | gauge | — | 本机 ledger 数 |
| `openledger_bookie_fenced_ledgers` | gauge | — | 本机 fenced ledger 数 |
| `openledger_bookie_journal_force_total` | gauge | — | journal `sync_all` 次数（进程启动以来） |
| `openledger_bookie_entries_force_total` | gauge | — | entries `sync_all` 次数 |
| `openledger_bookie_journal_force_waiters_sum` | gauge | — | 每次 force 的 waiter 累计；除以 force_total 得平均 batch |
| `openledger_bookie_entries_force_waiters_sum` | gauge | — | entries force waiter 累计 |
| `openledger_bookie_hydrate_total` | gauge | — | 冲突检查从盘 hydrate 的次数 |
| `openledger_bookie_checkpoint_disk_bytes` | gauge | — | journal checkpoint 盘偏移 |
| `openledger_bookie_checkpoint_writes_total` | gauge | — | checkpoint 文件重写次数 |
| `openledger_bookie_disk_free_bytes` | gauge | — | 数据卷剩余字节 |
| `openledger_bookie_disk_total_bytes` | gauge | — | 数据卷总字节 |
| `openledger_bookie_rss_bytes` | gauge | — | bookie RSS |
| `openledger_tokio_workers` | gauge | — | Tokio worker 线程数 |
| `openledger_tokio_live_tasks` | gauge | — | 当前 runtime 存活 task 数 |
| `openledger_tokio_global_queue_depth` | gauge | — | Tokio 全局注入队列深度 |
| `openledger_tokio_busy_seconds_total` | counter | — | worker 累计忙碌秒 |
| `openledger_tokio_park_total` | counter | — | worker park 次数 |

看板对 force / hydrate / checkpoint 计数使用 `rate()`。

## 6. AutoRecovery 系列（`:3183`）

| 名 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `openledger_ar_auditor_leader` | gauge | — | 本进程是 Auditor leader 为 1 |
| `openledger_ar_registry_heartbeat_total` | counter | `result` | bookie registry 心跳 |
| `openledger_ar_registry_registered` | gauge | — | 最近一次注册心跳成功为 1 |
| `openledger_ar_bookie_writable` | gauge | — | 本 bookie 最近登记为 Writable 为 1 |
| `openledger_ar_underreplicated_seen` | gauge | — | 本 worker 上一轮看到的欠副本任务数 |
| `openledger_ar_tasks_enqueued_total` | counter | — | Auditor 入队的欠副本任务 |
| `openledger_ar_e1_underreplicated_skipped_total` | counter | — | E=1 且 `--e1-skip-underreplicated` 跳过 |
| `openledger_ar_e1_tasks_dropped_total` | counter | — | worker 丢弃的历史 E=1 欠副本任务 |
| `openledger_ar_worker_ready_tasks_total` | counter | — | 本机 worker 锁定并开始的任务 |
| `openledger_ar_worker_waiting_not_before_total` | counter | — | 因 `not_before` 未到而跳过 |
| `openledger_ar_worker_lock_busy_total` | counter | — | 因锁被其他 worker 持有而跳过 |
| `openledger_ar_tasks_completed_total` | counter | — | 本 worker 完成的 rereplicate |
| `openledger_ar_tasks_incomplete_total` | counter | — | 预算 / CAS / 仍缺失而未完成 |
| `openledger_ar_tasks_failed_total` | counter | — | 出错失败的 rereplicate |
| `openledger_ar_budget_hits_total` | counter | — | 每 tick 字节预算打断复制 |
| `openledger_ar_cas_conflicts_total` | counter | — | ensemble CAS 版本冲突 |
| `openledger_ar_copy_entries_total` | counter | — | recoveryAdd 的 entry 数 |
| `openledger_ar_copy_bytes_total` | counter | — | recoveryAdd 的 payload 字节 |
| `openledger_ar_task_duration_seconds` | histogram | — | 完成一次 rereplicate 的墙钟时间 |
| `openledger_ar_rss_bytes` | gauge | — | AR RSS |

## 7. Oxia 看板系列（`:8080`）

OM 不复制 Oxia 指标。值班看板使用这些系列（直方图查询用 `*_bucket`）：

| 名 | 用途 |
|---|---|
| `oxia_server_leaders_count` | 本节点 leader shard 数 |
| `go_goroutines` | 进程 goroutine |
| `grpc_server_handled_total{grpc_method,grpc_code}` | gRPC 处理量 |
| `oxia_server_db_get_latency_milliseconds` | Get p99 |
| `oxia_server_db_list_latency_milliseconds` | List p99 |
| `oxia_server_db_batch_write_latency_milliseconds` | Batch write p99 |
| `oxia_server_db_gets_count_total` | Get QPS |
| `oxia_server_db_lists_count_total` | List QPS |
| `oxia_server_db_puts_count_total` | Put QPS |
| `oxia_server_db_deletes_count_total` | Delete QPS |
| `oxia_server_wal_sync_latency_milliseconds` | WAL sync p99 |
| `oxia_server_wal_append_latency_milliseconds` | WAL append p99 |
| `oxia_server_wal_read_latency_milliseconds` | WAL read p99 |
| `oxia_server_leader_write_latency_milliseconds` | leader write p99 |
| `oxia_server_session_active_count` | 活跃 session |
| `oxia_server_sessions_created_count_total` | session 创建 |
| `oxia_server_sessions_expired_count_total` | session 过期 |
| `oxia_server_shards_assignments_active_clients_count` | 活跃客户端 |
| `oxia_server_kv_pebble_disk_space_bytes` | Pebble 盘占用 |
| `oxia_server_kv_pebble_block_cache_hits_count` | block cache 命中 |
| `oxia_server_kv_pebble_block_cache_misses_count` | block cache 未命中 |
| `oxia_server_kv_pebble_memtable_size_bytes` | memtable |
| `oxia_server_kv_pebble_compaction_debt_bytes` | compaction 债务 |
| `process_resident_memory_bytes` | Oxia RSS |

Oxia 进程还会导出其余 `go_*` / `oxia_server_*` 系列；未上看板的不在此展开。

## 8. Grafana 看板

JSON：`deploy/k8s/grafana/`。Folder：`open-message`。

| UID | 看板 | 面板 |
|---|---|---|
| `open-message` | 总览 | Brokers ready；Writable bookies；Topics；Proxy connections；Broker producers / consumers；Produce/consume QPS；Bytes/s；Produce/consume/append/proxy p99；Errors；Bookie pool；Scrape up；Wire/proxy errors；Unacked/inflight/RSS；Meta up；Meta QPS/errors |
| `open-message-broker` | Broker | Ready/draining；Sessions；Wire QPS/p99/errors by op；Produce QPS 与 code；Consume/ack/nack/redeliver；Produce vs append p99；Ownership/cursor/fence；Ledger lifecycle；Consume read p99 与积压；RSS/bytes；Tokio runtime；Meta QPS / p99 / errors / probe |
| `open-message-proxy` | Proxy | Up/connections/roster；Client QPS/p99 by op；Forward p99 与失败；Lookup hit/miss；Reply errors；Lookup p99；Tokio runtime |
| `openledger` | open-ledger | Alive/writable/under-replicated；RPC QPS/p99/errors/bytes；Journal/ledgers/fenced；Force/hydrate/checkpoint；AR worker/copy/contention；Disk/RSS；Tokio runtime；Writable vs readonly |
| `oxia` | Oxia | Leaders/goroutines；gRPC handled；DB p99 与 QPS；WAL/leader write p99；Puts/sessions/Pebble；WAL read/RSS；session 创建与过期 |
| `open-message-topics` | 租户 / ns / topic | 变量 `$tenant` `$namespace` `$topic`；当前值表（租户 / ns / topic）；QPS / 错误 / unacked / 积压条数 / 字节 / 配额 backlog / ack / nack / 幂等 / ready / loaded / prefetch；每 topic 的 ledger 链长 / CLOSED 数 / OPEN id / LAC / OPEN 条数。Grafana `topic` 是物理分区名 `{name}-partition-{i}` |

本地：`http://127.0.0.1:30091`。

当前 scrape 已有、看板尚未单列的系列：`om_broker_up`、`om_bookie_writable_highwater`、`openledger_ar_e1_underreplicated_skipped_total`、`openledger_ar_e1_tasks_dropped_total`。值班直接查 Prometheus 或 `/metrics`。

## 9. 告警

规则源：`deploy/k8s/monitoring/rules.yml`。每条含 severity、`for`、runbook、`oncall=om-ops`。

| 告警 | 条件 | for | 级别 | Runbook |
|---|---|---|---|---|
| OpenMessageBrokerScrapeDown | `up{job="open-message-broker"}==0` | 2m | critical | install-deploy |
| OpenMessageBrokerNotReady | `om_broker_ready==0` | 2m | critical | owner-crash |
| OpenMessageBrokerTopicsScrapeDown | `up{job="open-message-broker-topics"}==0` | 2m | warning | install-deploy |
| OpenMessageProxyScrapeDown | `up{job="open-message-proxy"}==0` | 2m | warning | install-deploy |
| OwnerFailoverSlow | failover p99 > 5s | 5m | warning | owner-crash |
| MetaDown | `om_meta_up==0` | 1m | critical | om-meta-outage |
| BundleDensityHigh | `om_load_density_alert==1` | 2m | critical | scale-out |
| LeaseRenewFail | `increase(om_lease_renew_fail_total[5m])>0` | 2m | warning | owner-crash |
| OpenLedgerBookieNotReady | bookie scrape `up==0` | 2m | critical | bookie-down |
| OpenLedgerBookieRpcErrors | RPC 错误率 > 5% | 5m | warning | bookie-down |
| OpenLedgerBookieRpcLatency | RPC p99 > 1s | 10m | warning | bookie-down |
| BookieDiskLow | `disk_free/disk_total < 10%` | 5m | warning | bookie-down |
| OpenLedgerAliveBookiesLow | 注册成功 bookie < 3 | 3m | critical | bookie-down |
| Underreplicated | `max(underreplicated_seen)>0` | 5m | warning | bookie-down |
| OpenLedgerUnderreplicatedStuck | 欠副本 >0 且 15m 无 completed | 15m | warning | bookie-down |

Prometheus 自身序列 `up` 表示 scrape 是否成功。

## 10. 明确不导出

全量对账首次成功前，**没有** `om_index_ledger_missing_ol` / `om_orphan_pending` scrape 系列。Broker 不得用 0 冒充。首次成功后由对账任务写入真实计数。  
`ledgerId` 列表与 `subscription` 明细走 Admin。`/metrics/topics` 只报每 topic 的链长、OPEN id 与 OPEN LAC，不把 `ledgerId` 做成 label。默认 `/metrics` 仍不含 topic label。

## 11. 日志 / 追踪

- 日志字段：`request_id`、`topic`、`bundle`、`epoch`、`error_code`。  
- 禁止默认打印消息 payload。  
- Broker / Proxy 默认 JSON 日志。Bookie 默认文本，`RUST_LOG_FORMAT=json` 切 JSON。  
- 追踪：Proxy→Broker→OL 关键路径。`OTEL_EXPORTER_OTLP_ENDPOINT` 非空时导出 OTLP span；`OTEL_SERVICE_NAME` 可覆盖进程名。默认关闭。  
- tokio-console：`OM_TOKIO_CONSOLE=1`（Broker/Proxy）或 `OPENLEDGER_TOKIO_CONSOLE=1`（Bookie）；地址分别默认 `127.0.0.1:6669` 与 `127.0.0.1:6670`，可用 `OM_TOKIO_CONSOLE_ADDR` / `OPENLEDGER_TOKIO_CONSOLE_ADDR` 改。默认关闭，不要对公网暴露。
