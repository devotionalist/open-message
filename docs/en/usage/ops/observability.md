# Observability catalog

> Language: [中文](../../../zh/usage/ops/observability.md) | **English**

Spec: [32-operations.md](../../develop/design/32-operations.md) §7.  
Instrumentation aligns with engineering [30](../../develop/design/30-engineering-quality.md).  
OM series names follow the Prometheus constants in `crates/om-admin`. OL series names follow open-ledger `openledgerd` / `openledger-autorecovery` `/metrics`.

This page is the **full landed catalog**: scrape, labels, every series, Grafana dashboards, and alert rules. Design 32 §7.2 remains the minimum semantic set.

## 1. Scrape

| Target | Address | Job (local cluster) | Notes |
|---|---|---|---|
| Broker | `:9091/metrics` (`OM_METRICS_ADDR`) | `open-message-broker` | Prometheus text; no Bearer; same process as Admin `:8080` |
| Broker dimensions | `:9091/metrics/topics` | `open-message-broker-topics` | `tenant` / `namespace` / `topic`; each Broker reports topics it has seen, plus backlog for owned topics after unload. This job must set `honor_labels` so Kubernetes scrape relabel cannot overwrite OM `namespace` with the cluster namespace name |
| Proxy | `:9090/metrics` (`OM_METRICS_ADDR`) | `open-message-proxy` | Prometheus text |
| Bookie | open-ledger `:3182/metrics` | `openledger-bookie` | each node reports only itself |
| AutoRecovery | open-ledger `:3183/metrics` | `openledger-autorecovery` | each sidecar reports only itself; under-replicated via `max(openledger_ar_underreplicated_seen)` |
| Oxia | Meta `:8080/metrics` | `oxia` | quorum / Cas / WAL; OM does not fake these |

`omctl stats` still reads `/admin/v1/stats` JSON. `omctl metrics` prints Broker `/metrics` text from `--metrics` / `OM_METRICS_URL` (default `http://127.0.0.1:9091`). Admin `:8080` does not serve `/metrics`.

Tenant / namespace / topic snapshots use Admin:

```bash
omctl topics stats public/default/orders  # logical name sums orders-partition-*
omctl namespaces stats public default
omctl tenants stats public
```

`?local=true` reports only the current Broker; the default merges counters from other Serving Brokers.

K8s: Broker / Proxy pods carry `prometheus.io/scrape` annotations. Prometheus Operator applies `kubectl apply -k deploy/k8s/monitoring` to scrape OM `:9091` / `:9090` and the existing OL bookie `:3182` and AR `:3183`. Grafana dashboard JSON lives in `deploy/k8s/grafana/`. Alert rule source is `deploy/k8s/monitoring/rules.yml`, loaded by Prometheus in the independent `monitoring` namespace. Local NodePorts: Grafana `30091`, Prometheus `30090`.

Histograms expand on scrape as `*_bucket` / `*_sum` / `*_count`. OM latency buckets (seconds): `0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`.

## 2. Labels

| Series family | Labels | Values |
|---|---|---|
| OM default `/metrics` | `code` / `reason` / `op` | error code; `reason=load`; wire `Header.type` or Meta `get`/`cas`/`delete`/`list` |
| OM `/metrics/topics` | `tenant` / `namespace` / `topic` | topic series carry all three; namespace series carry `tenant`+`namespace`; tenant series carry only `tenant` |
| Bookie RPC | `method` / `result` / `error_kind` / `direction` | `method`: `AddEntry` `CreateLedger` `DeleteLedger` `FenceLedger` `ListEntries` `ReadEntries` `ReadEntry` `RecoveryAddEntry`; `result`: `ok` / `error`; `direction`: `in` / `out` |
| AR heartbeat | `result` | `ok` / `error` |
| Oxia gRPC | `grpc_method` / `grpc_code` | Oxia native |

Do **not** use `topic` / `ledgerId` / `subscription` as default `/metrics` labels. `ledgerId` / `subscription` detail stays on Admin. Tenant / namespace / topic time series appear only on `/metrics/topics`.

Pre-touched wire `op`: `Connect` `Ping` `Lookup` `Producer` `Send` `BatchSend` `Subscribe` `Flow` `Ack` `AckCumulative` `Nack` `CloseProducer` `CloseConsumer`.  
Broker pre-touched error `code`: `NotOwner` `Fenced` `Unavailable` `QuotaExceeded` `InvalidFrame` `AuthFailed` `ConsumerBusy` `ProducerBusy` `TopicNotFound` `UnsupportedVersion` `IncompatibleSubscriptionMode`.  
Proxy error `op` is the reply type: `Connected` `LookupResponse` `ProducerSuccess` `SendError` `BatchSendError` `SubscribeSuccess` `AckResponse` `CloseProducerSuccess` `CloseConsumerSuccess`; plus `Timeout`.  
Meta `code`: `VersionConflict` `CasRejected` `ShardMoving` `Unavailable`. `NotFound` counts as an op and not as an error.

## 3. Broker series (`:9091`)

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `om_broker_up` | gauge | — | 1 while the process serves `/metrics` |
| `om_broker_ready` | gauge | — | 1 when status is Serving |
| `om_broker_draining` | gauge | — | 1 when status is Draining |
| `om_owned_bundles` | gauge | — | namespace bundles owned by this Broker |
| `om_topics` | gauge | — | locally loaded topics |
| `om_broker_connections` | gauge | — | data-plane TCP sessions |
| `om_broker_producers` | gauge | — | open producers |
| `om_broker_consumers` | gauge | — | open consumers |
| `om_broker_inflight_produce` | gauge | — | produce calls in flight |
| `om_broker_subscriptions` | gauge | — | loaded subscription dispatchers |
| `om_broker_unacked` | gauge | — | Shared/Key_Shared unacked pending |
| `om_broker_prefetch` | gauge | — | prefetched ledger entries waiting for dispatch |
| `om_broker_rss_bytes` | gauge | — | process RSS; `0` off Linux |
| `om_tokio_workers` | gauge | — | Tokio worker threads |
| `om_tokio_live_tasks` | gauge | — | live tasks on this runtime |
| `om_tokio_global_queue_depth` | gauge | — | Tokio global injection-queue depth |
| `om_tokio_busy_seconds_total` | counter | — | accumulated worker busy seconds |
| `om_tokio_park_total` | counter | — | worker park count |
| `om_load_density_alert` | gauge | — | 1 when this Broker currently holds more topics than the density cap; returns to 0 after unload/rebalance if the count is back under the cap. Historical alerts remain on Admin `/load/alerts` |
| `om_produce_requests_total` | counter | — | produce attempts that reached the owner path |
| `om_produce_errors_total` | counter | `code` | produce failures |
| `om_produce_latency_seconds` | histogram | — | produce latency |
| `om_produce_bytes_total` | counter | — | accepted produce payload bytes |
| `om_batch_send_total` | counter | — | BatchSend frames accepted onto produce |
| `om_quota_exceeded_total` | counter | — | quota rejections |
| `om_idempotent_hit_total` | counter | — | idempotent produce hits |
| `om_consume_messages_total` | counter | — | unpacked business messages written to consumers |
| `om_consume_bytes_total` | counter | — | consume payload bytes |
| `om_consume_latency_seconds` | histogram | — | consume-path ReadEntry latency |
| `om_consume_read_errors_total` | counter | — | ReadEntry failures or timeouts |
| `om_entry_cache_hits_total` | counter | — | EntryCache hits |
| `om_entry_cache_misses_total` | counter | — | EntryCache misses |
| `om_entry_cache_bytes` | gauge | — | EntryCache payload bytes currently held |
| `om_entry_cache_entries` | gauge | — | EntryCache entries currently held |
| `om_ack_total` | counter | — | Ack frames |
| `om_nack_total` | counter | — | Nack frames |
| `om_redeliver_total` | counter | — | deliveries with `redelivery>0` |
| `om_wire_requests_total` | counter | `op` | wire frames received |
| `om_wire_latency_seconds` | histogram | `op` | wire handler latency |
| `om_wire_errors_total` | counter | `op`,`code` | replies that carried `broker_err` |
| `om_not_owner_total` | counter | — | ensure-owner NotOwner outcomes |
| `om_fenced_total` | counter | — | OL Fenced observations |
| `om_failover_duration_seconds` | histogram | — | managed-ledger load duration |
| `om_failover_total` | counter | `reason` | loads that open a write path; currently `reason=load` |
| `om_lease_renew_fail_total` | counter | — | owned-bundle lease renew failures |
| `om_cursor_flush_pending` | gauge | — | cursor acks waiting for Meta flush |
| `om_cursor_cas_conflict_total` | counter | — | Cursor Meta flush CAS failures |
| `om_ledger_rolls_total` | counter | — | successful rolls |
| `om_trim_deleted_total` | counter | — | trim-deleted CLOSED ledgers |
| `om_orphan_marked_total` | counter | — | MarkOrphan successes |
| `om_bookie_known` | gauge | — | dialed bookie connections |
| `om_bookie_writable` | gauge | — | Create-writable bookies |
| `om_bookie_writable_highwater` | gauge | — | writable bookie high-water |
| `om_bookie_create_floor` | gauge | — | minimum writable bookies required to Create |
| `om_create_refused_total` | counter | — | Create refused by admission |
| `om_ol_append_latency_seconds` | histogram | — | managed-ledger append latency |
| `om_ol_append_errors_total` | counter | — | append errors |
| `om_meta_ops_total` | counter | `op` | RawStore get/cas/delete/list |
| `om_meta_latency_seconds` | histogram | `op` | RawStore latency |
| `om_meta_errors_total` | counter | `op`,`code` | RawStore failures (excluding NotFound) |
| `om_meta_up` | gauge | — | 1 when the last NodeStore heartbeat succeeded |
| `om_meta_probe_fail_total` | counter | — | NodeStore heartbeat probe failures |

## 3.1 Broker dimension series (`:9091/metrics/topics`)

Each Broker emits only meters it has seen or topics it has loaded. Cluster graphs use `sum by (tenant)` / `sum by (tenant,namespace)` / `sum by (tenant,namespace,topic)`.

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `om_topic_produce_ok_total` | counter | `tenant`,`namespace`,`topic` | successful produce on this topic |
| `om_topic_produce_err_total` | counter | same | failed produce on this topic |
| `om_topic_produce_bytes_total` | counter | same | accepted produce bytes |
| `om_topic_consume_messages_total` | counter | same | unpacked business messages written to consumers |
| `om_topic_consume_bytes_total` | counter | same | consume bytes |
| `om_topic_ack_total` | counter | same | Ack |
| `om_topic_nack_total` | counter | same | Nack |
| `om_topic_redeliver_total` | counter | same | redeliveries |
| `om_topic_idempotent_hit_total` | counter | same | idempotent hits |
| `om_topic_quota_exceeded_total` | counter | same | quota rejections |
| `om_topic_loaded` | gauge | same | 1 when loaded on this Broker |
| `om_topic_ready` | gauge | same | 1 when the managed ledger is ready |
| `om_topic_subscriptions` | gauge | same | loaded subscription dispatchers |
| `om_topic_unacked` | gauge | same | Shared/Key_Shared unacked pending |
| `om_topic_prefetch` | gauge | same | prefetched entries waiting for dispatch |
| `om_topic_backlog_messages` | gauge | same | slowest-subscription lag vs LAC in entries; Grafana uses `max by` |
| `om_topic_ledgers` | gauge | same | ledgers still on the Index chain; Grafana uses `max by` |
| `om_topic_closed_ledgers` | gauge | same | chain members that are not OPEN (CLOSED prefix not yet trimmed) |
| `om_topic_open_ledger_id` | gauge | same | current OPEN ledger id; `0` when none. The value is the id, not a `ledgerId` label |
| `om_topic_open_lac` | gauge | same | OPEN last confirmed entry id; `-1` when unknown, empty, or no OPEN |
| `om_topic_open_entries` | gauge | same | OPEN entry count (`lac+1`; 0 when unknown or empty). Compare with `OM_ROLL_MAX_ENTRIES` (default 100000) |
| `om_ns_topics` | gauge | `tenant`,`namespace` | local topic count in this namespace |
| `om_ns_backlog_bytes` | gauge | same | local namespace quota backlog bytes (produce adds; the first Ack of that physical entry subtracts) |
| `om_ns_backlog_limit_bytes` | gauge | same | backlog quota; 0 means unlimited |
| `om_ns_backlog_messages` | gauge | same | topic lag entries summed in the namespace |
| `om_ns_ledgers` | gauge | same | Index ledger count summed in the namespace |
| `om_ns_produce_ok_total` | counter | same | produce successes summed in the namespace |
| `om_ns_produce_err_total` | counter | same | produce failures summed in the namespace |
| `om_ns_produce_bytes_total` | counter | same | produce bytes summed in the namespace |
| `om_ns_consume_messages_total` | counter | same | consumed messages summed in the namespace |
| `om_ns_consume_bytes_total` | counter | same | consume bytes summed in the namespace |
| `om_ns_unacked` | gauge | same | unacked pending summed in the namespace |
| `om_tenant_namespaces` | gauge | `tenant` | namespaces seen locally for this tenant |
| `om_tenant_topics` | gauge | `tenant` | local topic count for this tenant |
| `om_tenant_produce_ok_total` | counter | `tenant` | produce successes summed for the tenant |
| `om_tenant_produce_err_total` | counter | `tenant` | produce failures summed for the tenant |
| `om_tenant_produce_bytes_total` | counter | `tenant` | produce bytes summed for the tenant |
| `om_tenant_consume_messages_total` | counter | `tenant` | consumed messages summed for the tenant |
| `om_tenant_consume_bytes_total` | counter | `tenant` | consume bytes summed for the tenant |
| `om_tenant_unacked` | gauge | `tenant` | unacked pending summed for the tenant |
| `om_tenant_backlog_messages` | gauge | `tenant` | lag entries summed for the tenant |
| `om_tenant_ledgers` | gauge | `tenant` | Index ledger count summed for the tenant |

## 4. Proxy series (`:9090`)

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `om_proxy_up` | gauge | — | 1 while the process serves `/metrics` |
| `om_proxy_connections` | gauge | — | client TCP sessions |
| `om_proxy_producers` | gauge | — | client producers |
| `om_proxy_consumers` | gauge | — | client consumers |
| `om_proxy_roster_brokers` | gauge | — | Brokers currently in the roster |
| `om_proxy_lookup_cache_entries` | gauge | — | cached topic→Owner entries |
| `om_proxy_owner_connections` | gauge | — | Proxy→Broker Owner sessions |
| `om_proxy_rss_bytes` | gauge | — | process RSS; `0` off Linux |
| `om_proxy_tokio_workers` | gauge | — | Tokio worker threads |
| `om_proxy_tokio_live_tasks` | gauge | — | live tasks on this runtime |
| `om_proxy_tokio_global_queue_depth` | gauge | — | Tokio global injection-queue depth |
| `om_proxy_tokio_busy_seconds_total` | counter | — | accumulated worker busy seconds |
| `om_proxy_tokio_park_total` | counter | — | worker park count |
| `om_proxy_requests_total` | counter | `op` | client frames |
| `om_proxy_request_latency_seconds` | histogram | `op` | client op latency |
| `om_proxy_errors_total` | counter | `op`,`code` | `broker_err` on Owner/bootstrap replies |
| `om_proxy_forward_latency_seconds` | histogram | — | Owner forward write latency |
| `om_proxy_lookup_refresh_total` | counter | — | Lookup refresh after a cache miss |
| `om_proxy_lookup_cache_hit_total` | counter | — | Lookup cache hits |
| `om_proxy_lookup_latency_seconds` | histogram | — | cache-miss Lookup latency |
| `om_proxy_lookup_fail_total` | counter | — | Owner Lookup failures |
| `om_proxy_upstream_errors_total` | counter | — | Owner dial / forward / round-trip failures |
| `om_proxy_roster_refresh_fail_total` | counter | — | roster refresh could not read NodeStore |
| `om_proxy_partition_probe_fail_total` | counter | — | partition-count Admin probes all failed |

## 5. Bookie series (`:3182`)

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `openledger_bookie_rpc_total` | counter | `method`,`result` | completed gRPC |
| `openledger_bookie_rpc_errors_total` | counter | `method`,`error_kind` | gRPC calls that returned an error |
| `openledger_bookie_rpc_duration_seconds` | histogram | `method` | gRPC handler latency |
| `openledger_bookie_rpc_bytes_total` | counter | `method`,`direction` | read/write payload bytes |
| `openledger_bookie_journal_bytes` | gauge | — | durable journal length |
| `openledger_bookie_ledgers` | gauge | — | ledgers on this bookie |
| `openledger_bookie_fenced_ledgers` | gauge | — | fenced ledgers on this bookie |
| `openledger_bookie_journal_force_total` | gauge | — | journal `sync_all` count since process start |
| `openledger_bookie_entries_force_total` | gauge | — | entries `sync_all` count |
| `openledger_bookie_journal_force_waiters_sum` | gauge | — | waiter counts summed at each force; divide by force_total for average batch |
| `openledger_bookie_entries_force_waiters_sum` | gauge | — | entries force waiter sum |
| `openledger_bookie_hydrate_total` | gauge | — | adds that hydrated payload from disk for conflict checks |
| `openledger_bookie_checkpoint_disk_bytes` | gauge | — | on-disk journal checkpoint offset |
| `openledger_bookie_checkpoint_writes_total` | gauge | — | checkpoint file rewrite count |
| `openledger_bookie_disk_free_bytes` | gauge | — | free bytes on the data volume |
| `openledger_bookie_disk_total_bytes` | gauge | — | total bytes on the data volume |
| `openledger_bookie_rss_bytes` | gauge | — | bookie RSS |
| `openledger_tokio_workers` | gauge | — | Tokio worker threads |
| `openledger_tokio_live_tasks` | gauge | — | live tasks on this runtime |
| `openledger_tokio_global_queue_depth` | gauge | — | Tokio global injection-queue depth |
| `openledger_tokio_busy_seconds_total` | counter | — | accumulated worker busy seconds |
| `openledger_tokio_park_total` | counter | — | worker park count |

Dashboards apply `rate()` to force / hydrate / checkpoint counts.

## 6. AutoRecovery series (`:3183`)

| Name | Type | Labels | Meaning |
|---|---|---|---|
| `openledger_ar_auditor_leader` | gauge | — | 1 if this process is the Auditor leader |
| `openledger_ar_registry_heartbeat_total` | counter | `result` | bookie registry heartbeats |
| `openledger_ar_registry_registered` | gauge | — | 1 if the last registry heartbeat succeeded |
| `openledger_ar_bookie_writable` | gauge | — | 1 if this bookie last registered as Writable |
| `openledger_ar_underreplicated_seen` | gauge | — | under-replicated tasks seen on the last tick |
| `openledger_ar_tasks_enqueued_total` | counter | — | under-replicated tasks enqueued by Auditor |
| `openledger_ar_e1_underreplicated_skipped_total` | counter | — | E=1 skipped because `--e1-skip-underreplicated` is on |
| `openledger_ar_e1_tasks_dropped_total` | counter | — | historical E=1 under-replicated tasks dropped by this worker |
| `openledger_ar_worker_ready_tasks_total` | counter | — | tasks locked and started by the local worker |
| `openledger_ar_worker_waiting_not_before_total` | counter | — | skipped because `not_before` has not elapsed |
| `openledger_ar_worker_lock_busy_total` | counter | — | skipped because another worker held the lock |
| `openledger_ar_tasks_completed_total` | counter | — | rereplicate tasks completed on this worker |
| `openledger_ar_tasks_incomplete_total` | counter | — | left incomplete (budget / CAS / still missing) |
| `openledger_ar_tasks_failed_total` | counter | — | rereplicate tasks that failed with an error |
| `openledger_ar_budget_hits_total` | counter | — | per-tick byte budget stopped a copy |
| `openledger_ar_cas_conflicts_total` | counter | — | ensemble CAS version conflicts |
| `openledger_ar_copy_entries_total` | counter | — | entries recoveryAdd'ed by this worker |
| `openledger_ar_copy_bytes_total` | counter | — | payload bytes recoveryAdd'ed by this worker |
| `openledger_ar_task_duration_seconds` | histogram | — | wall time to complete a rereplicate task |
| `openledger_ar_rss_bytes` | gauge | — | AR RSS |

## 7. Oxia dashboard series (`:8080`)

OM does not copy Oxia metrics. On-call dashboards use these series (histogram queries use `*_bucket`):

| Name | Use |
|---|---|
| `oxia_server_leaders_count` | leader shards on this node |
| `go_goroutines` | process goroutines |
| `grpc_server_handled_total{grpc_method,grpc_code}` | gRPC handled count |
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
| `oxia_server_session_active_count` | active sessions |
| `oxia_server_sessions_created_count_total` | session create |
| `oxia_server_sessions_expired_count_total` | session expire |
| `oxia_server_shards_assignments_active_clients_count` | active clients |
| `oxia_server_kv_pebble_disk_space_bytes` | Pebble disk usage |
| `oxia_server_kv_pebble_block_cache_hits_count` | block cache hits |
| `oxia_server_kv_pebble_block_cache_misses_count` | block cache misses |
| `oxia_server_kv_pebble_memtable_size_bytes` | memtable |
| `oxia_server_kv_pebble_compaction_debt_bytes` | compaction debt |
| `process_resident_memory_bytes` | Oxia RSS |

The Oxia process also exports other `go_*` / `oxia_server_*` series; those not on the dashboard are omitted here.

## 8. Grafana dashboards

JSON: `deploy/k8s/grafana/`. Folder: `open-message`.

| UID | Dashboard | Panels |
|---|---|---|
| `open-message` | overview | Brokers ready; Writable bookies; Topics; Proxy connections; Broker producers / consumers; Produce/consume QPS; Bytes/s; Produce/consume/append/proxy p99; Errors; Bookie pool; Scrape up; Wire/proxy errors; Unacked/inflight/RSS; Meta up; Meta QPS/errors |
| `open-message-broker` | Broker | Ready/draining; Sessions; Wire QPS/p99/errors by op; Produce QPS and code; Consume/ack/nack/redeliver; Produce vs append p99; Ownership/cursor/fence; Ledger lifecycle; Consume read p99 and backlog; RSS/bytes; Tokio runtime; Meta QPS / p99 / errors / probe |
| `open-message-proxy` | Proxy | Up/connections/roster; Client QPS/p99 by op; Forward p99 and failures; Lookup hit/miss; Reply errors; Lookup p99; Tokio runtime |
| `openledger` | open-ledger | Alive/writable/under-replicated; RPC QPS/p99/errors/bytes; Journal/ledgers/fenced; Force/hydrate/checkpoint; AR worker/copy/contention; Disk/RSS; Tokio runtime; Writable vs readonly |
| `oxia` | Oxia | Leaders/goroutines; gRPC handled; DB p99 and QPS; WAL/leader write p99; Puts/sessions/Pebble; WAL read/RSS; session create and expire |
| `open-message-topics` | tenant / ns / topic | variables `$tenant` `$namespace` `$topic`; current-value tables (tenant / ns / topic); QPS / errors / unacked / lag entries / bytes / quota backlog / ack / nack / idempotent / ready / loaded / prefetch; per-topic ledger chain length / CLOSED count / OPEN id / LAC / OPEN entries. Grafana `topic` is the physical leaf `{name}-partition-{i}` |

Local: `http://127.0.0.1:30091`.

Scrape series that exist today and are not yet on a Grafana panel: `om_broker_up`, `om_bookie_writable_highwater`, `openledger_ar_e1_underreplicated_skipped_total`, `openledger_ar_e1_tasks_dropped_total`. Query Prometheus or `/metrics` for those.

## 9. Alerts

Rule source: `deploy/k8s/monitoring/rules.yml`. Every rule has severity, `for`, runbook, and `oncall=om-ops`.

| Alert | Condition | for | Severity | Runbook |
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
| OpenLedgerBookieRpcErrors | RPC error rate > 5% | 5m | warning | bookie-down |
| OpenLedgerBookieRpcLatency | RPC p99 > 1s | 10m | warning | bookie-down |
| BookieDiskLow | `disk_free/disk_total < 10%` | 5m | warning | bookie-down |
| OpenLedgerAliveBookiesLow | registered bookies < 3 | 3m | critical | bookie-down |
| Underreplicated | `max(underreplicated_seen)>0` | 5m | warning | bookie-down |
| OpenLedgerUnderreplicatedStuck | under-replicated >0 and no completed in 15m | 15m | warning | bookie-down |

Prometheus `up` reports whether scrape succeeded.

## 10. Explicitly absent

Until the first successful full reconcile pass, there is **no** scrape series for `om_index_ledger_missing_ol` / `om_orphan_pending`. Broker must not emit `0` as a stand-in. After that pass the job writes the real counts.  
The `ledgerId` list and `subscription` detail stay on Admin. `/metrics/topics` reports per-topic chain length, OPEN id, and OPEN LAC, and does not use `ledgerId` as a label. Default `/metrics` still has no topic labels.

## 11. Logs / tracing

- Log fields: `request_id`, `topic`, `bundle`, `epoch`, `error_code`.  
- Do not print message payloads by default.  
- Broker / Proxy emit JSON logs by default. Bookie stays text unless `RUST_LOG_FORMAT=json`.  
- Tracing: Proxy→Broker→OL hot path. A non-empty `OTEL_EXPORTER_OTLP_ENDPOINT` exports OTLP spans; `OTEL_SERVICE_NAME` overrides the process name. Default off.  
- tokio-console: `OM_TOKIO_CONSOLE=1` (Broker/Proxy) or `OPENLEDGER_TOKIO_CONSOLE=1` (Bookie); default listen `127.0.0.1:6669` and `127.0.0.1:6670`, overridable with `OM_TOKIO_CONSOLE_ADDR` / `OPENLEDGER_TOKIO_CONSOLE_ADDR`. Default off; do not expose on a public network.
