# 可观测性目录

> Language: **中文** | [English](../../../en/usage/ops/observability.md)

规格：[32-operations.md](../../develop/design/32-operations.md) §7。  
实现打点对齐开发 [30](../../develop/design/30-engineering-quality.md)。  
系列名以 `crates/om-admin` Prometheus 常量为准。

## 1. 抓取

| 目标 | 地址 | 说明 |
|---|---|---|
| Broker | `:9091/metrics`（`OM_METRICS_ADDR`） | Prometheus 文本；无 Bearer；与 Admin `:8080` 同进程 |
| Proxy | `:9090/metrics`（`OM_METRICS_ADDR`） | Prometheus 文本 |
| Bookie / AR | open-ledger `:3182` / `:3183` | 每节点本机指标；欠副本用 `max(openledger_ar_underreplicated_seen)` |
| Oxia | Meta 自带 | 法定人数 / Cas |

`omctl stats` 仍读 `/admin/v1/stats` JSON。`omctl metrics` 从 `--metrics` / `OM_METRICS_URL`（默认 `http://127.0.0.1:9091`）打印 Broker `/metrics` 文本。Admin `:8080` 不提供 `/metrics`。

K8s：Broker / Proxy Pod 带 `prometheus.io/scrape` 注解。Prometheus Operator 用 `kubectl apply -k deploy/k8s/monitoring` 抓 OM `:9091` / `:9090` 以及既有 OL bookie `:3182`、AR `:3183`。Grafana 看板 JSON 在 `deploy/k8s/grafana/`（总览、Broker、Proxy、open-ledger、Oxia）。告警规则源文件是 `deploy/k8s/monitoring/rules.yml`，装到独立 `monitoring` 命名空间的 Prometheus，不要把 Prometheus 装进 `open-message`。

## 2. 指标（最低集）

| 名 | 类型 | 告警？ | Runbook |
|---|---|---|---|
| `om_produce_requests_total` | counter | 错误率 | — |
| `om_produce_errors_total{code=}` | counter | 是 | 按 code |
| `om_produce_latency_seconds` | histogram | p99 | 容量/慢盘 |
| `om_consume_messages_total` | counter | — | — |
| `om_failover_duration_seconds` | histogram | 是 | owner-crash / standby-promote |
| `om_not_owner_total` | counter | 突发 | broker-drain-unload |
| `om_lease_renew_fail_total` | counter | 是 | owner-crash |
| `om_fenced_total` | counter | 突发 | bookie-down |
| `om_ol_append_latency_seconds` | histogram | p99 | 容量/慢盘 |
| `om_cursor_flush_pending` | gauge | 滞后 | — |
| `om_cursor_cas_conflict_total` | counter | 是 | om-meta-outage |
| `om_owned_bundles` | gauge | 超密度 | scale-out |
| `om_bookie_writable` / `om_bookie_create_floor` | gauge | Create 拒写 | bookie-down |
| `om_create_refused_total` | counter | 是 | bookie-down |
| `om_proxy_connections` | gauge | 容量 | scale-out |
| `om_proxy_lookup_refresh_total` / `om_proxy_upstream_errors_total` | counter | 是 | owner-crash |
| `om_proxy_requests_total{op=}` / `om_proxy_request_latency_seconds{op=}` | counter / histogram | p99 | — |
| `om_proxy_errors_total{op=,code=}` / `om_proxy_lookup_latency_seconds` / `om_proxy_lookup_cache_hit_total` | counter / histogram | p99 | owner-crash |
| `om_proxy_producers` / `om_proxy_consumers` / `om_proxy_roster_brokers` / `om_proxy_owner_connections` | gauge | — | — |
| `om_broker_connections` / `om_broker_producers` / `om_broker_consumers` | gauge | 容量 | scale-out |
| `om_broker_subscriptions` / `om_broker_unacked` / `om_broker_prefetch` | gauge | 积压 | — |
| `om_wire_requests_total{op=}` / `om_wire_latency_seconds{op=}` / `om_wire_errors_total{op=,code=}` | counter / histogram | p99 | — |
| `om_consume_latency_seconds` / `om_consume_read_errors_total` | histogram / counter | p99 | bookie-down |
| `om_ack_total` / `om_nack_total` / `om_redeliver_total` | counter | 重投 | — |
| `om_produce_bytes_total` / `om_consume_bytes_total` | counter | — | — |
| `om_broker_rss_bytes` / `om_proxy_rss_bytes` | gauge | 容量 | scale-out |
| `om_meta_ops_total{op=}` / `om_meta_latency_seconds{op=}` / `om_meta_errors_total{op=,code=}` | counter / histogram | Cas QPS / p99 | om-meta-outage |
| `om_meta_up` / `om_meta_probe_fail_total` | gauge / counter | 探活失败 | om-meta-outage |
| `openledger_ar_underreplicated_seen` | gauge | 是（`max()`） | bookie-down |
| `openledger_bookie_rpc_total{method,result}` / `openledger_bookie_rpc_duration_seconds` | counter / histogram | p99 | bookie-down |
| `openledger_bookie_disk_free_bytes` / `openledger_bookie_disk_total_bytes` | gauge | 磁盘满 | bookie-down |
| `openledger_ar_tasks_*` / `openledger_ar_copy_*` | counter | 修复卡住 | bookie-down |

对账任务落地前，**没有** `om_index_ledger_missing_ol` / `om_orphan_pending` scrape 系列。

## 3. 告警表示例

| 告警 | 条件（示例） | 级别 | Runbook |
|---|---|---|---|
| OwnerFailoverSlow | failover p99 > 阈值 | P1 | owner-crash |
| MetaDown | `om_meta_up == 0` 或探活失败 | P0 | om-meta-outage |
| Underreplicated | >0 持续 N 分钟 | P1 | bookie-down |
| BundleDensityHigh | `om_load_density_alert == 1` | P0 | scale-out |
| BookieDiskLow | `disk_free / disk_total < 10%` | P1 | bookie-down |

## 4. 日志 / 追踪

- 日志字段：`request_id`、`topic`、`bundle`、`epoch`、`error_code`。  
- 禁止默认打印消息 payload。  
- 追踪：Proxy→Broker→OL 关键路径（按里程碑开启）。
