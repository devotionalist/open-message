# Observability catalog

> Language: [中文](../../../zh/usage/ops/observability.md) | **English**

Spec: [32-operations.md](../../zh/develop/design/32-operations.md) §7.  
Instrumentation aligns with engineering [30](../../zh/develop/design/30-engineering-quality.md).  
Series names follow the Prometheus constants in `crates/om-admin`.

## 1. Scrape

| Target | Address | Notes |
|---|---|---|
| Broker | `:9091/metrics` (`OM_METRICS_ADDR`) | Prometheus text; no Bearer; same process as Admin `:8080` |
| Proxy | `:9090/metrics` (`OM_METRICS_ADDR`) | Prometheus text |
| Bookie / AR | open-ledger `:3182` / `:3183` | per-node metrics; under-replicated via `max(openledger_ar_underreplicated_seen)` |
| Oxia | Meta's own port | quorum / Cas |

`omctl stats` still reads `/admin/v1/stats` JSON. `omctl metrics` prints Broker `/metrics` text from `--metrics` / `OM_METRICS_URL` (default `http://127.0.0.1:9091`). Admin `:8080` does not serve `/metrics`.

K8s: Broker / Proxy pods carry `prometheus.io/scrape` annotations. Prometheus Operator applies `kubectl apply -k deploy/k8s/monitoring` to scrape OM `:9091` / `:9090` and the existing OL bookie `:3182` and AR `:3183`. Grafana dashboard JSON lives in `deploy/k8s/grafana/` (overview, Broker, Proxy, open-ledger, Oxia). Alert rule source is `deploy/k8s/monitoring/rules.yml`, loaded by Prometheus in the independent `monitoring` namespace; do not install Prometheus into `open-message`.

## 2. Metrics (minimum set)

| Name | Type | Alert? | Runbook |
|---|---|---|---|
| `om_produce_requests_total` | counter | error rate | — |
| `om_produce_errors_total{code=}` | counter | yes | by code |
| `om_produce_latency_seconds` | histogram | p99 | capacity / slow disk |
| `om_consume_messages_total` | counter | — | — |
| `om_failover_duration_seconds` | histogram | yes | owner-crash / standby-promote |
| `om_not_owner_total` | counter | spike | broker-drain-unload |
| `om_lease_renew_fail_total` | counter | yes | owner-crash |
| `om_fenced_total` | counter | spike | bookie-down |
| `om_ol_append_latency_seconds` | histogram | p99 | capacity / slow disk |
| `om_cursor_flush_pending` | gauge | lag | — |
| `om_cursor_cas_conflict_total` | counter | yes | om-meta-outage |
| `om_owned_bundles` | gauge | over-density | scale-out |
| `om_bookie_writable` / `om_bookie_create_floor` | gauge | Create refuse | bookie-down |
| `om_create_refused_total` | counter | yes | bookie-down |
| `om_proxy_connections` | gauge | capacity | scale-out |
| `om_proxy_lookup_refresh_total` / `om_proxy_upstream_errors_total` | counter | yes | owner-crash |
| `om_proxy_requests_total{op=}` / `om_proxy_request_latency_seconds{op=}` | counter / histogram | p99 | — |
| `om_proxy_errors_total{op=,code=}` / `om_proxy_lookup_latency_seconds` / `om_proxy_lookup_cache_hit_total` | counter / histogram | p99 | owner-crash |
| `om_proxy_producers` / `om_proxy_consumers` / `om_proxy_roster_brokers` / `om_proxy_owner_connections` | gauge | — | — |
| `om_broker_connections` / `om_broker_producers` / `om_broker_consumers` | gauge | capacity | scale-out |
| `om_broker_subscriptions` / `om_broker_unacked` / `om_broker_prefetch` | gauge | backlog | — |
| `om_wire_requests_total{op=}` / `om_wire_latency_seconds{op=}` / `om_wire_errors_total{op=,code=}` | counter / histogram | p99 | — |
| `om_consume_latency_seconds` / `om_consume_read_errors_total` | histogram / counter | p99 | bookie-down |
| `om_ack_total` / `om_nack_total` / `om_redeliver_total` | counter | redelivery | — |
| `om_produce_bytes_total` / `om_consume_bytes_total` | counter | — | — |
| `om_broker_rss_bytes` / `om_proxy_rss_bytes` | gauge | capacity | scale-out |
| `om_meta_ops_total{op=}` / `om_meta_latency_seconds{op=}` / `om_meta_errors_total{op=,code=}` | counter / histogram | Cas QPS / p99 | om-meta-outage |
| `om_meta_up` / `om_meta_probe_fail_total` | gauge / counter | probe fail | om-meta-outage |
| `openledger_ar_underreplicated_seen` | gauge | yes (`max()`) | bookie-down |
| `openledger_bookie_rpc_total{method,result}` / `openledger_bookie_rpc_duration_seconds` | counter / histogram | p99 | bookie-down |
| `openledger_bookie_disk_free_bytes` / `openledger_bookie_disk_total_bytes` | gauge | disk full | bookie-down |
| `openledger_ar_tasks_*` / `openledger_ar_copy_*` | counter | repair stuck | bookie-down |

Until the reconcile job lands, there is **no** scrape series for `om_index_ledger_missing_ol` / `om_orphan_pending`.

## 3. Alert table examples

| Alert | Condition (example) | Severity | Runbook |
|---|---|---|---|
| OwnerFailoverSlow | failover p99 > threshold | P1 | owner-crash |
| MetaDown | `om_meta_up == 0` or probe failed | P0 | om-meta-outage |
| Underreplicated | >0 for N minutes | P1 | bookie-down |
| BundleDensityHigh | `om_load_density_alert == 1` | P0 | scale-out |
| BookieDiskLow | `disk_free / disk_total < 10%` | P1 | bookie-down |

## 4. Logs / tracing

- Log fields: `request_id`, `topic`, `bundle`, `epoch`, `error_code`.  
- Do not print message payloads by default.  
- Tracing: Proxy→Broker→OL hot path (enable by milestone).
