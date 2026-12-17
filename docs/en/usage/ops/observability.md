# Observability catalog (skeleton)

> Language: [中文](../../../zh/usage/ops/observability.md) | **English**

Spec: [32-operations.md](../../zh/develop/design/32-operations.md) §7.  
Instrumentation aligns with engineering [30](../../zh/develop/design/30-engineering-quality.md).

## 1. Metrics (minimum set)

| Name (suggested) | Type | Alert? | Runbook |
|---|---|---|---|
| `om_produce_requests_total` | counter | error rate | — |
| `om_produce_errors_total{code=}` | counter | yes | by code |
| `om_produce_latency_seconds` | histogram | p99 | capacity / slow disk |
| `om_failover_duration_seconds` | histogram | yes | owner-crash / standby-promote |
| `om_not_owner_total` | counter | spike | broker-drain-unload |
| `om_lease_renew_fail_total` | counter | yes | owner-crash |
| `om_meta_cas_total` / `om_meta_cas_fail_total` | counter | yes | om-meta-outage |
| `om_index_ledger_missing_ol` | gauge | yes | dual-meta / reconcile |
| `om_orphan_pending` | gauge | yes | orphan-gc |
| `ol_underreplicated_ledgers` | gauge | yes | bookie-down |
| `om_bundles_per_broker` | gauge | over-density | scale-out |

(Names follow the implementation; **semantics** must not be cut.)

## 2. Alert table examples

| Alert | Condition (example) | Severity | Runbook |
|---|---|---|---|
| OwnerFailoverSlow | failover p99 > threshold | P1 | owner-crash |
| MetaDown | meta probe failed | P0 | om-meta-outage |
| Underreplicated | >0 for N minutes | P1 | bookie-down |
| BundleDensityHigh | bundles/broker > max | P0 | scale-out |

## 3. Logs / tracing

- Log fields: `request_id`, `topic`, `bundle`, `epoch`, `error_code`.  
- Do not print message payloads by default.  
- Tracing: Proxy→Broker→OL hot path (enable by milestone).
