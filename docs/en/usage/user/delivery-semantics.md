# Delivery semantics (honest promises)

> Language: [中文](../../../zh/usage/user/delivery-semantics.md) | **English**

This page is the **semantic contract** with customers. Internal detail: [23-producer-idempotency.md](../../zh/develop/design/23-producer-idempotency.md).

## 1. In one sentence

| You want | How | Can you claim |
|---|---|---|
| Messages preferably not lost (once acknowledged) | Wait for SendReceipt; consume may redeliver before Ack | **At-least-once** (default) |
| Timeout resend without duplicates | Enable idempotency + stable `producer_name` + monotonic `sequence_id` | See stage table below |
| Business processes once | Produce idempotency **and/or** business dedupe key | Stage-dependent; **not guaranteed by default** |

**Forbid**: writing “exactly-once / exact-once” externally before stage and config are met.

## 2. Stage promises (must match release version)

| Stage | Produce side | Does not promise |
|---|---|---|
| **M1** | at-least-once; no server-side dedupe | Resend without duplicates |
| **M2** | With idempotency on: **same Owner lifetime** same seq → same MessageID | **Still no duplicates after crash failover** |
| **M3** | With idempotency on: **cross-Owner failover** still dedupes acknowledged seq (`PERSIST_IDEM=true`, default on) | “Exact-once without enabling idempotency” |

M2 value: network blips, Proxy timeout retries, reconnect to an **still-alive** Owner safely.  
M3: Go SDK with idempotency + stable `producer_name` returns the same MessageID for acknowledged `sequence_id` across Owner failover.

## 3. Receipt and “loss”

| State | Cluster | Application |
|---|---|---|
| Receipt received | Reached Qa; later readable (within retention) | May treat as commit success |
| No Receipt | May or may not be written | Uncertain; resend by stage |
| Consume unacked | Message may redeliver | Handling must tolerate duplicates |

Secondary failures (e.g. lose ≥Qa replicas with no cold backup) are declared extreme risks; do not market “never lose”.

## 4. Consume side

- Default: **at-least-once** delivery (failure/rebalance/failover may redeliver).  
- Shared / Key_Shared: no free lunch of “process once globally in-partition and keep order”.  
- Multi-subscription: each group independent; progress does not affect others.

## 5. Recommended integration posture

```text
1. Enable produce idempotency (stable producer_name + sequence_id)
2. Keep SDK default retries on
3. Deduplicate on critical business keys at consume (especially M2 or idempotency off)
4. Monitor: send failure rate, retry count, consume redelivery rate — do not assume zero duplicates
```

## 6. Boundary with ops docs

Cluster Drain, backup, and scale-out do not change this page’s semantic contract; those are ops duties ([README.md](../ops/README.md)).  
App side only needs: retry per the error table, understand idempotency by stage.
