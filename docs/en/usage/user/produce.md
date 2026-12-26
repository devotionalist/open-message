# Produce messages

> Language: [中文](../../../zh/usage/user/produce.md) | **English**

## 1. Definition of success

| Result | Meaning | What you should do |
|---|---|---|
| **SendReceipt** | Message reached the cluster durability bar (Qa) | May treat as “committed” to downstream |
| Timeout / retryable error / disconnect | **Uncertain** whether written | Resend or enable idempotency per [delivery-semantics](./delivery-semantics.md) |
| Non-retryable error | Config/auth/topic issues, etc. | Fix config; do not blind-retry |

**Remember**: no Receipt ≠ failed write; also ≠ success. Treat as “uncertain”.

## 2. MessageID

Receipt carries `MessageID = (ledgerId, entryId[, batchIndex])`.  
Log MessageID with your business ID for reconciliation.

## 2.1 Message header and properties

Each business message = **header + payload**. The frame request id only matches this hop; it does not travel with the message.

| Field | Use |
|---|---|
| `partitionKey` | Partition routing; stored with the message and returned on consume |
| `orderingKey` | Key_Shared sticky key; falls back to `partitionKey` when unset |
| `properties` | `map<string,string>` for tags / trace pass-through |

Limits: at most 64 keys; key ≤256 bytes; value ≤1KiB; total ≤8KiB. Oversize send fails (`InvalidFrame`).  
Idempotent resend of the same `sequence_id` keeps the **first-write** header.  
SDKs should expose a send API that takes the header in addition to `Send` / `SendWithKey`; when batching, **each** message may have its own header.

## 3. Backpressure (pending)

SDK maintains an in-flight window (`maxPending`):

- Window full: block `Send` or return backpressure error (configurable).  
- Window frees when Receipt returns.  
- Slow Broker/storage → slow Receipt → natural rate limit.

Quota exhausted (`QuotaExceeded`): backoff then retry or slow down; see [errors-and-retries](./errors-and-retries.md).

## 3.1 Client batching (BatchSend)

SDKs coalesce into **BatchSend** by default; the Broker packs N messages into **one** ledger entry (one Append). Opt out with `DisableBatching` / `disable_batching`.

| Item | Convention |
|---|---|
| Wire | `BatchSend` / `BatchSendReceipt` / `BatchSendError` (design 21) |
| MessageID | `(ledgerId, entryId, batchIndex)` |
| Backpressure | A batch uses **1** pending / pipeline slot |
| SDK default | **BatchSend on by default** (linger **10 ms**, max **1000** messages, max **128 KiB**); set `DisableBatching` / `disable_batching` for single `Send` |
| Failure | Retry the whole batch (no durable prefix) |

Stress: `OM_BATCH_LINGER_MS` / `OM_BATCH_MAX_MESSAGES` / `OM_BATCH_MAX_BYTES` (`omstress`).

## 4. Idempotent produce (recommended in production)

```text
enable_idempotency = true
producer_name      = stable unique name (e.g. instance ID, stable within process)
sequence_id        = monotonically increasing from 0 or a resume point (one per Send)
```

| Stage | Promise when enabled |
|---|---|
| M2 | While the **same Owner still lives**, timeout-resend of the same seq → same MessageID, no duplicate Append |
| M3 | After **cross-Owner failover**, acknowledged seq can still be deduped |

Idempotency off = at-least-once semantics; resend may duplicate.  
**Do not** write “idempotency on” as default exactly-once (see [delivery-semantics](./delivery-semantics.md)).

## 5. Partitions and ordering

- Within a partition: same Producer’s send order holds on the success path.  
- Multi-partition: parallel by routing key/partition policy; **no global order across partitions**.  
- Need ordered parallel by business key: use Key_Shared on the consume side ([consume](./consume.md)).

### 5.1 Partitioned topics (SDK)

Every logical topic has **≥1 physical partition** (default `…-partition-0`). Ops scales with `PUT .../topics/{logical}/partitions?n=N` (increase only).

Apps **must** connect to Proxy and use the **logical name**; `CreateProducer` / `Send` / `SendWithKey` are enough. Partition routing and post-scale fan-out are handled by Proxy — **no Producer recreate**. **Do not** point `ServiceURL` at a Broker.

## 6. With Proxy / failover

On Owner change you may see `NotOwner` / timeout. Apps still dial Proxy only; the SDK reconnects to the original Proxy URL, restores still-live producers on that Client, then retries Send.  
Call `Producer.Close` when finished to send `CloseProducer`.  
Planned ops Drain windows are very short; on crash failover rely on retries — do not treat “restart the app” as the default fix.
