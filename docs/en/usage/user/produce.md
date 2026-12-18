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

## 3. Backpressure (pending)

SDK maintains an in-flight window (`maxPending`):

- Window full: block `Send` or return backpressure error (configurable).  
- Window frees when Receipt returns.  
- Slow Broker/storage → slow Receipt → natural rate limit.

Quota exhausted (`QuotaExceeded`): backoff then retry or slow down; see [errors-and-retries](./errors-and-retries.md).

## 3.1 Client batching (BatchSend)

You may coalesce multiple messages into one **BatchSend** frame; the Broker packs N messages into **one** ledger entry (one Append).

| Item | Convention |
|---|---|
| Wire | `BatchSend` / `BatchSendReceipt` / `BatchSendError` (design 21) |
| MessageID | `(ledgerId, entryId, batchIndex)` |
| Backpressure | A batch uses **1** pending / pipeline slot |
| SDK default | `linger` + max messages/bytes; or explicit batching |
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

## 6. With Proxy / failover

On Owner change you may see `NotOwner` / timeout. SDK should Lookup, migrate connection, then send.  
Planned ops Drain windows are very short; on crash failover rely on retries — do not treat “restart the app” as the default fix.
