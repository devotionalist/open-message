# Customer usage spec: what external docs must state clearly

> Language: [中文](../develop/design/33-customer-usage.md) | **English**

User-facing landing: [README.md](../../zh/usage/user/README.md).  
Internal design (customers **must not** be required to read first): 08 / 14 / 15 / 18 / 21 / 23.

**Purpose**: Ensure application teams can integrate from user docs + SDK alone; failover/retry/idempotency promises stay honest; forbid treating internal chapters as usage guides.

---

## 1. Doc layering

| Layer | Audience | Landing | Forbid |
|---|---|---|---|
| **Usage guide** | App developers | `docs/zh/usage/user/*` | Depending on Bundle epoch, OL Meta, Bookie lists, Orphan, Standby streams |
| **SDK / examples** | Same | Code repo `examples/` (once implemented) | Examples depending on undocumented behavior |
| **Protocol reference** | SDK authors | [21](./21-wire-protocol.md) | Frame format as the only business onboarding material |
| **Cluster ops** | Operators | [32](./32-operations.md) / ops | Mixing with application integration guides |

Customer-role acceptance: **can send/receive in scope using only `docs/user` + SDK README**.

---

## 2. Minimum usage-guide TOC (must be written)

| Chapter | Answers | User doc |
|---|---|---|
| Getting started | Where to connect, send one, receive one, Ack | [getting-started](../../zh/usage/user/getting-started.md) |
| Produce | Receipt, pending, how to enable idempotency | [produce](../../zh/usage/user/produce.md) |
| Consume | How to pick the four modes, Ack/Flow | [consume](../../zh/usage/user/consume.md) |
| Errors and retries | What retries, what failover looks like | [errors-and-retries](../../zh/usage/user/errors-and-retries.md) |
| Delivery semantics | at-least-once / idempotency stages / what it is not | [delivery-semantics](../../zh/usage/user/delivery-semantics.md) |
| Connect and auth | Proxy default, token/mTLS | getting-started §auth |
| Limits and quotas | Message size, backpressure, quota full | produce / errors |

Missing chapter ⇒ matching capability must not be labeled “customer-ready”.

---

## 3. External semantic promises (honesty table)

Must appear in user docs (wording may be colloquial; **bounds must not widen**):

| Stage | May tell customers | Must not say |
|---|---|---|
| **M1** | At-least-once; no Receipt = uncertain | Exact-once / exactly-once |
| **M2** | With idempotency on: same `(producer_name, sequence_id)` does not double-append while the same Owner stays alive | Still exact-once after crash failover |
| **M3** | With idempotency on: cross-Owner failover still dedupes acknowledged seq | “Default exactly-once with no config” |

| Fact | User docs must acknowledge |
|---|---|
| Broker failover (crash) | Brief failure/timeout; app should retry; planned Drain near-transparent |
| Receipt received | Reached Qa (durable); readable after contiguous LAC catches up; ≠ business processed once (unless idempotency in place) |
| No Receipt | Uncertain; resend may duplicate (by stage) |
| Multi-subscription | Multiple subscriptions on one topic = each group gets the full stream (pub-sub) |
| Shared | No in-partition global order; requires individual ack |

Authoritative detail: [23](./23-producer-idempotency.md), [15](./15-availability-failover-window.md), [18](./18-dispatch-modes.md).

---

## 4. Customer-visible contract (stable face)

Applications should depend only on:

| Item | Convention summary |
|---|---|
| Entry | **Must use Proxy** (single service URL); user **must not** dial Broker data plane; SDK `Connect` does **not** take an Admin URL |
| Lookup | Address changes via Lookup / SDK auto-refresh; do not hardcode Owner IP |
| MessageID | `(ledgerId, entryId[, batchIndex])`; BatchSend Receipt same entry + `batchIndex` |
| Message header | Each business message = header + payload. Header fields: `partitionKey`, `orderingKey`, `properties` (map). Broker persists them; consume / redelivery / DLQ return them unchanged. Frame `request_id` is not the message header |
| Produce backpressure | `maxPending`; full → block or fail (SDK configurable); BatchSend uses **1** slot |
| Client batching | `BatchSend` **on by default** (linger 10 ms, max 1000 messages, max 128 KiB; many messages, one entry); must opt out for single `Send`; see [produce](../../usage/user/produce.md) |
| Partitioned topics | Default N=1; Admin may increase N; apps use logical names only (routing in Proxy); no global order across partitions |
| Consume backpressure | `Flow(permits)`; no permits → no push |
| Same Client | May open multiple Producers / Subscribes; `Message` is delivered by `consumerId` to the matching Consumer |
| Close | `CloseProducer` / `CloseConsumer` release that id; Exclusive can attach again; the Client TCP may stay open for other sessions |
| Reconnect | Return to the original Proxy URL; restore still-live producers / consumers (original ids) and re-issue accumulated Flow |
| Subscription modes | Exclusive / Failover / Shared / Key_Shared |
| DLQ | **Off by default**. Enabling requires a pre-created DLQ topic plus `dlqTopic` + `dlqSubscription`; the SDK subscribes DLQ first, then the client writes overflow and Acks the original. Broker does not write `{topic}-dlq` |
| Error classification | Retryable vs not; see user-doc error table (from [21 §5](./21-wire-protocol.md)) |
| Auth | token or mTLS; failure codes clear |

**Invisible / must not depend on**: ownership epoch, LedgerMeta, ensemble, orphan, Standby internal protocol, Admin forced ledger delete, Broker Admin HTTP, partition count N.

---

## 5. SDK default behavior (spec requirements)

Once implemented, SDKs must satisfy (write into user docs “default behavior”):

```text
1. Connect: Proxy URL only (no Admin URL); Connect carries protocol_version
2. Retryable errors: backoff + jitter within RetryTimeout (default 45s) (NotOwner / Timeout / Unavailable / disconnect); after disconnect, background session restore continues until the Client closes
3. NotOwner / Fenced: do not hammer Send on the same connection; reconnect to the original Proxy and restore live producers / consumers
4. No Receipt: do not callback business “success”
5. Idempotency: explicit enable; requires stable producer_name + monotonic sequence_id
6. Consume: Flow after Subscribe; SDK unpacks packed `Message`; Ack after processing; Shared uses individual (packed carries `batchIndex`); Acks grouped by default 100 ms / 1000 messages
7. Produce batching: BatchSend on by default (linger 10 ms, max 1000 messages, max 128 KiB); single Send only when DisableBatching / disable_batching is set
8. Message header: SDK Send/Receive expose partitionKey / orderingKey / properties; BatchSend carries a header per message
9. DLQ: off by default; when on, dlqTopic + dlqSubscription must already exist; Subscribe/Producer use requireExisting; overflow is written by the client then the original is Acked
```

Bare protocol clients without default retry must be marked “advanced / bring your own retry” in docs.

---

## 6. Milestones and “customer-ready”

| Stage | User-doc minimum |
|---|---|
| M1 | In-process/example send-recv; at-least-once; draft error classification |
| M2 | Proxy connect notes; M2 idempotency bounds; Failover; error table and retries; example Produce→Consume→Ack |
| M3 | Shared/Key_Shared selection guide; cross-failover idempotency; auth; Key_Shared + BatchSend KEY_BASED split |
| M2+ | BatchSend user notes and stress knobs |

External promises match [user/](../../zh/usage/user/README.md); production grade in [36](./36-production-grade-bar.md).

---

## 7. Experience defects and gaps

Customer ticket template: customer.md §8. Common bounce-backs:

- Must read internal design chapters to integrate  
- Docs say exactly-once but milestone not there  
- Failover with no retry guidance  
- Error codes not actionable  
- Examples mismatch behavior  

→ Experience ticket → fix `docs/user` / SDK / design change if needed (via audit).

---

## 8. Related docs

| Doc | Purpose |
|---|---|
| [README.md](../../zh/usage/user/README.md) | Usage-guide entry |
| [08](./08-client-backpressure.md) / [21](./21-wire-protocol.md) | Protocol and backpressure (SDK authors) |
| [18](./18-dispatch-modes.md) | Dispatch semantics authority |
| [23](./23-producer-idempotency.md) | Idempotency stages |
| [14](./14-proxy.md) / [15](./15-availability-failover-window.md) | Proxy / failover window |
| [32](./32-operations.md) | Ops (not the customer main path) |
| [34](./34-architecture-goals.md) | Architecture definition and bounds of “user-transparent” |
