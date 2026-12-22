# Errors and retries

> Language: [中文](../../../zh/usage/user/errors-and-retries.md) | **English**

Failover and failure-window notes (design side): [15-availability-failover-window.md](../../zh/develop/design/15-availability-failover-window.md).  
Error-code authority: [21-wire-protocol.md](../../zh/develop/design/21-wire-protocol.md) §5.

## 1. Principles

1. **Retryable**: backoff retry within `RetryTimeout` (default 45s), covering Proxy / Broker rolling windows; exhaust then surface to business.  
2. **Non-retryable**: fix config/auth/params; blind retry only floods logs.  
3. **`NotOwner` / `Fenced`**: do not hammer the old connection. Apps dial Proxy only; the SDK reconnects to the original Proxy, restores live producers/consumers, then continues.  
4. **Send without Receipt**: treat as “uncertain”; with idempotency on, safely resend the same `sequence_id`.

Official SDKs should provide **default retry** for the retryable codes above; disabling default retry must be documented.

## 2. Error classification (customer-facing)

| Error | Retryable? | Suggested action |
|---|---|---|
| `NotOwner` | Yes | Reconnect to the original Proxy, restore the session, retry |
| `Fenced` | Yes (write path) | Same as NotOwner |
| `Timeout` / `Unavailable` | Yes | Backoff retry; treat Send as uncertain |
| Disconnect | Yes | Reconnect to the original Proxy and restore producers/consumers; unacked Send per semantics |
| `QuotaExceeded` | Policy-dependent | Slow down / backoff; sustained full → scale or reduce traffic |
| `AuthFailed` | No | Rotate credentials; do not high-frequency retry |
| `TopicNotFound` | No | Create topic or rename |
| `InvalidFrame` / `UnsupportedVersion` | No | Upgrade Client/Server |
| `ProducerBusy` / `ConsumerBusy` | Mode-dependent | e.g. Exclusive already has a consumer; rename or change mode |
| `ProducerFenced` | Usually no | Same-name idempotent Producer fenced out; rename or coordinate single writer |
| `ChecksumError` | No | Check client corruption / middleboxes |

## 3. App-side experience during failover

| Scenario | You may see | Expected behavior |
|---|---|---|
| Planned roll (Drain) | Very short retry or near-transparent | SDK absorbs automatically |
| Owner crash | Timeout, disconnect, `NotOwner` | Auto-retry; window seconds–tens of seconds (cluster-dependent) |
| Brief Meta blip | `Unavailable` | Backoff; do not reconnect-storm |

**Do not**: treat the failover window as a default ops means that “requires manually restarting the app”.

## 4. Produce retry and idempotency

```text
Send timeout
  → If idempotency off: resend may create duplicates (at-least-once)
  → If idempotency on: resend with the same sequence_id
       M2: Owner still alive → safe
       M3: cross-failover → still safe for acknowledged seq
```

See [delivery-semantics.md](./delivery-semantics.md), [produce.md](./produce.md).

## 5. Consume-side retry

- Processing failure: Nack / leave unacked until Broker ackTimeout redelivery. Exclusive / Failover replay in order to the same consumer or current active; Shared may redeliver to another consumer. With DLQ off, redelivery continues; when DLQ is on, overflow is written by the client to a pre-created DLQ topic.
- Business must be idempotent, or store a dedupe key.  
- Under Shared, redelivery may go to another Consumer.
