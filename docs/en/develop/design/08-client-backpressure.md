# Client protocol and backpressure detail chapter

> Language: [中文](../develop/design/08-client-backpressure.md) | **English**

Parent doc: §19. Principles: [00-principles.md](./00-principles.md).

## 1. Why this is sound

- Push + permits: low-latency tailing while preventing slow consumers from exhausting Broker memory.  
- Produce pending window: keep pressure at the Client; avoid unbounded in-flight blowing up Broker/Bookie.  
- Retryable error classification: supports failover self-heal without successful dual-write.

## 2. Connection and commands

**Frame format / version negotiation / error-code table** → [21-wire-protocol.md](./21-wire-protocol.md) (decided).

### 2.1 Connection

1. Lookup → owner address (or via Proxy).  
2. TCP/TLS long-lived `Connect` (negotiate protocol_version).  
3. Open Producer/Consumer on that connection (multiplexed `request_id`).  
4. On `NotOwner`/`Fenced` → close write path, Lookup again, migrate connection.

### 2.2 Minimal commands

See [21 §3](./21-wire-protocol.md): Connect, Lookup, Producer, Send/Receipt/Error, Subscribe, Flow, Message, Ack, Close*, Ping/Pong.

## 3. Produce path and backpressure

```text
inflight < maxPending ? Send : block/fail
Receipt → inflight--
SendError(retryable) → resend strategy
SendError(NotOwner|Fenced) → forbid blind retry on same connection; Lookup first
```

| Backpressure source | Client behavior |
|---|---|
| maxPending full | block or `ErrBackpressure` |
| Broker QuotaExceeded | backoff |
| Slow Bookie | Receipt slows → pending naturally blocks |
| Meta jitter | must not hit Meta per message |

**Idempotency**: M2 = same-Owner dedupe; M3 = cross-failover Meta table. Details [23-producer-idempotency.md](./23-producer-idempotency.md).

## 4. Consume path and backpressure

```text
Subscribe → Flow(initialPermits)
Broker Message-pushes only when permits>0 (packed entries charge permits by unpacked count)
Client unpacks locally, then Ack (SDK groups by default); when queue below watermark → Flow(delta)
```

| Backpressure source | Behavior |
|---|---|
| permits=0 | Broker stops push |
| Broker in-flight read limit | stop prefetch from Bookie |
| Slow consume | backlog grows → triggers namespace backlog policy |

## 5. Failure and self-healing

| Failure | Client self-heal |
|---|---|
| Connection drop | reconnect Lookup; resend unconfirmed sequence (safe under same Owner in M2; precise across failover only in M3) |
| Timeout without Receipt | treat as uncertain; resend per stage promises above |
| NotOwner | Lookup migrate primary |
| Half-open connection | heartbeat / request timeout probe |

**Forbidden**: madly retry Send on old connection after NotOwner (avalanche + interference).

## 6. Scale-out feel

- Add Broker: brief NotOwner/timeout; recover after re-Lookup.  
- Add partitions: Client observes partition metadata change (M2 admin API).  
- Protocol itself is stateless; Client horizontally scales consumers to raise consume concurrency (Shared M3).

## 7. Invariants

1. Must not push without permits.  
2. Messages without Receipt must not be treated as success.  
3. Successful Receipt ⇒ reached Qa (Broker guarantee).  

## 8. Phases

- M1: in-process API simulates pending + permits + NotOwner.  
- M2: binary protocol + single-language Client + basic idempotency.  
- M3: batch/compress/chunk/auth/multi-language.
