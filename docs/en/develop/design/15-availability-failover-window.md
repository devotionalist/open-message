# Availability: unavailability window on Broker crash/restart

> Language: [中文](../develop/design/15-availability-failover-window.md) | **English**

Related: [06-fencing-consistency.md](./06-fencing-consistency.md), [09-broker-lifecycle.md](./09-broker-lifecycle.md), [14-proxy.md](./14-proxy.md), [08-client-backpressure.md](./08-client-backpressure.md).  
Rationale template: [37](./37-design-rationale.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Under single-writer, Owner crash always has an unavailability window; “stateless” ≠ zero errors |
| Choice | Admit the window + Drain/retry/idempotent compression; shrink further with M3 Standby |
| Rejected | Dual-primary for instantaneous availability; claiming zero timeout externally |
| Cost | Seconds to tens of seconds of failure on crash; apps must be retryable |
| Acceptance | Chapter 15 scenario table; honest user docs (33/user) |

## 1. Problem statement (admitted)

Under the **single bundle, single writer (owner)** model:

> **When the Owner Broker crashes or restarts non-gracefully, Produce/Consume on that bundle fails for a period** (timeout, `NotOwner`, connection drop) until the new Owner completes Acquire + Fence/Recover + Ready.

This is not an implementation oversight; it is the cost bound to “single-writer ordering + fencing against dual primaries.” Kafka partition leader switch and Pulsar bundle unload have similar windows.

**Unacceptable misconception**: that “Broker is stateless” = “any node takes over instantly with zero Client errors.” Statelessness removes **data movement**, not **failover convergence time**.

## 2. Where the window comes from

```text
T0  Owner dies / restart kills the process
T1  Client connection drops / in-flight requests fail   ← “unavailable” already started
T2  leaseExpire (not renewed)                          ← other nodes may take ownership
T3  New Owner Acquire
T4  Fence + Recover old OPEN ledger                    ← must not succeed Client writes here
T5  Open new ledger + load cursors
T6  Ready                                              ← unavailability window ends
```

Roughly: `window ≈ detect/remaining lease + Recover time + load`.  
Longer leases mean longer waits after crash; shorter leases mean easier false failover (network jitter).

## 3. Classification: planned vs unplanned

| Type | Behavior | Design goal |
|---|---|---|
| **Planned restart** | Drain/Unload first, then stop process | **Client barely notices or only brief retry** (see §4) |
| **Crash / kill -9** | Failure window is inevitable | **Retryable errors + auto recovery**; compress window; app does not collapse |

Making rolling releases take the planned path turns ops from “frequent errors” into “rare incidents.”

## 4. Mitigations (already in the architecture)

### 4.1 Planned: graceful handoff (must support)

```mermaid
sequenceDiagram
  participant Ops
  participant Old as OldOwner
  participant New as NewOwner
  participant C as Client_or_Proxy

  Ops->>Old: Drain
  Old->>Old: reject new conn; finish inflight
  Old->>Old: Close ledger + flush cursor
  Old->>New: Unload then New Acquire (or New acquires after Unload)
  Note over C: Proxy retries same request to new owner
  Ops->>Old: process exit
```

- Restarting a Broker **must not** treat “kill the process” as the normal path.  
- Rolling upgrade: `Drain → Unload → stop process → start new process`.  
- Goal: planned ownership change has **no long Recover window** (normal Close; crash Recover not needed).

### 4.2 Unplanned: shorten and absorb the window

| Means | Effect | Cost |
|---|---|---|
| **Reasonable lease** (e.g. TTL 10–15s, renew 2–3s) | Balance false failover vs failure detection | Too short → jitter |
| **Client/Proxy auto-retry** | Errors do not reach a fatal business layer; after idempotency, safe to resend | Must classify retryable errors |
| **Proxy absorbs ownership change** | Client sees brief delay/retry, not Broker address storms | Extra hop |
| **No writes before Ready** | Avoid dual-write; window is “clean” | Explicit failure inside the window |
| **Produce idempotency M2** | **Same Owner** timeout/rebind resend does not duplicate; precise once across crash failover is **M3** ([23](./23-producer-idempotency.md)) | M2 implementation cost; M3 Meta table |
| **Limit bundle density per Broker** (**M2 LoadManager**) | One host down has bounded blast radius | Need enough Brokers/bundles |
| **Detect failure before full TTL** (Client / Standby Promote) | Shorten T0→T3 | Needs jitter suppression; see [16](./16-warm-standby.md) §3.1 |

### 4.3 Architectural bans (constraints, not delivery cuts)

| Ban | Reason |
|---|---|
| Multi-active concurrent writes to the same partition | Breaks single-writer order, or becomes another conflict-resolution model |
| Any Broker accepts writes unconditionally | Equivalent to canceling owner; ledger fencing model must be redone |
| Claiming “zero-downtime crash switch” with zero detection cost | Physically needs detection + isolating the old primary; the goal is compress window + retryable, not fake zero window |

## 5. Client error contract (avoid “business unavailable”)

The application layer should distinguish:

| Error | Meaning | Expected behavior |
|---|---|---|
| Retryable: `Timeout` / `NotOwner` / `Unavailable` / connection drop | Failover window | Backoff retry; on success, business continues |
| Non-retryable: auth failure, Topic not found, quota policy reject | Config/permission issue | Fail upward |

**SDK default**: backoff retry with jitter on retryable errors within RetryTimeout (default 45s), so **brief Broker / Proxy faults look like latency spikes, not business process crashes**. After disconnect, background session restore continues until the Client closes.  
If “client error” means SDK log retries, that is acceptable; if it means the business API fails synchronously with no retry, that is **Client usage / SDK not meeting the bar**, and must be strengthened in [08](./08-client-backpressure.md).

## 6. Availability goals (design metrics, not promised SLA numbers)

| Scenario | Goal |
|---|---|
| Graceful Unload / rolling restart | Successful-request P99 rises briefly; business error rate ≈ 0 (via retries) |
| Single Owner crash | That bundle recovers automatically; window is observable (metric: `owner_failover_seconds`) |
| Non-Owner Broker dies | **No impact on that bundle** (stateless + sharded ownership) |

## 7. Monitoring and alerts

- `bundle_owner_failover_total` / `failover_duration_seconds`  
- `produce_error_not_owner` / `client_retries`  
- `lease_expire_takeover`  
- During rolling releases, failovers should come from **Unload**, not **crash**

## 8. What designs can “solve” this — layered options

Set expectations first: **a single-writer model cannot deliver “process already dead, yet client synchronous calls still 100% succeed with zero retries.”**  
Industry practice (Pulsar / Kafka) is usually: **compress the window + turn failures into automatically retryable delay**, so the business sees a “blip” rather than an “outage.”

### 8.1 Option comparison

| Option | How far it solves | Cost | Fits this architecture? |
|---|---|---|---|
| **A. Graceful Drain/Unload** | Planned restart ≈ business-transparent | Release process must be disciplined | **Must do** |
| **B. Proxy + SDK auto-retry + idempotency** | Window becomes delay; M2 covers same-Owner retry; cross-crash dedupe is M3 | SDK/idempotency | **Must do (production)** |
| **C. Faster failure detection** (φ/heartbeat/Renew lag; **need not wait full TTL**) | Shorten T0→T3; warm Standby Promote depends on this | False failover risk; needs jitter suppression | **Must do (accept with warm standby)** |
| **D. Bound Recover cost** (periodic roll; limit OPEN tail) | Shorten T4; OPEN size cap defaults to 100000 entries ([41](./41-trim.md)) | Slightly more Meta writes on roll | **Should do** |
| **E. Warm Standby (hot standby Broker)** | Greatly shorten T4–T5 (state pre-warmed) | ~2× memory/connections; soft state sync needed | **Must do (M3)** |
| **F. Read/write split: Follower read-only** | Consume may continue on crash; produce still has a window | Reads may be slightly stale; complex | **Evolution track (M3+)** |
| **G. Multi-active write / Leaderless (e.g. S3 as primary store)** | Closer to any-node accept write | Latency↑ or order/conflict model changes a lot | **Mutually exclusive with current ledger single-writer; not adopted** |

### 8.2 Delivery combo (already decided for this project)

```text
【Phase 1 · M1–M2 · align with Pulsar】
  A Graceful Drain/Unload (planned restart)
  B Proxy + SDK auto-retry + produce idempotency
  C Reasonable lease / failure detection
  D Periodic roll; bound Recover tail

【Phase 2 · M3 · must do】
  E Warm Standby (hot bundles) → [16-warm-standby.md](./16-warm-standby.md)
  F Follower read-only (may evolve on the same track as Standby)

【Model boundary】
  G Multi-active write / Leaderless — not adopted (mutually exclusive with ledger approach)
```

**Principle: do not open Phase 2 before Phase 1 meets the bar; Phase 2 remains in overall delivery, not a cut.**

### 8.3 Option E: Warm Standby

Full design: **[16-warm-standby.md](./16-warm-standby.md)** (sync whitelist, SoftStateStream, Promote+Fence, Cursor calibration, phases and acceptance).

Key points: Primary pushes soft state → Standby pre-warms; on crash, Promote + **Fence still required** + short-path Recover; without Standby, fall back to cold failover.

### 8.4 How to talk to the business

| Wording | Honest? |
|---|---|
| “When Broker dies, the client errors for a while” | Yes, if SDK does not retry |
| “We guarantee zero business failures on crash failover” | Dishonest under single writer |
| “Rolling upgrades are business-transparent; crash recovers via retries; window is observable and compressible” | **The target to align on** |

## 9. Conclusion

1. **The concern is correct**: during crash failover that bundle **does briefly fail/retry**.  
2. **The architecture still holds**: the cost buys ordered writes, dual-primary prevention, and scale-out without moving data.  
3. **Good design does not pretend zero window**; it: makes A+B+C+D solid, then uses **E warm standby** to compress the crash window to very small.  
4. Truly wanting “any-node write, crash with zero client failure” means a **G-class model**, a separate project from the current BK-style ledger + owner approach.
