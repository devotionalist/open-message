# Broker lifecycle detail chapter (load · serve · unload · self-heal)

> Language: [中文](../develop/design/09-broker-lifecycle.md) | **English**

Principles: [00-principles.md](./00-principles.md). Related: [05-routing-bundle.md](./05-routing-bundle.md), [06-fencing-consistency.md](./06-fencing-consistency.md).

## 1. Why this is sound

Broker is a stateless serving layer, but still has a **runtime lifecycle**. It must be defined clearly, otherwise:

- unclean unload → dual-primary window;  
- accept writes mid-load → data fork;  
- unordered crash recovery → long unavailability.

## 2. Broker process states

```text
Starting → Registered → Serving → Draining → Stopped
               ↑            |
               +-- heartbeat renew --+
```

- **Registered**: write NodeStore (address, capacity labels, isolation groups).  
- **Serving**: may accept Lookup; serve data plane for held bundles.  
- **Draining**: reject new Acquire; Unload all bundles; finish before stopping heartbeat.

## 3. Bundle / Topic lifecycle

```text
Bundle:  Unowned → Acquiring → Owned → Unloading → Unowned
Topic:   Closed → Loading → Ready → Fenced → Closed
```

### 3.1 Acquire + Load (continue serving)

1. `TryAcquire(bundle)` succeeds → get epoch.  
2. Lazy-Load **accessed** topics in that bundle (not load all at once).  
3. Load topic: read LedgerIndex → if open ledger then Fence+Recover → open new ledger → attach chain → load cursors → Ready.  
4. **Reject Produce before Ready** (Lookup may already point here while briefly unwritable — acceptable).

### 3.2 While serving

- Renew bundle lease.  
- Produce/Consume/Ack.  
- Roll ledgers, flush cursor.  

### 3.3 Unload (graceful)

1. Mark bundle Unloading; reject new Producers.  
2. Wait for in-flight Send to complete or timeout-cancel.  
3. Per topic: stop dispatch → Close or Fence+Recover chain tail → flush cursor.  
4. `Unload` CAS release.  
5. Drop in-memory runtime / cache.  

### 3.4 Crash

- No graceful path; depend on lease expiry + another Acquire + Recover ([06](./06-fencing-consistency.md)).

## 4. Failure and self-healing

| Failure | Self-heal |
|---|---|
| Crash mid-Load | lease expires; new primary Recover again; possible orphan ledger → GC |
| Unload stuck | timeout force Fence+release; or wait lease expiry |
| Renew fails | `CasRejected` (lost epoch / lost owner) unloads immediately. Transient Meta errors keep serving until 2/3 of the lease TTL since the last successful renew, then unload; do not write with an expired epoch |
| Topic hot-spot OOM | unload that topic/bundle; backpressure Client; alert to add partitions |
| Registry briefly invisible | keep serving locally until lease risk point; must not write forever without renew |

## 5. Scale-out

- Horizontal add Broker: Register → migrate bundles.  
- Scale-in: Drain → Stop; ensure all bundles held by others.  
- Rolling upgrade: Drain one by one; unrelated to `lostBookieRecoveryDelay` (that is bookie); Broker side uses lease and Unload.

## 6. Invariants

1. Serving write requests must hold a valid epoch.  
2. After Unload completes, this process must not successfully Append ledgers under that bundle again.  
3. Must not return successful Receipt for a topic before Load completes.  

## 7. Phases

- M1: single process, two logical brokers test Acquire/Unload/Recover.  
- M2: real multi-process + heartbeat + Drain.  
- M2: semi-auto LoadManager + density cap (see [05](./05-routing-bundle.md) §6).  
- M3: auto split / balance.
