# Consume dispatch design: common message dispatch modes

> Language: [中文](../develop/design/18-dispatch-modes.md) | **English**

Principles: [00-principles.md](./00-principles.md). Cursor detail: [04-cursor-subscription.md](./04-cursor-subscription.md). Backpressure: [08-client-backpressure.md](./08-client-backpressure.md).

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Business needs pub-sub / queue / active-standby / key-ordered, but not four storage copies |
| Choice | Same ManagedLedger + multi subscription + Dispatcher four modes |
| Rejected | One message copy per mode; Shared using cumulative to skip holes |
| Cost | Shared/Key_Shared implementation and position complexity (M3) |
| Acceptance | Chapter 18 per-mode tables; Shared Cas bans jumping individualAcks holes |

## 1. Goals

On **one log (ManagedLedger)** support industry-common dispatch modes, rather than storing a separate message copy per mode:

| Business wording | Mechanism here |
|---|---|
| Pub-sub (each subscription group gets full stream) | Same topic **multiple subscriptions**, each with independent cursor |
| Point-to-point / competing queue | **Shared** subscription: multiple Consumers race one cursor |
| Single-consumer exclusive | **Exclusive** |
| Active-standby consume | **Failover** |
| Key-ordered parallel | **Key_Shared** |
| Global order within partition | Single partition + Exclusive/Failover; or Key_Shared single key |

**Decided**: all four subscription types are first-class; implementation is phased, but the **Dispatcher architecture is designed for four modes**, avoiding a rewrite when Shared arrives.

## 2. Architecture overview

```mermaid
flowchart TB
  ML[ManagedLedger_log]
  subgraph subA [Subscription_A]
    CA[Cursor_A]
    DA[Dispatcher_A]
    C1[Consumer]
  end
  subgraph subB [Subscription_B_Shared]
    CB[Cursor_B]
    DB[Dispatcher_B]
    C2[Consumer]
    C3[Consumer]
  end
  ML --> CA
  ML --> CB
  CA --> DA --> C1
  CB --> DB
  DB --> C2
  DB --> C3
```

- **Topic / Partition**: one log.  
- **Subscription**: one consume semantics + **one authoritative Cursor** (Metadata).  
- **Dispatcher**: Owner Broker in-memory component; by type, dispatches entries to Consumers attached to that sub.  
- **Consumer**: connection + `Flow(permits)` backpressure.

## 3. Four modes in detail

### 3.1 Exclusive

| Item | Convention |
|---|---|
| Consumer count | Exactly 1; second Subscribe → reject |
| Order | Global log order delivery for that partition |
| Ack | **Cumulative** (individual may be implemented as cumulative to latest position) |
| Position | Single cursor; markDelete advances |
| Failure | Consumer disconnect → wait reconnect; Broker failover → new owner resumes from CursorStore |
| ackTimeout | Unacked past `OM_ACK_TIMEOUT_MS`: stop pushing, redeliver **in order** from the cumulative mark to the **same** consumer; no new Flow required; not an Ack |

Use: strict single-active processing, simple pipelines.

### 3.2 Failover

| Item | Convention |
|---|---|
| Consumer count | ≥1; only **active** receives; others standby |
| Active election | Connect order / explicit priority (smaller preferred); Owner maintains in memory |
| Order | Same as Exclusive (global order) |
| Ack | Cumulative |
| Failure | Active disconnect → pick next standby; resume same cursor; unacked redelivered |
| ackTimeout | Same as Exclusive: ordered redelivery to the **current active**; processing timeout does **not** switch standby |

Use: ordered + consume-side HA.

```mermaid
stateDiagram-v2
  [*] --> NoConsumer
  NoConsumer --> ActiveAssigned: first_or_highest_priority
  ActiveAssigned --> ActiveAssigned: standby_join
  ActiveAssigned --> FailoverSwitch: active_disconnect
  FailoverSwitch --> ActiveAssigned: pick_next
```

### 3.3 Shared (shared / competing queue)

| Item | Convention |
|---|---|
| Consumer count | ≥1, all may receive |
| Dispatch policy | Default **round-robin** (respect each Consumer’s permits); optional fewest-unacked first |
| Order | **No global order**; each message to only one Consumer |
| Ack | **Individual** (required); cumulative banned |
| Position | Single cursor: `markDelete` + `individualAcks` holes; contiguous prefix merge |
| Redelivery | Nack / ackTimeout → may go to **another** Consumer (whole packed entry; `ackSet` skips already-acked indexes) |
| Failure | Consumer disconnect → its unacked enter pending redelivery queue |

Use: task queues, horizontal consume scale-out.

```mermaid
sequenceDiagram
  participant D as Dispatcher_Shared
  participant C1 as Consumer1
  participant C2 as Consumer2
  participant Cur as Cursor

  D->>C1: Message(id=10) permits
  D->>C2: Message(id=11)
  C1->>D: Ack(10)
  D->>Cur: individualAck(10) then maybe advance markDelete
  C2->>D: Nack(11)
  D->>C1: Redeliver(11)
```

### 3.4 Key_Shared (sticky by Key)

| Item | Convention |
|---|---|
| Consumer count | ≥1 |
| Routing | `hash(orderingKey or partitionKey) → consumer` (consistent hash or ranges); if both keys are empty, fall back to `hash(payload)` |
| Order | **Same key ordered**; across keys may parallel |
| Ack | Individual |
| Produce constraint | **Ban default unordered batch**; must disable batch or use **KEY_BASED batching** |
| Rebalance | Consumer add/remove → some keys migrate; during migration that key **pauses delivery** until old Consumer unacked clear or timeout (prevent dual-delivery disorder) |

Use: ordered by user/order ID while needing parallelism.

```mermaid
flowchart LR
  E[Entry_with_key] --> H[hash_key]
  H --> R[key_range_table]
  R --> C1[Consumer1]
  R --> C2[Consumer2]
```

## 4. Dispatcher internal structure

```text
Dispatcher {
  subscriptionName, mode
  consumers: map[consumerId]→{ permits, inflight, priority, assignedKeyRanges? }
  cursor: CursorHandle          // authoritative flush via CursorStore
  readPos: Position             // next to read
  redelivery: Queue/PriorityQ   // Shared/KeyShared nack/timeout
  keyRouter: KeySharedRouter?   // Key_Shared only
}
```

### 4.1 Unified scheduling loop (conceptual)

```text
loop:
  if redelivery not empty: prefer redelivery (respect mode routing)
  else if any consumer has permits:
    read batch from ManagedLedger at readPos (≤ LAC)
    for each entry:
      target = selectConsumer(mode, entry)
      if target == nil: break or skip (Key_Shared blocked key)
      send if target.permits > 0 else hold
      target.permits--; target.inflight++
      readPos++
  block on Flow / Ack / attach
```

### 4.2 selectConsumer

| mode | Rule |
|---|---|
| Exclusive | Sole consumer |
| Failover | active consumer |
| Shared | round-robin among permits>0 |
| Key_Shared | router(key); if key in migration block set, do not deliver |

## 5. Ack / redelivery / dead letter (cross-mode)

| Mechanism | Exclusive/Failover | Shared / Key_Shared |
|---|---|---|
| Cumulative ack | Supported | **Banned** |
| Individual ack | Optional (impl may only cumulative) | **Required** |
| Nack | May disorder (use carefully in ordered modes) | Enters redelivery |
| ackTimeout | Ordered replay from the cumulative mark to the same consumer / current active; **not** an Ack; timeout does **not** switch Failover | Per-entry redelivery; may go to another Consumer |
| DLQ / Retry letter | **Off by default**. When the consumer enables DLQ, the **client SDK** writes the original message to a pre-created DLQ topic after `maxRedeliverCount`, then Acks the original subscription. The Broker does **not** auto-create a DLQ topic and does **not** write dead letters on Nack overflow | Same |

### 5.1 Client-side DLQ (decided)

| Item | Rule |
|---|---|
| Default | **Off**. Without DLQ, Nack / ackTimeout **keep redelivering** |
| Enable | Consumer opts in and must configure an **existing** `dlqTopic` and `dlqSubscription` |
| Topic create | DLQ topic **must already exist** (ops/Admin). Subscribe / Producer use `requireExisting=true`; missing topic → `TopicNotFound`. DLQ must **not** auto-create the topic |
| Subscribe DLQ | On enable, the SDK **must** Subscribe `dlqTopic` + `dlqSubscription` (Earliest) so a durable cursor exists, then may Close that pin consumer. Business later consumes and Acks with the same subscription |
| Who writes DLQ | **Client SDK** (Pulsar-aligned): when `Message.redelivery > maxRedeliverCount`, an internal Producer writes original header+payload to `dlqTopic`; on success Ack the original; on failure **do not Ack** |
| Limit | When enabled, `maxRedeliverCount` defaults to **16**. Broker increments `redelivery` on each Nack/ackTimeout and returns it on `Message` |
| Broker | Does **not** write `{topic}-dlq` and does **not** drop or stop delivery after overflow |

Unprocessed DLQ messages stay on the DLQ topic subscription backlog; those ledgers cannot trim until that cursor passes them. With no subscriber, OM trim **keeps** the data (unlike Pulsar, which may drop unsubscribed DLQ data).

**Why this is sound**

1. **Problem**: A poison message that redelivers forever stalls ordered subscriptions or repeatedly occupies Shared consumers; a Broker default `{topic}-dlq` is ambiguous when the topic is missing or unsubscribed, and it couples “fail then retry” to dead-lettering.  
2. **Choice**: Off by default; when on, the client writes a pre-created DLQ topic and first subscribes so a cursor remains.  
3. **Rejected**: Broker auto-write of `{topic}-dlq` on Nack overflow; guessing a default topic name when none is configured.  
4. **Cost**: Apps must create the DLQ topic, enable the SDK switch, and consume DLQ separately; SDKs must intercept overflow.  
5. **Acceptance**: With DLQ off, Nack more than 16 times still redelivers; enabled but DLQ topic missing → Subscribe/Producer `TopicNotFound`; with topic+subscription ready, overflow appears on DLQ and the original subscription continues.

**Cursor flush**: under Shared, individual is more frequent → **coalesced writes + AckSet split by ledger** (prevent Meta bloat); see 04 / PIP-81 ideas.
**Hole safety (decided)**: markDelete advances only to “individual contiguous prefix”; Meta Cas rejects hole jumps; see [04](./04-cursor-subscription.md) §7.4.

## 6. Mapping to “common modes”

| User expectation | Suggested config |
|---|---|
| Broadcast to multiple business groups | Multiple subscription names (each chooses Exclusive/Failover/Shared) |
| Load balance within one group | One subscription + Shared |
| Active-standby within one group | Failover |
| Strict global order | Single partition + Exclusive/Failover; disable unordered batch |
| Order by user | Key_Shared + orderingKey; produce KEY_BASED batch |
| Multi-partition throughput scale | Partitioned topic; independent Dispatcher per partition |

## 7. Failures and self-heal

| Failure | Behavior |
|---|---|
| Consumer disconnect (Shared) | Unacked → redelivery to others |
| Consumer disconnect (Key_Shared) | Its key ranges reassigned; wait unacked or timeout first |
| Active disconnect (Failover) | Switch standby, same cursor |
| ackTimeout (Exclusive / Failover) | Ordered replay from the cumulative mark to the same consumer / current active; do not switch standby |
| Broker ownership change | New owner rebuilds Dispatcher; restore from CursorStore; all inflight redelivered (at-least-once) |
| Slow consumer | permits=0 no more dispatch; Shared does not affect others |

## 8. Scale-out

- **Add Consumer (Shared/Key_Shared)**: instant rebalance; throughput↑.  
- **Add partitions**: logical parallelism↑; orthogonal to subscription mode.  
- **Add Broker**: entire Dispatcher memory state moves with bundle; cursor stays in Meta.

## 9. Implementation phases (aligned with overall plan)

| Phase | Dispatch capability |
|---|---|
| **M1** | Exclusive + Cumulative + permits |
| **M2** | Failover + Nack/ackTimeout + **client-side DLQ (off by default)**; SDK retry |
| **M3** | **Shared + Key_Shared** + full individual ack + key migration block |

All four modes are **fully delivered**; M1/M2 Dispatcher reserves `mode` and fills by milestone; not removed from scope.

### 9.1 Implementation notes (Broker)

- Dispatcher delivers a packed entry as **one** `Message` (payload=`OMB1`/`OMB2`); the client unpacks. Permits are charged by unpacked count. Shared Acks packed messages by `batchIndex`; the entry leaves pending only after every index is acked.
- Dispatcher prefetch of managed-ledger entries is bounded (default 500 entries / 5 MiB, `OM_DISPATCH_PREFETCH` / `OM_DISPATCH_PREFETCH_BYTES`). Reads consult the broker-wide EntryCache first (`OM_ENTRY_CACHE_BYTES`, default 64 MiB); a miss uses async `ReadEntries` range reads. Subscriptions on the same topic share the cache so they do not repeat Bookie reads. Each range window is capped by remaining prefetch bytes and a 3 MiB RPC budget so one call cannot pull 500 large entries into a Bookie / gRPC frame; a range failure falls back to single `ReadEntry`.
- Append write-throughs the EntryCache after Qa. The cache is not durable authority; trim/delete drops that ledger's keys.
- Consume-path E=1 hints read the ManagedLedger in-memory `e1_wait` cache and do not `get_index` every fill. OPEN-ledger `lastEntryId` uses writer LAC when it is `>= 0` and there is no hole, skipping the OL Meta get.
- **ackTimeout** (`OM_ACK_TIMEOUT_MS`, default 30000; `0` disables): Shared / Key_Shared redeliver a timed-out unacked entry; Exclusive / Failover rewind the read head to the in-memory cumulative mark and replay in log order to the same consumer or current active. Ordered replay does not require a new Flow (the first delivery already consumed permits). Timeout is not an ack; Failover does not switch on processing timeout. If the Shared / Key_Shared redelivery `ReadEntry` fails, the entry stays pending so the next sweep retries; the unacked position must not be dropped.
- Dispatcher prefetch: a `lastEntryId` query error stops the fill and must not treat the ledger as empty and jump to a successor. Empty (`last=-1`) may advance only when OL reports CLOSED and entry 0 is confirmed absent; a readable entry 0, or a read error that does not confirm absence (quorum / transport failure), stops the fill and must not skip. `OPEN` / `IN_RECOVERY` wait for Recover or a new append.
- OL reads use async `read_entries_async` / `read_entry_async` (same path as `append_entry_async`); the consume hot path must not `spawn_blocking` a sync read. Consumer connections coalesce Message frames with `OM_CONSUME_WRITE_BATCH` (default 32).
- Wire `Nack` → dispatcher redelivery queue; mode conflict → `IncompatibleSubscriptionMode`.
- DLQ: the Broker only increments and returns `redelivery`; writing the DLQ and Acking the original is done by an SDK that enabled DLQ. See §5.1.

## 10. Invariants

1. Under the same subscription, successful delivery semantics for the same MessageID: Shared/Key_Shared may redeliver before ack; after ack, no further delivery (happy path).  
2. Multiple subscriptions do not affect each other’s cursors.  
3. Key_Shared: same key is not concurrently delivered to two Consumers (dual delivery banned outside migration block period).  
4. Dispatch does not write message bodies; only writes CursorStore (coalesced).  

## 11. Acceptance

1. Two subscriptions consume concurrently with independent positions.  
2. Shared with three Consumers: no duplicate successful ack; kill one, unacked received by another.  
3. Failover: kill active, standby resumes in order.  
4. Key_Shared: same-key order; after scaling Consumers, no parallel dual processing of same key (block effective).  
5. After ownership change, no loss of confirmed prefix; unacked duplicates allowed.  
