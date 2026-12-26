# Subscription and Cursor detail chapter

> Language: [中文](../develop/design/04-cursor-subscription.md) | **English**

Parent doc: §15. Principles: [00-principles.md](./00-principles.md).  
**Dispatch modes / Dispatcher** (Exclusive·Failover·Shared·Key_Shared): [18-dispatch-modes.md](./18-dispatch-modes.md).

## 1. Why this is sound

- Cursor externalized → Broker crash does not lose consume position (foundation for self-healing).  
- M1 only Exclusive + Cumulative → simple state machine, easier to prove correct.  
- Reserve `individualAcks` → Shared later without changing the storage model.  
- Persist decoupled from message QPS → Meta can scale and is not blown up by acks.

## 2. Data model

```text
Subscription {
  topic, name, type: Exclusive|Failover|Shared|KeyShared,
  createdAt
}

Cursor {
  topic, subscription,
  markDelete: Position{ledgerId, entryId},  // prefix confirmed
  individualAcks: AckSet,                  // M1 empty; sparse bitmap/ranges
  version,
  lastPersistAt
}

Position total order: (ledgerId, entryId) by LedgerIndex chain order + entryId
```

AckSet evolution (M3): persist per **user ledger** (avoid single-value blow-up); periodically merge contiguous prefixes into markDelete.

## 3. Happy path

### 3.1 Exclusive + Cumulative (M1)

1. Subscribe → if no cursor, initial `markDelete = latest LAC` (or earliest).  
2. Dispatcher reads from the position after markDelete.  
3. AckCumulative(pos): CAS allows only forward movement.  
4. Persist may be coalesced: advance in memory first; each subscription flushes Meta at most once per `OM_CURSOR_FLUSH_MS` (default 1000ms).

### 3.2 Failover (M2)

- Multiple Consumers on the same sub; Broker picks active (connect order/priority).  
- Active dies → another instance takes over; still one cursor.  
- ackTimeout: after unacked timeout, replay in order from the cumulative mark to the current active; do not switch standby ([18](./18-dispatch-modes.md)).

### 3.3 Shared / Key_Shared (M3)

- Multi-consumer dispatch; individual ack; same key ordered (Key_Shared).  
- Packed entries are individually acked by `batchIndex`; the `(ledgerId, entryId)` enters `individualAcks` only after every index is acked. Partial acks stay in Broker memory; a crash redelivers the whole entry at-least-once.  
- Producers on Key_Shared must use key-based batching or disable batching.  
- Routing, redelivery, key-migration fencing: [18-dispatch-modes.md](./18-dispatch-modes.md).

## 4. Failure and self-healing

| Failure | Self-heal |
|---|---|
| Broker crash | new owner reads CursorStore; at-least-once delivery after markDelete |
| Crash before flush | at most redo the “memory-acked not flushed” range → at-least-once |
| CAS conflict | re-read; take the larger position (cumulative is monotonic) |
| Consumer dies | Exclusive: wait reconnect; Failover: switch active; unacked redelivered |
| Cursor hole blow-up (M3) | split by ledger; over quota reject individual / alert |
| All subscriptions past a ledger | Trim task Delete CLOSED ledger + update Index |

**Forbidden**: memory-only cursor with no persistence → cannot self-heal.

## 5. Scale-out

- Cursor sharded by `topic`; add Meta shards → concurrent acks across topics ↑.  
- Multiple subs on same topic share a shard: eases trim scanning all cursors for that topic.  
- Partitioned topic: each partition has its own cursor namespace → consume parallelism rises with partition count.

## 6. Backlog / deletion

- Backlog ≈ max gap from each cursor to LAC.  
- Delete ledger only when all cursor.markDelete have passed **and** retention has expired. Owner scheduling: [41](./41-trim.md).  
- TTL: expired messages may force logical confirmation forward. The Broker stamps `publishTimeMs` on the ledger message header at Produce. Before delivery, if every message in an entry is older than namespace `ttlMs`, the Dispatcher skips delivery and force-Acks (individual for Shared, cumulative otherwise). The trim scan advances each durable cursor on a loaded topic by at most 64 expired entries per tick. Legacy entries without a timestamp never expire. Unloaded topics expire only after the next load.

## 7. Invariants

1. markDelete is monotonic and never moves backward.  
2. Delivery position is after markDelete.  
3. Persistent-cursor loss window only causes duplicates, not cross-subscription anomalies beyond “confirmed-then-deleted becomes invisible to another sub”.  
4. **Shared (M3)**: `CasAdvance` markDelete **must not skip** holes still present in `individualAcks`; Meta persistence must **atomically** include `{markDelete, individualAcks}`. Unload **must** flush the full CursorValue. Violation allows trim to permanently drop unacked messages.  

## 8. Phases

- M1: Exclusive + Cumulative + coalesced flush.  
- M2: Failover + ack timeout.  
- M3: Shared/Key_Shared + individual + per-ledger ack storage.

### 8.1 Implementation status

- `ensure_cursor` + Subscribe `seed_read_head(markDelete)`; `initialPosition` Earliest|Latest. Earliest must **re-read** the Index ledger chain and then take the head `(first, -1)`; a local cache that is missing a predecessor must not be used as the chain head.
- Ack → CursorFlusher persist rate-limit per subscription (default once per 1000ms; 50ms scan; at most 1024 dirty subs per scan; default concurrency 64; `OM_CURSOR_FLUSH_*`). Cursor CAS grows with active subscription count, not linearly with Ack QPS. Unload/Drain/trim `flush_now` ignores the rate limit.  
- In each coalesce window, cumulative + individual for the same `(topic, sub)` use **one primary cursor CAS** via `cas_flush_acks`; split-write/delete `cur/…/{sub}/l/{ledgerId}` only for **dirty ledgers** (M3). On CAS / transport failure the same job is **requeued** for the next tick; a deleted cursor makes `cas_flush` return Ok and must not recreate the key. Persist uses the ManagedLedger in-memory `ledger_ids` when the Owner has loaded the topic; per-ledger last/closed come from the LedgerMeta process cache.  
- Shared: `cas_advance` / `cas_flush_acks` **must not skip** individual holes. Contiguous prefixes merge into `markDelete`; after a **CLOSED** ledger is fully confirmed (OL Meta; `IN_RECOVERY` is not CLOSED) and the mark has reached a successfully read `lastEntryId`, compact follows Index **chain order** onto the next ledger. A `lastEntryId` query error must not jump. Empty CLOSED (`lastEntryId=-1`) may jump only when the mark is `-1` and entry 0 is confirmed absent; a readable entry 0, or a read error that does not confirm absence, must not jump.  
- Durable `individualAcks` are per-ledger inclusive ranges `[{ledgerId, ranges:[[start,end],…]}]`; reads still accept the legacy `[{ledgerId, entryId},…]` list and rewrite it on the next compact / flush.  
- Subscribe and the trim scan run `cas_compact_cursor` on existing cursors (merge + rewrite encoding).  
- CloseConsumer / disconnect **keeps** the durable cursor so the same subscription name can reconnect. Explicit delete: `DELETE .../topics/{topic}/subscriptions/{sub}` (`omctl topics delete-subscription`) stops the local dispatcher and deletes the main cursor plus `/l/` split keys.  
- Topic delete (including force) also deletes every `cur/` key for that physical topic so a recreate with the same name does not inherit a stale mark.  
- Wire `Nack` → redelivery queue; Broker increments and returns `redelivery`, and does **not** write `{topic}-dlq` on overflow. Client-side DLQ: [18 §5.1](./18-dispatch-modes.md).
