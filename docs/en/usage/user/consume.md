# Consume messages

> Language: [中文](../../../zh/usage/user/consume.md) | **English**

## 1. Basic model

| Concept | Meaning |
|---|---|
| Topic | One logical log (may be multi-shard/partition) |
| Subscription | One consumption progress; **multiple subscriptions each get the full stream** (pub-sub) |
| Consumer | A connection on a subscription |
| Cursor | That subscription’s position (cluster-side); you advance it via Ack |

```text
Subscribe(topic, subscription, mode, initialPosition)
→ Flow(permits)          # tell Broker how many it may push
← Message …
→ Ack / Flow again
```

With no `Flow` (permits=0) the Broker **will not** push messages. The SDK per-consumer receive queue defaults to **1000** (Pulsar `receiverQueueSize`); after processing, refill Flow from the queue watermark.

A delivered business `Message` returns that message’s **header** (`partitionKey` / `orderingKey` / `properties`) and payload. Legacy messages sent without a header have empty fields. Redelivery and DLQ keep the original header. Filter-by-property is **not** in this land.

A packed entry written by BatchSend is pushed to the SDK as **one** wire `Message`. The SDK unpacks locally; your `Receive` is still one business message at a time. Acks are grouped by default: wait up to **100 ms** or **1000** messages before sending to the Broker (Pulsar-aligned). Shared / Key_Shared Ack packed messages by `batchIndex`.

## 2. How to pick among four modes

| Mode | Consumers | Order | Ack | Typical use |
|---|---|---|---|---|
| **Exclusive** | Exactly 1 | Global order within partition | Cumulative | Single-active pipeline |
| **Failover** | Many; only active receives | Same as Exclusive | Cumulative | Ordered + consumer HA |
| **Shared** | Many; competing | **No** global order | **Must** individual | Work queue, scale consumers |
| **Key_Shared** | Many; sticky by key | **Same key ordered** | individual (per impl) | Parallel by user/order while keeping order |

Selection pitfalls:

- Want “multi-instance HA and global order” → Failover, not Shared.  
- Using Shared but sending cumulative Ack → wrong; will lose or stall the cursor.  
- Multi-subscription ≠ Shared; that is multiple groups each getting the full stream.

## 3. Initial position

| initialPosition | Behavior |
|---|---|
| Latest | Start from new messages after subscription create (common) |
| Earliest | Start from the earliest retained message |

Whether an existing subscription’s start can be changed: follow SDK/release notes.

## 4. Ack and redelivery

| Action | Notes |
|---|---|
| Ack | Processing done; cursor may advance / record in individual set |
| Disconnect without Ack | Message may redeliver to another consumer (Shared) or same cursor (Exclusive/Failover) |
| Nack | Broker redelivery queue; increments `redelivery`; **keeps redelivering by default** |
| ackTimeout | Still unacked after Broker `OM_ACK_TIMEOUT_MS`: Shared / Key_Shared redeliver that entry; Exclusive / Failover replay in order from the cumulative mark to the same consumer or current active. Timeout is not a successful Ack |

## 4.1 Dead-letter queue (DLQ)

DLQ is **off by default**. When enabled, the SDK writes the original header and payload to a DLQ topic that already exists once `redelivery` is **greater than** `maxRedeliverCount` (default 16), then Acks the original subscription so consume can continue.

Prerequisites:

1. Ops **creates** the DLQ topic first (for example `omctl topics create tenant/ns/topic-dlq`; enabling DLQ does not auto-create it).  
2. Subscribe opts in and configures `dlqTopic` and `dlqSubscription`.  
3. The SDK first Subscribes that DLQ topic + subscription (to pin a cursor), then Subscribes the original topic.  
4. The app starts a separate Consumer on the same `dlqSubscription` to consume and Ack DLQ messages.

Unprocessed DLQ messages stay on the DLQ subscription backlog and are not trimmed until Acked. With DLQ off, Nack more than 16 times still redelivers.

**Ack durability**: Broker confirms in memory first, then coalesces CursorStore writes per subscription (about 1s by default). Crash before flush may redeliver → **at-least-once**. Unload/Drain force-flush.

**Multiple subscriptions**: each group gets the full log with an independent cursor; Exclusive busy is per subscription.

Disconnecting a consumer does **not** delete the durable cursor. Ops removes an abandoned subscription with `omctl topics delete-subscription {topic} {sub}`; otherwise that cursor keeps blocking ledger trim.

When namespace `ttlMs` has elapsed and the message carries `publishTimeMs`, the Broker may skip delivery and advance that subscription's confirmation. Legacy messages without a timestamp never expire.

**at-least-once**: business handling must tolerate duplicates, or rely on produce idempotency + business dedupe keys.

## 5. Failover notes

- Only active receives; standby is connected but does not receive.  
- After active disconnects, auto-switch to next priority consumer; brief empty window possible.  
- Unacked messages redeliver to the new active.

## 6. Key_Shared notes

- Same key sticks to the same consumer (policy: sticky / auto_split, per SDK).  
- Consumer add/remove may rebalance key ranges; brief duplication or delay possible during rebalance.  
- Sticky key prefers `orderingKey`, then `partitionKey`; if both are empty, hash the payload (legacy messages).

## 7. Partitioned topics (SDK)

Apps **must** go via Proxy: `Subscribe` the logical name; multi-partition subscribe, Flow split, and Ack routing are handled by Proxy ([14](../../develop/design/14-proxy.md)). Each partition has its own cursor; Exclusive means one active consumer **per partition**. No global order across partitions.

## 8. Multiple consumers on one Client

One Client session may call `Subscribe` more than once (different topics or subscriptions). Each subscribe gets its own `consumerId`; the SDK delivers each push to the matching Consumer using `Message.consumerId`. Each Producer remains bound to one logical topic.

Call `Consumer.Close` when finished: the SDK sends `CloseConsumer` so an Exclusive subscription can be attached again. Closing the Client TCP also releases consumers on that connection.

After a disconnect the SDK reconnects to the original Proxy, re-Subscribes with the original `consumerId`, and re-issues previously accumulated Flow.

## 9. Next steps

Errors and failover → [errors-and-retries.md](./errors-and-retries.md)  
Duplication/loss bounds → [delivery-semantics.md](./delivery-semantics.md)
