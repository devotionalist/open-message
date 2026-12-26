# Client / Proxy binary protocol (decided skeleton)

> Language: [中文](../develop/design/21-wire-protocol.md) | **English**

Companion chapters: [08-client-backpressure.md](./08-client-backpressure.md), [14-proxy.md](./14-proxy.md).  
Goal: unlock M2 real SDK + Proxy; semantics consistent with architecture §19.

## 0. Why this is sound

| Q | A |
|---|---|
| Problem | Without stable frame format SDK/Proxy cannot parallelize; errors not retry-classified |
| Choice | Custom `OM` frame + multiplexed requestId; error-code table with retry classification |
| Rejected | Reuse Pulsar binary directly (ecosystem lock-in); Admin on hot-path frames |
| Cost | Custom protocol cost; from M2 skeleton must fill encoding details |
| Acceptance | 21 §10; capture shows magic OM |

## 1. Transport

| Item | Convention |
|---|---|
| Carrier | TCP; production may use TLS (Proxy terminate or passthrough) |
| Endianness | Network byte order (big-endian) for most fields; except Protobuf body |
| Multiplex | **Single connection, many requestId**; responses carry same requestId. Push `Message` carries `consumerId`; the Client delivers it to the matching Consumer |
| Heartbeat | `Ping` / `Pong` (idle timeout configurable, default 30s) |

Proxy and Broker use the **same frame format**; Proxy keeps requestId on forward, may rewrite Broker-address-class fields.

## 2. Frame layout

```text
+--------+--------+-----------+------------+----------------+
| magic  | ver    | total_len | header_len | header | payload |
| 2B     | 1B     | 4B        | 2B         | var    | var     |
+--------+--------+-----------+------------+----------------+

magic     = 0x4F4D  ('O''M')
ver       = 1
total_len = byte count from header through frame end (excludes magic/ver/total_len themselves, 7 bytes)
header    = Protobuf `CommandHeader` (below)
payload   = optional; Send/Message carry the **business body** (raw bytes). The message header lives in the JSON body, not inside payload
```

```text
CommandHeader {
  type:        enum      // Connect, Send, ...
  request_id:  uint64    // 0 means unassociated (e.g. heartbeat)
  correlation: uint64    // optional, Client-side tracing
  broker_err:  ErrorCode // on response
}
```

`type` decides whether there is a further **command body Protobuf** (immediately after header; length included in header or oneof nested in Header extension).  
Impl convention: **Header Protobuf is self-describing**; `header_len` covers all command metadata; `payload` is message body only.

## 3. Commands and direction

| type | Direction | body highlights | payload |
|---|---|---|---|
| Connect / Connected | C↔B | protocol_version, client_version, auth_token? | — |
| Ping / Pong | Bidirectional | — | — |
| Lookup / LookupResponse | C↔B | topic → broker_url, error | — |
| Producer / ProducerSuccess | C↔B | topic, producer_name, epoch?, enable_idempotency?; optional `requireExisting` | — |
| Send / SendReceipt / SendError | C↔B | producer_id, sequence_id; optional message header `partitionKey` / `orderingKey` / `properties`; Receipt: ledger_id, entry_id, sequence_id | message body |
| BatchSend / BatchSendReceipt / BatchSendError | C↔B | producer_id; each `messages[]` item carries its own header + `payloadLen`; `results[]` | N bodies concatenated in order |
| Subscribe / SubscribeSuccess | C↔B | topic, sub, mode(Exclusive\|Failover\|Shared\|Key_Shared), earliest/latest; optional `requireExisting` | — |
| Flow | C→B | consumer_id, permits | — |
| Message | B→C | consumer_id, ledger_id, entry_id, redelivery; packed entries also carry `numMessages` and optional `ackSet`; singles echo the message header | single: business body; packed: ledger `OMB1`/`OMB2` bytes |
| Ack / AckResponse | C↔B | cumulative or individual positions | — |
| Nack | C→B | consumerId + ledgerId/entryId + optional redelivery | Redelivery queue; Broker does **not** write DLQ |
| CloseProducer / CloseConsumer | C→B | producerId / consumerId | Reply CloseProducerSuccess / CloseConsumerSuccess; missing id still succeeds (idempotent) |
| GetLastMessageId | C↔B | topic / producer scope | — |

Admin / Standby **do not** use this frame: see [25](./25-admin-api.md), [26](./26-standby-wire.md).

## 4. Command body highlights (deeper)

### 4.1 Connect

```text
Connect {
  protocol_version: uint32
  client_version:   string
  auth_token?:      bytes
  proxy_to_broker?: string   // optional when Proxy passthrough
}
Connected {
  protocol_version: uint32
  max_message_size: uint32
  server_version:   string
}
```

### 4.2 Producer / Send (idempotency fields)

```text
Producer {
  topic, producer_name
  producer_id:     uint64      // **Client-generated, unique within the connection** (Pulsar-aligned); `0` → Broker assigns; duplicate on same conn → ProducerBusy; Success echoes
  enable_idempotency: bool     // true requires non-empty producer_name
  initial_sequence_id?: uint64
  require_existing?: bool      // true: missing topic → TopicNotFound; do not auto-create
}
Send {
  producer_id, sequence_id
  partitionKey?: string
  orderingKey?: string
  properties?: map<string,string>
  num_messages?: uint32        // in-entry multi-message pack (M3; distinct from BatchSend)
}
SendReceipt {
  producer_id, sequence_id
  ledger_id, entry_id
}

// Client-coalesced send: one frame, N business messages → one ledger entry.
BatchSend {
  producer_id
  partitionKey?: string        // optional; Proxy may route the whole batch when all keys match
  messages: [ {
    sequence_id, payload_len
    partitionKey?, orderingKey?, properties?
  } ]   // N≥1; frame payload = bodies concatenated in order
}
// header_len is u16. messages[] with properties can exceed 65535 JSON bytes:
// then the header body keeps only producer_id + messagesInPayload=true,
// and payload = meta_len(u32 BE) | messages[] JSON | concatenated bodies.
// Broker / SDK must parse both shapes. Proxy rewrites producerId and may read
// messages[].partitionKey for routing; it does **not** parse business bodies.
BatchSendReceipt {
  producer_id
  results: [ { sequence_id, ledger_id, entry_id, batch_index } ]  // same lid/eid + batchIndex 0..N-1
}
// header_len is u16 (≤65535). Large N (e.g. 1000) makes results[] too big for the header:
// then the header body keeps only producer_id and the results JSON array rides in the frame payload.
// Client: use header.body.results when present; otherwise parse payload as the results array.
BatchSendError {
  producer_id, sequence_id, code, message
  results: [ ... ]                             // usually empty on failure (whole entry not committed)
}
```

**BatchSend semantics**: Broker encodes N messages into **one** ledger payload (see “In-ledger payload” below), **one** Append; occupies **1** pipeline permit; failure retries the whole entry (no durable prefix). `results[]` share `(ledgerId, entryId)` with `batchIndex` `0..N-1`. Idempotency: if any seq hits, all must hit the same `(ledger, entry)`, else `InvalidFrame`; the **first-write message header** stays with that MessageID and a resend does not overwrite it.

**Consume (Pulsar-aligned)**: the Broker delivers a packed entry as **one** `Message`: payload is the stored `OMB1`/`OMB2` bytes, body carries `numMessages`; redelivery may include `ackSet` (already-acked `batchIndex` values) and the client skips those indexes. The SDK unpacks locally; applications still `Receive` one business message at a time. A single-message entry (raw / `OMH1`) is still delivered as one unpacked `Message` (header on the body). Flow permits are charged by **unpacked message count**. Shared / Key_Shared Ack packed messages by `batchIndex`; the cursor advances that entry only after every index is acked. SDK default **groups** Acks for 100 ms or 1000 messages (Pulsar `acknowledgmentGroupTime` / `maxAcknowledgmentGroupSize`). Proxy rewrites consumerId and copies the packed payload; it does not unpack or parse business bodies. Orthogonal to `Send.num_messages`.

**Why results may ride in payload**: `header_len` is u16, so a full `results[]` for N=1000 (each item carrying lid/eid/batchIndex) exceeds 65535 and the Broker cannot write the receipt; producers wait forever. Small batches keep results in the header; only the overflow path puts the same JSON array in the payload. Rejected: widening `header_len` to u32 (breaks the current frame layout) and dropping per-item lid/eid (changes the decided schema). Cost: clients must accept both receipt placements. Acceptance: N=32 still uses the header; N=1000 receipts encode and stress receives BatchSendReceipt.

**Rejected**: BatchSend → N×Append (message QPS barely rose; see 37).

**In-ledger payload**:

| Shape | When written | Layout |
|---|---|---|
| Raw bytes | Single message and empty header | Business payload only (legacy Client / legacy entry) |
| `OMB1` | N≥2 and **every** header empty | `magic=OMB1` \| `num` \| repeated `len\|bytes` (legacy packed) |
| `OMH1` | Single message with a non-empty header | `magic=OMH1` \| `header_len(u32)` \| header JSON \| `payload_len(u32)` \| payload |
| `OMB2` | N≥2 and any header non-empty | `magic=OMB2` \| `num` \| repeated `header_len\|header JSON\|payload_len\|payload` |

Header JSON contains `partitionKey` / `orderingKey` / `properties` / `publishTimeMs` (omit defaults). The Broker stamps `publishTimeMs` at Produce, so new writes usually use `OMH1`/`OMB2`. Consume must recognize all four shapes; unknown magic is treated as raw bytes. Redelivery and DLQ **keep** the original header and payload.

### 4.2.1 Message header and properties (decided)

A business message = **message header + payload**. Frame `request_id` only correlates this-hop RPC; it is **not** the message header.

| Field | Rule |
|---|---|
| `partitionKey` | Optional; Proxy partition routing key; persisted with the message and delivered on `Message` |
| `orderingKey` | Optional; Key_Shared sticky key; if absent, fall back to `partitionKey`, then payload hash |
| `properties` | Optional `map<string,string>`; app tags / trace pass-through |
| `publishTimeMs` | Unix millis stamped by the Broker at Produce; used for TTL. A client-supplied value is overwritten. Legacy entries without this field never expire |
| Limits | ≤64 keys; key ≤256 bytes; value ≤1024 bytes; UTF-8 key+value total ≤8192 bytes; routing key ≤1024 bytes |
| Platform prefix | Keys may use `om.` (e.g. `om.traceparent`); no other namespace is reserved in this land |
| Invalid / oversize | `InvalidFrame` |
| Metrics | Prometheus **must not** use property values as labels; logs may name keys and **must not** log payload |
| Consume filter | This land is persist + full-path pass-through; filter-by-property is out of scope |

**Path**: SDK writes → Proxy rewrites only topic / producerId / consumerId and **copies** the header → Broker stores with the ledger entry → `Message` delivers the same header.

**Why this is sound**

1. **Problem**: Traffic tags, traces, and tenant ids stuffed into payload force private encodings on consume and DLQ; a `partitionKey` used only for this-hop routing is lost on redelivery.  
2. **Choice**: Keep header separate from payload, persist it, and pass it end to end.  
3. **Rejected**: Putting identifiers only on frame `request_id` (hop-local, not durable); self-describing payload only (Broker/Proxy/DLQ cannot deliver a uniform header).  
4. **Cost**: Larger header JSON and ledger envelopes; must stay compatible with header-less legacy entries.  
5. **Acceptance**: Send with properties → consume `Message` returns them; BatchSend keeps per-message headers; after Proxy forward the Broker still sees properties; DLQ / redelivery keep the header.

Duplicate `sequence_id` behavior: [23-producer-idempotency.md](./23-producer-idempotency.md).

### 4.3 Subscribe / Flow / Ack

```text
Subscribe {
  topic, subscription
  mode: Exclusive | Failover | Shared | Key_Shared
  initial_position: Earliest | Latest
  consumer_id              // **Client-generated, unique within the connection** (Pulsar-aligned); `0` → Broker assigns; duplicate → ConsumerBusy
  consumer_name?
  key_shared_policy?: { sticky | auto_split, hash_ranges? }
  require_existing?: bool      // true: missing topic → TopicNotFound; do not auto-create
}
Flow { consumer_id, permits }          // incremental permits; see 08
Ack {
  consumer_id
  cumulative?: Position
  individual?: Position[]              // M3 Shared; packed entries need batchIndex or ackSet
}
Position { ledger_id, entry_id, batch_index?, ackSet?: uint32[] }
Nack { consumer_id, ledger_id, entry_id, batch_index?, redelivery? }
```

`requireExisting` defaults to `false`: ordinary produce/subscribe may still create a topic on first use. Client DLQ must set `true` so the DLQ path cannot auto-create. The Broker does **not** write DLQ on Nack overflow; `Message.redelivery` is the authoritative count.

Dispatch semantics authority: [18-dispatch-modes.md](./18-dispatch-modes.md).

## 5. Error codes (ErrorCode)

| Code | Retryable | Notes |
|---|---|---|
| OK | — | |
| NotOwner | Yes | Lookup first |
| Fenced | Yes | Treat like NotOwner for writes |
| Timeout / Unavailable | Yes | Backoff; Send uncertain → depends on idempotency |
| QuotaExceeded | Policy-dependent | Often backoff |
| AuthFailed | No | |
| TopicNotFound | No | topic does not exist when `requireExisting=true` |
| InvalidFrame / UnsupportedVersion | No | Upgrade or disconnect |
| ProducerBusy / ConsumerBusy | Exclusive subscription conflict: **retryable** (sticky reconnect after prior consumer releases); same-connection duplicate id: pick another id | Dispatcher keys by per-connection Consumer object — **not** cluster-unique consumerId |
| ProducerFenced | No / reconnect | Same-name idempotent Producer replaced (if enabled) |
| ChecksumError | No | payload checksum failed |

## 6. Version negotiation

1. Client `Connect.protocol_version` = max version supported.  
2. Server `Connected.protocol_version` = min(client, server).  
3. If Client minimum required > Server → disconnect with UnsupportedVersion.  
4. Frame `ver` matches Connect negotiated version; unknown type → UnsupportedVersion.

## 7. Size and limits

| Item | Default (configurable) |
|---|---|
| Per-frame `total_len` cap | Align with `max_message_size` + header (e.g. 5MiB) |
| `header_len` | `u16`; JSON header ≤65535 bytes; oversized BatchSendReceipt `results[]` move to payload; oversized BatchSend `messages[]` likewise move to payload (`messagesInPayload`) |
| Message-header properties | ≤64 keys; key≤256B; value≤1KiB; total≤8KiB; oversize → `InvalidFrame` |
| Max pending Send per connection | Align with Client pending queue |
| Idle timeout | 30s without Ping/traffic → disconnect |

Over limit: `InvalidFrame` or disconnect, anti-explosion.

## 8. Proxy behavior

- Inbound frame validate magic/ver/length cap (anti-explosion).  
- Lookup may be done by Proxy or passthrough; cache owner, see [14](./14-proxy.md).  
- Forward Send/Message **without parsing business payload** (except optional rate-limit stats).  
- Copy the message header (`partitionKey` / `orderingKey` / `properties`); rewrite only topic / `producerId` / `consumerId`. BatchSend may read `messages[]` (including descriptors spilled to payload) for the routing key.  
- Upstream `NotOwner` → Proxy may clear cache, re-Lookup and retry (bounded), or return error to Client.  
- **Does not** rewrite `sequence_id` / `request_id`.

## 9. Phases

| Phase | Deliverable |
|---|---|
| M1 | In-process API equivalent semantics; frames optional |
| M2 | This frame format + one-language SDK + Proxy forward + idempotency fields |
| M3 | Compression, in-entry batch, chunk, auth extensions; Key_Shared policy body |
| M2+ | **BatchSend** (client coalesce, many messages → one entry) wire decided; SDK default linger **10 ms**, max **1000** messages, max **128 KiB** |

## 10. Acceptance

1. Capture shows magic `OM`, matching requestId.  
2. Old Client to new Server: negotiation failure → clean disconnect.  
3. After Proxy kills connection, Client reconnect Lookup recovers.  
4. Same sequence_id resend (idempotency on) → same MessageID Receipt.  
5. Send / BatchSend headers and properties persist through Proxy and come back on the unpacked consume message; legacy header-less entries deliver empty headers. A packed BatchSend is one wire `Message` (`numMessages` + `OMB1`/`OMB2`); the SDK splits it into N business messages.  
