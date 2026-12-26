//! OM wire framing compatible with Go `internal/wire` and official SDKs.
//!
//! On-wire layout (big-endian):
//! `magic(u16) | version(u8) | total_len(u32) | header_len(u16) | header_json | payload`.
//! `total_len` covers `header_len` + header JSON + payload (not the 7-byte prefix).

pub mod message;
pub mod runtime;

pub use message::{
    batch_send_request_parts, batch_send_route_key, is_packed_batch_payload, pack_stored_entry,
    parse_batch_send_frame, unpack_stored_entry, MessageHeader, StoredMessage,
    ENTRY_BATCH_HEADER_MAGIC, ENTRY_HEADER_MAGIC, MAX_PROPERTIES_BYTES, MAX_PROPERTY_KEYS,
    MAX_PROPERTY_KEY_BYTES, MAX_PROPERTY_VALUE_BYTES, MAX_ROUTING_KEY_BYTES,
};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::io;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Frame magic: ASCII `"OM"` (`0x4F4D`).
pub const MAGIC: u16 = 0x4F4D;
/// Current wire protocol version byte.
pub const VERSION: u8 = 1;
/// Max JSON header bytes: on-wire `header_len` is a `u16`.
pub const HEADER_JSON_MAX: usize = 0xffff;

/// On-wire `Header.type` string values (JSON `"type"` field).
///
/// Keep these as `&'static str` so match arms and wire JSON stay aligned with
/// Go `internal/wire` and official SDKs.
pub mod types {
    pub const CONNECT: &str = "Connect";
    pub const CONNECTED: &str = "Connected";
    pub const PING: &str = "Ping";
    pub const PONG: &str = "Pong";
    pub const LOOKUP: &str = "Lookup";
    pub const LOOKUP_RESPONSE: &str = "LookupResponse";
    pub const PRODUCER: &str = "Producer";
    pub const PRODUCER_SUCCESS: &str = "ProducerSuccess";
    pub const SEND: &str = "Send";
    pub const SEND_RECEIPT: &str = "SendReceipt";
    pub const SEND_ERROR: &str = "SendError";
    /// Client-coalesced multi-message send; Broker packs into **one** ledger entry.
    pub const BATCH_SEND: &str = "BatchSend";
    pub const BATCH_SEND_RECEIPT: &str = "BatchSendReceipt";
    pub const BATCH_SEND_ERROR: &str = "BatchSendError";
    pub const SUBSCRIBE: &str = "Subscribe";
    pub const SUBSCRIBE_SUCCESS: &str = "SubscribeSuccess";
    pub const FLOW: &str = "Flow";
    pub const ACK: &str = "Ack";
    pub const ACK_CUMULATIVE: &str = "AckCumulative";
    pub const ACK_RESPONSE: &str = "AckResponse";
    pub const NACK: &str = "Nack";
    pub const MESSAGE: &str = "Message";
    pub const CLOSE_PRODUCER: &str = "CloseProducer";
    pub const CLOSE_CONSUMER: &str = "CloseConsumer";
    pub const CLOSE_PRODUCER_SUCCESS: &str = "CloseProducerSuccess";
    pub const CLOSE_CONSUMER_SUCCESS: &str = "CloseConsumerSuccess";
}

/// On-wire `Header.broker_err` / body `code` string values.
pub mod err {
    pub const OK: &str = "OK";
    pub const NOT_OWNER: &str = "NotOwner";
    pub const FENCED: &str = "Fenced";
    pub const TIMEOUT: &str = "Timeout";
    pub const UNAVAILABLE: &str = "Unavailable";
    pub const QUOTA_EXCEEDED: &str = "QuotaExceeded";
    pub const AUTH_FAILED: &str = "AuthFailed";
    pub const CONSUMER_BUSY: &str = "ConsumerBusy";
    pub const PRODUCER_BUSY: &str = "ProducerBusy";
    pub const INVALID_FRAME: &str = "InvalidFrame";
    pub const UNSUPPORTED_VERSION: &str = "UnsupportedVersion";
    /// Subscribe mode does not match the existing subscription.
    pub const INCOMPATIBLE_SUBSCRIPTION_MODE: &str = "IncompatibleSubscriptionMode";
    /// Topic does not exist and the caller set `requireExisting`.
    pub const TOPIC_NOT_FOUND: &str = "TopicNotFound";
}

/// Shared process environment variable names used by clients / proxy / tools.
pub mod env {
    pub const SERVICE_URL: &str = "OM_SERVICE_URL";
    pub const BROKER: &str = "BROKER";
    pub const TOPIC: &str = "OM_TOPIC";
    pub const AUTH_TOKEN: &str = "OM_AUTH_TOKEN";
    pub const SEND_PIPELINE: &str = "OM_SEND_PIPELINE";
    /// Client BatchSend linger window in milliseconds (`0` = no auto-batch / flush immediately).
    pub const BATCH_LINGER_MS: &str = "OM_BATCH_LINGER_MS";
    /// Max messages per BatchSend frame (Pulsar default 1000 when batching).
    pub const BATCH_MAX_MESSAGES: &str = "OM_BATCH_MAX_MESSAGES";
    /// Max total payload bytes per BatchSend frame (Pulsar default 128 KiB when batching).
    pub const BATCH_MAX_BYTES: &str = "OM_BATCH_MAX_BYTES";
    pub const LISTEN_ADDR: &str = "LISTEN_ADDR";
    /// Proxy (or Broker) address returned to clients in Lookup `brokerUrl`.
    /// When unset, Proxy falls back to the bound listen address (often `0.0.0.0:port`).
    pub const ADVERTISE_ADDR: &str = "ADVERTISE_ADDR";
    pub const DEFAULT_BROKER: &str = "DEFAULT_BROKER";
    /// Seconds between Proxy Broker-roster refresh passes (design/14 §6.1; default 5).
    /// Watch pings still trigger immediate refresh when Oxia is configured.
    pub const BROKER_REFRESH_SECS: &str = "OM_BROKER_REFRESH_SECS";
    /// Broker Admin HTTP port when deriving from OM advertise `host:6650` (default 8080).
    pub const ADMIN_PORT: &str = "OM_ADMIN_PORT";
    /// Prometheus HTTP listen (`host:port` or `:port`; empty disables). Shared name for Proxy and Broker.
    pub const METRICS_ADDR: &str = "OM_METRICS_ADDR";
    /// Shared Bearer token for Broker Admin (same value as Broker `AUTH_TOKEN`).
    pub const AUTH_TOKEN_LEGACY: &str = "AUTH_TOKEN";
    /// OM Meta Oxia address for NodeStore watch (design/14 §6.1; optional).
    pub const OXIA_ADDR: &str = "OXIA_ADDR";
    /// OM Meta Oxia key prefix (default `/om/`).
    pub const OXIA_PREFIX: &str = "OXIA_PREFIX";
}

/// Subscribe `mode` string values (design 18 / 21).
pub mod modes {
    pub const EXCLUSIVE: &str = "Exclusive";
    pub const FAILOVER: &str = "Failover";
    pub const SHARED: &str = "Shared";
    pub const KEY_SHARED: &str = "Key_Shared";
}

/// Default wire-body values when the client omits an optional field.
pub mod defaults {
    /// Subscribe body `subscription` when absent.
    pub const SUBSCRIPTION: &str = "sub";
    /// Connected body `serverVersion`.
    pub const SERVER_VERSION: &str = "open-message/0.1-rust";
    /// Client DLQ `maxRedeliverCount` when the consumer enables DLQ and omits the limit.
    pub const MAX_REDELIVER_COUNT: u32 = 16;
    /// Client BatchSend linger window default, in milliseconds.
    pub const BATCH_LINGER_MS: u64 = 10;
    /// Pulsar `batchingMaxMessages` default.
    pub const BATCH_MAX_MESSAGES: u64 = 1000;
    /// Pulsar `batchingMaxBytes` default (128 KiB).
    pub const BATCH_MAX_BYTES: u64 = 128 * 1024;
    /// Pulsar `receiverQueueSize` default.
    pub const RECEIVER_QUEUE_SIZE: usize = 1000;
    /// Pulsar `acknowledgmentGroupTime` default, in milliseconds.
    pub const ACK_GROUP_TIME_MS: u64 = 100;
    /// Pulsar `maxAcknowledgmentGroupSize` default.
    pub const ACK_GROUP_MAX_MESSAGES: usize = 1000;
}

/// Platform property keys written by the SDK when copying a message onto a DLQ topic.
pub mod dlq_props {
    /// Original topic FQN (`tenant/ns/topic`).
    pub const ORIGIN_TOPIC: &str = "om.originTopic";
    /// Original MessageID as `{ledgerId}:{entryId}` or `{ledgerId}:{entryId}:{batchIndex}`.
    pub const ORIGIN_MESSAGE_ID: &str = "om.originMessageId";
}

/// Local client/proxy failure messages reused across bins (not wire `broker_err` codes).
pub mod client_msg {
    pub const AUTH_FAILED: &str = "auth failed";
    pub const OWNER_AUTH_FAILED: &str = "owner auth failed";
    pub const FIRST_FRAME_MUST_BE_CONNECT: &str = "first frame must be Connect";
}

/// On-wire JSON body field names (camelCase, matching SDKs / design 21).
///
/// Use with `body.get(fields::TOPIC)` and `json!({ (fields::TOPIC): topic })`.
pub mod fields {
    pub const AUTH_TOKEN: &str = "authToken";
    pub const PROTOCOL_VERSION: &str = "protocolVersion";
    pub const CLIENT_VERSION: &str = "clientVersion";
    pub const MAX_MESSAGE_SIZE: &str = "maxMessageSize";
    pub const SERVER_VERSION: &str = "serverVersion";
    pub const TOPIC: &str = "topic";
    pub const BROKER_URL: &str = "brokerUrl";
    /// Optional Send / BatchSend per-message routing key (Proxy: `FNV-1a32(key) % N`).
    pub const PARTITION_KEY: &str = "partitionKey";
    /// Optional Key_Shared sticky key; persisted on the message header.
    pub const ORDERING_KEY: &str = "orderingKey";
    /// Optional `map<string,string>` message properties (design 21 §4.2.1).
    pub const PROPERTIES: &str = "properties";
    /// Broker-stamped publish time in unix milliseconds (namespace TTL).
    pub const PUBLISH_TIME_MS: &str = "publishTimeMs";
    /// BatchSend: `messages[]` JSON rides in the payload prefix when the header would overflow.
    pub const MESSAGES_IN_PAYLOAD: &str = "messagesInPayload";
    pub const PRODUCER_NAME: &str = "producerName";
    pub const ENABLE_IDEMPOTENCY: &str = "enableIdempotency";
    pub const PRODUCER_ID: &str = "producerId";
    pub const SEQUENCE_ID: &str = "sequenceId";
    pub const LEDGER_ID: &str = "ledgerId";
    pub const ENTRY_ID: &str = "entryId";
    /// BatchSend / BatchSendReceipt: array of per-message descriptors or results.
    pub const MESSAGES: &str = "messages";
    /// BatchSendReceipt / Error: array of `{sequenceId, ledgerId, entryId}` for succeeded prefix.
    pub const RESULTS: &str = "results";
    /// Per-message payload byte length inside BatchSend `messages[]`.
    pub const PAYLOAD_LEN: &str = "payloadLen";
    /// MessageID / receipt / Message body: index within a packed entry (`0..N-1`).
    pub const BATCH_INDEX: &str = "batchIndex";
    /// Packed `Message` / Ack: already-acked `batchIndex` values the client must skip.
    pub const ACK_SET: &str = "ackSet";
    /// Optional Send body: in-entry message count (M3; orthogonal to BatchSend).
    /// Packed consume `Message`: number of business messages inside the payload.
    pub const NUM_MESSAGES: &str = "numMessages";
    pub const SUBSCRIPTION: &str = "subscription";
    pub const MODE: &str = "mode";
    pub const CONSUMER_ID: &str = "consumerId";
    pub const PRIORITY: &str = "priority";
    pub const KEY_RANGES: &str = "keyRanges";
    pub const FROM: &str = "from";
    pub const TO: &str = "to";
    pub const PERMITS: &str = "permits";
    pub const CUMULATIVE: &str = "cumulative";
    pub const INDIVIDUAL: &str = "individual";
    pub const INITIAL_POSITION: &str = "initialPosition";
    pub const CODE: &str = "code";
    pub const MESSAGE: &str = "message";
    pub const REDELIVERY: &str = "redelivery";
    /// When true, Producer / Subscribe fail with `TopicNotFound` if the topic index is missing.
    pub const REQUIRE_EXISTING: &str = "requireExisting";
}

/// Subscribe `initialPosition` string values (design 04 / 21).
pub mod initial_position {
    pub const EARLIEST: &str = "Earliest";
    pub const LATEST: &str = "Latest";
}

/// Framing / I/O errors.
#[derive(Debug, Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("invalid frame: {0}")]
    Invalid(String),
}

pub type Result<T> = std::result::Result<T, Error>;

/// JSON control header carried in every frame.
///
/// Serialized with camelCase field names; the message kind is the JSON key
/// `"type"` (Rust field `type_`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Header {
    /// Message / RPC type name (e.g. `"Connect"`, `"Send"`).
    #[serde(rename = "type")]
    pub type_: String,
    /// Client-assigned request id for matching responses.
    pub request_id: u64,
    /// Optional correlation id linking related frames.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation: Option<u64>,
    /// Broker error code when the response indicates failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker_err: Option<String>,
    /// Optional structured body (metadata) alongside the binary payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
}

/// Decoded frame: JSON [`Header`] plus opaque binary payload.
#[derive(Debug, Clone)]
pub struct Frame {
    pub header: Header,
    pub payload: Bytes,
}

/// Parsed frame plus original on-wire bytes (for proxy passthrough).
#[derive(Debug, Clone)]
pub struct RawFrame {
    pub header: Header,
    pub payload: Bytes,
    /// Exact bytes read from the stream, including the 7-byte prefix.
    pub raw: Bytes,
}

/// Whether a broker error code is safe for client retry / failover.
///
/// Steps: match `code` against the fixed retryable set
/// ([`err::NOT_OWNER`], [`err::FENCED`], [`err::TIMEOUT`], [`err::UNAVAILABLE`],
/// [`err::QUOTA_EXCEEDED`], [`err::CONSUMER_BUSY`]).
///
/// `ConsumerBusy` is retryable so Exclusive sticky reconnect can wait out a
/// briefly-lingering prior consumer after owner failover.
pub fn retryable(code: &str) -> bool {
    matches!(
        code,
        err::NOT_OWNER
            | err::FENCED
            | err::TIMEOUT
            | err::UNAVAILABLE
            | err::QUOTA_EXCEEDED
            | err::CONSUMER_BUSY
    )
}

/// Encode `header` + `payload` into a complete on-wire frame buffer.
///
/// Steps:
/// 1. Serialize `header` to JSON; reject if header length exceeds `u16::MAX`.
/// 2. Compute `total_len = 2 + header_len + payload_len` (covers header_len field + body).
/// 3. Emit big-endian `MAGIC | VERSION | total_len | header_len | header_json | payload`.
///
/// Failure: JSON serialize → `Invalid`; oversized header → `Invalid("header too large")`.
pub fn encode(header: &Header, payload: &[u8]) -> Result<Vec<u8>> {
    let hb = serde_json::to_vec(header).map_err(|e| Error::Invalid(e.to_string()))?;
    if hb.len() > HEADER_JSON_MAX {
        return Err(Error::Invalid("header too large".into()));
    }
    let total = 2 + hb.len() + payload.len();
    let mut out = Vec::with_capacity(7 + total);
    out.extend_from_slice(&MAGIC.to_be_bytes());
    out.push(VERSION);
    out.extend_from_slice(&(total as u32).to_be_bytes());
    out.extend_from_slice(&(hb.len() as u16).to_be_bytes());
    out.extend_from_slice(&hb);
    out.extend_from_slice(payload);
    Ok(out)
}

/// Encode and write one frame to an async writer.
///
/// Steps:
/// 1. [`encode`] header + payload into a contiguous buffer.
/// 2. [`write_raw`] the buffer (no flush).
pub async fn write_frame<W: AsyncWrite + Unpin>(
    w: &mut W,
    header: &Header,
    payload: &[u8],
) -> Result<()> {
    let buf = encode(header, payload)?;
    write_raw(w, &buf).await
}

/// Write already-encoded frame bytes without flushing.
///
/// Steps: `write_all(raw)` on the async writer; map I/O errors to [`Error::Io`].
///
/// Note: no per-frame flush — TCP_NODELAY callers still get low latency from small writes.
pub async fn write_raw<W: AsyncWrite + Unpin>(w: &mut W, raw: &[u8]) -> Result<()> {
    // No per-frame flush: TCP_NODELAY callers still get low latency from small writes.
    w.write_all(raw).await.map_err(Into::into)
}

/// Read and decode one frame, discarding the original wire bytes.
///
/// Steps:
/// 1. [`read_raw_frame`] for header, payload, and raw bytes.
/// 2. Drop `raw`; return [`Frame`] `{ header, payload }`.
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> Result<Frame> {
    let RawFrame {
        header, payload, ..
    } = read_raw_frame(r).await?;
    Ok(Frame { header, payload })
}

/// Read one frame and retain the original wire bytes for proxy forwarding.
///
/// Steps:
/// 1. Read 7-byte prefix; validate `MAGIC` and `VERSION`.
/// 2. Parse `total_len` (must be in `[2, 8MiB]`); read exactly that many body bytes.
/// 3. Parse `header_len`, JSON-decode header, split payload; concatenate prefix+body into `raw`.
///
/// Failure: short read → `Io`; bad magic/version/lengths/JSON → `Invalid`.
/// Invariant: `raw` is the exact on-wire bytes (prefix + body) for passthrough.
pub async fn read_raw_frame<R: AsyncRead + Unpin>(r: &mut R) -> Result<RawFrame> {
    let mut pref = [0u8; 7];
    r.read_exact(&mut pref).await?;
    let magic = u16::from_be_bytes([pref[0], pref[1]]);
    if magic != MAGIC {
        return Err(Error::Invalid("bad magic".into()));
    }
    if pref[2] != VERSION {
        return Err(Error::Invalid("bad version".into()));
    }
    let total = u32::from_be_bytes([pref[3], pref[4], pref[5], pref[6]]) as usize;
    if total < 2 || total > 8 << 20 {
        return Err(Error::Invalid("bad total_len".into()));
    }
    let mut body = vec![0u8; total];
    r.read_exact(&mut body).await?;
    let hlen = u16::from_be_bytes([body[0], body[1]]) as usize;
    if hlen + 2 > body.len() {
        return Err(Error::Invalid("bad header_len".into()));
    }
    let header: Header =
        serde_json::from_slice(&body[2..2 + hlen]).map_err(|e| Error::Invalid(e.to_string()))?;
    let body = Bytes::from(body);
    let payload = body.slice(2 + hlen..);
    let mut raw = Vec::with_capacity(7 + total);
    raw.extend_from_slice(&pref);
    raw.extend_from_slice(&body);
    Ok(RawFrame {
        header,
        payload,
        raw: Bytes::from(raw),
    })
}

/// One message slot inside a [`types::BATCH_SEND`] header `messages[]` array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchSendItem {
    pub sequence_id: u64,
    pub payload_len: u32,
    /// Per-message durable header (`partitionKey` / `orderingKey` / `properties`).
    pub header: MessageHeader,
}

impl Default for BatchSendItem {
    fn default() -> Self {
        Self {
            sequence_id: 0,
            payload_len: 0,
            header: MessageHeader::default(),
        }
    }
}

/// Concatenate message bodies for a BatchSend frame payload.
///
/// Steps: append each slice in order into one buffer (lengths live in the header).
pub fn pack_batch_payload(parts: &[&[u8]]) -> Vec<u8> {
    let total: usize = parts.iter().map(|p| p.len()).sum();
    let mut out = Vec::with_capacity(total);
    for p in parts {
        out.extend_from_slice(p);
    }
    out
}

/// Split a BatchSend payload using `payload_len` from each [`BatchSendItem`].
///
/// Steps:
/// 1. For each item, take the next `payload_len` bytes from `payload`.
/// 2. If lengths overrun or leave trailing bytes, return [`Error::Invalid`].
///
/// Returns one [`Bytes`] per item (same order as `items`).
///
/// Each part is a `copy_from_slice` of the concatenated buffer. Callers that
/// already hold the frame payload as [`Bytes`] should prefer [`unpack_batch_bytes`].
pub fn unpack_batch_payload(payload: &[u8], items: &[BatchSendItem]) -> Result<Vec<Bytes>> {
    unpack_batch_slices(payload.len(), items, |off, end| {
        Bytes::copy_from_slice(&payload[off..end])
    })
}

/// Split a BatchSend payload into [`Bytes`] slices that share `payload`.
///
/// Steps: same length checks as [`unpack_batch_payload`]; each part is a cheap
/// [`Bytes::slice`] of `payload`.
pub fn unpack_batch_bytes(payload: &Bytes, items: &[BatchSendItem]) -> Result<Vec<Bytes>> {
    unpack_batch_slices(payload.len(), items, |off, end| payload.slice(off..end))
}

/// Walk `items` and cut `[off, end)` slices from a concatenated BatchSend buffer.
///
/// Steps:
/// 1. For each item, compute `end = off + payload_len`.
/// 2. Reject overflow, short buffers, and leftover trailing bytes.
/// 3. Push `take(off, end)` so callers can copy or slice the same ranges.
fn unpack_batch_slices(
    payload_len: usize,
    items: &[BatchSendItem],
    mut take: impl FnMut(usize, usize) -> Bytes,
) -> Result<Vec<Bytes>> {
    let mut off = 0usize;
    let mut out = Vec::with_capacity(items.len());
    for (i, it) in items.iter().enumerate() {
        let n = it.payload_len as usize;
        let end = off.checked_add(n).ok_or_else(|| {
            Error::Invalid(format!("batch payload overflow at message index {i}"))
        })?;
        if end > payload_len {
            return Err(Error::Invalid(format!(
                "batch payload short at message index {i}: need {end}, have {}",
                payload_len
            )));
        }
        out.push(take(off, end));
        off = end;
    }
    if off != payload_len {
        return Err(Error::Invalid(format!(
            "batch payload trailing {} bytes after {} messages",
            payload_len - off,
            items.len()
        )));
    }
    Ok(out)
}

/// Parse `messages[]` from a BatchSend body into [`BatchSendItem`]s.
///
/// Steps: require a non-empty JSON array; each element needs `sequenceId` and `payloadLen`;
/// optional per-message header fields are validated by [`MessageHeader::from_body`].
pub fn parse_batch_send_items(body: &Value) -> Result<Vec<BatchSendItem>> {
    let arr = body
        .get(fields::MESSAGES)
        .ok_or_else(|| Error::Invalid("BatchSend missing messages[]".into()))?;
    message::parse_messages_array(arr)
}

/// Build BatchSend `messages[]` JSON from sequence ids, lengths, and per-message headers.
pub fn batch_send_messages_json(items: &[BatchSendItem]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|it| {
                let mut obj = serde_json::Map::new();
                obj.insert(fields::SEQUENCE_ID.into(), json!(it.sequence_id));
                obj.insert(fields::PAYLOAD_LEN.into(), json!(it.payload_len));
                it.header.write_into(&mut obj);
                Value::Object(obj)
            })
            .collect(),
    )
}

/// Build a [`types::BATCH_SEND_RECEIPT`] header and payload that fit `header_len`.
///
/// Steps:
/// 1. Put `producerId` + `results` in the header body when the encoded header is
///    ≤ [`HEADER_JSON_MAX`].
/// 2. If that JSON would exceed the `u16` header cap (large N, e.g. 1000), keep
///    only `producerId` in the header and serialize the `results` array as the
///    frame payload (UTF-8 JSON).
///
/// Clients: read `results` from the header body when present; otherwise parse
/// the payload as the `results` JSON array. Proxy passthrough of raw bytes
/// stays valid either way.
///
/// Returns `Invalid` if header JSON still exceeds [`HEADER_JSON_MAX`] after the
/// overflow path, or if `results` is not an array.
pub fn batch_send_receipt_parts(
    request_id: u64,
    producer_id: u64,
    results: Value,
) -> Result<(Header, Vec<u8>)> {
    if !results.is_array() {
        return Err(Error::Invalid(
            "BatchSendReceipt results must be an array".into(),
        ));
    }
    let header_with_results = Header {
        type_: types::BATCH_SEND_RECEIPT.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body: Some(json!({
            (fields::PRODUCER_ID): producer_id,
            (fields::RESULTS): results.clone(),
        })),
    };
    let hb = serde_json::to_vec(&header_with_results).map_err(|e| Error::Invalid(e.to_string()))?;
    if hb.len() <= HEADER_JSON_MAX {
        return Ok((header_with_results, Vec::new()));
    }
    let payload = serde_json::to_vec(&results).map_err(|e| Error::Invalid(e.to_string()))?;
    let header = Header {
        type_: types::BATCH_SEND_RECEIPT.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body: Some(json!({
            (fields::PRODUCER_ID): producer_id,
        })),
    };
    let slim = serde_json::to_vec(&header).map_err(|e| Error::Invalid(e.to_string()))?;
    if slim.len() > HEADER_JSON_MAX {
        return Err(Error::Invalid("header too large".into()));
    }
    Ok((header, payload))
}

/// Read BatchSendReceipt `results[]` from the header body, or from payload JSON.
///
/// Steps:
/// 1. If `header.body.results` is an array, return it.
/// 2. Else if `payload` is non-empty, parse it as a JSON array.
/// 3. Else return `Invalid`.
pub fn batch_send_receipt_results(header: &Header, payload: &[u8]) -> Result<Value> {
    if let Some(arr) = header
        .body
        .as_ref()
        .and_then(|b| b.get(fields::RESULTS))
        .filter(|v| v.is_array())
    {
        return Ok(arr.clone());
    }
    if payload.is_empty() {
        return Err(Error::Invalid("BatchSendReceipt missing results".into()));
    }
    let v: Value = serde_json::from_slice(payload).map_err(|e| Error::Invalid(e.to_string()))?;
    if !v.is_array() {
        return Err(Error::Invalid(
            "BatchSendReceipt payload results must be an array".into(),
        ));
    }
    Ok(v)
}

/// Ledger payload magic for in-entry batch: ASCII `"OMB1"` as big-endian `u32`.
pub const ENTRY_BATCH_MAGIC: u32 = 0x4F4D_4231;

/// Pack N business message bodies into one ledger entry payload (`OMB1` framing).
///
/// Steps:
/// 1. Write magic [`ENTRY_BATCH_MAGIC`] and `num_messages` as big-endian `u32`.
/// 2. For each part, write `len` (`u32` BE) then the raw bytes.
///
/// Callers should use this only when `N ≥ 2`; a single message may stay raw for back-compat.
pub fn pack_entry_payload(parts: &[&[u8]]) -> Vec<u8> {
    let n = parts.len() as u32;
    let body: usize = parts.iter().map(|p| 4 + p.len()).sum();
    let mut out = Vec::with_capacity(8 + body);
    out.extend_from_slice(&ENTRY_BATCH_MAGIC.to_be_bytes());
    out.extend_from_slice(&n.to_be_bytes());
    for p in parts {
        let len = p.len() as u32;
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(p);
    }
    out
}

/// Read a big-endian `u32` starting at `off`, or `None` if the slice is too short.
fn be_u32_at(buf: &[u8], off: usize) -> Option<u32> {
    let bytes: [u8; 4] = buf.get(off..off + 4)?.try_into().ok()?;
    Some(u32::from_be_bytes(bytes))
}

/// Detect and unpack an in-entry batch ledger payload.
///
/// Steps:
/// 1. If shorter than 8 bytes or magic ≠ [`ENTRY_BATCH_MAGIC`], return `None` (legacy single message).
/// 2. Read `num_messages`; for each, read `len` + bytes; reject overrun / trailing bytes / empty N.
///
/// Returns `Some(messages)` in order, or `None` when the payload is not a packed entry.
pub fn try_unpack_entry_payload(payload: &[u8]) -> Result<Option<Vec<Vec<u8>>>> {
    if payload.len() < 8 {
        return Ok(None);
    }
    let magic = be_u32_at(payload, 0).expect("len >= 8");
    if magic != ENTRY_BATCH_MAGIC {
        return Ok(None);
    }
    let n = be_u32_at(payload, 4).expect("len >= 8") as usize;
    if n == 0 {
        return Err(Error::Invalid("entry batch num_messages is 0".into()));
    }
    let mut off = 8usize;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let Some(len) = be_u32_at(payload, off).map(|v| v as usize) else {
            return Err(Error::Invalid(format!(
                "entry batch short length header at message {i}"
            )));
        };
        off += 4;
        let end = off
            .checked_add(len)
            .ok_or_else(|| Error::Invalid(format!("entry batch overflow at message {i}")))?;
        if end > payload.len() {
            return Err(Error::Invalid(format!(
                "entry batch short body at message {i}: need {end}, have {}",
                payload.len()
            )));
        }
        out.push(payload[off..end].to_vec());
        off = end;
    }
    if off != payload.len() {
        return Err(Error::Invalid(format!(
            "entry batch trailing {} bytes after {n} messages",
            payload.len() - off
        )));
    }
    Ok(Some(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn roundtrip() {
        let h = Header {
            type_: types::CONNECT.into(),
            request_id: 1,
            correlation: None,
            broker_err: None,
            body: Some(json!({ (fields::PROTOCOL_VERSION): 1 })),
        };
        let buf = encode(&h, b"hi").unwrap();
        let mut cur = std::io::Cursor::new(buf);
        let fr = read_frame(&mut cur).await.unwrap();
        assert_eq!(fr.header.type_, types::CONNECT);
        assert_eq!(fr.payload.as_ref(), b"hi");
    }

    #[test]
    fn batch_payload_roundtrip() {
        let parts: &[&[u8]] = &[b"aa", b"bbbb", b""];
        let packed = pack_batch_payload(parts);
        let items: Vec<BatchSendItem> = parts
            .iter()
            .enumerate()
            .map(|(i, p)| BatchSendItem {
                sequence_id: i as u64 + 1,
                payload_len: p.len() as u32,
                header: MessageHeader::default(),
            })
            .collect();
        let body = json!({ (fields::MESSAGES): batch_send_messages_json(&items) });
        let parsed = parse_batch_send_items(&body).unwrap();
        assert_eq!(parsed, items);
        let unpacked = unpack_batch_payload(&packed, &parsed).unwrap();
        assert_eq!(
            unpacked,
            vec![
                Bytes::from_static(b"aa"),
                Bytes::from_static(b"bbbb"),
                Bytes::new()
            ]
        );
    }

    #[test]
    fn batch_receipt_keeps_small_results_in_header() {
        let results = json!([{
            (fields::SEQUENCE_ID): 1,
            (fields::LEDGER_ID): 9,
            (fields::ENTRY_ID): 3,
            (fields::BATCH_INDEX): 0,
        }]);
        let (h, payload) = batch_send_receipt_parts(7, 2, results.clone()).unwrap();
        assert!(payload.is_empty());
        assert_eq!(
            h.body.as_ref().unwrap().get(fields::RESULTS).unwrap(),
            &results
        );
        let parsed = batch_send_receipt_results(&h, &payload).unwrap();
        assert_eq!(parsed, results);
    }

    #[test]
    fn batch_receipt_moves_1000_results_to_payload() {
        let results = Value::Array(
            (0..1000)
                .map(|i| {
                    json!({
                        (fields::SEQUENCE_ID): i as u64 + 1,
                        (fields::LEDGER_ID): 5654,
                        (fields::ENTRY_ID): 100,
                        (fields::BATCH_INDEX): i,
                    })
                })
                .collect(),
        );
        let (h, payload) = batch_send_receipt_parts(11, 1, results.clone()).unwrap();
        assert!(!payload.is_empty());
        assert!(h.body.as_ref().unwrap().get(fields::RESULTS).is_none());
        encode(&h, &payload).unwrap();
        let parsed = batch_send_receipt_results(&h, &payload).unwrap();
        assert_eq!(parsed.as_array().unwrap().len(), 1000);
        assert_eq!(parsed, results);
    }

    #[test]
    fn batch_payload_rejects_trailing() {
        let items = vec![BatchSendItem {
            sequence_id: 1,
            payload_len: 1,
            header: MessageHeader::default(),
        }];
        let err = unpack_batch_payload(b"xy", &items).unwrap_err();
        assert!(matches!(err, Error::Invalid(_)));
    }

    #[test]
    fn entry_payload_roundtrip() {
        let parts: &[&[u8]] = &[b"aa", b"bbbb", b""];
        let packed = pack_entry_payload(parts);
        assert_eq!(
            u32::from_be_bytes([packed[0], packed[1], packed[2], packed[3]]),
            ENTRY_BATCH_MAGIC
        );
        let unpacked = try_unpack_entry_payload(&packed).unwrap().unwrap();
        assert_eq!(unpacked, vec![b"aa".to_vec(), b"bbbb".to_vec(), vec![]]);
    }

    #[test]
    fn entry_payload_legacy_raw_is_none() {
        assert!(try_unpack_entry_payload(b"hello").unwrap().is_none());
        assert!(try_unpack_entry_payload(&[]).unwrap().is_none());
    }
}
