//! OM wire framing compatible with Go `internal/wire` and official SDKs.
//!
//! On-wire layout (big-endian):
//! `magic(u16) | version(u8) | total_len(u32) | header_len(u16) | header_json | payload`.
//! `total_len` covers `header_len` + header JSON + payload (not the 7-byte prefix).

pub mod runtime;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Frame magic: ASCII `"OM"` (`0x4F4D`).
pub const MAGIC: u16 = 0x4F4D;
/// Current wire protocol version byte.
pub const VERSION: u8 = 1;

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
    pub const SUBSCRIBE: &str = "Subscribe";
    pub const SUBSCRIBE_SUCCESS: &str = "SubscribeSuccess";
    pub const FLOW: &str = "Flow";
    pub const ACK: &str = "Ack";
    pub const ACK_CUMULATIVE: &str = "AckCumulative";
    pub const ACK_RESPONSE: &str = "AckResponse";
    pub const NACK: &str = "Nack";
    pub const MESSAGE: &str = "Message";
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
}

/// Shared process environment variable names used by clients / proxy / tools.
pub mod env {
    pub const SERVICE_URL: &str = "OM_SERVICE_URL";
    pub const BROKER: &str = "BROKER";
    pub const TOPIC: &str = "OM_TOPIC";
    pub const AUTH_TOKEN: &str = "OM_AUTH_TOKEN";
    pub const SEND_PIPELINE: &str = "OM_SEND_PIPELINE";
    pub const LISTEN_ADDR: &str = "LISTEN_ADDR";
    pub const DEFAULT_BROKER: &str = "DEFAULT_BROKER";
    /// Seconds between Proxy Broker-roster refresh passes (design/14 §6.1; default 5).
    /// Watch pings still trigger immediate refresh when Oxia is configured.
    pub const BROKER_REFRESH_SECS: &str = "OM_BROKER_REFRESH_SECS";
    /// Broker Admin HTTP port when deriving from OM advertise `host:6650` (default 8080).
    pub const ADMIN_PORT: &str = "OM_ADMIN_PORT";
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
    pub const PRODUCER_NAME: &str = "producerName";
    pub const ENABLE_IDEMPOTENCY: &str = "enableIdempotency";
    pub const PRODUCER_ID: &str = "producerId";
    pub const SEQUENCE_ID: &str = "sequenceId";
    pub const LEDGER_ID: &str = "ledgerId";
    pub const ENTRY_ID: &str = "entryId";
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
    pub payload: Vec<u8>,
}

/// Parsed frame plus original on-wire bytes (for proxy passthrough).
#[derive(Debug, Clone)]
pub struct RawFrame {
    pub header: Header,
    pub payload: Vec<u8>,
    /// Exact bytes read from the stream, including the 7-byte prefix.
    pub raw: Vec<u8>,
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
    if hb.len() > 0xffff {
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
    let header: Header = serde_json::from_slice(&body[2..2 + hlen])
        .map_err(|e| Error::Invalid(e.to_string()))?;
    let payload = body[2 + hlen..].to_vec();
    let mut raw = Vec::with_capacity(7 + total);
    raw.extend_from_slice(&pref);
    raw.extend_from_slice(&body);
    Ok(RawFrame {
        header,
        payload,
        raw,
    })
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
        assert_eq!(fr.payload, b"hi");
    }
}
