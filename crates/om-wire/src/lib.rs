//! OM wire framing compatible with Go `internal/wire` and official SDKs.
//!
//! On-wire layout (big-endian):
//! `magic(u16) | version(u8) | total_len(u32) | header_len(u16) | header_json | payload`.
//! `total_len` covers `header_len` + header JSON + payload (not the 7-byte prefix).

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Frame magic: ASCII `"OM"` (`0x4F4D`).
pub const MAGIC: u16 = 0x4F4D;
/// Current wire protocol version byte.
pub const VERSION: u8 = 1;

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
/// (`NotOwner`, `Fenced`, `Timeout`, `Unavailable`, `QuotaExceeded`).
pub fn retryable(code: &str) -> bool {
    matches!(
        code,
        "NotOwner" | "Fenced" | "Timeout" | "Unavailable" | "QuotaExceeded"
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
            type_: "Connect".into(),
            request_id: 1,
            correlation: None,
            broker_err: None,
            body: Some(json!({"protocolVersion": 1})),
        };
        let buf = encode(&h, b"hi").unwrap();
        let mut cur = std::io::Cursor::new(buf);
        let fr = read_frame(&mut cur).await.unwrap();
        assert_eq!(fr.header.type_, "Connect");
        assert_eq!(fr.payload, b"hi");
    }
}
