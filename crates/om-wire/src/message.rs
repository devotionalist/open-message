//! Durable message header, properties limits, and ledger envelopes (design 21 §4.2.1).

use crate::{fields, types, Error, Header, Result, HEADER_JSON_MAX};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

/// Cap on `properties` keys per message.
pub const MAX_PROPERTY_KEYS: usize = 64;
/// Cap on one property key (UTF-8 bytes).
pub const MAX_PROPERTY_KEY_BYTES: usize = 256;
/// Cap on one property value (UTF-8 bytes).
pub const MAX_PROPERTY_VALUE_BYTES: usize = 1024;
/// Cap on the sum of all property key+value UTF-8 bytes.
pub const MAX_PROPERTIES_BYTES: usize = 8192;
/// Cap on `partitionKey` / `orderingKey` UTF-8 bytes.
pub const MAX_ROUTING_KEY_BYTES: usize = 1024;

/// Ledger magic for a single message that carries a header: ASCII `"OMH1"`.
pub const ENTRY_HEADER_MAGIC: u32 = 0x4F4D_4831;
/// Ledger magic for a packed batch whose items carry headers: ASCII `"OMB2"`.
pub const ENTRY_BATCH_HEADER_MAGIC: u32 = 0x4F4D_4232;

/// Header JSON object stored inside [`ENTRY_HEADER_MAGIC`] / [`ENTRY_BATCH_HEADER_MAGIC`].
///
/// Keys: [`fields::PARTITION_KEY`], [`fields::ORDERING_KEY`], [`fields::PROPERTIES`],
/// [`fields::PUBLISH_TIME_MS`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageHeader {
    pub partition_key: Option<String>,
    pub ordering_key: Option<String>,
    pub properties: BTreeMap<String, String>,
    /// Unix millis stamped by the broker on append. `None` on legacy entries.
    pub publish_time_ms: Option<i64>,
}

impl MessageHeader {
    /// True when no routing key and no properties are set.
    pub fn is_empty(&self) -> bool {
        self.partition_key.as_deref().unwrap_or("").is_empty()
            && self.ordering_key.as_deref().unwrap_or("").is_empty()
            && self.properties.is_empty()
            && self.publish_time_ms.is_none()
    }

    /// Routing key for Proxy partition hash: `partitionKey` when non-empty.
    pub fn routing_key(&self) -> Option<&str> {
        self.partition_key.as_deref().filter(|s| !s.is_empty())
    }

    /// Key_Shared sticky bytes: `orderingKey`, else `partitionKey`, else `None` (caller hashes payload).
    pub fn sticky_key(&self) -> Option<&[u8]> {
        if let Some(k) = self.ordering_key.as_deref().filter(|s| !s.is_empty()) {
            return Some(k.as_bytes());
        }
        self.routing_key().map(str::as_bytes)
    }

    /// Parse optional header fields from a Send / Message / BatchSend item JSON object.
    ///
    /// Steps:
    /// 1. Read `partitionKey` / `orderingKey` when present; reject non-strings.
    /// 2. Read `properties` as a string→string map; missing → empty map.
    /// 3. [`Self::validate`] limits.
    pub fn from_body(body: &Value) -> Result<Self> {
        let partition_key = optional_string(body, fields::PARTITION_KEY)?;
        let ordering_key = optional_string(body, fields::ORDERING_KEY)?;
        let properties = parse_properties(body.get(fields::PROPERTIES))?;
        let publish_time_ms = match body.get(fields::PUBLISH_TIME_MS) {
            None => None,
            Some(v) => Some(
                v.as_i64()
                    .ok_or_else(|| Error::Invalid("publishTimeMs must be an integer".into()))?,
            ),
        };
        let h = Self {
            partition_key,
            ordering_key,
            properties,
            publish_time_ms,
        };
        h.validate()?;
        Ok(h)
    }

    /// Reject oversize keys, values, or totals.
    ///
    /// Empty keys are invalid. Empty values are allowed.
    pub fn validate(&self) -> Result<()> {
        check_routing_key(fields::PARTITION_KEY, self.partition_key.as_deref())?;
        check_routing_key(fields::ORDERING_KEY, self.ordering_key.as_deref())?;
        if self.properties.len() > MAX_PROPERTY_KEYS {
            return Err(Error::Invalid(format!(
                "properties has {} keys; max {MAX_PROPERTY_KEYS}",
                self.properties.len()
            )));
        }
        let mut total = 0usize;
        for (k, v) in &self.properties {
            if k.is_empty() {
                return Err(Error::Invalid("properties key must be non-empty".into()));
            }
            if k.len() > MAX_PROPERTY_KEY_BYTES {
                return Err(Error::Invalid(format!(
                    "properties key exceeds {MAX_PROPERTY_KEY_BYTES} bytes"
                )));
            }
            if v.len() > MAX_PROPERTY_VALUE_BYTES {
                return Err(Error::Invalid(format!(
                    "properties value exceeds {MAX_PROPERTY_VALUE_BYTES} bytes"
                )));
            }
            total = total
                .checked_add(k.len() + v.len())
                .ok_or_else(|| Error::Invalid("properties size overflow".into()))?;
        }
        if total > MAX_PROPERTIES_BYTES {
            return Err(Error::Invalid(format!(
                "properties total {total} bytes exceeds {MAX_PROPERTIES_BYTES}"
            )));
        }
        Ok(())
    }

    /// Copy non-empty header fields onto a JSON object (Send / Message body).
    pub fn write_into(&self, obj: &mut Map<String, Value>) {
        if let Some(k) = self.routing_key() {
            obj.insert(fields::PARTITION_KEY.into(), json!(k));
        }
        if let Some(k) = self.ordering_key.as_deref().filter(|s| !s.is_empty()) {
            obj.insert(fields::ORDERING_KEY.into(), json!(k));
        }
        if !self.properties.is_empty() {
            obj.insert(fields::PROPERTIES.into(), json!(self.properties));
        }
        if let Some(ts) = self.publish_time_ms {
            obj.insert(fields::PUBLISH_TIME_MS.into(), json!(ts));
        }
    }

    /// JSON object used inside ledger envelopes (`{}` when empty).
    pub fn to_json_value(&self) -> Value {
        let mut obj = Map::new();
        self.write_into(&mut obj);
        Value::Object(obj)
    }
}

/// One stored business message: durable header + payload bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMessage {
    pub header: MessageHeader,
    pub payload: bytes::Bytes,
}

/// Encode stored messages into a ledger entry payload (design 21 in-ledger table).
///
/// Steps:
/// 1. N=1 and empty header → raw payload (legacy).
/// 2. N=1 and non-empty header → [`ENTRY_HEADER_MAGIC`] (`OMH1`).
/// 3. N≥2 and every header empty → [`crate::ENTRY_BATCH_MAGIC`] (`OMB1`).
/// 4. N≥2 and any header non-empty → [`ENTRY_BATCH_HEADER_MAGIC`] (`OMB2`).
///
/// Empty `msgs` is invalid.
pub fn pack_stored_entry(msgs: &[StoredMessage]) -> Result<Vec<u8>> {
    if msgs.is_empty() {
        return Err(Error::Invalid("stored entry has no messages".into()));
    }
    for m in msgs {
        m.header.validate()?;
    }
    if msgs.len() == 1 {
        if msgs[0].header.is_empty() {
            return Ok(msgs[0].payload.to_vec());
        }
        return pack_omh1(&msgs[0]);
    }
    if msgs.iter().all(|m| m.header.is_empty()) {
        let parts: Vec<&[u8]> = msgs.iter().map(|m| m.payload.as_ref()).collect();
        return Ok(crate::pack_entry_payload(&parts));
    }
    pack_omb2(msgs)
}

/// True when `payload` starts with packed-batch magic (`OMB1` / `OMB2`).
///
/// Single raw / `OMH1` entries return false. Callers use this to decide whether a
/// consume `Message` payload must be unpacked into N business messages.
pub fn is_packed_batch_payload(payload: &[u8]) -> bool {
    if payload.len() < 4 {
        return false;
    }
    let magic = u32::from_be_bytes(payload[0..4].try_into().unwrap());
    magic == crate::ENTRY_BATCH_MAGIC || magic == ENTRY_BATCH_HEADER_MAGIC
}

/// Decode a ledger entry into one or more stored messages.
///
/// Steps:
/// 1. `OMH1` → one headed message.
/// 2. `OMB2` → N headed messages.
/// 3. `OMB1` → N empty-header messages.
/// 4. Otherwise treat the whole payload as one empty-header message (legacy raw).
pub fn unpack_stored_entry(payload: &[u8]) -> Result<Vec<StoredMessage>> {
    if payload.len() >= 4 {
        let magic = u32::from_be_bytes(payload[0..4].try_into().unwrap());
        if magic == ENTRY_HEADER_MAGIC {
            return Ok(vec![unpack_omh1(payload)?]);
        }
        if magic == ENTRY_BATCH_HEADER_MAGIC {
            return unpack_omb2(payload);
        }
    }
    match crate::try_unpack_entry_payload(payload)? {
        Some(parts) => Ok(parts
            .into_iter()
            .map(|p| StoredMessage {
                header: MessageHeader::default(),
                payload: bytes::Bytes::from(p),
            })
            .collect()),
        None => Ok(vec![StoredMessage {
            header: MessageHeader::default(),
            payload: bytes::Bytes::copy_from_slice(payload),
        }]),
    }
}

/// Build a BatchSend frame (header + payload) that fits [`HEADER_JSON_MAX`].
///
/// Steps:
/// 1. Put `producerId` + `messages[]` (seq, payloadLen, per-message header) in the header
///    when the encoded JSON is ≤ [`HEADER_JSON_MAX`]. Payload is concatenated bodies.
/// 2. If that JSON would overflow the `u16` header cap, keep `producerId` +
///    `messagesInPayload=true` in the header and set payload to
///    `meta_len(u32 BE) | messages[] JSON | concatenated bodies`.
///
/// Returns `Invalid` if even the slim header exceeds [`HEADER_JSON_MAX`], or if
/// `items.len()` does not match `bodies`.
pub fn batch_send_request_parts(
    request_id: u64,
    producer_id: u64,
    items: &[crate::BatchSendItem],
    bodies: &[&[u8]],
) -> Result<(Header, Vec<u8>)> {
    if items.is_empty() || items.len() != bodies.len() {
        return Err(Error::Invalid(
            "BatchSend items/bodies length mismatch or empty".into(),
        ));
    }
    for (i, it) in items.iter().enumerate() {
        it.header.validate()?;
        if it.payload_len as usize != bodies[i].len() {
            return Err(Error::Invalid(format!(
                "messages[{i}].payloadLen {} != body {}",
                it.payload_len,
                bodies[i].len()
            )));
        }
    }
    let concat = crate::pack_batch_payload(bodies);
    let header_full = Header {
        type_: types::BATCH_SEND.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body: Some(json!({
            (fields::PRODUCER_ID): producer_id,
            (fields::MESSAGES): crate::batch_send_messages_json(items),
        })),
    };
    let hb = serde_json::to_vec(&header_full).map_err(|e| Error::Invalid(e.to_string()))?;
    if hb.len() <= HEADER_JSON_MAX {
        return Ok((header_full, concat));
    }
    let meta = serde_json::to_vec(&crate::batch_send_messages_json(items))
        .map_err(|e| Error::Invalid(e.to_string()))?;
    let mut payload = Vec::with_capacity(4 + meta.len() + concat.len());
    payload.extend_from_slice(&(meta.len() as u32).to_be_bytes());
    payload.extend_from_slice(&meta);
    payload.extend_from_slice(&concat);
    let header = Header {
        type_: types::BATCH_SEND.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body: Some(json!({
            (fields::PRODUCER_ID): producer_id,
            (fields::MESSAGES_IN_PAYLOAD): true,
        })),
    };
    let slim = serde_json::to_vec(&header).map_err(|e| Error::Invalid(e.to_string()))?;
    if slim.len() > HEADER_JSON_MAX {
        return Err(Error::Invalid("header too large".into()));
    }
    Ok((header, payload))
}

/// Parse BatchSend `messages[]` from the header body, or from the overflow payload prefix.
///
/// Steps:
/// 1. If `messagesInPayload` is true, read `meta_len` + JSON array from `payload`; return
///    items and the remaining concatenated bodies.
/// 2. Else parse `messages[]` from `body` and treat `payload` as concatenated bodies.
pub fn parse_batch_send_frame(
    body: &Value,
    payload: &[u8],
) -> Result<(Vec<crate::BatchSendItem>, bytes::Bytes)> {
    let in_payload = body
        .get(fields::MESSAGES_IN_PAYLOAD)
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if in_payload {
        if payload.len() < 4 {
            return Err(Error::Invalid(
                "BatchSend messagesInPayload missing meta_len".into(),
            ));
        }
        let meta_len = u32::from_be_bytes(payload[0..4].try_into().unwrap()) as usize;
        let end = 4usize
            .checked_add(meta_len)
            .ok_or_else(|| Error::Invalid("BatchSend meta_len overflow".into()))?;
        if end > payload.len() {
            return Err(Error::Invalid("BatchSend messages meta truncated".into()));
        }
        let arr: Value =
            serde_json::from_slice(&payload[4..end]).map_err(|e| Error::Invalid(e.to_string()))?;
        let items = parse_messages_array(&arr)?;
        return Ok((items, bytes::Bytes::copy_from_slice(&payload[end..])));
    }
    let items = crate::parse_batch_send_items(body)?;
    Ok((items, bytes::Bytes::copy_from_slice(payload)))
}

/// Common BatchSend routing key: frame `partitionKey`, else the shared per-message key.
///
/// Returns `None` when keys are missing or mixed (caller should RR).
pub fn batch_send_route_key(body: &Value, payload: &[u8]) -> Option<String> {
    if let Some(k) = body
        .get(fields::PARTITION_KEY)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        return Some(k.to_string());
    }
    let (items, _) = parse_batch_send_frame(body, payload).ok()?;
    let mut shared: Option<String> = None;
    for it in items {
        let Some(k) = it.header.routing_key().map(|s| s.to_string()) else {
            return None;
        };
        match &shared {
            None => shared = Some(k),
            Some(prev) if prev == &k => {}
            Some(_) => return None,
        }
    }
    shared
}

fn optional_string(body: &Value, key: &str) -> Result<Option<String>> {
    match body.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.is_empty() => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(_) => Err(Error::Invalid(format!("{key} must be a string"))),
    }
}

fn parse_properties(v: Option<&Value>) -> Result<BTreeMap<String, String>> {
    let Some(v) = v else {
        return Ok(BTreeMap::new());
    };
    if v.is_null() {
        return Ok(BTreeMap::new());
    }
    let obj = v
        .as_object()
        .ok_or_else(|| Error::Invalid("properties must be an object".into()))?;
    let mut out = BTreeMap::new();
    for (k, val) in obj {
        let s = val
            .as_str()
            .ok_or_else(|| Error::Invalid(format!("properties[{k}] must be a string")))?;
        out.insert(k.clone(), s.to_string());
    }
    Ok(out)
}

fn check_routing_key(name: &str, key: Option<&str>) -> Result<()> {
    if let Some(k) = key {
        if k.len() > MAX_ROUTING_KEY_BYTES {
            return Err(Error::Invalid(format!(
                "{name} exceeds {MAX_ROUTING_KEY_BYTES} bytes"
            )));
        }
    }
    Ok(())
}

/// Parse a JSON array of BatchSend message descriptors (header or overflow meta).
pub(crate) fn parse_messages_array(arr: &Value) -> Result<Vec<crate::BatchSendItem>> {
    let arr = arr
        .as_array()
        .ok_or_else(|| Error::Invalid("BatchSend messages[] must be an array".into()))?;
    if arr.is_empty() {
        return Err(Error::Invalid("BatchSend messages[] empty".into()));
    }
    let mut items = Vec::with_capacity(arr.len());
    for (i, el) in arr.iter().enumerate() {
        let sequence_id = el
            .get(fields::SEQUENCE_ID)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| Error::Invalid(format!("messages[{i}].sequenceId missing")))?;
        let payload_len = el
            .get(fields::PAYLOAD_LEN)
            .and_then(|v| v.as_u64())
            .ok_or_else(|| Error::Invalid(format!("messages[{i}].payloadLen missing")))?;
        if payload_len > u32::MAX as u64 {
            return Err(Error::Invalid(format!(
                "messages[{i}].payloadLen too large"
            )));
        }
        let header = MessageHeader::from_body(el)?;
        items.push(crate::BatchSendItem {
            sequence_id,
            payload_len: payload_len as u32,
            header,
        });
    }
    Ok(items)
}

fn pack_omh1(msg: &StoredMessage) -> Result<Vec<u8>> {
    let header = serde_json::to_vec(&msg.header.to_json_value())
        .map_err(|e| Error::Invalid(e.to_string()))?;
    let mut out = Vec::with_capacity(4 + 4 + header.len() + 4 + msg.payload.len());
    out.extend_from_slice(&ENTRY_HEADER_MAGIC.to_be_bytes());
    out.extend_from_slice(&(header.len() as u32).to_be_bytes());
    out.extend_from_slice(&header);
    out.extend_from_slice(&(msg.payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&msg.payload);
    Ok(out)
}

fn unpack_omh1(payload: &[u8]) -> Result<StoredMessage> {
    if payload.len() < 12 {
        return Err(Error::Invalid("OMH1 entry too short".into()));
    }
    let header_len = be_u32(payload, 4)? as usize;
    let header_off = 8usize;
    let header_end = header_off
        .checked_add(header_len)
        .ok_or_else(|| Error::Invalid("OMH1 header overflow".into()))?;
    let len_off = header_end;
    let payload_off = len_off
        .checked_add(4)
        .ok_or_else(|| Error::Invalid("OMH1 payload len overflow".into()))?;
    if payload_off > payload.len() {
        return Err(Error::Invalid("OMH1 truncated header".into()));
    }
    let body_len = be_u32(payload, len_off)? as usize;
    let body_end = payload_off
        .checked_add(body_len)
        .ok_or_else(|| Error::Invalid("OMH1 payload overflow".into()))?;
    if body_end != payload.len() {
        return Err(Error::Invalid("OMH1 trailing or short payload".into()));
    }
    let header_json: Value = serde_json::from_slice(&payload[header_off..header_end])
        .map_err(|e| Error::Invalid(e.to_string()))?;
    Ok(StoredMessage {
        header: MessageHeader::from_body(&header_json)?,
        payload: bytes::Bytes::copy_from_slice(&payload[payload_off..body_end]),
    })
}

fn pack_omb2(msgs: &[StoredMessage]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&ENTRY_BATCH_HEADER_MAGIC.to_be_bytes());
    out.extend_from_slice(&(msgs.len() as u32).to_be_bytes());
    for m in msgs {
        let header = serde_json::to_vec(&m.header.to_json_value())
            .map_err(|e| Error::Invalid(e.to_string()))?;
        out.extend_from_slice(&(header.len() as u32).to_be_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(&(m.payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&m.payload);
    }
    Ok(out)
}

fn unpack_omb2(payload: &[u8]) -> Result<Vec<StoredMessage>> {
    if payload.len() < 8 {
        return Err(Error::Invalid("OMB2 entry too short".into()));
    }
    let n = be_u32(payload, 4)? as usize;
    if n == 0 {
        return Err(Error::Invalid("OMB2 num_messages is 0".into()));
    }
    let mut off = 8usize;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let header_len = be_u32(payload, off)? as usize;
        off += 4;
        let header_end = off
            .checked_add(header_len)
            .ok_or_else(|| Error::Invalid(format!("OMB2 header overflow at {i}")))?;
        if header_end + 4 > payload.len() {
            return Err(Error::Invalid(format!("OMB2 truncated header at {i}")));
        }
        let header_json: Value = serde_json::from_slice(&payload[off..header_end])
            .map_err(|e| Error::Invalid(e.to_string()))?;
        off = header_end;
        let body_len = be_u32(payload, off)? as usize;
        off += 4;
        let body_end = off
            .checked_add(body_len)
            .ok_or_else(|| Error::Invalid(format!("OMB2 payload overflow at {i}")))?;
        if body_end > payload.len() {
            return Err(Error::Invalid(format!("OMB2 truncated payload at {i}")));
        }
        out.push(StoredMessage {
            header: MessageHeader::from_body(&header_json)?,
            payload: bytes::Bytes::copy_from_slice(&payload[off..body_end]),
        });
        off = body_end;
    }
    if off != payload.len() {
        return Err(Error::Invalid(format!(
            "OMB2 trailing {} bytes after {n} messages",
            payload.len() - off
        )));
    }
    Ok(out)
}

fn be_u32(buf: &[u8], off: usize) -> Result<u32> {
    let bytes: [u8; 4] = buf
        .get(off..off + 4)
        .ok_or_else(|| Error::Invalid("truncated u32".into()))?
        .try_into()
        .unwrap();
    Ok(u32::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{fields, BatchSendItem};

    fn hdr(key: &str, prop: &str) -> MessageHeader {
        let mut properties = BTreeMap::new();
        properties.insert("tenant".into(), prop.into());
        MessageHeader {
            partition_key: Some(key.into()),
            ordering_key: None,
            properties,
            publish_time_ms: None,
        }
    }

    #[test]
    fn stored_roundtrip_legacy_and_headed() {
        let raw = unpack_stored_entry(b"hello").unwrap();
        assert_eq!(raw.len(), 1);
        assert!(raw[0].header.is_empty());
        assert_eq!(raw[0].payload.as_ref(), b"hello");

        let one = StoredMessage {
            header: hdr("k", "acme"),
            payload: bytes::Bytes::from_static(b"p"),
        };
        let packed = pack_stored_entry(std::slice::from_ref(&one)).unwrap();
        assert_eq!(&packed[0..4], &ENTRY_HEADER_MAGIC.to_be_bytes());
        assert_eq!(unpack_stored_entry(&packed).unwrap(), vec![one]);

        let empty_batch = vec![
            StoredMessage {
                header: MessageHeader::default(),
                payload: bytes::Bytes::from_static(b"a"),
            },
            StoredMessage {
                header: MessageHeader::default(),
                payload: bytes::Bytes::from_static(b"b"),
            },
        ];
        let omb1 = pack_stored_entry(&empty_batch).unwrap();
        assert_eq!(&omb1[0..4], &crate::ENTRY_BATCH_MAGIC.to_be_bytes());
        assert_eq!(unpack_stored_entry(&omb1).unwrap(), empty_batch);

        let headed_batch = vec![
            StoredMessage {
                header: hdr("k1", "a"),
                payload: bytes::Bytes::from_static(b"a"),
            },
            StoredMessage {
                header: hdr("k2", "b"),
                payload: bytes::Bytes::from_static(b"b"),
            },
        ];
        let omb2 = pack_stored_entry(&headed_batch).unwrap();
        assert_eq!(&omb2[0..4], &ENTRY_BATCH_HEADER_MAGIC.to_be_bytes());
        assert_eq!(unpack_stored_entry(&omb2).unwrap(), headed_batch);
    }

    #[test]
    fn properties_reject_oversize() {
        let mut properties = BTreeMap::new();
        for i in 0..65 {
            properties.insert(format!("k{i}"), "v".into());
        }
        let h = MessageHeader {
            properties,
            ..Default::default()
        };
        assert!(h.validate().is_err());
    }

    #[test]
    fn batch_send_overflow_spills_messages() {
        let mut items = Vec::new();
        let mut owned = Vec::new();
        for i in 0..20 {
            let mut properties = BTreeMap::new();
            properties.insert("blob".into(), "x".repeat(1024));
            for j in 0..6 {
                properties.insert(format!("k{j}"), "y".repeat(1024));
            }
            let header = MessageHeader {
                partition_key: Some(format!("key-{i}")),
                ordering_key: None,
                properties,
                publish_time_ms: None,
            };
            header.validate().unwrap();
            owned.push(b"body".to_vec());
            items.push(BatchSendItem {
                sequence_id: i as u64 + 1,
                payload_len: 4,
                header,
            });
        }
        let bodies: Vec<&[u8]> = owned.iter().map(|b| b.as_slice()).collect();
        let (h, payload) = batch_send_request_parts(9, 3, &items, &bodies).unwrap();
        assert_eq!(
            h.body
                .as_ref()
                .unwrap()
                .get(fields::MESSAGES_IN_PAYLOAD)
                .and_then(|v| v.as_bool()),
            Some(true)
        );
        assert!(h.body.as_ref().unwrap().get(fields::MESSAGES).is_none());
        let (parsed, bodies_payload) =
            parse_batch_send_frame(h.body.as_ref().unwrap(), &payload).unwrap();
        assert_eq!(parsed, items);
        let unpacked = crate::unpack_batch_payload(&bodies_payload, &parsed).unwrap();
        assert_eq!(unpacked.len(), 20);
        crate::encode(&h, &payload).unwrap();
    }
}
