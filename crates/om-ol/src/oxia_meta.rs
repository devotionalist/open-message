//! LedgerMeta on Oxia (`OL_OXIA_PREFIX`, default `/open-ledger/`).
//!
//! Keys live under a dedicated prefix so OL meta is isolated from OM business
//! keys (`/om/`). LedgerMeta rows are `{prefix}ledgers/{id}`. Values are JSON
//! [`WireMeta`] blobs with Oxia CAS versions mapped onto `LedgerMeta::meta_version`.

use crate::{meta_state, meta_state_legacy, ol_defaults, ol_kv};
use base64::{engine::general_purpose::STANDARD as B64, Engine};
use om_metadata::{Error as MetaError, OxiaKv};
use open_ledger_client::{
    Error as OlError, Fragment, LedgerId, LedgerMeta, LedgerMetaStore, MetaState, Quorum,
    Result as OlResult,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// On-wire JSON shape for a [`LedgerMeta`] stored in Oxia.
#[derive(Serialize, Deserialize)]
struct WireMeta {
    ledger_id: u64,
    e: u32,
    qw: u32,
    qa: u32,
    state: String,
    last_entry_id: i64,
    fragments: Vec<WireFragment>,
    master_key_b64: String,
    meta_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    created_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    orphan_marked: Option<bool>,
}

/// Fragment ensemble recorded inside [`WireMeta`].
#[derive(Serialize, Deserialize)]
struct WireFragment {
    first_entry_id: u64,
    ensemble: Vec<String>,
}

/// Nested quorum used by older LedgerMeta JSON (`"quorum":{"e":3,"qw":3,"qa":2}`).
#[derive(Deserialize)]
struct WireQuorum {
    e: u32,
    qw: u32,
    qa: u32,
}

/// Decode-only LedgerMeta JSON: current flat `e/qw/qa` plus the legacy nested shape.
#[derive(Deserialize)]
struct WireMetaIn {
    ledger_id: u64,
    e: Option<u32>,
    qw: Option<u32>,
    qa: Option<u32>,
    quorum: Option<WireQuorum>,
    state: String,
    last_entry_id: i64,
    #[serde(default)]
    fragments: Vec<WireFragment>,
    master_key_b64: Option<String>,
    master_key: Option<Vec<u8>>,
    meta_version: u64,
    #[serde(default)]
    created_at_ms: Option<u64>,
    #[serde(default)]
    orphan_marked: Option<bool>,
}

/// Aging / mark fields used by full Index orphan reconcile (design 22 M2).
#[derive(Debug, Clone)]
pub struct LedgerGcView {
    /// Ledger id.
    pub ledger_id: u64,
    /// Unix millis when the ledger was created, if recorded.
    pub created_at_ms: Option<u64>,
    /// True when MarkOrphan already set `orphan_marked`.
    pub orphan_marked: bool,
    /// True when OL state is CLOSED.
    pub closed: bool,
}

/// [`LedgerMetaStore`] backed by Oxia KV under a configurable key prefix.
pub struct OxiaLedgerMetaStore {
    kv: OxiaKv,
    prefix: String,
    /// Local cache of orphan marks; also persisted under `{prefix}orphan/{id}`.
    orphans: Mutex<HashSet<u64>>,
}

impl OxiaLedgerMetaStore {
    /// Connect to Oxia and normalize `prefix` to end with `/`.
    ///
    /// Steps:
    /// 1. Normalize empty → `/open-ledger/`; else ensure trailing `/`.
    /// 2. [`OxiaKv::connect`] at `addr`; map connect errors to `OlError::Internal`.
    /// 3. Log addr/prefix and return store with empty orphan cache.
    pub fn connect(addr: &str, prefix: &str) -> OlResult<Self> {
        let prefix = if prefix.is_empty() {
            ol_defaults::OL_OXIA_PREFIX.to_string()
        } else if prefix.ends_with('/') {
            prefix.to_string()
        } else {
            format!("{prefix}/")
        };
        let kv = OxiaKv::connect(addr).map_err(|e| OlError::Internal(e.to_string()))?;
        tracing::info!(%addr, %prefix, "OL LedgerMeta on Oxia");
        Ok(Self {
            kv,
            prefix,
            orphans: Mutex::new(HashSet::new()),
        })
    }

    /// Join `prefix` with a relative key.
    ///
    /// Steps: `format!("{prefix}{key}")`.
    fn full(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    /// Oxia key for a ledger's WireMeta blob.
    ///
    /// Steps: `full("ledgers/{ledger_id}")`.
    fn ledgers_key(&self, ledger_id: LedgerId) -> String {
        self.full(&format!("{}/{ledger_id}", ol_kv::LEDGERS))
    }

    /// Oxia key for an orphan mark.
    ///
    /// Steps: `full("orphan/{ledger_id}")`.
    fn orphan_key(&self, ledger_id: LedgerId) -> String {
        self.full(&format!("{}/{ledger_id}", ol_kv::ORPHAN))
    }

    /// Blocking get that maps `NotFound` to `Ok(None)`.
    ///
    /// Steps:
    /// 1. `kv.get_sync(key)`.
    /// 2. Ok → `Some((bytes, version))`; `NotFound` → `None`; other → `Internal`.
    fn get_raw(&self, key: &str) -> OlResult<Option<(Vec<u8>, u64)>> {
        match self.kv.get_sync(key) {
            Ok(v) => Ok(Some(v)),
            Err(MetaError::NotFound) => Ok(None),
            Err(e) => Err(OlError::Internal(e.to_string())),
        }
    }

    /// Blocking CAS put; map version conflicts to `OlError::VersionConflict`.
    ///
    /// Steps:
    /// 1. `kv.put_sync(key, expect, value)`.
    /// 2. `VersionConflict` → `OlError::VersionConflict(0)`; else Ok new version / Internal.
    fn cas_raw(&self, key: &str, expect: u64, value: Vec<u8>) -> OlResult<u64> {
        self.kv.put_sync(key, expect, value).map_err(|e| match e {
            MetaError::VersionConflict => OlError::VersionConflict(0),
            other => OlError::Internal(other.to_string()),
        })
    }

    /// Allocate the next ledger id via CAS on `{prefix}next-ledger-id`.
    ///
    /// Steps:
    /// 1. Loop up to 32 attempts on key `next-ledger-id`.
    /// 2. Missing key: CAS create `"2"` at expect `0` → return id `1`.
    /// 3. Present: parse current, CAS write `cur+1` at stored version → return `cur`.
    ///
    /// Failure: non-conflict CAS errors; exhausted retries → `Internal`.
    /// Edge: unparseable value treated as `1`; `saturating_add` on overflow.
    pub fn alloc_ledger_id(&self) -> OlResult<LedgerId> {
        let key = self.full(ol_kv::NEXT_LEDGER_ID);
        for _ in 0..32 {
            match self.get_raw(&key)? {
                None => match self.cas_raw(&key, 0, b"2".to_vec()) {
                    Ok(_) => return Ok(1),
                    Err(OlError::VersionConflict(_)) => continue,
                    Err(e) => return Err(e),
                },
                Some((raw, ver)) => {
                    let cur: u64 = String::from_utf8_lossy(&raw).trim().parse().unwrap_or(1);
                    let next = cur.saturating_add(1);
                    match self.cas_raw(&key, ver, next.to_string().into_bytes()) {
                        Ok(_) => return Ok(cur),
                        Err(OlError::VersionConflict(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        Err(OlError::Internal("ledger id alloc exhausted".into()))
    }

    /// Persist an orphan mark on LedgerMeta and the side key, then update the local cache.
    ///
    /// Purpose: OL GC (`reap_orphans`) reads `LedgerMeta.orphan_marked`. The side key
    /// `orphan/{id}` stays for list/report compatibility.
    ///
    /// Steps:
    /// 1. Insert into local `orphans` set.
    /// 2. CAS `ledgers/{id}` JSON: set `orphan_marked=true` and fill `created_at_ms` when missing.
    /// 3. Best-effort `cas_raw(orphan/{id}, expect=0, "1")`.
    ///
    /// Failure: missing ledger → `NotFound`; CAS conflict after 16 retries → `VersionConflict`.
    pub fn mark_orphan(&self, ledger_id: LedgerId) -> OlResult<()> {
        self.orphans.lock().insert(ledger_id);
        let key = self.ledgers_key(ledger_id);
        for _ in 0..16 {
            let Some((raw, ver)) = self.get_raw(&key)? else {
                return Err(OlError::NotFound(ledger_id));
            };
            let extras = extras_from_raw(&raw);
            if extras.1 == Some(true) {
                break;
            }
            let meta = decode(&raw, ver)?;
            let created = extras.0.or(Some(unix_now_ms()));
            let bytes = encode_with_extras(&meta, created, Some(true))?;
            match self.cas_raw(&key, ver, bytes) {
                Ok(_) => break,
                Err(OlError::VersionConflict(_)) => continue,
                Err(e) => return Err(e),
            }
        }
        let _ = self.cas_raw(&self.orphan_key(ledger_id), 0, b"1".to_vec());
        Ok(())
    }

    /// Fill `created_at_ms` when LedgerMeta has no create timestamp.
    ///
    /// Purpose: full Index reconcile cannot age an OPEN ledger with unknown
    /// create time. Stamping now starts the grace clock without MarkOrphan, so
    /// a ledger still inside the attach window is not poisoned.
    ///
    /// Steps:
    /// 1. Load `ledgers/{id}`; missing → `NotFound`.
    /// 2. If `created_at_ms` is already set, return it.
    /// 3. CAS the same meta with `created_at_ms=now`, preserving `orphan_marked`.
    /// 4. Retry up to 16 times on version conflict.
    ///
    /// Returns the timestamp present after the call. Failure: `NotFound` or
    /// `VersionConflict` after retries.
    pub fn stamp_created_at_if_missing(&self, ledger_id: LedgerId) -> OlResult<u64> {
        let key = self.ledgers_key(ledger_id);
        for _ in 0..16 {
            let Some((raw, ver)) = self.get_raw(&key)? else {
                return Err(OlError::NotFound(ledger_id));
            };
            let extras = extras_from_raw(&raw);
            if let Some(created) = extras.0 {
                return Ok(created);
            }
            let meta = decode(&raw, ver)?;
            let created = unix_now_ms();
            let bytes = encode_with_extras(&meta, Some(created), extras.1)?;
            match self.cas_raw(&key, ver, bytes) {
                Ok(_) => return Ok(created),
                Err(OlError::VersionConflict(_)) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(OlError::VersionConflict(ledger_id))
    }

    /// Check local cache, then Oxia, for an orphan mark.
    ///
    /// Steps:
    /// 1. If local set contains id → `true`.
    /// 2. Else `get_raw(orphan/{id})` → `is_some()`.
    pub fn is_orphan(&self, ledger_id: LedgerId) -> OlResult<bool> {
        if self.orphans.lock().contains(&ledger_id) {
            return Ok(true);
        }
        Ok(self.get_raw(&self.orphan_key(ledger_id))?.is_some())
    }

    /// List orphan ledger ids from local cache union Oxia `orphan/` prefix.
    ///
    /// Steps:
    /// 1. Range-scan `{prefix}orphan/` → parse trailing id segments.
    /// 2. Union with the local `orphans` set; sort unique ids.
    pub fn list_orphans(&self) -> OlResult<Vec<LedgerId>> {
        let min = self.full(&format!("{}/", ol_kv::ORPHAN));
        let mut ids: HashSet<LedgerId> = self.orphans.lock().iter().copied().collect();
        // Unbounded end + prefix filter: Oxia slash-aware order rejects shallow
        // `min+\u{ff}` upper bounds for nested keys (same as om-metadata list_prefix).
        let rows = self
            .kv
            .range_sync(&min, "")
            .map_err(|e| OlError::Internal(e.to_string()))?;
        for (k, _, _) in rows {
            if !k.starts_with(&min) {
                continue;
            }
            if let Some(Ok(id)) = k.strip_prefix(&min).map(str::parse) {
                ids.insert(id);
            }
        }
        let mut out: Vec<LedgerId> = ids.into_iter().collect();
        out.sort_unstable();
        Ok(out)
    }

    /// Full scan of LedgerMeta aging fields for orphan reconcile.
    ///
    /// Steps:
    /// 1. Unbounded range-scan `{prefix}ledgers/`; keep keys under that prefix
    ///    (Oxia slash-aware order).
    /// 2. Decode extras (`created_at_ms`, `orphan_marked`) and CLOSED state.
    ///
    /// Failure: Oxia errors or undecodable meta abort the scan so reconcile cannot
    /// treat a partial listing as complete.
    pub fn list_ledger_gc_views(&self) -> OlResult<Vec<LedgerGcView>> {
        let min = self.full(&format!("{}/", ol_kv::LEDGERS));
        let rows = self
            .kv
            .range_sync(&min, "")
            .map_err(|e| OlError::Internal(e.to_string()))?;
        let mut out = Vec::new();
        for (k, raw, _) in rows {
            if !k.starts_with(&min) {
                continue;
            }
            let Some(Ok(id)) = k.strip_prefix(&min).map(str::parse) else {
                continue;
            };
            let extras = extras_from_raw(&raw);
            let closed = decode(&raw, 0)
                .map(|m| matches!(m.state, MetaState::Closed))
                .map_err(|e| OlError::Internal(format!("ledger {id} meta decode failed: {e}")))?;
            out.push(LedgerGcView {
                ledger_id: id,
                created_at_ms: extras.0,
                orphan_marked: extras.1 == Some(true),
                closed,
            });
        }
        out.sort_by_key(|v| v.ledger_id);
        Ok(out)
    }

    /// Best-effort versioned delete of one key when present.
    fn delete_key_if_present(&self, key: &str) -> OlResult<()> {
        if let Some((_, ver)) = self.get_raw(key)? {
            let _ = self.kv.delete_sync(key, ver);
        }
        Ok(())
    }

    /// Delete LedgerMeta and orphan mark for `ledger_id` (best-effort versioned delete).
    ///
    /// Steps:
    /// 1. If `ledgers/{id}` exists, decode and drop by-bookie index rows.
    /// 2. Version-delete `ledgers/{id}` (ignore NotFound).
    /// 3. If `orphan/{id}` exists, delete it; remove from local cache.
    pub fn delete_ledger_records(&self, ledger_id: LedgerId) -> OlResult<()> {
        if let Some((raw, ver)) = self.get_raw(&self.ledgers_key(ledger_id))? {
            if let Ok(meta) = decode(&raw, ver) {
                self.drop_bookie_index(&meta);
            }
        }
        self.delete_key_if_present(&self.ledgers_key(ledger_id))?;
        self.delete_key_if_present(&self.orphan_key(ledger_id))?;
        self.orphans.lock().remove(&ledger_id);
        Ok(())
    }

    /// Write `/open-ledger/idx/by-bookie/{bookie}/{ledger}` for every ensemble member.
    fn sync_bookie_index(&self, meta: &LedgerMeta) {
        for frag in &meta.fragments {
            for bookie in &frag.ensemble {
                let key = self.full(&format!(
                    "{}/{bookie}/{}",
                    ol_kv::IDX_BY_BOOKIE,
                    meta.ledger_id
                ));
                let _ = self.cas_raw(&key, 0, Vec::new());
            }
        }
    }

    /// Drop by-bookie index rows for `meta`'s ensemble (best-effort).
    fn drop_bookie_index(&self, meta: &LedgerMeta) {
        for frag in &meta.fragments {
            for bookie in &frag.ensemble {
                let key = self.full(&format!(
                    "{}/{bookie}/{}",
                    ol_kv::IDX_BY_BOOKIE,
                    meta.ledger_id
                ));
                let _ = self.delete_key_if_present(&key);
            }
        }
    }

    /// Shared Oxia handle (also used by [`crate::oxia_registry::OxiaBookieRegistry`]).
    pub fn kv(&self) -> OxiaKv {
        self.kv.clone()
    }
}

/// Encode [`LedgerMeta`] as JSON [`WireMeta`] bytes for Oxia.
///
/// Steps:
/// 1. Map `MetaState` → `OPEN` / `IN_RECOVERY` / `CLOSED` string.
/// 2. Build `WireMeta` (quorum fields, fragments, base64 master key, versions).
/// 3. `serde_json::to_vec`; map serialize errors to `Internal`.
fn encode(meta: &LedgerMeta) -> OlResult<Vec<u8>> {
    let state = match meta.state {
        MetaState::Open => meta_state::OPEN,
        MetaState::InRecovery => meta_state::IN_RECOVERY,
        MetaState::Closed => meta_state::CLOSED,
    };
    let wire = WireMeta {
        ledger_id: meta.ledger_id,
        e: meta.quorum.e,
        qw: meta.quorum.qw,
        qa: meta.quorum.qa,
        state: state.into(),
        last_entry_id: meta.last_entry_id,
        fragments: meta
            .fragments
            .iter()
            .map(|f| WireFragment {
                first_entry_id: f.first_entry_id,
                ensemble: f.ensemble.clone(),
            })
            .collect(),
        master_key_b64: B64.encode(&meta.master_key),
        meta_version: meta.meta_version,
        created_at_ms: None,
        orphan_marked: None,
    };
    serde_json::to_vec(&wire).map_err(|e| OlError::Internal(format!("encode meta: {e}")))
}

/// Encode [`LedgerMeta`] and preserve orphan GC fields that the client type does not carry.
fn encode_with_extras(
    meta: &LedgerMeta,
    created_at_ms: Option<u64>,
    orphan_marked: Option<bool>,
) -> OlResult<Vec<u8>> {
    let mut raw = encode(meta)?;
    let mut v: serde_json::Value =
        serde_json::from_slice(&raw).map_err(|e| OlError::Internal(e.to_string()))?;
    if let Some(obj) = v.as_object_mut() {
        if let Some(ts) = created_at_ms {
            obj.insert("created_at_ms".into(), serde_json::json!(ts));
        }
        if let Some(marked) = orphan_marked {
            obj.insert("orphan_marked".into(), serde_json::json!(marked));
        }
    }
    raw = serde_json::to_vec(&v).map_err(|e| OlError::Internal(e.to_string()))?;
    Ok(raw)
}

fn extras_from_raw(raw: &[u8]) -> (Option<u64>, Option<bool>) {
    match serde_json::from_slice::<WireMetaIn>(raw) {
        Ok(w) => (w.created_at_ms, w.orphan_marked),
        Err(_) => (None, None),
    }
}

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Decode JSON; prefer the Oxia store version over the embedded `meta_version`.
///
/// Steps:
/// 1. `serde_json::from_slice` into [`WireMetaIn`] (current flat quorum or legacy nested `quorum`).
/// 2. Parse `OPEN`/`CLOSED`/`IN_RECOVERY` and legacy `Open`/`Closed`/`InRecovery`.
/// 3. Master key from `master_key_b64` or legacy byte-array `master_key`.
/// 4. Set `meta_version = store_version.max(wire.meta_version)`.
///
/// Failure: bad JSON, unknown state, missing quorum, missing/invalid master key.
/// Encode still writes the current flat shape; a later CAS rewrites legacy blobs.
fn decode(raw: &[u8], store_version: u64) -> OlResult<LedgerMeta> {
    let wire: WireMetaIn =
        serde_json::from_slice(raw).map_err(|e| OlError::Internal(format!("decode meta: {e}")))?;
    let state = parse_meta_state(&wire.state)?;
    let (e, qw, qa) = quorum_from_wire(&wire)?;
    let master_key = master_key_from_wire(&wire)?;
    Ok(LedgerMeta {
        ledger_id: wire.ledger_id,
        quorum: Quorum { e, qw, qa },
        state,
        last_entry_id: wire.last_entry_id,
        fragments: wire
            .fragments
            .into_iter()
            .map(|f| Fragment {
                first_entry_id: f.first_entry_id,
                ensemble: f.ensemble,
            })
            .collect(),
        master_key,
        meta_version: store_version.max(wire.meta_version),
    })
}

/// Purpose: Map current and legacy LedgerMeta `state` strings onto [`MetaState`].
///
/// Steps: match uppercase current tokens, then legacy mixed-case tokens; else `InvalidArgument`.
fn parse_meta_state(state: &str) -> OlResult<MetaState> {
    match state {
        meta_state::OPEN | meta_state_legacy::OPEN => Ok(MetaState::Open),
        meta_state::IN_RECOVERY | meta_state_legacy::IN_RECOVERY => Ok(MetaState::InRecovery),
        meta_state::CLOSED | meta_state_legacy::CLOSED => Ok(MetaState::Closed),
        other => Err(OlError::InvalidArgument(format!(
            "unknown meta state {other}"
        ))),
    }
}

/// Purpose: Read E/Qw/Qa from flat fields or a nested legacy `quorum` object.
///
/// Steps: prefer `e`+`qw`+`qa` when all three are present; else use `quorum`; else error.
fn quorum_from_wire(wire: &WireMetaIn) -> OlResult<(u32, u32, u32)> {
    if let (Some(e), Some(qw), Some(qa)) = (wire.e, wire.qw, wire.qa) {
        return Ok((e, qw, qa));
    }
    if let Some(q) = &wire.quorum {
        return Ok((q.e, q.qw, q.qa));
    }
    Err(OlError::Internal(
        "decode meta: missing quorum e/qw/qa".into(),
    ))
}

/// Purpose: Decode the ledger master key from current base64 or a legacy byte array.
///
/// Steps:
/// 1. Non-empty `master_key_b64` → standard base64 decode.
/// 2. Else `master_key` byte array.
/// 3. Missing both → error.
fn master_key_from_wire(wire: &WireMetaIn) -> OlResult<Vec<u8>> {
    if let Some(b64) = wire.master_key_b64.as_deref().filter(|s| !s.is_empty()) {
        return B64
            .decode(b64)
            .map_err(|e| OlError::Internal(format!("master key: {e}")));
    }
    if let Some(bytes) = &wire.master_key {
        return Ok(bytes.clone());
    }
    Err(OlError::Internal("decode meta: missing master key".into()))
}

impl LedgerMetaStore for OxiaLedgerMetaStore {
    /// Load LedgerMeta for `ledger_id` from Oxia.
    ///
    /// Steps:
    /// 1. `get_raw(ledgers_key)`.
    /// 2. Missing → `NotFound`; present → [`decode`] with store version.
    fn get(&self, ledger_id: LedgerId) -> OlResult<LedgerMeta> {
        match self.get_raw(&self.ledgers_key(ledger_id))? {
            Some((raw, ver)) => decode(&raw, ver),
            None => Err(OlError::NotFound(ledger_id)),
        }
    }

    /// Create-if-absent LedgerMeta on `ledgers/{id}`.
    ///
    /// Steps:
    /// 1. Reject if the key already exists (`AlreadyExists`).
    /// 2. Force `meta_version = 1`, [`encode`], CAS at expect `0`.
    /// 3. On Ok set returned version; VersionConflict → `AlreadyExists`.
    fn create(&self, meta: LedgerMeta) -> OlResult<LedgerMeta> {
        let key = self.ledgers_key(meta.ledger_id);
        if self.get_raw(&key)?.is_some() {
            return Err(OlError::AlreadyExists(meta.ledger_id));
        }
        let mut stored = meta;
        stored.meta_version = 1;
        let raw = encode_with_extras(&stored, Some(unix_now_ms()), None)?;
        match self.cas_raw(&key, 0, raw) {
            Ok(ver) => {
                stored.meta_version = ver;
                self.sync_bookie_index(&stored);
                Ok(stored)
            }
            Err(OlError::VersionConflict(_)) => Err(OlError::AlreadyExists(stored.ledger_id)),
            Err(e) => Err(e),
        }
    }

    /// CAS update when the caller's expected version matches the store.
    ///
    /// Steps:
    /// 1. Load+decode current; missing → `NotFound`.
    /// 2. If `current.meta_version != expected_version` → `VersionConflict`.
    /// 3. Encode with `expected+1`, CAS at `expected_version`; map conflict → `VersionConflict`.
    ///
    /// Invariant: Oxia version becomes the authoritative `meta_version` on success.
    fn compare_and_swap(&self, expected_version: u64, meta: LedgerMeta) -> OlResult<LedgerMeta> {
        let key = self.ledgers_key(meta.ledger_id);
        let current = match self.get_raw(&key)? {
            Some((raw, ver)) => decode(&raw, ver)?,
            None => return Err(OlError::NotFound(meta.ledger_id)),
        };
        if current.meta_version != expected_version {
            return Err(OlError::VersionConflict(meta.ledger_id));
        }
        let extras = self
            .get_raw(&key)?
            .map(|(raw, _)| extras_from_raw(&raw))
            .unwrap_or((None, None));
        let mut stored = meta;
        stored.meta_version = expected_version + 1;
        let created = extras.0.or(Some(unix_now_ms()));
        let raw = encode_with_extras(&stored, created, extras.1)?;
        match self.cas_raw(&key, expected_version, raw) {
            Ok(ver) => {
                stored.meta_version = ver;
                self.sync_bookie_index(&stored);
                Ok(stored)
            }
            Err(OlError::VersionConflict(_)) => Err(OlError::VersionConflict(stored.ledger_id)),
            Err(e) => Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_current_flat_meta() {
        let raw = br#"{
            "ledger_id":480,
            "e":3,"qw":3,"qa":2,
            "state":"CLOSED",
            "last_entry_id":12,
            "fragments":[{"first_entry_id":0,"ensemble":["b0","b1","b2"]}],
            "master_key_b64":"b3Blbg==",
            "meta_version":9
        }"#;
        let meta = decode(raw, 11).unwrap();
        assert_eq!(meta.ledger_id, 480);
        assert_eq!(meta.quorum.e, 3);
        assert_eq!(meta.quorum.qa, 2);
        assert_eq!(meta.state, MetaState::Closed);
        assert_eq!(meta.last_entry_id, 12);
        assert_eq!(meta.master_key, b"open");
        assert_eq!(meta.meta_version, 11);
        let encoded = encode(&meta).unwrap();
        let again = decode(&encoded, 11).unwrap();
        assert_eq!(again.state, MetaState::Closed);
        assert_eq!(again.master_key, b"open");
    }

    #[test]
    fn decode_legacy_nested_quorum_and_byte_master_key() {
        let raw = br#"{
            "ledger_id":127,
            "quorum":{"e":3,"qw":3,"qa":2},
            "state":"Closed",
            "last_entry_id":-1,
            "fragments":[{"first_entry_id":0,"ensemble":["bookie-0"]}],
            "master_key":[111,112,101,110],
            "meta_version":505270
        }"#;
        let meta = decode(raw, 505270).unwrap();
        assert_eq!(meta.ledger_id, 127);
        assert_eq!(meta.quorum.qw, 3);
        assert_eq!(meta.state, MetaState::Closed);
        assert_eq!(meta.last_entry_id, -1);
        assert_eq!(meta.master_key, b"open");
        assert_eq!(meta.fragments.len(), 1);
    }

    #[test]
    fn decode_legacy_open_state() {
        let raw = br#"{
            "ledger_id":78,
            "quorum":{"e":3,"qw":3,"qa":2},
            "state":"Open",
            "last_entry_id":4,
            "fragments":[],
            "master_key":[1,2,3],
            "meta_version":2
        }"#;
        let meta = decode(raw, 2).unwrap();
        assert_eq!(meta.state, MetaState::Open);
        assert_eq!(meta.last_entry_id, 4);
    }

    #[test]
    fn extras_from_legacy_native_open_without_timestamp() {
        let raw = br#"{
            "ledger_id":1000,
            "quorum":{"e":3,"qw":3,"qa":2},
            "state":"Open",
            "last_entry_id":-1,
            "fragments":[{"first_entry_id":0,"ensemble":["bookie-2"]}],
            "master_key":[111,112,101,110],
            "meta_version":565173
        }"#;
        assert_eq!(extras_from_raw(raw), (None, None));
        let meta = decode(raw, 565173).unwrap();
        assert_eq!(meta.state, MetaState::Open);
        let stamped = encode_with_extras(&meta, Some(42), None).unwrap();
        assert_eq!(extras_from_raw(&stamped), (Some(42), None));
    }

    #[test]
    fn encode_with_extras_roundtrip_orphan_fields() {
        let raw = br#"{
            "ledger_id":9,
            "e":1,"qw":1,"qa":1,
            "state":"CLOSED",
            "last_entry_id":0,
            "fragments":[{"first_entry_id":0,"ensemble":["b0"]}],
            "master_key_b64":"b3Blbg==",
            "meta_version":1
        }"#;
        let meta = decode(raw, 1).unwrap();
        let encoded = encode_with_extras(&meta, Some(42), Some(true)).unwrap();
        let extras = extras_from_raw(&encoded);
        assert_eq!(extras, (Some(42), Some(true)));
        let again = decode(&encoded, 2).unwrap();
        assert_eq!(again.ledger_id, 9);
    }
}
