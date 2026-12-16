//! LedgerMeta on Oxia (`OL_OXIA_PREFIX`, default `/open-ledger/`).
//!
//! Keys live under a dedicated prefix so OL meta is isolated from OM business
//! keys (`/om/`). Values are JSON [`WireMeta`] blobs with Oxia CAS versions
//! mapped onto `LedgerMeta::meta_version`.

use crate::{meta_state, ol_defaults, ol_kv};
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
}

/// Fragment ensemble recorded inside [`WireMeta`].
#[derive(Serialize, Deserialize)]
struct WireFragment {
    first_entry_id: u64,
    ensemble: Vec<String>,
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
    /// Steps: `full("led/{ledger_id}")`.
    fn led_key(&self, ledger_id: LedgerId) -> String {
        self.full(&format!("{}/{ledger_id}", ol_kv::LED))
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

    /// Persist an orphan mark (best-effort CAS create) and update the local cache.
    ///
    /// Steps:
    /// 1. Insert into local `orphans` set.
    /// 2. Best-effort `cas_raw(orphan/{id}, expect=0, "1")` (ignore conflict/errors).
    /// 3. Always return `Ok(())`.
    pub fn mark_orphan(&self, ledger_id: LedgerId) -> OlResult<()> {
        self.orphans.lock().insert(ledger_id);
        let _ = self.cas_raw(&self.orphan_key(ledger_id), 0, b"1".to_vec());
        Ok(())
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
    /// 1. If `led/{id}` exists, `delete_sync` at its version (ignore NotFound).
    /// 2. If `orphan/{id}` exists, delete it; remove from local cache.
    pub fn delete_ledger_records(&self, ledger_id: LedgerId) -> OlResult<()> {
        self.delete_key_if_present(&self.led_key(ledger_id))?;
        self.delete_key_if_present(&self.orphan_key(ledger_id))?;
        self.orphans.lock().remove(&ledger_id);
        Ok(())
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
    };
    serde_json::to_vec(&wire).map_err(|e| OlError::Internal(format!("encode meta: {e}")))
}

/// Decode JSON; prefer the Oxia store version over the embedded `meta_version`.
///
/// Steps:
/// 1. `serde_json::from_slice` into [`WireMeta`].
/// 2. Parse state string; base64-decode master key; rebuild fragments/quorum.
/// 3. Set `meta_version = store_version.max(wire.meta_version)`.
///
/// Failure: bad JSON, unknown state, invalid master-key base64.
fn decode(raw: &[u8], store_version: u64) -> OlResult<LedgerMeta> {
    let wire: WireMeta =
        serde_json::from_slice(raw).map_err(|e| OlError::Internal(format!("decode meta: {e}")))?;
    let state = match wire.state.as_str() {
        meta_state::OPEN => MetaState::Open,
        meta_state::IN_RECOVERY => MetaState::InRecovery,
        meta_state::CLOSED => MetaState::Closed,
        other => {
            return Err(OlError::InvalidArgument(format!(
                "unknown meta state {other}"
            )))
        }
    };
    let master_key = B64
        .decode(wire.master_key_b64)
        .map_err(|e| OlError::Internal(format!("master key: {e}")))?;
    Ok(LedgerMeta {
        ledger_id: wire.ledger_id,
        quorum: Quorum {
            e: wire.e,
            qw: wire.qw,
            qa: wire.qa,
        },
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

impl LedgerMetaStore for OxiaLedgerMetaStore {
    /// Load LedgerMeta for `ledger_id` from Oxia.
    ///
    /// Steps:
    /// 1. `get_raw(led_key)`.
    /// 2. Missing → `NotFound`; present → [`decode`] with store version.
    fn get(&self, ledger_id: LedgerId) -> OlResult<LedgerMeta> {
        match self.get_raw(&self.led_key(ledger_id))? {
            Some((raw, ver)) => decode(&raw, ver),
            None => Err(OlError::NotFound(ledger_id)),
        }
    }

    /// Create-if-absent LedgerMeta (CAS expect version `0`).
    ///
    /// Steps:
    /// 1. Reject if key already exists (`AlreadyExists`).
    /// 2. Force `meta_version = 1`, [`encode`], CAS at expect `0`.
    /// 3. On Ok set returned version; VersionConflict → `AlreadyExists`.
    fn create(&self, meta: LedgerMeta) -> OlResult<LedgerMeta> {
        let key = self.led_key(meta.ledger_id);
        if self.get_raw(&key)?.is_some() {
            return Err(OlError::AlreadyExists(meta.ledger_id));
        }
        let mut stored = meta;
        stored.meta_version = 1;
        let raw = encode(&stored)?;
        match self.cas_raw(&key, 0, raw) {
            Ok(ver) => {
                stored.meta_version = ver;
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
        let key = self.led_key(meta.ledger_id);
        let current = match self.get_raw(&key)? {
            Some((raw, ver)) => decode(&raw, ver)?,
            None => return Err(OlError::NotFound(meta.ledger_id)),
        };
        if current.meta_version != expected_version {
            return Err(OlError::VersionConflict(meta.ledger_id));
        }
        let mut stored = meta;
        stored.meta_version = expected_version + 1;
        let raw = encode(&stored)?;
        match self.cas_raw(&key, expected_version, raw) {
            Ok(ver) => {
                stored.meta_version = ver;
                Ok(stored)
            }
            Err(OlError::VersionConflict(_)) => Err(OlError::VersionConflict(stored.ledger_id)),
            Err(e) => Err(e),
        }
    }
}
