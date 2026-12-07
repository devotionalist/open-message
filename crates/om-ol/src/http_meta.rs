//! Shared LedgerMeta over metakv-compatible HTTP CAS (`OL_META_URL`).
//!
//! Prefix-isolated from open-message business keys (`open-ledger/...`).

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use open_ledger_client::{
    Error as OlError, Fragment, LedgerId, LedgerMeta, LedgerMetaStore, MetaState, Quorum,
    Result as OlResult,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::Duration;

const KEY_PREFIX: &str = "open-ledger/led/";
const SEQ_KEY: &str = "open-ledger/next-ledger-id";
const ORPHAN_PREFIX: &str = "open-ledger/orphan/";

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
    /// Store-side CAS version (also mirrored in LedgerMeta.meta_version).
    meta_version: u64,
}

#[derive(Serialize, Deserialize)]
struct WireFragment {
    first_entry_id: u64,
    ensemble: Vec<String>,
}

#[derive(Deserialize)]
struct KvResp {
    value: String,
    version: u64,
}

#[derive(Serialize)]
struct KvPut {
    value: String,
}

/// Blocking HTTP CAS store for OL LedgerMeta.
pub struct HttpLedgerMetaStore {
    base: String,
    client: reqwest::blocking::Client,
    orphans: Mutex<HashSet<u64>>,
}

impl HttpLedgerMetaStore {
    pub fn new(base: impl Into<String>) -> OlResult<Self> {
        let base = base.into().trim_end_matches('/').to_string();
        let client = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| OlError::Internal(format!("http client: {e}")))?;
        Ok(Self {
            base,
            client,
            orphans: Mutex::new(HashSet::new()),
        })
    }

    fn key_url(&self, key: &str) -> String {
        format!("{}/kv/{}", self.base, key)
    }

    fn led_key(ledger_id: LedgerId) -> String {
        format!("{KEY_PREFIX}{ledger_id}")
    }

    fn get_raw(&self, key: &str) -> OlResult<Option<(Vec<u8>, u64)>> {
        let resp = self
            .client
            .get(self.key_url(key))
            .send()
            .map_err(|e| OlError::Internal(format!("http get: {e}")))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !resp.status().is_success() {
            return Err(OlError::Internal(format!("http get {}", resp.status())));
        }
        let body: KvResp = resp
            .json()
            .map_err(|e| OlError::Internal(format!("http get json: {e}")))?;
        let raw = B64
            .decode(body.value)
            .map_err(|e| OlError::Internal(format!("b64: {e}")))?;
        Ok(Some((raw, body.version)))
    }

    fn cas_raw(&self, key: &str, expect_version: u64, value: Vec<u8>) -> OlResult<u64> {
        let resp = self
            .client
            .put(self.key_url(key))
            .header("X-Expect-Version", expect_version.to_string())
            .json(&KvPut {
                value: B64.encode(value),
            })
            .send()
            .map_err(|e| OlError::Internal(format!("http cas: {e}")))?;
        if resp.status() == reqwest::StatusCode::CONFLICT {
            return Err(OlError::VersionConflict(0));
        }
        if !resp.status().is_success() {
            return Err(OlError::Internal(format!("http cas {}", resp.status())));
        }
        let body: KvResp = resp
            .json()
            .map_err(|e| OlError::Internal(format!("http cas json: {e}")))?;
        Ok(body.version)
    }

    /// Allocate a cluster-unique ledger id via CAS counter.
    pub fn alloc_ledger_id(&self) -> OlResult<LedgerId> {
        for _ in 0..32 {
            match self.get_raw(SEQ_KEY)? {
                None => match self.cas_raw(SEQ_KEY, 0, b"2".to_vec()) {
                    Ok(_) => return Ok(1),
                    Err(OlError::VersionConflict(_)) => continue,
                    Err(e) => return Err(e),
                },
                Some((raw, ver)) => {
                    let s = String::from_utf8_lossy(&raw);
                    let cur: u64 = s.trim().parse().unwrap_or(1);
                    let next = cur.saturating_add(1);
                    match self.cas_raw(SEQ_KEY, ver, next.to_string().into_bytes()) {
                        Ok(_) => return Ok(cur),
                        Err(OlError::VersionConflict(_)) => continue,
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        Err(OlError::Internal("ledger id alloc exhausted".into()))
    }

    pub fn mark_orphan(&self, ledger_id: LedgerId) -> OlResult<()> {
        self.orphans.lock().insert(ledger_id);
        let key = format!("{ORPHAN_PREFIX}{ledger_id}");
        let _ = self.cas_raw(&key, 0, b"1".to_vec());
        Ok(())
    }

    pub fn is_orphan(&self, ledger_id: LedgerId) -> OlResult<bool> {
        if self.orphans.lock().contains(&ledger_id) {
            return Ok(true);
        }
        let key = format!("{ORPHAN_PREFIX}{ledger_id}");
        Ok(self.get_raw(&key)?.is_some())
    }
}

fn encode(meta: &LedgerMeta) -> OlResult<Vec<u8>> {
    let state = match meta.state {
        MetaState::Open => "OPEN",
        MetaState::InRecovery => "IN_RECOVERY",
        MetaState::Closed => "CLOSED",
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

fn decode(raw: &[u8], store_version: u64) -> OlResult<LedgerMeta> {
    let wire: WireMeta =
        serde_json::from_slice(raw).map_err(|e| OlError::Internal(format!("decode meta: {e}")))?;
    let state = match wire.state.as_str() {
        "OPEN" => MetaState::Open,
        "IN_RECOVERY" => MetaState::InRecovery,
        "CLOSED" => MetaState::Closed,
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
        // Prefer HTTP store version as authoritative CAS stamp.
        meta_version: store_version.max(wire.meta_version),
    })
}

impl LedgerMetaStore for HttpLedgerMetaStore {
    fn get(&self, ledger_id: LedgerId) -> OlResult<LedgerMeta> {
        match self.get_raw(&Self::led_key(ledger_id))? {
            Some((raw, ver)) => decode(&raw, ver),
            None => Err(OlError::NotFound(ledger_id)),
        }
    }

    fn create(&self, meta: LedgerMeta) -> OlResult<LedgerMeta> {
        let key = Self::led_key(meta.ledger_id);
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

    fn compare_and_swap(&self, expected_version: u64, meta: LedgerMeta) -> OlResult<LedgerMeta> {
        let key = Self::led_key(meta.ledger_id);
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
