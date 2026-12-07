//! LedgerMeta on Oxia (`OL_OXIA_PREFIX`, default `/open-ledger/`).
//! Isolated from OM business keys (`/om/`).

use base64::{engine::general_purpose::STANDARD as B64, Engine};
use om_metadata::{Error as MetaError, OxiaKv};
use open_ledger_client::{
    Error as OlError, Fragment, LedgerId, LedgerMeta, LedgerMetaStore, MetaState, Quorum,
    Result as OlResult,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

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

#[derive(Serialize, Deserialize)]
struct WireFragment {
    first_entry_id: u64,
    ensemble: Vec<String>,
}

pub struct OxiaLedgerMetaStore {
    kv: OxiaKv,
    prefix: String,
    orphans: Mutex<HashSet<u64>>,
}

impl OxiaLedgerMetaStore {
    pub fn connect(addr: &str, prefix: &str) -> OlResult<Self> {
        let prefix = if prefix.is_empty() {
            "/open-ledger/".to_string()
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

    fn full(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    fn led_key(&self, ledger_id: LedgerId) -> String {
        self.full(&format!("led/{ledger_id}"))
    }

    fn get_raw(&self, key: &str) -> OlResult<Option<(Vec<u8>, u64)>> {
        match self.kv.get_sync(key) {
            Ok(v) => Ok(Some(v)),
            Err(MetaError::NotFound) => Ok(None),
            Err(e) => Err(OlError::Internal(e.to_string())),
        }
    }

    fn cas_raw(&self, key: &str, expect: u64, value: Vec<u8>) -> OlResult<u64> {
        self.kv.put_sync(key, expect, value).map_err(|e| match e {
            MetaError::VersionConflict => OlError::VersionConflict(0),
            other => OlError::Internal(other.to_string()),
        })
    }

    pub fn alloc_ledger_id(&self) -> OlResult<LedgerId> {
        let key = self.full("next-ledger-id");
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

    pub fn mark_orphan(&self, ledger_id: LedgerId) -> OlResult<()> {
        self.orphans.lock().insert(ledger_id);
        let key = self.full(&format!("orphan/{ledger_id}"));
        let _ = self.cas_raw(&key, 0, b"1".to_vec());
        Ok(())
    }

    pub fn is_orphan(&self, ledger_id: LedgerId) -> OlResult<bool> {
        if self.orphans.lock().contains(&ledger_id) {
            return Ok(true);
        }
        Ok(self.get_raw(&self.full(&format!("orphan/{ledger_id}")))?.is_some())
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
        meta_version: store_version.max(wire.meta_version),
    })
}

impl LedgerMetaStore for OxiaLedgerMetaStore {
    fn get(&self, ledger_id: LedgerId) -> OlResult<LedgerMeta> {
        match self.get_raw(&self.led_key(ledger_id))? {
            Some((raw, ver)) => decode(&raw, ver),
            None => Err(OlError::NotFound(ledger_id)),
        }
    }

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
