//! [`BookieRegistry`] backed by Oxia ephemeral keys (design/20 §3.1).

use om_metadata::OxiaKv;
use open_ledger_client::bookie_registry::{keys as reg_keys, BookieInfo, BookieRegistry};
use open_ledger_client::{
    parse_bookie_info_json, Error as OlClientError, Result as OlClientResult,
};

/// Oxia list adapter for the OL bookie registry.
pub struct OxiaBookieRegistry {
    kv: OxiaKv,
}

impl OxiaBookieRegistry {
    /// Wrap a shared Oxia handle (same session as LedgerMeta).
    pub fn new(kv: OxiaKv) -> Self {
        Self { kv }
    }
}

impl BookieRegistry for OxiaBookieRegistry {
    /// Snapshot `/open-ledger/bookies/` … `/open-ledger/bookies/~`.
    ///
    /// Steps:
    /// 1. `range_sync` absolute registry prefix.
    /// 2. Parse each value via [`parse_bookie_info_json`]; skip corrupt rows.
    fn list_alive(&self) -> OlClientResult<Vec<BookieInfo>> {
        let rows = self
            .kv
            .range_sync(reg_keys::BOOKIES_PREFIX, reg_keys::BOOKIES_PREFIX_END)
            .map_err(|e| OlClientError::Internal(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, value, _) in rows {
            match parse_bookie_info_json(&value) {
                Ok(info) => out.push(info),
                Err(err) => {
                    tracing::warn!(%err, %key, "skip bad bookie registry record");
                }
            }
        }
        Ok(out)
    }
}
