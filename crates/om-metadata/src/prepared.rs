//! Owner-published successor ledger ids (`prep/{tenant}/{ns}/{topic}`).
//!
//! A prepared successor is OPEN in OL and absent from Index until roll attaches it.
//! Full orphan reconcile must treat these ids as live references.

use crate::{cas_json, get_json, meta_kv, Error, Record, Result, Store};
use serde::{Deserialize, Serialize};

/// JSON value stored at [`prepared_key`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PreparedLedgerValue {
    /// Unattached successor ledger id.
    pub ledger_id: u64,
}

/// Key for the topic's currently prepared successor.
///
/// Steps: format `prep/{tenant}/{ns}/{topic}`.
pub fn prepared_key(tenant: &str, ns: &str, topic: &str) -> String {
    format!("{}{tenant}/{ns}/{topic}", meta_kv::PREP_PREFIX)
}

impl Store {
    /// Publish `ledger_id` as this topic's prepared successor (create or overwrite).
    ///
    /// Steps:
    /// 1. Read the current prep record if any.
    /// 2. CAS the new value at the observed version (`0` when missing).
    /// 3. Retry up to 8 times on version conflict.
    ///
    /// Failure: last CAS / get error after retries.
    pub async fn put_prepared_ledger(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        ledger_id: u64,
    ) -> Result<()> {
        let key = prepared_key(tenant, ns, topic);
        let value = PreparedLedgerValue { ledger_id };
        let mut last_err = Error::VersionConflict;
        for _ in 0..8 {
            let expect = match get_json::<PreparedLedgerValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => rec.version,
                Err(Error::NotFound) => 0,
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            match cas_json(self.raw.as_ref(), &key, expect, &value).await {
                Ok(_) => return Ok(()),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    /// Drop the prepared-successor record after attach or unload.
    ///
    /// Steps: get current version; delete at that version. Missing key is Ok.
    pub async fn delete_prepared_ledger(&self, tenant: &str, ns: &str, topic: &str) -> Result<()> {
        let key = prepared_key(tenant, ns, topic);
        match self.raw.get(&key).await {
            Ok((_, ver)) => match self.raw.delete(&key, ver).await {
                Ok(()) | Err(Error::NotFound) => Ok(()),
                Err(e) => Err(e),
            },
            Err(Error::NotFound) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Full scan of published prepared successor ids.
    ///
    /// Steps:
    /// 1. `scan_prefix("prep/")` so values come back with the key listing.
    /// 2. Parse `prep/{tenant}/{ns}/{topic}` and decode each value.
    /// 3. A decode error fails the scan (reconcile must abort).
    pub async fn list_prepared_ledgers(&self) -> Result<Vec<(String, String, String, u64)>> {
        let prefix = meta_kv::PREP_PREFIX;
        let rows = self.raw.scan_prefix(prefix).await?;
        let mut out = Vec::new();
        for (k, raw, _) in rows {
            let Some(rest) = k.strip_prefix(prefix) else {
                continue;
            };
            let parts: Vec<&str> = rest.splitn(3, '/').collect();
            if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
                continue;
            }
            let value: PreparedLedgerValue = serde_json::from_slice(&raw)
                .map_err(|e| Error::Other(anyhow::anyhow!("prepared {k} json: {e}")))?;
            out.push((
                parts[0].to_string(),
                parts[1].to_string(),
                parts[2].to_string(),
                value.ledger_id,
            ));
        }
        Ok(out)
    }

    /// Fetch the prepared successor for one topic, if published.
    pub async fn get_prepared_ledger(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
    ) -> Result<Record<PreparedLedgerValue>> {
        get_json(self.raw.as_ref(), &prepared_key(tenant, ns, topic)).await
    }
}
