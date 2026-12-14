//! Topic ledger-index CAS (open ledger chain under `/om/` index keys).

use crate::{
    cas_json, get_json, index_key, meta_kv, Error, LedgerIndexValue, Record, Result, Store,
};

impl Store {
    /// Fetch the ledger index for a topic.
    ///
    /// Steps: build index key → `get_json` → return `Record<LedgerIndexValue>`.
    pub async fn get_index(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
    ) -> Result<Record<LedgerIndexValue>> {
        get_json(self.raw.as_ref(), &index_key(tenant, ns, topic)).await
    }

    /// Replace the entire index value at an expected version.
    ///
    /// Steps: CAS JSON at the topic index key with `expect` version; return new version.
    pub async fn cas_index(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        expect: u64,
        v: &LedgerIndexValue,
    ) -> Result<u64> {
        cas_json(
            self.raw.as_ref(),
            &index_key(tenant, ns, topic),
            expect,
            v,
        )
        .await
    }

    /// Append `new_id` to the chain and mark it as the sole open ledger (idempotent re-entry).
    ///
    /// Steps:
    /// 1. Load index or create empty; retry CAS up to 16 times.
    /// 2. If `new_id` already listed and already open → Ok.
    /// 3. If listed but not open → set `open_ledger_id` / hint OPEN.
    /// 4. Else push `new_id`, set open fields, CAS.
    pub async fn append_open_ledger(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        new_id: u64,
    ) -> Result<()> {
        let key = index_key(tenant, ns, topic);
        for _ in 0..16 {
            let (expect, v) = match get_json::<LedgerIndexValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    let mut v = rec.value;
                    if v.ledger_ids.iter().any(|id| *id == new_id) {
                        if v.open_ledger_id == Some(new_id) {
                            return Ok(());
                        }
                    } else {
                        v.ledger_ids.push(new_id);
                    }
                    v.open_ledger_id = Some(new_id);
                    v.open_state_hint = Some(crate::open_hint::OPEN.into());
                    (rec.version, v)
                }
                Err(Error::NotFound) => (
                    0,
                    LedgerIndexValue {
                        ledger_ids: vec![new_id],
                        open_ledger_id: Some(new_id),
                        open_state_hint: Some(crate::open_hint::OPEN.into()),
                        ..Default::default()
                    },
                ),
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), &key, expect, &v).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Clear `open_ledger_id` when rolling/closing `closed_id`.
    ///
    /// Steps:
    /// 1. Load index (fail if missing).
    /// 2. If current open id equals `closed_id`, clear it and set hint NONE.
    /// 3. CAS the (possibly unchanged) value at the loaded version.
    pub async fn clear_open_ledger(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        closed_id: u64,
    ) -> Result<()> {
        let key = index_key(tenant, ns, topic);
        let mut rec = get_json::<LedgerIndexValue>(self.raw.as_ref(), &key).await?;
        if rec.value.open_ledger_id == Some(closed_id) {
            rec.value.open_ledger_id = None;
            rec.value.open_state_hint = Some(crate::open_hint::NONE.into());
        }
        cas_json(self.raw.as_ref(), &key, rec.version, &rec.value).await?;
        Ok(())
    }

    /// Delete the topic ledger index at the expected version.
    ///
    /// Steps: `raw.delete(index_key, expect)`.
    ///
    /// Failure: `NotFound` / `VersionConflict` from the backend.
    pub async fn delete_index(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        expect: u64,
    ) -> Result<()> {
        self.raw
            .delete(&index_key(tenant, ns, topic), expect)
            .await
    }

    /// List topic ledger indexes.
    ///
    /// Steps:
    /// 1. `list_prefix("idx/")`.
    /// 2. Parse `idx/{tenant}/{ns}/{topic}` (topic may contain extra `/` via splitn 3).
    /// 3. `get_index` each triple; skip `NotFound`.
    pub async fn list_indexes(&self) -> Result<Vec<(String, String, String, LedgerIndexValue)>> {
        let prefix = format!("{}/", meta_kv::IDX);
        let keys = self.raw.list_prefix(&prefix).await?;
        let mut out = Vec::new();
        for k in keys {
            let Some(rest) = k.strip_prefix(&prefix) else {
                continue;
            };
            let parts: Vec<&str> = rest.splitn(3, '/').collect();
            if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
                continue;
            }
            let (tenant, ns, topic) = (parts[0], parts[1], parts[2]);
            match self.get_index(tenant, ns, topic).await {
                Ok(rec) => out.push((
                    tenant.to_string(),
                    ns.to_string(),
                    topic.to_string(),
                    rec.value,
                )),
                Err(Error::NotFound) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }
}
