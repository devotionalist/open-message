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
        cas_json(self.raw.as_ref(), &index_key(tenant, ns, topic), expect, v).await
    }

    /// True when Index already lists `id` as the sole open ledger.
    ///
    /// Steps: `get_index`; NotFound → false; other errors propagate.
    async fn index_open_is(&self, tenant: &str, ns: &str, topic: &str, id: u64) -> Result<bool> {
        match self.get_index(tenant, ns, topic).await {
            Ok(rec) => Ok(rec.value.open_ledger_id == Some(id)
                && rec.value.ledger_ids.iter().any(|x| *x == id)),
            Err(Error::NotFound) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Append `new_id` to the chain and mark it as the sole open ledger (idempotent re-entry).
    ///
    /// Steps:
    /// 1. Load index or create empty; retry up to 16 times.
    /// 2. If `new_id` already listed and already open → Ok.
    /// 3. If listed but not open → set `open_ledger_id` / hint OPEN.
    /// 4. Else push `new_id`, set open fields, CAS.
    /// 5. On VersionConflict, retry. On any other CAS/get error, re-read Index:
    ///    if `new_id` is already open the CAS committed despite the error → Ok;
    ///    otherwise retry (timeout / transient) until attempts are exhausted.
    ///
    /// Failure: last error after retries, unless a final re-read shows `new_id` open.
    /// Invariant: Ok means Index `open_ledger_id` is `new_id`.
    pub async fn append_open_ledger(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        new_id: u64,
    ) -> Result<()> {
        let key = index_key(tenant, ns, topic);
        let mut last_err = Error::VersionConflict;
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
                Err(e) => {
                    last_err = e;
                    continue;
                }
            };
            match cas_json(self.raw.as_ref(), &key, expect, &v).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => {
                    last_err = e;
                    match self.index_open_is(tenant, ns, topic, new_id).await {
                        Ok(true) => return Ok(()),
                        Ok(false) | Err(_) => continue,
                    }
                }
            }
        }
        if self
            .index_open_is(tenant, ns, topic, new_id)
            .await
            .unwrap_or(false)
        {
            return Ok(());
        }
        Err(last_err)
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
        self.raw.delete(&index_key(tenant, ns, topic), expect).await
    }

    /// List topic ledger indexes.
    ///
    /// Steps:
    /// 1. `scan_prefix("idx/")` so values come back with the key listing.
    /// 2. Parse `idx/{tenant}/{ns}/{topic}` (topic may contain extra `/` via splitn 3).
    /// 3. Decode each JSON value; a decode error fails the scan.
    pub async fn list_indexes(&self) -> Result<Vec<(String, String, String, LedgerIndexValue)>> {
        let prefix = format!("{}/", meta_kv::IDX);
        let rows = self.raw.scan_prefix(&prefix).await?;
        let mut out = Vec::new();
        for (k, raw, _) in rows {
            let Some(rest) = k.strip_prefix(&prefix) else {
                continue;
            };
            let parts: Vec<&str> = rest.splitn(3, '/').collect();
            if parts.len() != 3 || parts.iter().any(|p| p.is_empty()) {
                continue;
            }
            let value: LedgerIndexValue = serde_json::from_slice(&raw)
                .map_err(|e| Error::Other(anyhow::anyhow!("index {k} json: {e}")))?;
            out.push((
                parts[0].to_string(),
                parts[1].to_string(),
                parts[2].to_string(),
                value,
            ));
        }
        Ok(out)
    }

    /// CAS-remove a prefix of CLOSED ledger ids after trim eligibility is decided.
    ///
    /// Steps:
    /// 1. Load the index (fail if missing).
    /// 2. Require `trim_ids` to be a prefix of `ledger_ids` and not contain `open_ledger_id`.
    /// 3. Drop those ids, set `truncated_before` to the first remaining id (or last trimmed),
    ///    and remove matching `fully_acked_at` entries.
    /// 4. CAS at the loaded version; retry up to 16 times on conflict.
    ///
    /// Returns the new index value. Failure: `NotFound`, prefix mismatch, or exhausted CAS.
    pub async fn unlink_trim_prefix(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        trim_ids: &[u64],
    ) -> Result<LedgerIndexValue> {
        if trim_ids.is_empty() {
            return self.get_index(tenant, ns, topic).await.map(|r| r.value);
        }
        let key = index_key(tenant, ns, topic);
        for _ in 0..16 {
            let rec = get_json::<LedgerIndexValue>(self.raw.as_ref(), &key).await?;
            let mut v = rec.value;
            if v.ledger_ids.len() < trim_ids.len() || v.ledger_ids[..trim_ids.len()] != *trim_ids {
                return Err(Error::Other(anyhow::anyhow!("trim prefix mismatch")));
            }
            if let Some(open) = v.open_ledger_id {
                if trim_ids.iter().any(|id| *id == open) {
                    return Err(Error::Other(anyhow::anyhow!(
                        "trim refused: open ledger in prefix"
                    )));
                }
            }
            v.ledger_ids.drain(..trim_ids.len());
            for id in trim_ids {
                v.fully_acked_at.remove(id);
                v.e1_wait.remove(id);
            }
            v.truncated_before = v
                .ledger_ids
                .first()
                .copied()
                .or_else(|| trim_ids.last().copied());
            match cas_json(self.raw.as_ref(), &key, rec.version, &v).await {
                Ok(_) => return Ok(v),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Record first-seen fully-acked timestamps for retention, without unlinking.
    ///
    /// Steps:
    /// 1. Load index; retry CAS up to 16 times.
    /// 2. Insert `now_ms` for each id in `ledger_ids` that has no clock yet.
    /// 3. Skip CAS when every id already has a timestamp.
    pub async fn mark_fully_acked_at(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        ledger_ids: &[u64],
        now_ms: i64,
    ) -> Result<()> {
        if ledger_ids.is_empty() {
            return Ok(());
        }
        let key = index_key(tenant, ns, topic);
        for _ in 0..16 {
            let rec = get_json::<LedgerIndexValue>(self.raw.as_ref(), &key).await?;
            let mut v = rec.value;
            let mut dirty = false;
            for id in ledger_ids {
                if v.fully_acked_at.get(id).is_none() {
                    v.fully_acked_at.insert(*id, now_ms);
                    dirty = true;
                }
            }
            if !dirty {
                return Ok(());
            }
            match cas_json(self.raw.as_ref(), &key, rec.version, &v).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }
}

#[cfg(test)]
mod tests {
    use crate::Store;

    #[tokio::test]
    async fn unlink_trim_prefix_drops_head_and_sets_truncated_before() {
        let s = Store::with_memory();
        s.append_open_ledger("public", "default", "t", 1)
            .await
            .unwrap();
        s.clear_open_ledger("public", "default", "t", 1)
            .await
            .unwrap();
        s.append_open_ledger("public", "default", "t", 2)
            .await
            .unwrap();
        let v = s
            .unlink_trim_prefix("public", "default", "t", &[1])
            .await
            .unwrap();
        assert_eq!(v.ledger_ids, vec![2]);
        assert_eq!(v.truncated_before, Some(2));
        assert_eq!(v.open_ledger_id, Some(2));
    }

    #[tokio::test]
    async fn unlink_refuses_open_ledger() {
        let s = Store::with_memory();
        s.append_open_ledger("public", "default", "t", 7)
            .await
            .unwrap();
        let err = s
            .unlink_trim_prefix("public", "default", "t", &[7])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("open ledger"));
    }

    #[tokio::test]
    async fn unlink_refuses_non_prefix() {
        let s = Store::with_memory();
        s.append_open_ledger("public", "default", "t", 1)
            .await
            .unwrap();
        s.clear_open_ledger("public", "default", "t", 1)
            .await
            .unwrap();
        s.append_open_ledger("public", "default", "t", 2)
            .await
            .unwrap();
        let err = s
            .unlink_trim_prefix("public", "default", "t", &[2])
            .await
            .unwrap_err();
        assert!(err.to_string().contains("prefix mismatch"));
    }

    #[tokio::test]
    async fn list_indexes_reads_scan_values() {
        let s = Store::with_memory();
        s.append_open_ledger("public", "default", "t", 3)
            .await
            .unwrap();
        s.put_prepared_ledger("public", "default", "t", 4)
            .await
            .unwrap();
        let indexes = s.list_indexes().await.unwrap();
        assert_eq!(indexes.len(), 1);
        assert_eq!(indexes[0].3.ledger_ids, vec![3]);
        let prepared = s.list_prepared_ledgers().await.unwrap();
        assert_eq!(
            prepared,
            vec![("public".into(), "default".into(), "t".into(), 4)]
        );
    }

    #[tokio::test]
    async fn append_open_ledger_is_ok_when_already_open() {
        let s = Store::with_memory();
        s.append_open_ledger("public", "default", "t", 9)
            .await
            .unwrap();
        s.append_open_ledger("public", "default", "t", 9)
            .await
            .unwrap();
        let rec = s.get_index("public", "default", "t").await.unwrap();
        assert_eq!(rec.value.open_ledger_id, Some(9));
        assert_eq!(rec.value.ledger_ids, vec![9]);
    }

    #[test]
    fn ledger_index_deserializes_without_e1_wait() {
        let v: crate::LedgerIndexValue =
            serde_json::from_str(r#"{"ledgerIds":[1],"openLedgerId":1}"#).unwrap();
        assert!(v.e1_wait.is_empty());
    }
}
