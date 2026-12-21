//! Producer idempotency receipt store (seq → MsgId under Cas).

use crate::{cas_json, get_json, idem_key, Error, IdemValue, MsgId, Result, Store};

impl Store {
    /// Persist a SendReceipt for `(producer, seq)`. Idempotent if the same MsgId is rewritten.
    ///
    /// Steps:
    /// 1. Build idempotency key; loop up to 16 CAS retries.
    /// 2. Load `IdemValue` or start empty.
    /// 3. If `seq` already maps to the same MsgId, return Ok.
    /// 4. Insert/overwrite receipt; bump `last_seq` when larger.
    /// 5. If the map exceeds 1024 entries, clear and keep only this receipt.
    /// 6. CAS; retry on `VersionConflict`.
    pub async fn put_idem_receipt(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        seq: u64,
        ledger_id: u64,
        entry_id: u64,
    ) -> Result<()> {
        let key = idem_key(tenant, ns, topic, producer);
        for _ in 0..16 {
            let (expect, mut v) = match get_json::<IdemValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => (rec.version, rec.value),
                Err(Error::NotFound) => (0, IdemValue::default()),
                Err(e) => return Err(e),
            };
            let seq_key = seq.to_string();
            if let Some(existing) = v.receipts.get(&seq_key) {
                if existing.ledger_id == ledger_id && existing.entry_id == entry_id {
                    return Ok(());
                }
            }
            v.receipts.insert(
                seq_key.clone(),
                MsgId {
                    ledger_id,
                    entry_id,
                },
            );
            if seq > v.last_seq {
                v.last_seq = seq;
            }
            // Bound memory: keep only the latest receipt when the map grows too large.
            if v.receipts.len() > 1024 {
                let keep = v.receipts.get(&seq_key).cloned();
                v.receipts.clear();
                if let Some(k) = keep {
                    v.receipts.insert(seq_key, k);
                }
            }
            match cas_json(self.raw.as_ref(), &key, expect, &v).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Look up a previously stored receipt for `seq`, if any.
    ///
    /// Steps:
    /// 1. `get_json` the producer idempotency record.
    /// 2. Return `Some(MsgId)` if `seq` is present, `None` if key or seq missing.
    pub async fn lookup_idem(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        seq: u64,
    ) -> Result<Option<MsgId>> {
        match get_json::<IdemValue>(self.raw.as_ref(), &idem_key(tenant, ns, topic, producer)).await
        {
            Ok(rec) => Ok(rec.value.receipts.get(&seq.to_string()).cloned()),
            Err(Error::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Delete every producer idempotency receipt under one physical topic.
    ///
    /// Purpose: topic delete must drop `idem/{tenant}/{ns}/{topic}/…` so a recreate
    /// cannot replay a previous producer's MessageID.
    ///
    /// Steps:
    /// 1. `list_prefix("idem/{tenant}/{ns}/{topic}/")`.
    /// 2. Delete each listed key at its current version; missing is Ok.
    pub async fn delete_topic_idem(&self, tenant: &str, ns: &str, topic: &str) -> Result<()> {
        let prefix = format!("{}/{tenant}/{ns}/{topic}/", crate::meta_kv::IDEM);
        let keys = self.raw.list_prefix(&prefix).await?;
        for k in keys {
            for _ in 0..16 {
                match self.raw.get(&k).await {
                    Ok((_, ver)) => match self.raw.delete(&k, ver).await {
                        Ok(()) => break,
                        Err(Error::VersionConflict) => continue,
                        Err(Error::NotFound) => break,
                        Err(e) => return Err(e),
                    },
                    Err(Error::NotFound) => break,
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }
}
