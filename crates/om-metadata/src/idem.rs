//! Producer idempotency receipt store (seq → MsgId under Cas).

use crate::{cas_json, get_json, idem_key, Error, IdemValue, MsgId, Result, Store};

/// Durable receipts kept per `(topic, producer)` (design 23 window N≥1024).
pub const IDEM_RECEIPT_WINDOW: usize = 1024;

impl Store {
    /// Persist a SendReceipt for `(producer, seq)`. Idempotent if the same MsgId is rewritten.
    ///
    /// Steps: [`Self::put_idem_receipts`] with a one-element batch.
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
        self.put_idem_receipts(
            tenant,
            ns,
            topic,
            producer,
            &[(
                seq,
                MsgId {
                    ledger_id,
                    entry_id,
                },
            )],
        )
        .await
    }

    /// Persist many SendReceipts for one producer in a single CAS.
    ///
    /// Purpose: BatchSend and concurrent pipeline Sends share one Meta write.
    ///
    /// Steps:
    /// 1. Return Ok immediately when `receipts` is empty.
    /// 2. Build the idempotency key; loop up to 16 CAS retries.
    /// 3. Load [`IdemValue`] or start empty.
    /// 4. Insert each seq; a same-seq same-MsgId rewrite is a no-op for that seq.
    /// 5. Bump `last_seq` to the max inserted seq.
    /// 6. Trim the map to [`IDEM_RECEIPT_WINDOW`] by dropping the lowest seq keys.
    /// 7. CAS; retry on `VersionConflict`.
    ///
    /// Returns `VersionConflict` if CAS retries are exhausted.
    pub async fn put_idem_receipts(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        receipts: &[(u64, MsgId)],
    ) -> Result<()> {
        if receipts.is_empty() {
            return Ok(());
        }
        let key = idem_key(tenant, ns, topic, producer);
        for _ in 0..16 {
            let (expect, mut v) = match get_json::<IdemValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => (rec.version, rec.value),
                Err(Error::NotFound) => (0, IdemValue::default()),
                Err(e) => return Err(e),
            };
            let mut changed = false;
            for (seq, mid) in receipts {
                let seq_key = seq.to_string();
                match v.receipts.get(&seq_key) {
                    Some(existing)
                        if existing.ledger_id == mid.ledger_id
                            && existing.entry_id == mid.entry_id => {}
                    _ => {
                        v.receipts.insert(seq_key, mid.clone());
                        changed = true;
                    }
                }
                if *seq > v.last_seq {
                    v.last_seq = *seq;
                    changed = true;
                }
            }
            trim_idem_receipts(&mut v);
            if !changed && expect != 0 {
                return Ok(());
            }
            match cas_json(self.raw.as_ref(), &key, expect, &v).await {
                Ok(_) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Load the durable idempotency window for one producer, if the key exists.
    ///
    /// Steps:
    /// 1. `get_json` the producer idempotency record.
    /// 2. Return `Some(IdemValue)` on hit, `None` when the key is missing.
    pub async fn load_idem(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
    ) -> Result<Option<IdemValue>> {
        match get_json::<IdemValue>(self.raw.as_ref(), &idem_key(tenant, ns, topic, producer)).await
        {
            Ok(rec) => Ok(Some(rec.value)),
            Err(Error::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Look up a previously stored receipt for `seq`, if any.
    ///
    /// Steps:
    /// 1. [`Self::load_idem`] the producer window.
    /// 2. Return `Some(MsgId)` if `seq` is present, `None` if key or seq missing.
    pub async fn lookup_idem(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        seq: u64,
    ) -> Result<Option<MsgId>> {
        Ok(self
            .load_idem(tenant, ns, topic, producer)
            .await?
            .and_then(|v| v.receipts.get(&seq.to_string()).cloned()))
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

/// Drop oldest seq keys until `receipts.len() <= IDEM_RECEIPT_WINDOW`.
///
/// Steps:
/// 1. Return when the map is already within the window.
/// 2. Parse seq keys, sort ascending, remove the lowest until the cap holds.
fn trim_idem_receipts(v: &mut IdemValue) {
    if v.receipts.len() <= IDEM_RECEIPT_WINDOW {
        return;
    }
    let mut seqs: Vec<u64> = v.receipts.keys().filter_map(|k| k.parse().ok()).collect();
    seqs.sort_unstable();
    let drop_n = v.receipts.len() - IDEM_RECEIPT_WINDOW;
    for seq in seqs.into_iter().take(drop_n) {
        v.receipts.remove(&seq.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;

    #[tokio::test]
    async fn put_idem_receipts_batches_and_trims_oldest() {
        let store = Store::with_memory();
        let batch: Vec<(u64, MsgId)> = (0..3)
            .map(|seq| {
                (
                    seq,
                    MsgId {
                        ledger_id: 7,
                        entry_id: seq,
                    },
                )
            })
            .collect();
        store
            .put_idem_receipts("t", "n", "tp", "p1", &batch)
            .await
            .unwrap();
        let loaded = store
            .load_idem("t", "n", "tp", "p1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded.receipts.len(), 3);
        assert_eq!(loaded.last_seq, 2);
        assert_eq!(
            store
                .lookup_idem("t", "n", "tp", "p1", 1)
                .await
                .unwrap()
                .unwrap()
                .entry_id,
            1
        );

        let overflow: Vec<(u64, MsgId)> = (0..(IDEM_RECEIPT_WINDOW as u64 + 5))
            .map(|seq| {
                (
                    seq,
                    MsgId {
                        ledger_id: 1,
                        entry_id: seq,
                    },
                )
            })
            .collect();
        store
            .put_idem_receipts("t", "n", "tp", "p2", &overflow)
            .await
            .unwrap();
        let trimmed = store
            .load_idem("t", "n", "tp", "p2")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(trimmed.receipts.len(), IDEM_RECEIPT_WINDOW);
        assert!(trimmed.receipts.get("0").is_none());
        assert!(trimmed
            .receipts
            .get(&(IDEM_RECEIPT_WINDOW as u64 + 4).to_string())
            .is_some());
    }
}
