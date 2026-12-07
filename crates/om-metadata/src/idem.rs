use crate::{
    cas_json, get_json, idem_key, Error, IdemValue, MsgId, Result, Store,
};

impl Store {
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

    pub async fn lookup_idem(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        producer: &str,
        seq: u64,
    ) -> Result<Option<MsgId>> {
        match get_json::<IdemValue>(
            self.raw.as_ref(),
            &idem_key(tenant, ns, topic, producer),
        )
        .await
        {
            Ok(rec) => Ok(rec.value.receipts.get(&seq.to_string()).cloned()),
            Err(Error::NotFound) => Ok(None),
            Err(e) => Err(e),
        }
    }
}