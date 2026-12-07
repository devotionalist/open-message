use crate::{
    cas_json, get_json, index_key, Error, LedgerIndexValue, Record, Result, Store,
};

impl Store {
    pub async fn get_index(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
    ) -> Result<Record<LedgerIndexValue>> {
        get_json(self.raw.as_ref(), &index_key(tenant, ns, topic)).await
    }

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

    pub async fn append_open_ledger(
        &self,
        tenant: &str,
        ns: &str,
        topic: &str,
        new_id: u64,
    ) -> Result<()> {
        let key = index_key(tenant, ns, topic);
        for _ in 0..16 {
            let (expect, mut v) = match get_json::<LedgerIndexValue>(self.raw.as_ref(), &key).await {
                Ok(rec) => {
                    let mut v = rec.value;
                    if v.ledger_ids.iter().any(|id| *id == new_id) {
                        if v.open_ledger_id == Some(new_id) {
                            return Ok(());
                        }
                        v.open_ledger_id = Some(new_id);
                        v.open_state_hint = Some("OPEN".into());
                        (rec.version, v)
                    } else {
                        v.ledger_ids.push(new_id);
                        v.open_ledger_id = Some(new_id);
                        v.open_state_hint = Some("OPEN".into());
                        (rec.version, v)
                    }
                }
                Err(Error::NotFound) => (
                    0,
                    LedgerIndexValue {
                        ledger_ids: vec![new_id],
                        open_ledger_id: Some(new_id),
                        open_state_hint: Some("OPEN".into()),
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
            rec.value.open_state_hint = Some("NONE".into());
        }
        cas_json(self.raw.as_ref(), &key, rec.version, &rec.value).await?;
        Ok(())
    }
}