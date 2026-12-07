use crate::{
    cas_json, get_json, ownership_key, Error, OwnershipRecord, Result, Store,
};

impl Store {
    pub async fn try_acquire(
        &self,
        ns: &str,
        bundle_id: &str,
        broker_id: &str,
        broker_addr: &str,
        lease_ttl_ms: i64,
    ) -> Result<(OwnershipRecord, u64)> {
        let key = ownership_key(ns, bundle_id);
        let now = self.clock.now_unix_milli();
        let mut expect = 0u64;
        let mut next = OwnershipRecord {
            broker_id: broker_id.to_string(),
            broker_addr: broker_addr.to_string(),
            epoch: 1,
            lease_expire_at: now + lease_ttl_ms,
            last_renew_at: Some(now),
            ..Default::default()
        };
        match get_json::<OwnershipRecord>(self.raw.as_ref(), &key).await {
            Ok(rec) => {
                expect = rec.version;
                let owned = rec.value;
                let alive = !owned.broker_id.is_empty() && now <= owned.lease_expire_at;
                if alive && owned.broker_id != broker_id {
                    return Err(Error::CasRejected);
                }
                next.epoch = owned.epoch + 1;
                if alive && owned.broker_id == broker_id {
                    next.epoch = owned.epoch;
                }
            }
            Err(Error::NotFound) => {}
            Err(e) => return Err(e),
        }
        let ver = cas_json(self.raw.as_ref(), &key, expect, &next).await?;
        Ok((next, ver))
    }

    pub async fn renew(
        &self,
        ns: &str,
        bundle_id: &str,
        broker_id: &str,
        epoch: u64,
        lease_ttl_ms: i64,
    ) -> Result<OwnershipRecord> {
        let key = ownership_key(ns, bundle_id);
        let rec = get_json::<OwnershipRecord>(self.raw.as_ref(), &key).await?;
        if rec.value.broker_id != broker_id || rec.value.epoch != epoch {
            return Err(Error::CasRejected);
        }
        let now = self.clock.now_unix_milli();
        let mut next = rec.value;
        next.lease_expire_at = now + lease_ttl_ms;
        next.last_renew_at = Some(now);
        cas_json(self.raw.as_ref(), &key, rec.version, &next).await?;
        Ok(next)
    }

    pub async fn unload(
        &self,
        ns: &str,
        bundle_id: &str,
        broker_id: &str,
        epoch: u64,
    ) -> Result<()> {
        let key = ownership_key(ns, bundle_id);
        let rec = get_json::<OwnershipRecord>(self.raw.as_ref(), &key).await?;
        if rec.value.broker_id != broker_id || rec.value.epoch != epoch {
            return Err(Error::CasRejected);
        }
        let empty = OwnershipRecord::default();
        cas_json(self.raw.as_ref(), &key, rec.version, &empty).await?;
        Ok(())
    }

    pub async fn assign_standby(
        &self,
        ns: &str,
        bundle_id: &str,
        standby_id: &str,
        standby_addr: &str,
    ) -> Result<()> {
        let key = ownership_key(ns, bundle_id);
        let rec = get_json::<OwnershipRecord>(self.raw.as_ref(), &key).await?;
        if rec.value.broker_id.is_empty() {
            return Err(Error::CasRejected);
        }
        let now = self.clock.now_unix_milli();
        let mut next = rec.value;
        next.standby = Some(crate::StandbyInfo {
            broker_id: standby_id.into(),
            broker_addr: standby_addr.into(),
            sync_epoch: next.epoch,
            ready: true,
            assigned_at: now,
        });
        cas_json(self.raw.as_ref(), &key, rec.version, &next).await?;
        Ok(())
    }

    pub async fn promote_standby(
        &self,
        ns: &str,
        bundle_id: &str,
        standby_id: &str,
        lease_ttl_ms: i64,
    ) -> Result<OwnershipRecord> {
        let key = ownership_key(ns, bundle_id);
        let rec = get_json::<OwnershipRecord>(self.raw.as_ref(), &key).await?;
        let Some(sb) = rec.value.standby.clone() else {
            return Err(Error::CasRejected);
        };
        if sb.broker_id != standby_id || !sb.ready {
            return Err(Error::CasRejected);
        }
        let now = self.clock.now_unix_milli();
        let next = OwnershipRecord {
            broker_id: standby_id.into(),
            broker_addr: sb.broker_addr,
            epoch: rec.value.epoch + 1,
            lease_expire_at: now + lease_ttl_ms,
            last_renew_at: Some(now),
            ..Default::default()
        };
        cas_json(self.raw.as_ref(), &key, rec.version, &next).await?;
        Ok(next)
    }

    pub async fn lookup(&self, ns: &str, bundle_id: &str) -> Result<OwnershipRecord> {
        let rec = get_json::<OwnershipRecord>(self.raw.as_ref(), &ownership_key(ns, bundle_id)).await?;
        Ok(rec.value)
    }
}