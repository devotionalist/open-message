//! Bundle ownership acquire / renew / unload / standby promote (CAS on OwnershipRecord).

use crate::{cas_json, get_json, meta_kv, ownership_key, Error, OwnershipRecord, Result, Store};

impl Store {
    /// Try to become owner of `(tenant, ns, bundle_id)`.
    ///
    /// Steps:
    /// 1. Read current ownership (or treat missing as empty).
    /// 2. If another broker holds a non-expired lease, return `CasRejected`.
    /// 3. Build next record: bump epoch (or keep epoch on same-broker re-acquire),
    ///    set `lease_expire_at = now + lease_ttl_ms`.
    /// 4. CAS the record; return `(OwnershipRecord, new_version)`.
    pub async fn try_acquire(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
        broker_id: &str,
        broker_addr: &str,
        lease_ttl_ms: i64,
    ) -> Result<(OwnershipRecord, u64)> {
        let key = ownership_key(tenant, ns, bundle_id);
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

    /// Extend the lease for the current `(broker_id, epoch)` owner.
    ///
    /// Steps:
    /// 1. Load ownership; reject if `broker_id`/`epoch` mismatch (`CasRejected`).
    /// 2. Set `lease_expire_at` and `last_renew_at` from the clock.
    /// 3. CAS and return the updated record.
    pub async fn renew(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
        broker_id: &str,
        epoch: u64,
        lease_ttl_ms: i64,
    ) -> Result<OwnershipRecord> {
        let key = ownership_key(tenant, ns, bundle_id);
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

    /// Clear ownership if still held at `(broker_id, epoch)` (drain/unload path).
    ///
    /// Steps:
    /// 1. Load ownership; reject on id/epoch mismatch.
    /// 2. CAS an empty `OwnershipRecord` at the current version.
    pub async fn unload(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
        broker_id: &str,
        epoch: u64,
    ) -> Result<()> {
        let key = ownership_key(tenant, ns, bundle_id);
        let rec = get_json::<OwnershipRecord>(self.raw.as_ref(), &key).await?;
        if rec.value.broker_id != broker_id || rec.value.epoch != epoch {
            return Err(Error::CasRejected);
        }
        let empty = OwnershipRecord::default();
        cas_json(self.raw.as_ref(), &key, rec.version, &empty).await?;
        Ok(())
    }

    /// Admin force-clear: delete the ownership key regardless of holder (tenant/ns cascade).
    ///
    /// Steps:
    /// 1. Load current version (`NotFound` → Ok).
    /// 2. `raw.delete` with retries on version conflict.
    pub async fn force_clear_ownership(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
    ) -> Result<()> {
        let key = ownership_key(tenant, ns, bundle_id);
        for _ in 0..16 {
            let expect = match get_json::<OwnershipRecord>(self.raw.as_ref(), &key).await {
                Ok(rec) => rec.version,
                Err(Error::NotFound) => return Ok(()),
                Err(e) => return Err(e),
            };
            match self.raw.delete(&key, expect).await {
                Ok(()) => return Ok(()),
                Err(Error::VersionConflict) => continue,
                Err(Error::NotFound) => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Attach a warm standby to the current owner record.
    ///
    /// Steps:
    /// 1. Load ownership; reject if there is no live owner.
    /// 2. Set `standby` (ready=true, sync_epoch=owner epoch, assigned_at=now).
    /// 3. CAS the updated record.
    pub async fn assign_standby(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
        standby_id: &str,
        standby_addr: &str,
    ) -> Result<()> {
        let key = ownership_key(tenant, ns, bundle_id);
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

    /// Promote a ready standby to owner (new epoch, fresh lease).
    ///
    /// Steps:
    /// 1. Load ownership; require a ready `standby` matching `standby_id`.
    /// 2. Build a new owner record from standby addr, `epoch + 1`, fresh lease.
    /// 3. CAS (clears previous standby) and return the new ownership.
    pub async fn promote_standby(
        &self,
        tenant: &str,
        ns: &str,
        bundle_id: &str,
        standby_id: &str,
        lease_ttl_ms: i64,
    ) -> Result<OwnershipRecord> {
        let key = ownership_key(tenant, ns, bundle_id);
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

    /// Read current ownership without mutating it.
    ///
    /// Steps: get ownership key → deserialize `OwnershipRecord` → return value
    /// (errors with `NotFound` if absent).
    pub async fn lookup(&self, tenant: &str, ns: &str, bundle_id: &str) -> Result<OwnershipRecord> {
        let rec =
            get_json::<OwnershipRecord>(self.raw.as_ref(), &ownership_key(tenant, ns, bundle_id)).await?;
        Ok(rec.value)
    }

    /// List bundle ownership records.
    ///
    /// Steps:
    /// 1. `list_prefix("own/")`.
    /// 2. Parse `own/{tenant}/{ns}/{bundle_id}` (`splitn` 3).
    /// 3. `lookup` each triple; skip `NotFound`.
    pub async fn list_ownerships(&self) -> Result<Vec<(String, String, String, OwnershipRecord)>> {
        let prefix = format!("{}/", meta_kv::OWN);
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
            let (tenant, ns, bundle) = (parts[0], parts[1], parts[2]);
            match self.lookup(tenant, ns, bundle).await {
                Ok(rec) => out.push((
                    tenant.to_string(),
                    ns.to_string(),
                    bundle.to_string(),
                    rec,
                )),
                Err(Error::NotFound) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }
}
