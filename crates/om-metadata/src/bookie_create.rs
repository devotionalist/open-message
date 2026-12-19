//! Durable writable high-water mark for ledger Create admission (design/07 §4.1).

use crate::{cas_json, get_json, meta_kv, BookieCreateCapacity, Error, Result, Store};

/// Purpose: Cluster key for the Create-admission high-water record.
///
/// Steps: return the constant `meta/bookie-create` path.
pub fn bookie_create_key() -> &'static str {
    meta_kv::BOOKIE_CREATE
}

impl Store {
    /// Load the durable writable high-water used by Create admission.
    ///
    /// Steps: `get_json` at [`bookie_create_key`]; propagate NotFound / decode errors.
    pub async fn get_bookie_create_capacity(&self) -> Result<crate::Record<BookieCreateCapacity>> {
        get_json::<BookieCreateCapacity>(self.raw.as_ref(), bookie_create_key()).await
    }

    /// Purpose: Raise the durable writable high-water if `highwater` is strictly larger.
    ///
    /// Steps:
    /// 1. Load the current record, or treat missing as high-water 0 / version 0.
    /// 2. If stored high-water is already ≥ `highwater`, return the stored value.
    /// 3. CAS the raised `BookieCreateCapacity`; retry a bounded number of times on conflict.
    ///
    /// Returns the high-water after the raise (stored or newly written).
    pub async fn raise_bookie_create_highwater(&self, highwater: u32) -> Result<u32> {
        let key = bookie_create_key();
        for _ in 0..16 {
            let (expect, current) =
                match get_json::<BookieCreateCapacity>(self.raw.as_ref(), key).await {
                    Ok(rec) => (rec.version, rec.value.writable_highwater),
                    Err(Error::NotFound) => (0, 0),
                    Err(e) => return Err(e),
                };
            if current >= highwater {
                return Ok(current);
            }
            let next = BookieCreateCapacity {
                writable_highwater: highwater,
            };
            match cas_json(self.raw.as_ref(), key, expect, &next).await {
                Ok(_) => return Ok(highwater),
                Err(Error::VersionConflict) => continue,
                Err(e) => return Err(e),
            }
        }
        Err(Error::VersionConflict)
    }

    /// Purpose: Set the durable writable high-water, including a planned scale-in lower.
    ///
    /// Steps:
    /// 1. Load the current version, or `0` if missing.
    /// 2. CAS `BookieCreateCapacity { writable_highwater }`.
    /// 3. Retry a bounded number of times on version conflict.
    ///
    /// Callers must refuse a value below the live writable count before invoking this.
    pub async fn set_bookie_create_highwater(&self, highwater: u32) -> Result<()> {
        let key = bookie_create_key();
        let next = BookieCreateCapacity {
            writable_highwater: highwater,
        };
        for _ in 0..16 {
            let expect = match get_json::<BookieCreateCapacity>(self.raw.as_ref(), key).await {
                Ok(rec) => rec.version,
                Err(Error::NotFound) => 0,
                Err(e) => return Err(e),
            };
            match cas_json(self.raw.as_ref(), key, expect, &next).await {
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
    use super::*;

    #[tokio::test]
    async fn raise_highwater_is_monotonic() {
        let store = Store::with_memory();
        assert_eq!(store.raise_bookie_create_highwater(6).await.unwrap(), 6);
        assert_eq!(store.raise_bookie_create_highwater(4).await.unwrap(), 6);
        assert_eq!(store.raise_bookie_create_highwater(8).await.unwrap(), 8);
        store.set_bookie_create_highwater(6).await.unwrap();
        let rec = store.get_bookie_create_capacity().await.unwrap();
        assert_eq!(rec.value.writable_highwater, 6);
    }
}
