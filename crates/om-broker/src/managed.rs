use om_metadata::Store;
use om_ol::{OlClient, QuorumPolicy};
use parking_lot::Mutex;
use std::sync::Arc;

pub struct ManagedLedger {
    pub tenant: String,
    pub namespace: String,
    pub topic: String,
    meta: Arc<Store>,
    ol: Arc<dyn OlClient>,
    policy: QuorumPolicy,
    inner: Mutex<Inner>,
}

struct Inner {
    ready: bool,
    open_id: Option<u64>,
    fenced: bool,
}

impl ManagedLedger {
    pub fn new(
        tenant: &str,
        ns: &str,
        topic: &str,
        meta: Arc<Store>,
        ol: Arc<dyn OlClient>,
        policy: QuorumPolicy,
    ) -> Self {
        Self {
            tenant: tenant.into(),
            namespace: ns.into(),
            topic: topic.into(),
            meta,
            ol,
            policy,
            inner: Mutex::new(Inner {
                ready: false,
                open_id: None,
                fenced: false,
            }),
        }
    }

    pub fn ready(&self) -> bool {
        let g = self.inner.lock();
        g.ready && !g.fenced
    }

    pub fn fence_local(&self) {
        let mut g = self.inner.lock();
        g.fenced = true;
        g.ready = false;
    }

    pub async fn load(&self) -> anyhow::Result<()> {
        match self
            .meta
            .get_index(&self.tenant, &self.namespace, &self.topic)
            .await
        {
            Ok(rec) => {
                if let Some(open) = rec.value.open_ledger_id {
                    match self.ol.fence_and_recover(open).await {
                        Ok(_) => {}
                        Err(e) => {
                            let _ = self.ol.mark_orphan(open).await;
                            return self
                                .reset_index_and_open(rec.version)
                                .await
                                .map_err(|e2| anyhow::anyhow!("{e}; reset: {e2}"));
                        }
                    }
                    return self.open_new().await;
                }
                self.open_new().await
            }
            Err(om_metadata::Error::NotFound) => self.open_new().await,
            Err(e) => Err(e.into()),
        }
    }

    async fn open_new(&self) -> anyhow::Result<()> {
        let id = self.ol.create(self.policy).await?;
        self.meta
            .append_open_ledger(&self.tenant, &self.namespace, &self.topic, id)
            .await?;
        let mut g = self.inner.lock();
        g.open_id = Some(id);
        g.ready = true;
        g.fenced = false;
        Ok(())
    }

    async fn reset_index_and_open(&self, expect: u64) -> anyhow::Result<()> {
        let id = self.ol.create(self.policy).await?;
        let v = om_metadata::LedgerIndexValue {
            ledger_ids: vec![id],
            open_ledger_id: Some(id),
            open_state_hint: Some("OPEN".into()),
            ..Default::default()
        };
        self.meta
            .cas_index(&self.tenant, &self.namespace, &self.topic, expect, &v)
            .await?;
        let mut g = self.inner.lock();
        g.open_id = Some(id);
        g.ready = true;
        g.fenced = false;
        Ok(())
    }

    pub async fn append(&self, payload: &[u8]) -> anyhow::Result<(u64, u64)> {
        let open_id = {
            let g = self.inner.lock();
            if !g.ready || g.fenced {
                anyhow::bail!("topic not ready");
            }
            g.open_id.ok_or_else(|| anyhow::anyhow!("no open ledger"))?
        };
        match self.ol.append(open_id, payload.to_vec()).await {
            Ok(eid) => Ok((open_id, eid)),
            Err(om_ol::Error::Fenced) | Err(om_ol::Error::Sealed) | Err(om_ol::Error::Unavailable(_)) => {
                self.ol.advance_ensemble(self.policy.e as usize);
                self.roll().await?;
                let open_id = self.inner.lock().open_id.unwrap();
                let eid = self.ol.append(open_id, payload.to_vec()).await?;
                Ok((open_id, eid))
            }
            Err(e) => Err(e.into()),
        }
    }

    pub async fn roll(&self) -> anyhow::Result<()> {
        let old = {
            let g = self.inner.lock();
            g.open_id.ok_or_else(|| anyhow::anyhow!("no open ledger"))?
        };
        if let Err(e) = self.ol.close(old).await {
            let _ = self.ol.fence_and_recover(old).await.map_err(|r| {
                anyhow::anyhow!("close={e} recover={r}")
            })?;
        }
        self.open_new().await
    }

    pub async fn close_for_unload(&self) -> anyhow::Result<()> {
        let old = {
            let mut g = self.inner.lock();
            g.fenced = true;
            g.ready = false;
            g.open_id.take()
        };
        if let Some(old) = old {
            if let Err(e) = self.ol.close(old).await {
                let _ = self.ol.fence_and_recover(old).await.map_err(|r| {
                    anyhow::anyhow!("close={e} recover={r}")
                })?;
            }
            let _ = self
                .meta
                .clear_open_ledger(&self.tenant, &self.namespace, &self.topic, old)
                .await;
        }
        Ok(())
    }

    pub async fn read_entry(&self, ledger_id: u64, entry_id: u64) -> anyhow::Result<Vec<u8>> {
        Ok(self.ol.read(ledger_id, entry_id).await?)
    }

    pub async fn last_entry_id(&self, ledger_id: u64) -> anyhow::Result<i64> {
        Ok(self.ol.last_entry_id(ledger_id).await?)
    }

    pub async fn ledger_ids(&self) -> anyhow::Result<Vec<u64>> {
        match self
            .meta
            .get_index(&self.tenant, &self.namespace, &self.topic)
            .await
        {
            Ok(rec) => Ok(rec.value.ledger_ids),
            Err(om_metadata::Error::NotFound) => Ok(vec![]),
            Err(e) => Err(e.into()),
        }
    }
}