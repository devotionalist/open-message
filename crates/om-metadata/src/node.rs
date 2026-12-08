//! Broker node registration keys under `node/broker/{id}`.

use crate::{cas_json, get_json, meta_kv, node_key, BrokerNode, Error, Result, Store};

impl Store {
    /// Upsert a broker node record (CAS with current version or create at 0).
    ///
    /// Steps:
    /// 1. Load existing node version, or expect `0` if missing.
    /// 2. CAS the provided `BrokerNode` JSON.
    pub async fn put_node(&self, broker_id: &str, node: &BrokerNode) -> Result<()> {
        let key = node_key(broker_id);
        let expect = match get_json::<BrokerNode>(self.raw.as_ref(), &key).await {
            Ok(rec) => rec.version,
            Err(Error::NotFound) => 0,
            Err(e) => return Err(e),
        };
        cas_json(self.raw.as_ref(), &key, expect, node).await?;
        Ok(())
    }

    /// List registered broker ids from the `node/broker/` prefix.
    ///
    /// Steps: `list_prefix("node/broker/")` → strip prefix → return broker ids.
    pub async fn list_brokers(&self) -> Result<Vec<String>> {
        let keys = self.raw.list_prefix(meta_kv::NODE_BROKER_PREFIX).await?;
        Ok(keys
            .into_iter()
            .filter_map(|k| {
                k.strip_prefix(meta_kv::NODE_BROKER_PREFIX)
                    .map(|s| s.to_string())
            })
            .collect())
    }

    /// Load one broker node registration by id.
    ///
    /// Steps: `get_json` at [`node_key`]; propagate NotFound / decode errors.
    pub async fn get_node(&self, broker_id: &str) -> Result<crate::Record<BrokerNode>> {
        get_json::<BrokerNode>(self.raw.as_ref(), &node_key(broker_id)).await
    }
}
