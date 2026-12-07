use crate::{cas_json, get_json, node_key, BrokerNode, Error, Result, Store};

impl Store {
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

    pub async fn list_brokers(&self) -> Result<Vec<String>> {
        let keys = self.raw.list_prefix("node/broker/").await?;
        Ok(keys
            .into_iter()
            .filter_map(|k| k.strip_prefix("node/broker/").map(|s| s.to_string()))
            .collect())
    }
}