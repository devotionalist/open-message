//! Concurrent first Produce on a new topic must share one ledger chain.
//!
//! Two loads without a per-topic mutex can each Create+attach, fence the other's
//! open ledger, and leave Subscribe Earliest on a successor. Requires remote OL.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::RemoteOl;
use std::sync::Arc;
use std::time::Duration;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip concurrent_load: remote OL unavailable ({e})");
            None
        }
    }
}

fn broker(ol: Arc<RemoteOl>) -> Arc<Broker> {
    Broker::new(
        Config {
            broker_id: "conc-load".into(),
            advertise: "127.0.0.1:1".into(),
            listen_addr: "127.0.0.1:0".into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 1,
            ..Default::default()
        },
        BrokerDeps {
            meta: Arc::new(Store::with_memory()),
            ol,
        },
    )
}

#[tokio::test]
async fn concurrent_first_produce_keeps_one_ledger() {
    let Some(ol) = require_ol() else {
        return;
    };
    let b = broker(ol);
    b.start().await.unwrap();

    let topic = "public/default/conc-first-produce";
    let mut joins = Vec::new();
    for i in 0..8u64 {
        let b = Arc::clone(&b);
        joins.push(tokio::spawn(async move {
            b.produce(topic, "p", i, false, b"m").await
        }));
    }
    let mut lids = Vec::new();
    for j in joins {
        let (lid, _) = j.await.unwrap().unwrap();
        lids.push(lid);
    }
    lids.sort_unstable();
    lids.dedup();
    assert_eq!(
        lids.len(),
        1,
        "concurrent first produce must stay on one ledger, got {lids:?}"
    );

    b.stop().await.unwrap();
}
