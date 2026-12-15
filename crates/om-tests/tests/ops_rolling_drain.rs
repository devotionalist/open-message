//! Ops flow O1: rolling drain rejects new produces after ownership is drained.
//!
//! Requires remote OL (`BOOKIE_ADDRS`); skips when unavailable.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::RemoteOl;
use std::sync::Arc;
use std::time::Duration;

/// Produce succeeds, then `drain` causes subsequent produce to fail.
#[tokio::test]
async fn o1_rolling_drain() {
    let Ok(ol) = RemoteOl::from_env() else {
        eprintln!("skip o1_rolling_drain: BOOKIE_ADDRS / remote OL unavailable");
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let a = Broker::new(
        Config {
            broker_id: "a".into(),
            advertise: "a:1".into(),
            listen_addr: "127.0.0.1:0".into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            ..Default::default()
        },
        BrokerDeps {
            meta: Arc::clone(&meta),
            ol,
        },
    );
    a.start().await.unwrap();
    a.produce("public/default/o1", "p", 1, false, b"1")
        .await
        .unwrap();
    a.drain().await.unwrap();
    assert!(a
        .produce("public/default/o1", "p", 2, false, b"2")
        .await
        .is_err());
    a.stop().await.unwrap();
}
