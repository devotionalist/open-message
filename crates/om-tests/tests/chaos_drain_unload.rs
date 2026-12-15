//! Chaos-style Drain → Unload → Acquire (design F-U1).
//!
//! Broker A produces and drains; broker B then produces on the same topic,
//! verifying ownership can move after drain/unload.
//!
//! Requires remote OL (`BOOKIE_ADDRS`); skips when unavailable.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::RemoteOl;
use std::sync::Arc;
use std::time::Duration;

/// After A drains, B can acquire the topic and produce successfully.
#[tokio::test]
async fn c3_drain_unload() {
    let Ok(ol) = RemoteOl::from_env() else {
        eprintln!("skip c3_drain_unload: BOOKIE_ADDRS / remote OL unavailable");
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let mk = |id: &str, adv: &str| {
        Broker::new(
            Config {
                broker_id: id.into(),
                advertise: adv.into(),
                listen_addr: "127.0.0.1:0".into(),
                admin_addr: String::new(),
                renew_every: Duration::from_secs(3600),
                lease_ttl: Duration::from_secs(15),
                ..Default::default()
            },
            BrokerDeps {
                meta: Arc::clone(&meta),
                ol: Arc::clone(&ol),
            },
        )
    };
    let a = mk("a", "a:1");
    let b = mk("b", "b:1");
    a.start().await.unwrap();
    b.start().await.unwrap();
    a.produce("public/default/c3", "p", 1, false, b"x")
        .await
        .unwrap();
    a.drain().await.unwrap();
    b.produce("public/default/c3", "p", 2, false, b"y")
        .await
        .unwrap();
}
