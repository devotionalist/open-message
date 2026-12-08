//! Integration: idempotent produce, drain rejects new work, and ownership handoff.
//!
//! Covers ownership lease exclusivity, drain/unload, and a second broker acquiring
//! the bundle after the owner unloads.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::MemoryOl;
use std::sync::Arc;
use std::time::Duration;

fn broker(id: &str, listen: &str, advertise: &str, meta: Arc<Store>) -> Arc<Broker> {
    let ol = MemoryOl::qa1();
    Broker::new(
        Config {
            broker_id: id.into(),
            advertise: advertise.into(),
            listen_addr: listen.into(),
            admin_addr: String::new(),
            auth_token: String::new(),
            lease_ttl: Duration::from_secs(15),
            renew_every: Duration::from_secs(3600),
            roll_every: None,
            quorum: Default::default(),
            persist_idem: true,
            min_brokers: 1,
            min_bookies: 1,
        },
        BrokerDeps { meta, ol },
    )
}

#[tokio::test]
async fn produce_idempotent_and_drain() {
    let meta = Arc::new(Store::with_memory());
    let a = broker("a", "127.0.0.1:0", "a:1", Arc::clone(&meta));
    let b = broker("b", "127.0.0.1:0", "b:1", Arc::clone(&meta));
    a.start().await.unwrap();
    b.start().await.unwrap();

    let (l1, e1) = a
        .produce("public/default/demo", "p1", 1, true, b"hello")
        .await
        .unwrap();
    let (l2, e2) = a
        .produce("public/default/demo", "p1", 1, true, b"hello")
        .await
        .unwrap();
    assert_eq!((l1, e1), (l2, e2));

    a.drain().await.unwrap();
    assert!(a
        .produce("public/default/demo", "p1", 2, false, b"x")
        .await
        .is_err());

    b.produce("public/default/demo", "p1", 3, false, b"y")
        .await
        .unwrap();

    a.stop().await.unwrap();
    b.stop().await.unwrap();
}

#[tokio::test]
async fn dual_broker_not_owner() {
    let meta = Arc::new(Store::with_memory());
    let a = broker("a", "127.0.0.1:0", "a:1", Arc::clone(&meta));
    let b = broker("b", "127.0.0.1:0", "b:1", Arc::clone(&meta));
    a.start().await.unwrap();
    b.start().await.unwrap();
    a.produce("public/default/fo", "p", 1, false, b"x")
        .await
        .unwrap();
    assert!(b
        .produce("public/default/fo", "p", 2, false, b"y")
        .await
        .is_err());
    a.unload_bundle(
        om_broker::keys::topic::DEFAULT_NS,
        om_broker::keys::topic::FULL_RANGE_BUNDLE,
    )
    .await
    .unwrap();
    b.produce("public/default/fo", "p", 3, false, b"z")
        .await
        .unwrap();
    a.stop().await.unwrap();
    b.stop().await.unwrap();
}
