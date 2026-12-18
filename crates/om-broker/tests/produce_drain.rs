//! Integration: idempotent produce, drain rejects new work, and ownership handoff.
//!
//! Requires remote OL (`BOOKIE_ADDRS` + Oxia). Skips when unset so CI without
//! bookies still passes. Covers ownership lease exclusivity, drain/unload, and
//! a second broker acquiring the bundle after the owner unloads.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::{bundle_id_for_topic, Store};
use om_ol::RemoteOl;
use std::sync::Arc;
use std::time::Duration;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip produce_drain: remote OL unavailable ({e})");
            None
        }
    }
}

fn broker(
    id: &str,
    listen: &str,
    advertise: &str,
    meta: Arc<Store>,
    ol: Arc<RemoteOl>,
) -> Arc<Broker> {
    Broker::new(
        Config {
            broker_id: id.into(),
            advertise: advertise.into(),
            listen_addr: listen.into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            // Single bundle so dual-broker tests stay on one ownership key.
            num_bundles: 1,
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    )
}

#[tokio::test]
async fn produce_idempotent_and_drain() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let a = broker(
        "a",
        "127.0.0.1:0",
        "a:1",
        Arc::clone(&meta),
        Arc::clone(&ol),
    );
    let b = broker("b", "127.0.0.1:0", "b:1", Arc::clone(&meta), ol);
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
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let a = broker(
        "a",
        "127.0.0.1:0",
        "a:1",
        Arc::clone(&meta),
        Arc::clone(&ol),
    );
    let b = broker("b", "127.0.0.1:0", "b:1", Arc::clone(&meta), ol);
    a.start().await.unwrap();
    b.start().await.unwrap();
    a.produce("public/default/fo", "p", 1, false, b"x")
        .await
        .unwrap();
    assert!(b
        .produce("public/default/fo", "p", 2, false, b"y")
        .await
        .is_err());
    let bid = bundle_id_for_topic("public", "default", "fo", 1);
    a.unload_bundle(
        om_broker::keys::topic::DEFAULT_TENANT,
        om_broker::keys::topic::DEFAULT_NS,
        &bid,
    )
    .await
    .unwrap();
    // a still Serving → least-loaded tie still prefers "a"; drain so only b is eligible.
    a.drain().await.unwrap();
    b.produce("public/default/fo", "p", 3, false, b"z")
        .await
        .unwrap();
    a.stop().await.unwrap();
    b.stop().await.unwrap();
}

#[tokio::test]
async fn least_loaded_spreads_unowned_bundles() {
    let Some(ol) = require_ol() else {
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
            num_bundles: 4,
            ..Default::default()
        },
        BrokerDeps {
            meta: Arc::clone(&meta),
            ol: Arc::clone(&ol),
        },
    );
    let b = Broker::new(
        Config {
            broker_id: "b".into(),
            advertise: "b:1".into(),
            listen_addr: "127.0.0.1:0".into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 4,
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    );
    a.start().await.unwrap();
    b.start().await.unwrap();

    // demo → bundle idx1, demo1 → idx2 (different ownership keys).
    // Tie → lexicographically smaller "a" acquires first unowned bundle.
    a.produce("public/default/demo", "p", 1, false, b"1")
        .await
        .unwrap();
    // Now b is cooler (0 vs 1); produce on a different bundle via b.
    b.produce("public/default/demo1", "p", 1, false, b"2")
        .await
        .unwrap();
    let loads_a = a.broker_loads().await.unwrap();
    let ca = loads_a
        .iter()
        .find(|l| l.broker_id == "a")
        .map(|l| l.owned_bundles)
        .unwrap_or(0);
    let cb = loads_a
        .iter()
        .find(|l| l.broker_id == "b")
        .map(|l| l.owned_bundles)
        .unwrap_or(0);
    assert!(
        ca >= 1 && cb >= 1,
        "expected both owners, got a={ca} b={cb}"
    );

    a.stop().await.unwrap();
    b.stop().await.unwrap();
}
