//! v2 mapping: sibling partitions stride across bundles, and Admin create hops
//! each physical shard to its owner.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::{bundle_index_for_topic, physical_partition_leaf, BundleMapVersion, Store};
use om_ol::RemoteOl;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip partition_spread: remote OL unavailable ({e})");
            None
        }
    }
}

/// Bind `127.0.0.1:0`, record the port, then drop so the broker can listen.
fn free_local_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral");
    let addr = listener.local_addr().expect("local addr");
    drop(listener);
    format!("127.0.0.1:{}", addr.port())
}

fn broker(
    id: &str,
    listen: &str,
    advertise: &str,
    admin: &str,
    meta: Arc<Store>,
    ol: Arc<RemoteOl>,
) -> Arc<Broker> {
    Broker::new(
        Config {
            broker_id: id.into(),
            advertise: advertise.into(),
            listen_addr: listen.into(),
            admin_addr: admin.into(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 4,
            bundle_map_version: BundleMapVersion::V2,
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    )
}

#[tokio::test]
async fn v2_create_spreads_partitions_across_brokers() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let admin_a = free_local_addr();
    let admin_b = free_local_addr();
    let a = broker(
        "a",
        "127.0.0.1:0",
        "127.0.0.1:1",
        &admin_a,
        Arc::clone(&meta),
        Arc::clone(&ol),
    );
    let b = broker("b", "127.0.0.1:0", "127.0.0.1:2", &admin_b, meta, ol);
    a.start().await.unwrap();
    b.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let logical = "public/default/spread-v2";
    a.ensure_partitioned_topic(logical, 3).await.unwrap();

    let mut owners = Vec::new();
    let mut bundles = Vec::new();
    for i in 0..3 {
        let leaf = physical_partition_leaf("spread-v2", i);
        let idx = bundle_index_for_topic("public", "default", &leaf, 4, BundleMapVersion::V2);
        bundles.push(idx);
        let stats = a
            .topic_stats_json(&format!("public/default/{leaf}"))
            .await
            .unwrap();
        let v: serde_json::Value = serde_json::from_str(&stats).unwrap();
        let owner = v["owner"]["brokerId"].as_str().unwrap_or("").to_string();
        assert!(!owner.is_empty(), "partition {i} missing owner: {stats}");
        owners.push(owner);
    }
    let uniq_bundles: std::collections::HashSet<_> = bundles.iter().copied().collect();
    assert_eq!(uniq_bundles.len(), 3, "v2 bundles {bundles:?}");
    let uniq_owners: std::collections::HashSet<_> = owners.iter().cloned().collect();
    assert!(
        uniq_owners.len() >= 2,
        "expected partitions on both brokers, owners={owners:?} bundles={bundles:?}"
    );

    a.stop().await.unwrap();
    b.stop().await.unwrap();
}
