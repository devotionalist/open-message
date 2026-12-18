//! Owner trim: CLOSED prefix unlink after every durable cursor has passed.
//!
//! Requires remote OL (`BOOKIE_ADDRS` + Oxia). Skips when unset so CI without
//! bookies still passes.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::{NamespacePolicyValue, Position, Store};
use om_ol::RemoteOl;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip trim: remote OL unavailable ({e})");
            None
        }
    }
}

fn broker(meta: Arc<Store>, ol: Arc<RemoteOl>, roll_max_entries: u64) -> Arc<Broker> {
    Broker::new(
        Config {
            broker_id: "trim-a".into(),
            advertise: "trim-a:1".into(),
            listen_addr: "127.0.0.1:0".into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 1,
            roll_max_entries,
            trim_every: Duration::from_secs(3600),
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    )
}

fn unique_topic(tag: &str) -> String {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!("public/default/trim-{tag}-{ts}")
}

async fn produce_n(b: &Broker, topic: &str, n: u64) -> (u64, i64) {
    let mut last = (0u64, -1i64);
    for i in 1..=n {
        let (lid, eid) = b.produce(topic, "p", i, false, b"payload").await.unwrap();
        last = (lid, eid as i64);
    }
    last
}

#[tokio::test]
async fn no_durable_cursor_keeps_closed_ledger() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let b = broker(Arc::clone(&meta), ol, 1);
    b.start().await.unwrap();
    let topic = unique_topic("nosub");
    let (lid, _) = produce_n(&b, &topic, 2).await;
    b.trim_once().await;
    let before = meta
        .get_index("public", "default", topic.rsplit('/').next().unwrap())
        .await
        .unwrap();
    assert!(before.value.ledger_ids.contains(&lid));
    b.stop().await.unwrap();
}

#[tokio::test]
async fn fully_acked_open_rolls_then_trims_closed_prefix() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let b = broker(Arc::clone(&meta), Arc::clone(&ol), 4096);
    b.start().await.unwrap();
    let topic = unique_topic("acked");
    let physical = topic.rsplit('/').next().unwrap();
    let (lid, last) = produce_n(&b, &topic, 2).await;
    meta.ensure_cursor(
        "public",
        "default",
        physical,
        "s",
        Position {
            ledger_id: lid,
            entry_id: -1,
        },
    )
    .await
    .unwrap();
    meta.cas_advance(
        "public",
        "default",
        physical,
        "s",
        Position {
            ledger_id: lid,
            entry_id: last,
        },
    )
    .await
    .unwrap();

    b.trim_once().await;
    let idx = meta.get_index("public", "default", physical).await.unwrap();
    assert!(
        !idx.value.ledger_ids.contains(&lid),
        "fully acked CLOSED prefix must leave Index, got {:?}",
        idx.value.ledger_ids
    );
    assert!(idx.value.open_ledger_id.is_some());
    assert_ne!(idx.value.open_ledger_id, Some(lid));
    assert!(ol.last_entry_id(lid).await.is_err() || ol.ledger_is_closed(lid).await.is_err());
    b.stop().await.unwrap();
}

#[tokio::test]
async fn lagging_cursor_blocks_trim() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let b = broker(Arc::clone(&meta), ol, 1);
    b.start().await.unwrap();
    let topic = unique_topic("lag");
    let physical = topic.rsplit('/').next().unwrap();
    let (lid, last) = produce_n(&b, &topic, 2).await;
    meta.ensure_cursor(
        "public",
        "default",
        physical,
        "fast",
        Position {
            ledger_id: lid,
            entry_id: last,
        },
    )
    .await
    .unwrap();
    meta.ensure_cursor(
        "public",
        "default",
        physical,
        "slow",
        Position {
            ledger_id: lid,
            entry_id: -1,
        },
    )
    .await
    .unwrap();

    b.trim_once().await;
    let idx = meta.get_index("public", "default", physical).await.unwrap();
    assert!(
        idx.value.ledger_ids.contains(&lid),
        "lagging cursor must keep the ledger"
    );
    b.stop().await.unwrap();
}

#[tokio::test]
async fn retention_holds_fully_acked_ledger() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let b = broker(Arc::clone(&meta), ol, 4096);
    b.start().await.unwrap();
    meta.put_ns_policy(
        "public",
        "default",
        &NamespacePolicyValue {
            retention_ms: 3_600_000,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let topic = unique_topic("ret");
    let physical = topic.rsplit('/').next().unwrap();
    let (lid, last) = produce_n(&b, &topic, 2).await;
    meta.ensure_cursor(
        "public",
        "default",
        physical,
        "s",
        Position {
            ledger_id: lid,
            entry_id: -1,
        },
    )
    .await
    .unwrap();
    meta.cas_advance(
        "public",
        "default",
        physical,
        "s",
        Position {
            ledger_id: lid,
            entry_id: last,
        },
    )
    .await
    .unwrap();

    b.trim_once().await;
    let held = meta.get_index("public", "default", physical).await.unwrap();
    assert!(
        held.value.ledger_ids.contains(&lid),
        "retention must keep a fully acked ledger"
    );
    assert!(held.value.fully_acked_at.contains_key(&lid) || held.value.open_ledger_id == Some(lid));
    b.stop().await.unwrap();
}
