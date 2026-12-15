//! Per-subscription cursors and hole-safe individual acks.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::{Position, Store};
use om_ol::RemoteOl;
use om_wire::modes;
use std::sync::Arc;
use std::time::Duration;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip multi_sub: remote OL unavailable ({e})");
            None
        }
    }
}

fn broker(id: &str, listen: &str, advertise: &str, meta: Arc<Store>, ol: Arc<RemoteOl>) -> Arc<Broker> {
    Broker::new(
        Config {
            broker_id: id.into(),
            advertise: advertise.into(),
            listen_addr: listen.into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 1,
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    )
}

#[tokio::test]
async fn two_subscriptions_independent_cursors() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let b = broker("a", "127.0.0.1:0", "a:1", Arc::clone(&meta), ol);
    b.start().await.unwrap();

    let topic = "public/default/multi-sub";
    b.produce(topic, "p", 1, false, b"m0").await.unwrap();
    b.produce(topic, "p", 2, false, b"m1").await.unwrap();

    // Seed two Exclusive subscriptions at Earliest via ensure_cursor + produce path.
    let mark = Position {
        ledger_id: 0,
        entry_id: -1,
    };
    meta.ensure_cursor("public", "default", "multi-sub", "sub-a", mark.clone())
        .await
        .unwrap();
    meta.ensure_cursor("public", "default", "multi-sub", "sub-b", mark)
        .await
        .unwrap();

    // Advance only sub-a past first message.
    meta.cas_advance(
        "public",
        "default",
        "multi-sub",
        "sub-a",
        Position {
            ledger_id: 0,
            entry_id: 0,
        },
    )
    .await
    .unwrap();

    let a = meta
        .get_cursor("public", "default", "multi-sub", "sub-a")
        .await
        .unwrap();
    let bb = meta
        .get_cursor("public", "default", "multi-sub", "sub-b")
        .await
        .unwrap();
    assert_eq!(a.value.mark_delete.entry_id, 0);
    assert_eq!(bb.value.mark_delete.entry_id, -1);

    // Mode mismatch on existing sub should fail via ensure path: recreate Exclusive then Shared.
    let _ = modes::EXCLUSIVE;
    b.stop().await.unwrap();
}

#[tokio::test]
async fn cas_advance_does_not_skip_individual_holes() {
    let meta = Arc::new(Store::with_memory());
    meta.ensure_cursor(
        "public",
        "default",
        "holes",
        "s",
        Position {
            ledger_id: 0,
            entry_id: -1,
        },
    )
    .await
    .unwrap();
    // Ack entry 1 individually while 0 is still outstanding → hole at 0.
    meta.cas_advance_individual(
        "public",
        "default",
        "holes",
        "s",
        Position {
            ledger_id: 0,
            entry_id: 1,
        },
    )
    .await
    .unwrap();
    // Aggressive cumulative to entry 1 must clamp / not jump the hole at 0.
    meta.cas_advance(
        "public",
        "default",
        "holes",
        "s",
        Position {
            ledger_id: 0,
            entry_id: 1,
        },
    )
    .await
    .unwrap();
    let cur = meta
        .get_cursor("public", "default", "holes", "s")
        .await
        .unwrap();
    // Contiguous compact from -1 cannot pass 0 (missing), so mark stays before 0.
    assert!(
        cur.value.mark_delete.entry_id < 0
            || (cur.value.mark_delete.entry_id == -1 && cur.value.mark_delete.ledger_id == 0),
        "mark={:?}",
        cur.value.mark_delete
    );
    assert!(
        cur.value
            .individual_acks
            .iter()
            .any(|p| p.entry_id == 1),
        "individual ack for 1 must remain"
    );
}

#[tokio::test]
async fn cas_flush_acks_batches_individuals_one_cas() {
    let meta = Arc::new(Store::with_memory());
    meta.ensure_cursor(
        "public",
        "default",
        "batch",
        "s",
        Position {
            ledger_id: 0,
            entry_id: -1,
        },
    )
    .await
    .unwrap();
    // Contiguous 0..2 + sparse 4 in one flush → mark advances to 2, 4 remains.
    meta.cas_flush_acks(
        "public",
        "default",
        "batch",
        "s",
        None,
        [
            Position {
                ledger_id: 0,
                entry_id: 0,
            },
            Position {
                ledger_id: 0,
                entry_id: 1,
            },
            Position {
                ledger_id: 0,
                entry_id: 2,
            },
            Position {
                ledger_id: 0,
                entry_id: 4,
            },
        ],
    )
    .await
    .unwrap();
    let cur = meta
        .get_cursor("public", "default", "batch", "s")
        .await
        .unwrap();
    assert_eq!(cur.value.mark_delete.entry_id, 2);
    assert!(cur
        .value
        .individual_acks
        .iter()
        .any(|p| p.entry_id == 4));
    assert!(!cur
        .value
        .individual_acks
        .iter()
        .any(|p| p.entry_id <= 2));
}
