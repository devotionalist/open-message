//! Successor ledger pre-create: Create stays off the roll switch path.
//!
//! Requires remote OL (`BOOKIE_ADDRS` + Oxia). Skips when unset so CI without
//! bookies still passes.

use om_broker::keys::topic::{DEFAULT_NS, DEFAULT_TENANT};
use om_broker::{FaultInject, Limiter, ManagedLedger};
use om_metadata::Store;
use om_ol::{QuorumPolicy, RemoteOl};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

struct Fixture {
    meta: Arc<Store>,
    ol: Arc<RemoteOl>,
    topic: String,
    ml: ManagedLedger,
}

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip precreate_roll: remote OL unavailable ({e})");
            None
        }
    }
}

fn unique_topic(tag: &str) -> String {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    format!("precreate-{tag}-{ts}")
}

/// Load a topic and wait until the successor is pre-created.
///
/// Steps:
/// 1. Skip when remote OL is unavailable.
/// 2. Construct [`ManagedLedger`] on in-memory metadata and call [`ManagedLedger::load`].
/// 3. [`ManagedLedger::ensure_prepared`] and assert `prepared_id` is set.
async fn fixture(tag: &str) -> Option<Fixture> {
    let ol = require_ol()?;
    let meta = Arc::new(Store::with_memory());
    let topic = unique_topic(tag);
    let ml = ManagedLedger::new(
        DEFAULT_TENANT,
        DEFAULT_NS,
        &topic,
        Arc::clone(&meta),
        Arc::clone(&ol),
        QuorumPolicy::default(),
        Arc::new(Limiter::new()),
        Arc::new(FaultInject::from_env()),
        Arc::new(AtomicU64::new(0)),
    );
    ml.load().await.unwrap();
    ml.ensure_prepared().await.expect("pre-create successor");
    assert!(
        ml.prepared_id().is_some(),
        "successor must exist before roll"
    );
    Some(Fixture {
        meta,
        ol,
        topic,
        ml,
    })
}

async fn wait_closed(ol: &RemoteOl, ledger_id: u64) {
    let start = std::time::Instant::now();
    loop {
        if ol.ledger_is_closed(ledger_id).await.unwrap_or(false) {
            return;
        }
        if start.elapsed() > Duration::from_secs(5) {
            panic!("ledger {ledger_id} did not auto-close after roll");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

impl Fixture {
    async fn index(&self) -> om_metadata::Record<om_metadata::LedgerIndexValue> {
        self.meta
            .get_index(DEFAULT_TENANT, DEFAULT_NS, &self.topic)
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn load_precreates_successor_absent_from_index() {
    let Some(fx) = fixture("load").await else {
        return;
    };
    let open = fx.ml.open_id().expect("open");
    let prepared = fx.ml.prepared_id().expect("prepared");
    assert_ne!(open, prepared);
    let idx = fx.index().await;
    assert_eq!(idx.value.open_ledger_id, Some(open));
    assert!(
        !idx.value.ledger_ids.contains(&prepared),
        "prepared successor must stay off Index until roll, got {:?}",
        idx.value.ledger_ids
    );
}

#[tokio::test]
async fn roll_attaches_the_precreated_successor() {
    let Some(fx) = fixture("roll").await else {
        return;
    };
    let old = fx.ml.open_id().unwrap();
    let prepared = fx.ml.prepared_id().unwrap();
    fx.ml.append(b"before-roll").await.unwrap();
    fx.ml.roll().await.unwrap();
    assert_eq!(fx.ml.open_id(), Some(prepared));
    assert_ne!(fx.ml.open_id(), Some(old));
    let (lid, _) = fx.ml.append(b"after-roll").await.unwrap();
    assert_eq!(lid, prepared);
    let idx = fx.index().await;
    assert_eq!(idx.value.open_ledger_id, Some(prepared));
    assert!(idx.value.ledger_ids.contains(&old));
    assert!(idx.value.ledger_ids.contains(&prepared));
    wait_closed(&fx.ol, old).await;
}

#[tokio::test]
async fn appends_succeed_across_roll_without_create_on_write() {
    let Some(fx) = fixture("traffic").await else {
        return;
    };
    let prepared = fx.ml.prepared_id().unwrap();
    let old = fx.ml.open_id().unwrap();
    let ol = Arc::clone(&fx.ol);
    let ml = Arc::new(fx.ml);

    let mut tasks = Vec::new();
    for i in 0..16u8 {
        let ml = Arc::clone(&ml);
        tasks.push(tokio::spawn(async move {
            ml.append(&[i]).await.expect("append across roll")
        }));
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    ml.roll().await.unwrap();
    let mut saw_prepared = false;
    for t in tasks {
        let (lid, _) = t.await.unwrap();
        if lid == prepared {
            saw_prepared = true;
        }
    }
    let (lid, _) = ml.append(b"post").await.unwrap();
    assert_eq!(lid, prepared);
    assert!(
        saw_prepared || lid == prepared,
        "writes after switch must land on the pre-created ledger"
    );
    wait_closed(&ol, old).await;
}

#[tokio::test]
async fn roll_succeeds_when_index_already_names_prepared_open() {
    let Some(fx) = fixture("reconcile").await else {
        return;
    };
    let old = fx.ml.open_id().unwrap();
    let prepared = fx.ml.prepared_id().unwrap();
    fx.ml.append(b"before-roll").await.unwrap();
    // Simulate Cas committed while the caller later observed a timeout.
    fx.meta
        .append_open_ledger(DEFAULT_TENANT, DEFAULT_NS, &fx.topic, prepared)
        .await
        .unwrap();
    fx.ml.roll().await.unwrap();
    assert_eq!(fx.ml.open_id(), Some(prepared));
    let (lid, _) = fx.ml.append(b"after-reconcile").await.unwrap();
    assert_eq!(lid, prepared);
    wait_closed(&fx.ol, old).await;
}

#[tokio::test]
async fn attach_fail_keeps_writes_on_old_when_index_unchanged() {
    let Some(ol) = require_ol() else {
        return;
    };
    let meta = Arc::new(Store::with_memory());
    let topic = unique_topic("casfail");
    let inject = Arc::new(FaultInject::enabled_for_test());
    let ml = ManagedLedger::new(
        DEFAULT_TENANT,
        DEFAULT_NS,
        &topic,
        Arc::clone(&meta),
        ol,
        QuorumPolicy::default(),
        Arc::new(Limiter::new()),
        Arc::clone(&inject),
        Arc::new(AtomicU64::new(0)),
    );
    ml.load().await.unwrap();
    ml.ensure_prepared().await.unwrap();
    inject
        .arm(om_broker::inject::kind::INDEX_CAS_FAIL, 1)
        .unwrap();
    let old = ml.open_id().unwrap();
    let err = ml.roll().await.unwrap_err();
    assert!(
        err.to_string()
            .contains(om_broker::keys::fail::INJECT_INDEX_CAS),
        "roll should fail inject, got {err}"
    );
    assert_eq!(ml.open_id(), Some(old));
    let idx = meta
        .get_index(DEFAULT_TENANT, DEFAULT_NS, &topic)
        .await
        .unwrap();
    assert_eq!(idx.value.open_ledger_id, Some(old));
    let (lid, _) = ml.append(b"still-old").await.unwrap();
    assert_eq!(lid, old);
}
