//! Oxia notifications → reconcile ping (design/20 §3.1 watch path).
//!
//! Uses a dedicated Oxia client (separate from the sync bridge) so the
//! notification stream never blocks LedgerMeta get/put.

use std::sync::mpsc::SyncSender;
use std::thread;
use std::time::Duration;

use open_ledger_client::bookie_registry::keys as reg_keys;
use oxia::{Notification, OxiaClient};

/// Spawn a background watch that pings `notify` when bookie registry keys change.
///
/// Steps:
/// 1. Dedicated OS thread + **compio** runtime (`oxia-client` is not Tokio-native).
/// 2. Connect Oxia at `addr` and subscribe to cluster notifications.
/// 3. On KeyCreated/Modified/Deleted under `/open-ledger/bookies/`, `try_send` ping.
/// 4. On stream end / error: warn, sleep, reconnect.
///
/// Failure: connect errors are logged and retried; never panics into the broker.
pub fn spawn_bookie_registry_watch(addr: String, notify: SyncSender<()>) {
    thread::Builder::new()
        .name("ol-bookie-watch".into())
        .spawn(move || loop {
            if let Err(err) = run_watch_once(&addr, &notify) {
                tracing::warn!(%err, "bookie registry watch ended; retrying");
            }
            thread::sleep(Duration::from_secs(2));
        })
        .expect("spawn ol-bookie-watch");
}

fn run_watch_once(addr: &str, notify: &SyncSender<()>) -> Result<(), String> {
    // Same bridge pattern as `om_metadata::oxia_store`: OxiaClient must live on compio.
    let rt = compio::runtime::Runtime::new().map_err(|e| e.to_string())?;
    rt.block_on(async {
        let client = OxiaClient::connect(addr)
            .await
            .map_err(|e| format!("oxia connect: {e}"))?;
        let mut stream = client
            .notifications()
            .await
            .map_err(|e| format!("oxia notifications: {e}"))?;
        tracing::info!(%addr, "bookie registry oxia watch started");
        while let Some(n) = stream.recv().await {
            if notification_key(&n).is_some_and(|k| k.starts_with(reg_keys::BOOKIES_PREFIX)) {
                let _ = notify.try_send(());
            }
        }
        Err("notifications stream closed".into())
    })
}

fn notification_key(n: &Notification) -> Option<&str> {
    match n {
        Notification::KeyCreated { key, .. }
        | Notification::KeyModified { key, .. }
        | Notification::KeyDeleted { key, .. }
        | Notification::KeyRangeDeleted { key, .. } => Some(key.as_str()),
        _ => None,
    }
}
