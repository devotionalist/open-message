//! Oxia notifications → Broker roster ping (design/14 §6.1; isomorphic to design/20 §3.1).
//!
//! Dedicated Oxia client so the notification stream never blocks Proxy accept/forward.

use std::sync::mpsc::SyncSender;
use std::thread;
use std::time::Duration;

use oxia::{Notification, OxiaClient};

/// Absolute Oxia key prefix for OM NodeStore broker rows (`{oxia_prefix}node/broker/`).
///
/// Steps: normalize `oxia_prefix` to end with `/` → append `node/broker/`.
fn node_broker_abs_prefix(oxia_prefix: &str) -> String {
    let prefix = if oxia_prefix.is_empty() {
        "/om/".to_string()
    } else if oxia_prefix.ends_with('/') {
        oxia_prefix.to_string()
    } else {
        format!("{oxia_prefix}/")
    };
    format!("{prefix}node/broker/")
}

/// Spawn a background watch that pings `notify` when NodeStore broker keys change.
///
/// Steps:
/// 1. Dedicated OS thread + **compio** runtime (`oxia-client` is not Tokio-native).
/// 2. Connect Oxia at `addr` and subscribe to cluster notifications.
/// 3. On KeyCreated/Modified/Deleted under `{prefix}node/broker/`, `try_send` ping.
/// 4. On stream end / error: warn, sleep, reconnect.
///
/// Failure: connect errors are logged and retried; never panics into the proxy.
pub fn spawn_nodestore_watch(addr: String, oxia_prefix: String, notify: SyncSender<()>) {
    let key_prefix = node_broker_abs_prefix(&oxia_prefix);
    thread::Builder::new()
        .name("om-proxy-nodestore-watch".into())
        .spawn(move || loop {
            if let Err(err) = run_watch_once(&addr, &key_prefix, &notify) {
                tracing::warn!(%err, "nodestore watch ended; retrying");
            }
            thread::sleep(Duration::from_secs(2));
        })
        .expect("spawn om-proxy-nodestore-watch");
}

fn run_watch_once(
    addr: &str,
    key_prefix: &str,
    notify: &SyncSender<()>,
) -> Result<(), String> {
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
        tracing::info!(%addr, %key_prefix, "broker nodestore oxia watch started");
        while let Some(n) = stream.recv().await {
            if notification_key(&n).is_some_and(|k| k.starts_with(key_prefix)) {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_broker_abs_prefix_normalizes() {
        assert_eq!(node_broker_abs_prefix("/om"), "/om/node/broker/");
        assert_eq!(node_broker_abs_prefix("/om/"), "/om/node/broker/");
        assert_eq!(node_broker_abs_prefix(""), "/om/node/broker/");
    }
}
