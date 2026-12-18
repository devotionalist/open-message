//! Oxia notifications on `part/` → invalidate Proxy partition-N cache (design/14 M3).
//!
//! When ops `PUT .../partitions` writes Meta, Proxies drop cached N so the next
//! Send/Flow hot-expands without waiting for the 1s poll TTL.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use oxia::{Notification, OxiaClient};
use parking_lot::Mutex as SyncMutex;
use std::collections::HashMap;
use std::time::Instant;

/// Absolute Oxia key prefix for partition meta (`{oxia_prefix}part/`).
fn part_abs_prefix(oxia_prefix: &str) -> String {
    let prefix = if oxia_prefix.is_empty() {
        "/om/".to_string()
    } else if oxia_prefix.ends_with('/') {
        oxia_prefix.to_string()
    } else {
        format!("{oxia_prefix}/")
    };
    format!("{prefix}part/")
}

/// Map absolute Oxia key → logical topic FQN `tenant/ns/topic` (cache key).
///
/// Steps: strip `{prefix}part/` → remainder must have ≥2 `/` separators.
fn logical_topic_from_part_key(abs_key: &str, part_prefix: &str) -> Option<String> {
    let rest = abs_key.strip_prefix(part_prefix)?;
    let mut it = rest.split('/');
    let tenant = it.next()?;
    let ns = it.next()?;
    let topic = it.next()?;
    if tenant.is_empty() || ns.is_empty() || topic.is_empty() || it.next().is_some() {
        return None;
    }
    Some(format!("{tenant}/{ns}/{topic}"))
}

/// Spawn Oxia `part/` watch + Tokio loop that clears `partition_n` on change.
///
/// Steps:
/// 1. If `oxia_addr` empty → return (period/lazy Admin probe only).
/// 2. OS-thread + compio Oxia watch pings a channel when keys under `{prefix}part/` change.
/// 3. Tokio task: on ping, remove matching logical topic (or clear all) from cache.
/// 4. Exit when `stopping` is set.
pub fn spawn_partition_n_invalidate(
    oxia_addr: String,
    oxia_prefix: String,
    partition_n: Arc<SyncMutex<HashMap<String, (i32, Instant)>>>,
    stopping: Arc<AtomicBool>,
) {
    if oxia_addr.is_empty() {
        tracing::info!("proxy part/ watch disabled (OXIA_ADDR unset)");
        return;
    }
    let (ping_tx, ping_rx) = mpsc::sync_channel::<Option<String>>(32);
    let key_prefix = part_abs_prefix(&oxia_prefix);
    spawn_part_watch(oxia_addr, key_prefix.clone(), ping_tx);

    let ping_rx = Arc::new(Mutex::new(ping_rx));
    tokio::spawn(async move {
        loop {
            if stopping.load(Ordering::Relaxed) {
                break;
            }
            let rx = Arc::clone(&ping_rx);
            let event = tokio::task::spawn_blocking(move || {
                let g = match rx.lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                match g.recv_timeout(Duration::from_secs(2)) {
                    Ok(first) => {
                        let mut topics = Vec::new();
                        if let Some(t) = first {
                            topics.push(t);
                        } else {
                            return Some(Vec::new()); // clear all
                        }
                        while let Ok(more) = g.try_recv() {
                            match more {
                                None => return Some(Vec::new()),
                                Some(t) => topics.push(t),
                            }
                        }
                        Some(topics)
                    }
                    Err(RecvTimeoutError::Timeout) => None,
                    Err(RecvTimeoutError::Disconnected) => Some(vec!["__exit__".into()]),
                }
            })
            .await
            .unwrap_or(None);

            match event {
                None => {}
                Some(topics) if topics.first().map(|s| s.as_str()) == Some("__exit__") => break,
                Some(topics) if topics.is_empty() => {
                    partition_n.lock().clear();
                    tracing::info!("part/ meta changed; cleared all partition-N cache");
                }
                Some(topics) => {
                    let mut g = partition_n.lock();
                    for t in &topics {
                        g.remove(t);
                    }
                    tracing::info!(
                        count = topics.len(),
                        "part/ meta changed; invalidated partition-N cache"
                    );
                }
            }
        }
    });
}

fn spawn_part_watch(addr: String, key_prefix: String, notify: mpsc::SyncSender<Option<String>>) {
    thread::Builder::new()
        .name("om-proxy-part-watch".into())
        .spawn(move || loop {
            if let Err(err) = run_part_watch_once(&addr, &key_prefix, &notify) {
                tracing::warn!(%err, "part/ watch ended; retrying");
            }
            thread::sleep(Duration::from_secs(2));
        })
        .expect("spawn om-proxy-part-watch");
}

fn run_part_watch_once(
    addr: &str,
    key_prefix: &str,
    notify: &mpsc::SyncSender<Option<String>>,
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
        tracing::info!(%addr, %key_prefix, "partition meta oxia watch started");
        while let Some(n) = stream.recv().await {
            if let Some(key) = notification_key(&n) {
                if key.starts_with(key_prefix) {
                    let logical = logical_topic_from_part_key(key, key_prefix);
                    let _ = notify.try_send(logical);
                }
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
    fn part_prefix_normalizes() {
        assert_eq!(part_abs_prefix("/om"), "/om/part/");
        assert_eq!(part_abs_prefix("/om/"), "/om/part/");
        assert_eq!(part_abs_prefix(""), "/om/part/");
    }

    #[test]
    fn logical_from_key() {
        assert_eq!(
            logical_topic_from_part_key("/om/part/public/default/demo", "/om/part/").as_deref(),
            Some("public/default/demo")
        );
        assert!(logical_topic_from_part_key("/om/part/public/default", "/om/part/").is_none());
        assert!(logical_topic_from_part_key("/om/node/broker/x", "/om/part/").is_none());
    }
}
