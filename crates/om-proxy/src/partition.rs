//! Logical → physical partition naming, Admin N lookup, and produce routing (design/14 §3.1).

use om_metadata::{fnv1a32, is_physical_partition_leaf, physical_partition_leaf, meta_kv};
use serde_json::Value;
use std::time::{Duration, Instant};

/// Admin JSON / path tokens aligned with `om_broker::keys`.
mod admin {
    pub const PARTITIONS: &str = "partitions";
    pub const PATH_PREFIX: &str = "/admin/v1/topics/";
    pub const PATH_SUFFIX: &str = "/partitions";
    pub const AUTHORIZATION: &str = "Authorization";
    pub const BEARER_PREFIX: &str = "Bearer ";
}

/// Sticky RR window when batching without a key (matches SDK linger default).
pub const STICKY_RR_MS: u64 = 10;

/// Split `tenant/ns/topic` into `(tenant, ns, leaf)`; `None` if malformed.
pub fn split_topic_fqn(topic: &str) -> Option<(&str, &str, &str)> {
    let mut parts = topic.splitn(3, '/');
    let tenant = parts.next()?;
    let ns = parts.next()?;
    let leaf = parts.next()?;
    if tenant.is_empty() || ns.is_empty() || leaf.is_empty() {
        return None;
    }
    Some((tenant, ns, leaf))
}

/// True when the topic leaf is already a physical `{name}-partition-{i}` shard.
pub fn topic_is_physical(topic: &str) -> bool {
    split_topic_fqn(topic)
        .map(|(_, _, leaf)| is_physical_partition_leaf(leaf))
        .unwrap_or(false)
}

/// Build fully-qualified physical name `{tenant}/{ns}/{logical}-partition-{i}`.
///
/// Steps: parse FQN → [`physical_partition_leaf`] on the leaf → rejoin.
pub fn physical_topic_fqn(logical: &str, index: i32) -> Option<String> {
    let (tenant, ns, leaf) = split_topic_fqn(logical)?;
    let phys = if is_physical_partition_leaf(leaf) {
        leaf.to_string()
    } else {
        physical_partition_leaf(leaf, index)
    };
    Some(format!("{tenant}/{ns}/{phys}"))
}

/// Partition index for an optional routing key (`FNV-1a32(key) % n`).
pub fn key_partition(key: &str, n: usize) -> usize {
    if n == 0 {
        return 0;
    }
    (fnv1a32(key.as_bytes()) as usize) % n
}

/// Round-robin / sticky state for keyless produce (design/14 §3.1).
#[derive(Debug)]
pub struct RrState {
    next: usize,
    sticky_idx: usize,
    sticky_until: Instant,
    sticky_ms: u64,
}

impl RrState {
    /// Create RR state; `sticky_ms` is the linger window (0 disables stickiness).
    pub fn new(sticky_ms: u64) -> Self {
        Self {
            next: 0,
            sticky_idx: 0,
            sticky_until: Instant::now(),
            sticky_ms,
        }
    }

    /// Pick partition: key hash when non-empty; else sticky RR within linger, then advance.
    ///
    /// Steps:
    /// 1. If `key` non-empty → [`key_partition`].
    /// 2. If sticky window still open → return `sticky_idx`.
    /// 3. Else take `next % n`, bump `next`, open a new sticky window.
    pub fn choose(&mut self, key: Option<&str>, n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        if let Some(k) = key.filter(|s| !s.is_empty()) {
            return key_partition(k, n);
        }
        let now = Instant::now();
        if self.sticky_ms > 0 && now < self.sticky_until {
            return self.sticky_idx % n;
        }
        let idx = self.next % n;
        self.next = self.next.wrapping_add(1);
        self.sticky_idx = idx;
        self.sticky_until = now + Duration::from_millis(self.sticky_ms);
        idx
    }
}

/// Fetch partition count from Broker Admin; missing/fail → `1`.
///
/// Steps:
/// 1. Probe `GET /admin/v1/topics/{topic}/partitions` on each roster address.
/// 2. Parse JSON `{ "partitions": N }`; clamp to ≥1.
/// 3. If all probes fail, return 1 (default single physical shard).
pub async fn fetch_partition_count(
    http: &reqwest::Client,
    probes: &[String],
    admin_port: u16,
    auth_token: &str,
    logical_topic: &str,
) -> i32 {
    for probe in probes {
        match fetch_partitions_once(http, probe, admin_port, auth_token, logical_topic).await {
            Ok(n) => return n.max(1),
            Err(err) => {
                tracing::debug!(%probe, %logical_topic, %err, "partition meta probe failed");
            }
        }
    }
    1
}

async fn fetch_partitions_once(
    http: &reqwest::Client,
    om_addr: &str,
    admin_port: u16,
    auth_token: &str,
    logical_topic: &str,
) -> anyhow::Result<i32> {
    let host = om_addr
        .rsplit_once(':')
        .map(|(h, _)| h)
        .unwrap_or(om_addr);
    let url = format!(
        "http://{host}:{admin_port}{}{}{}",
        admin::PATH_PREFIX,
        logical_topic,
        admin::PATH_SUFFIX
    );
    let mut req = http.get(&url);
    if !auth_token.is_empty() {
        req = req.header(
            admin::AUTHORIZATION,
            format!("{}{auth_token}", admin::BEARER_PREFIX),
        );
    }
    let resp = req.send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("admin status {}", resp.status());
    }
    let v: Value = resp.json().await?;
    let n = v
        .get(admin::PARTITIONS)
        .and_then(|x| x.as_i64())
        .unwrap_or(1) as i32;
    Ok(n.max(1))
}

/// Strip a trailing `-partition-{i}` leaf back to the logical leaf (for docs/tests).
#[allow(dead_code)]
pub fn logical_leaf_from_physical(leaf: &str) -> &str {
    leaf.rsplit_once(meta_kv::PARTITION_NAME_INFIX)
        .map(|(base, _)| base)
        .unwrap_or(leaf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn physical_fqn() {
        assert_eq!(
            physical_topic_fqn("public/default/orders", 0).unwrap(),
            "public/default/orders-partition-0"
        );
        assert_eq!(
            physical_topic_fqn("public/default/orders-partition-2", 0).unwrap(),
            "public/default/orders-partition-2"
        );
        assert!(topic_is_physical("public/default/orders-partition-0"));
        assert!(!topic_is_physical("public/default/orders"));
    }

    #[test]
    fn key_stable() {
        let a = key_partition("order-1", 8);
        let b = key_partition("order-1", 8);
        assert_eq!(a, b);
        assert!(a < 8);
    }

    #[test]
    fn rr_advances_without_key() {
        let mut rr = RrState::new(0);
        let mut seen = [false; 4];
        for _ in 0..4 {
            seen[rr.choose(None, 4)] = true;
        }
        assert!(seen.iter().all(|&x| x));
    }
}
