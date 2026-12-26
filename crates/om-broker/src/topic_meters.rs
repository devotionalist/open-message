//! Per-topic RED counters for Admin stats and `GET /metrics/topics`.
//!
//! Default Broker `/metrics` stays process-level. Tenant / namespace / topic
//! labels are emitted only on `/metrics/topics`.

use crate::keys::{prom_ns, prom_tenant, prom_topic};
use crate::topic::TopicName;
use om_admin::labels;
use om_metadata::Position;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Process-local counters for one physical topic FQN.
#[derive(Default)]
pub struct TopicMeters {
    produce_ok: AtomicU64,
    produce_err: AtomicU64,
    produce_bytes: AtomicU64,
    consume_messages: AtomicU64,
    consume_bytes: AtomicU64,
    ack: AtomicU64,
    nack: AtomicU64,
    redeliver: AtomicU64,
    idempotent_hit: AtomicU64,
    quota_exceeded: AtomicU64,
}

/// Snapshot of one topic for Admin JSON and Prometheus text.
#[derive(Clone, Debug)]
pub struct TopicLive {
    pub tenant: String,
    pub namespace: String,
    pub topic: String,
    pub produce_ok: u64,
    pub produce_err: u64,
    pub produce_bytes: u64,
    pub consume_messages: u64,
    pub consume_bytes: u64,
    pub ack: u64,
    pub nack: u64,
    pub redeliver: u64,
    pub idempotent_hit: u64,
    pub quota_exceeded: u64,
    pub loaded: bool,
    pub ready: bool,
    pub subscriptions: i64,
    pub unacked: i64,
    pub prefetch: i64,
    /// Max subscription lag in entries (cursor mark vs last confirmed).
    pub backlog_messages: i64,
    /// Ledgers still on the Index chain.
    pub ledger_count: i64,
    /// CLOSED ledgers still on the Index (`ledger_count` minus OPEN when present).
    pub closed_ledgers: i64,
    /// Current OPEN ledger id (`0` when none).
    pub open_ledger_id: u64,
    /// OPEN last confirmed entry id (`-1` when unknown, empty, or no OPEN).
    pub open_lac: i64,
    /// OPEN entry count (`open_lac+1` when `open_lac >= 0`, else 0).
    pub open_entries: i64,
}

impl Default for TopicLive {
    fn default() -> Self {
        Self {
            tenant: String::new(),
            namespace: String::new(),
            topic: String::new(),
            produce_ok: 0,
            produce_err: 0,
            produce_bytes: 0,
            consume_messages: 0,
            consume_bytes: 0,
            ack: 0,
            nack: 0,
            redeliver: 0,
            idempotent_hit: 0,
            quota_exceeded: 0,
            loaded: false,
            ready: false,
            subscriptions: 0,
            unacked: 0,
            prefetch: 0,
            backlog_messages: 0,
            ledger_count: 0,
            closed_ledgers: 0,
            open_ledger_id: 0,
            open_lac: -1,
            open_entries: 0,
        }
    }
}

/// Namespace rollup of [`TopicLive`] plus quota gauges.
#[derive(Clone, Debug, Default)]
pub struct NsLive {
    pub tenant: String,
    pub namespace: String,
    pub topics: i64,
    pub produce_ok: u64,
    pub produce_err: u64,
    pub produce_bytes: u64,
    pub consume_messages: u64,
    pub consume_bytes: u64,
    pub unacked: i64,
    pub backlog_bytes: i64,
    pub backlog_limit: i64,
    pub backlog_messages: i64,
    /// Index ledger count summed over topics in this namespace.
    pub ledgers: i64,
}

/// Tenant rollup of [`NsLive`].
#[derive(Clone, Debug, Default)]
pub struct TenantLive {
    pub tenant: String,
    pub namespaces: i64,
    pub topics: i64,
    pub produce_ok: u64,
    pub produce_err: u64,
    pub produce_bytes: u64,
    pub consume_messages: u64,
    pub consume_bytes: u64,
    pub unacked: i64,
    pub backlog_messages: i64,
    /// Index ledger count summed over topics for this tenant.
    pub ledgers: i64,
}

/// FQN → meters. Survives topic unload so counters do not reset mid-process.
pub type MeterMap = Mutex<HashMap<String, Arc<TopicMeters>>>;

impl TopicMeters {
    /// Count one successful produce and its stored bytes.
    pub fn produce_ok(&self, bytes: u64) {
        self.produce_ok.fetch_add(1, Ordering::Relaxed);
        self.produce_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Count one failed produce. `quota` also bumps the quota counter.
    pub fn produce_err(&self, quota: bool) {
        self.produce_err.fetch_add(1, Ordering::Relaxed);
        if quota {
            self.quota_exceeded.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Count one idempotent produce hit on this topic.
    pub fn idempotent_hit(&self) {
        self.idempotent_hit.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one Message frame written to a consumer of this topic.
    pub fn consume(&self, bytes: u64, redelivery: u32) {
        self.consume_n(bytes, redelivery, 1);
    }

    /// Count `n` unpacked business messages for one wire `Message` frame on this topic.
    pub fn consume_n(&self, bytes: u64, redelivery: u32, n: u32) {
        self.consume_messages
            .fetch_add(u64::from(n.max(1)), Ordering::Relaxed);
        self.consume_bytes.fetch_add(bytes, Ordering::Relaxed);
        if redelivery > 0 {
            self.redeliver.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Count one Ack on this topic.
    pub fn ack(&self) {
        self.ack.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one Nack on this topic.
    pub fn nack(&self) {
        self.nack.fetch_add(1, Ordering::Relaxed);
    }

    /// Copy counters into a [`TopicLive`] shell.
    pub fn snapshot(&self, tn: &TopicName) -> TopicLive {
        TopicLive {
            tenant: tn.tenant.clone(),
            namespace: tn.namespace.clone(),
            topic: tn.topic.clone(),
            produce_ok: self.produce_ok.load(Ordering::Relaxed),
            produce_err: self.produce_err.load(Ordering::Relaxed),
            produce_bytes: self.produce_bytes.load(Ordering::Relaxed),
            consume_messages: self.consume_messages.load(Ordering::Relaxed),
            consume_bytes: self.consume_bytes.load(Ordering::Relaxed),
            ack: self.ack.load(Ordering::Relaxed),
            nack: self.nack.load(Ordering::Relaxed),
            redeliver: self.redeliver.load(Ordering::Relaxed),
            idempotent_hit: self.idempotent_hit.load(Ordering::Relaxed),
            quota_exceeded: self.quota_exceeded.load(Ordering::Relaxed),
            ..TopicLive::default()
        }
    }
}

/// Purpose: Return the meter cell for `fqn`, creating it on first use.
///
/// Steps:
/// 1. Lock the process map.
/// 2. Insert a zeroed [`TopicMeters`] when the FQN is new.
pub fn meters_for(map: &MeterMap, fqn: &str) -> Arc<TopicMeters> {
    map.lock()
        .entry(fqn.to_string())
        .or_insert_with(|| Arc::new(TopicMeters::default()))
        .clone()
}

/// Purpose: Drop meters after a physical topic is deleted.
///
/// Steps: lock the map and remove `fqn` when present.
pub fn drop_meters(map: &MeterMap, fqn: &str) {
    map.lock().remove(fqn);
}

/// Purpose: Encode local topic / namespace / tenant series as Prometheus text.
///
/// Steps:
/// 1. Write HELP/TYPE for every `om_topic_*` / `om_ns_*` / `om_tenant_*` name.
/// 2. Emit one sample per live topic with `tenant`,`namespace`,`topic` labels.
/// 3. Roll topics up to namespace and tenant series.
///
/// Default `/metrics` must not call this encoder.
pub fn encode_topics_text(
    topics: &[TopicLive],
    namespaces: &[NsLive],
    tenants: &[TenantLive],
) -> String {
    let mut out = String::new();
    write_help(
        &mut out,
        prom_topic::PRODUCE_OK,
        "counter",
        "Successful produce on this topic",
    );
    write_help(
        &mut out,
        prom_topic::PRODUCE_ERR,
        "counter",
        "Failed produce on this topic",
    );
    write_help(
        &mut out,
        prom_topic::PRODUCE_BYTES,
        "counter",
        "Accepted produce payload bytes on this topic",
    );
    write_help(
        &mut out,
        prom_topic::CONSUME_MESSAGES,
        "counter",
        "Message frames written to consumers of this topic",
    );
    write_help(
        &mut out,
        prom_topic::CONSUME_BYTES,
        "counter",
        "Consume payload bytes on this topic",
    );
    write_help(
        &mut out,
        prom_topic::ACKS,
        "counter",
        "Ack frames on this topic",
    );
    write_help(
        &mut out,
        prom_topic::NACKS,
        "counter",
        "Nack frames on this topic",
    );
    write_help(
        &mut out,
        prom_topic::REDELIVER,
        "counter",
        "Redelivered Message frames on this topic",
    );
    write_help(
        &mut out,
        prom_topic::IDEMPOTENT_HIT,
        "counter",
        "Idempotent produce hits on this topic",
    );
    write_help(
        &mut out,
        prom_topic::QUOTA_EXCEEDED,
        "counter",
        "Quota rejections on this topic",
    );
    write_help(
        &mut out,
        prom_topic::LOADED,
        "gauge",
        "1 when this Broker has the topic loaded",
    );
    write_help(
        &mut out,
        prom_topic::READY,
        "gauge",
        "1 when the local managed ledger is ready",
    );
    write_help(
        &mut out,
        prom_topic::SUBSCRIPTIONS,
        "gauge",
        "Loaded subscription dispatchers on this topic",
    );
    write_help(
        &mut out,
        prom_topic::UNACKED,
        "gauge",
        "Shared/Key_Shared unacked pending on this topic",
    );
    write_help(
        &mut out,
        prom_topic::PREFETCH,
        "gauge",
        "Prefetched entries waiting for dispatch on this topic",
    );
    write_help(
        &mut out,
        prom_topic::BACKLOG_MESSAGES,
        "gauge",
        "Max subscription lag in entries on this topic",
    );
    write_help(
        &mut out,
        prom_topic::LEDGERS,
        "gauge",
        "Ledgers still on this topic Index chain",
    );
    write_help(
        &mut out,
        prom_topic::CLOSED_LEDGERS,
        "gauge",
        "CLOSED ledgers still on this topic Index",
    );
    write_help(
        &mut out,
        prom_topic::OPEN_LEDGER_ID,
        "gauge",
        "Current OPEN ledger id on this topic (0 if none)",
    );
    write_help(
        &mut out,
        prom_topic::OPEN_LAC,
        "gauge",
        "OPEN last confirmed entry id on this topic (-1 if unknown or empty)",
    );
    write_help(
        &mut out,
        prom_topic::OPEN_ENTRIES,
        "gauge",
        "OPEN entry count on this topic (0 when LAC is unknown or empty)",
    );
    for t in topics {
        let labels = topic_labels(&t.tenant, &t.namespace, &t.topic);
        write_sample(&mut out, prom_topic::PRODUCE_OK, &labels, t.produce_ok);
        write_sample(&mut out, prom_topic::PRODUCE_ERR, &labels, t.produce_err);
        write_sample(
            &mut out,
            prom_topic::PRODUCE_BYTES,
            &labels,
            t.produce_bytes,
        );
        write_sample(
            &mut out,
            prom_topic::CONSUME_MESSAGES,
            &labels,
            t.consume_messages,
        );
        write_sample(
            &mut out,
            prom_topic::CONSUME_BYTES,
            &labels,
            t.consume_bytes,
        );
        write_sample(&mut out, prom_topic::ACKS, &labels, t.ack);
        write_sample(&mut out, prom_topic::NACKS, &labels, t.nack);
        write_sample(&mut out, prom_topic::REDELIVER, &labels, t.redeliver);
        write_sample(
            &mut out,
            prom_topic::IDEMPOTENT_HIT,
            &labels,
            t.idempotent_hit,
        );
        write_sample(
            &mut out,
            prom_topic::QUOTA_EXCEEDED,
            &labels,
            t.quota_exceeded,
        );
        write_sample(&mut out, prom_topic::LOADED, &labels, u64::from(t.loaded));
        write_sample(&mut out, prom_topic::READY, &labels, u64::from(t.ready));
        write_sample(
            &mut out,
            prom_topic::SUBSCRIPTIONS,
            &labels,
            t.subscriptions as u64,
        );
        write_sample(&mut out, prom_topic::UNACKED, &labels, t.unacked as u64);
        write_sample(&mut out, prom_topic::PREFETCH, &labels, t.prefetch as u64);
        write_sample(
            &mut out,
            prom_topic::BACKLOG_MESSAGES,
            &labels,
            t.backlog_messages as u64,
        );
        write_sample(
            &mut out,
            prom_topic::LEDGERS,
            &labels,
            t.ledger_count as u64,
        );
        write_sample(
            &mut out,
            prom_topic::CLOSED_LEDGERS,
            &labels,
            t.closed_ledgers as u64,
        );
        write_sample(
            &mut out,
            prom_topic::OPEN_LEDGER_ID,
            &labels,
            t.open_ledger_id,
        );
        write_sample_i64(&mut out, prom_topic::OPEN_LAC, &labels, t.open_lac);
        write_sample(
            &mut out,
            prom_topic::OPEN_ENTRIES,
            &labels,
            t.open_entries as u64,
        );
    }

    write_help(
        &mut out,
        prom_ns::TOPICS,
        "gauge",
        "Locally known topics in this namespace",
    );
    write_help(
        &mut out,
        prom_ns::BACKLOG_BYTES,
        "gauge",
        "Namespace produce backlog bytes on this Broker",
    );
    write_help(
        &mut out,
        prom_ns::BACKLOG_LIMIT,
        "gauge",
        "Namespace backlog quota bytes (0 = unlimited)",
    );
    write_help(
        &mut out,
        prom_ns::PRODUCE_OK,
        "counter",
        "Successful produce summed over namespace topics",
    );
    write_help(
        &mut out,
        prom_ns::PRODUCE_ERR,
        "counter",
        "Failed produce summed over namespace topics",
    );
    write_help(
        &mut out,
        prom_ns::PRODUCE_BYTES,
        "counter",
        "Produce payload bytes summed over namespace topics",
    );
    write_help(
        &mut out,
        prom_ns::CONSUME_MESSAGES,
        "counter",
        "Consumed messages summed over namespace topics",
    );
    write_help(
        &mut out,
        prom_ns::CONSUME_BYTES,
        "counter",
        "Consume payload bytes summed over namespace topics",
    );
    write_help(
        &mut out,
        prom_ns::UNACKED,
        "gauge",
        "Unacked pending summed over namespace topics",
    );
    write_help(
        &mut out,
        prom_ns::BACKLOG_MESSAGES,
        "gauge",
        "Subscription lag in entries summed over namespace topics",
    );
    write_help(
        &mut out,
        prom_ns::LEDGERS,
        "gauge",
        "Index ledger count summed over namespace topics",
    );
    for n in namespaces {
        let labels = ns_labels(&n.tenant, &n.namespace);
        write_sample(&mut out, prom_ns::TOPICS, &labels, n.topics as u64);
        write_sample(
            &mut out,
            prom_ns::BACKLOG_BYTES,
            &labels,
            n.backlog_bytes as u64,
        );
        write_sample(
            &mut out,
            prom_ns::BACKLOG_LIMIT,
            &labels,
            n.backlog_limit as u64,
        );
        write_sample(&mut out, prom_ns::PRODUCE_OK, &labels, n.produce_ok);
        write_sample(&mut out, prom_ns::PRODUCE_ERR, &labels, n.produce_err);
        write_sample(&mut out, prom_ns::PRODUCE_BYTES, &labels, n.produce_bytes);
        write_sample(
            &mut out,
            prom_ns::CONSUME_MESSAGES,
            &labels,
            n.consume_messages,
        );
        write_sample(&mut out, prom_ns::CONSUME_BYTES, &labels, n.consume_bytes);
        write_sample(&mut out, prom_ns::UNACKED, &labels, n.unacked as u64);
        write_sample(
            &mut out,
            prom_ns::BACKLOG_MESSAGES,
            &labels,
            n.backlog_messages as u64,
        );
        write_sample(&mut out, prom_ns::LEDGERS, &labels, n.ledgers as u64);
    }

    write_help(
        &mut out,
        prom_tenant::NAMESPACES,
        "gauge",
        "Namespaces with local topic meters for this tenant",
    );
    write_help(
        &mut out,
        prom_tenant::TOPICS,
        "gauge",
        "Locally known topics for this tenant",
    );
    write_help(
        &mut out,
        prom_tenant::PRODUCE_OK,
        "counter",
        "Successful produce summed over tenant topics",
    );
    write_help(
        &mut out,
        prom_tenant::PRODUCE_ERR,
        "counter",
        "Failed produce summed over tenant topics",
    );
    write_help(
        &mut out,
        prom_tenant::PRODUCE_BYTES,
        "counter",
        "Produce payload bytes summed over tenant topics",
    );
    write_help(
        &mut out,
        prom_tenant::CONSUME_MESSAGES,
        "counter",
        "Consumed messages summed over tenant topics",
    );
    write_help(
        &mut out,
        prom_tenant::CONSUME_BYTES,
        "counter",
        "Consume payload bytes summed over tenant topics",
    );
    write_help(
        &mut out,
        prom_tenant::UNACKED,
        "gauge",
        "Unacked pending summed over tenant topics",
    );
    write_help(
        &mut out,
        prom_tenant::BACKLOG_MESSAGES,
        "gauge",
        "Subscription lag in entries summed over tenant topics",
    );
    write_help(
        &mut out,
        prom_tenant::LEDGERS,
        "gauge",
        "Index ledger count summed over tenant topics",
    );
    for t in tenants {
        let labels = format!("{}=\"{}\"", labels::TENANT, escape_label(&t.tenant));
        write_sample(
            &mut out,
            prom_tenant::NAMESPACES,
            &labels,
            t.namespaces as u64,
        );
        write_sample(&mut out, prom_tenant::TOPICS, &labels, t.topics as u64);
        write_sample(&mut out, prom_tenant::PRODUCE_OK, &labels, t.produce_ok);
        write_sample(&mut out, prom_tenant::PRODUCE_ERR, &labels, t.produce_err);
        write_sample(
            &mut out,
            prom_tenant::PRODUCE_BYTES,
            &labels,
            t.produce_bytes,
        );
        write_sample(
            &mut out,
            prom_tenant::CONSUME_MESSAGES,
            &labels,
            t.consume_messages,
        );
        write_sample(
            &mut out,
            prom_tenant::CONSUME_BYTES,
            &labels,
            t.consume_bytes,
        );
        write_sample(&mut out, prom_tenant::UNACKED, &labels, t.unacked as u64);
        write_sample(
            &mut out,
            prom_tenant::BACKLOG_MESSAGES,
            &labels,
            t.backlog_messages as u64,
        );
        write_sample(&mut out, prom_tenant::LEDGERS, &labels, t.ledgers as u64);
    }
    out
}

/// Purpose: Roll topic snapshots into namespace and tenant series.
///
/// Steps:
/// 1. Group by `(tenant, namespace)` then by `tenant`.
/// 2. Attach quota backlog bytes / limit supplied by the caller.
pub fn rollup(
    topics: &[TopicLive],
    backlog: &BTreeMap<(String, String), (i64, i64)>,
) -> (Vec<NsLive>, Vec<TenantLive>) {
    let mut ns_map: BTreeMap<(String, String), NsLive> = BTreeMap::new();
    for t in topics {
        let e = ns_map
            .entry((t.tenant.clone(), t.namespace.clone()))
            .or_insert_with(|| NsLive {
                tenant: t.tenant.clone(),
                namespace: t.namespace.clone(),
                ..NsLive::default()
            });
        e.topics += 1;
        e.produce_ok += t.produce_ok;
        e.produce_err += t.produce_err;
        e.produce_bytes += t.produce_bytes;
        e.consume_messages += t.consume_messages;
        e.consume_bytes += t.consume_bytes;
        e.unacked += t.unacked;
        e.backlog_messages += t.backlog_messages;
        e.ledgers += t.ledger_count;
    }
    for ((tenant, ns), live) in ns_map.iter_mut() {
        if let Some((bytes, limit)) = backlog.get(&(tenant.clone(), ns.clone())) {
            live.backlog_bytes = *bytes;
            live.backlog_limit = *limit;
        }
    }
    let namespaces: Vec<NsLive> = ns_map.into_values().collect();
    let mut tenant_map: BTreeMap<String, TenantLive> = BTreeMap::new();
    for n in &namespaces {
        let e = tenant_map
            .entry(n.tenant.clone())
            .or_insert_with(|| TenantLive {
                tenant: n.tenant.clone(),
                ..TenantLive::default()
            });
        e.namespaces += 1;
        e.topics += n.topics;
        e.produce_ok += n.produce_ok;
        e.produce_err += n.produce_err;
        e.produce_bytes += n.produce_bytes;
        e.consume_messages += n.consume_messages;
        e.consume_bytes += n.consume_bytes;
        e.unacked += n.unacked;
        e.backlog_messages += n.backlog_messages;
        e.ledgers += n.ledgers;
    }
    (namespaces, tenant_map.into_values().collect())
}

/// Purpose: Count ledger entries strictly after `mark` up to each ledger's last confirmed id.
///
/// Steps:
/// 1. Walk `chain` in order; `lasts[i]` is the last entry id of `chain[i]` (`-1` if empty).
/// 2. Ledgers before `mark.ledger_id` contribute 0.
/// 3. On the mark ledger, count entries `mark.entry_id+1 ..= last`.
/// 4. Later ledgers contribute `last+1` entries.
///
/// If `mark.ledger_id` is missing from `chain`, treat the mark as before the first entry.
pub fn entries_after_mark(mark: &Position, chain: &[u64], lasts: &[i64]) -> i64 {
    let mark_idx = chain.iter().position(|id| *id == mark.ledger_id);
    let mut n = 0i64;
    for (i, _) in chain.iter().enumerate() {
        let last = lasts.get(i).copied().unwrap_or(-1);
        if last < 0 {
            continue;
        }
        let start = match mark_idx {
            Some(mi) if i < mi => continue,
            Some(mi) if i == mi => mark.entry_id.saturating_add(1).max(0),
            _ => 0,
        };
        if last >= start {
            n += last - start + 1;
        }
    }
    n
}

fn write_help(out: &mut String, name: &str, typ: &str, help: &str) {
    out.push_str("# HELP ");
    out.push_str(name);
    out.push(' ');
    out.push_str(help);
    out.push('\n');
    out.push_str("# TYPE ");
    out.push_str(name);
    out.push(' ');
    out.push_str(typ);
    out.push('\n');
}

fn write_sample(out: &mut String, name: &str, labels: &str, value: u64) {
    write_sample_i64(out, name, labels, value as i64);
}

/// Purpose: Append one Prometheus sample, including negative gauges such as LAC `-1`.
fn write_sample_i64(out: &mut String, name: &str, labels: &str, value: i64) {
    out.push_str(name);
    out.push('{');
    out.push_str(labels);
    out.push_str("} ");
    out.push_str(&value.to_string());
    out.push('\n');
}

fn topic_labels(tenant: &str, namespace: &str, topic: &str) -> String {
    format!(
        "{}=\"{}\",{}=\"{}\",{}=\"{}\"",
        labels::TENANT,
        escape_label(tenant),
        labels::NAMESPACE,
        escape_label(namespace),
        labels::TOPIC,
        escape_label(topic)
    )
}

fn ns_labels(tenant: &str, namespace: &str) -> String {
    format!(
        "{}=\"{}\",{}=\"{}\"",
        labels::TENANT,
        escape_label(tenant),
        labels::NAMESPACE,
        escape_label(namespace)
    )
}

fn escape_label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_lists_topic_and_tenant_series() {
        let tn = TopicName::parse("public/default/orders").unwrap();
        let m = TopicMeters::default();
        m.produce_ok(12);
        m.consume(8, 1);
        let mut live = m.snapshot(&tn);
        live.loaded = true;
        live.ready = true;
        live.unacked = 3;
        live.backlog_messages = 4;
        live.ledger_count = 3;
        live.closed_ledgers = 2;
        live.open_ledger_id = 11;
        live.open_lac = 4;
        live.open_entries = 5;
        let mut backlog = BTreeMap::new();
        backlog.insert(("public".into(), "default".into()), (40, 1000));
        let (ns, tenants) = rollup(&[live.clone()], &backlog);
        let text = encode_topics_text(&[live], &ns, &tenants);
        assert!(text.contains(
            "om_topic_produce_ok_total{tenant=\"public\",namespace=\"default\",topic=\"orders\"} 1"
        ));
        assert!(text.contains("om_ns_backlog_bytes{tenant=\"public\",namespace=\"default\"} 40"));
        assert!(text.contains("om_tenant_produce_ok_total{tenant=\"public\"} 1"));
        assert!(text.contains("om_topic_redeliver_total"));
        assert!(text.contains(
            "om_topic_backlog_messages{tenant=\"public\",namespace=\"default\",topic=\"orders\"} 4"
        ));
        assert!(
            text.contains("om_ns_consume_bytes_total{tenant=\"public\",namespace=\"default\"} 8")
        );
        assert!(text.contains("om_tenant_backlog_messages{tenant=\"public\"} 4"));
        assert!(text.contains(
            "om_topic_ledgers{tenant=\"public\",namespace=\"default\",topic=\"orders\"} 3"
        ));
        assert!(text.contains(
            "om_topic_open_ledger_id{tenant=\"public\",namespace=\"default\",topic=\"orders\"} 11"
        ));
        assert!(text.contains(
            "om_topic_open_lac{tenant=\"public\",namespace=\"default\",topic=\"orders\"} 4"
        ));
        assert!(text.contains(
            "om_topic_open_entries{tenant=\"public\",namespace=\"default\",topic=\"orders\"} 5"
        ));
        assert!(text.contains("om_ns_ledgers{tenant=\"public\",namespace=\"default\"} 3"));
        assert!(text.contains("om_tenant_ledgers{tenant=\"public\"} 3"));
        let empty = TopicLive {
            tenant: "public".into(),
            namespace: "default".into(),
            topic: "empty".into(),
            ..TopicLive::default()
        };
        let empty_text = encode_topics_text(&[empty], &[], &[]);
        assert!(empty_text.contains(
            "om_topic_open_lac{tenant=\"public\",namespace=\"default\",topic=\"empty\"} -1"
        ));
    }

    #[test]
    fn entries_after_mark_counts_open_and_later_ledgers() {
        let chain = [10, 11];
        let lasts = [4, 1];
        let mark = Position {
            ledger_id: 10,
            entry_id: 2,
        };
        // ledger 10: entries 3,4; ledger 11: entries 0,1 → 4
        assert_eq!(entries_after_mark(&mark, &chain, &lasts), 4);
        let before = Position {
            ledger_id: 10,
            entry_id: -1,
        };
        assert_eq!(entries_after_mark(&before, &chain, &lasts), 7);
        let caught_up = Position {
            ledger_id: 11,
            entry_id: 1,
        };
        assert_eq!(entries_after_mark(&caught_up, &chain, &lasts), 0);
    }
}
