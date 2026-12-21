//! Proxy Prometheus registry for `GET /metrics` (design/32 §7.2.1).
//!
//! Counters update on lookup / roster / partition / upstream / client-op paths.
//! Connection and producer/consumer counts are sampled from live gauges at scrape.

use om_admin::labels;
use om_admin::prom_proxy as names;
use om_telemetry::RuntimeSample;
use om_wire::{err, types};
use prometheus::{
    Counter, Encoder, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge,
    Opts, Registry, TextEncoder,
};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

/// Latency buckets for Owner forward writes and client ops.
const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Client ops pre-touched so a scrape lists them at 0.
const CLIENT_OPS: &[&str] = &[
    types::CONNECT,
    types::PING,
    types::LOOKUP,
    types::PRODUCER,
    types::SEND,
    types::BATCH_SEND,
    types::SUBSCRIBE,
    types::FLOW,
    types::ACK,
    types::ACK_CUMULATIVE,
    types::NACK,
    types::CLOSE_PRODUCER,
    types::CLOSE_CONSUMER,
];

/// Reply `Header.type` values that can carry `broker_err` back to the client.
const ERROR_OPS: &[&str] = &[
    types::CONNECTED,
    types::LOOKUP_RESPONSE,
    types::PRODUCER_SUCCESS,
    types::SEND_ERROR,
    types::BATCH_SEND_ERROR,
    types::SUBSCRIBE_SUCCESS,
    types::ACK_RESPONSE,
    types::CLOSE_PRODUCER_SUCCESS,
    types::CLOSE_CONSUMER_SUCCESS,
];

const ERROR_CODES: &[&str] = &[
    err::NOT_OWNER,
    err::FENCED,
    err::UNAVAILABLE,
    err::QUOTA_EXCEEDED,
    err::INVALID_FRAME,
    err::AUTH_FAILED,
    err::CONSUMER_BUSY,
    err::PRODUCER_BUSY,
    err::TOPIC_NOT_FOUND,
    err::TIMEOUT,
];

/// Live gauges sampled once per scrape.
pub struct ProxyGaugeSnapshot {
    pub connections: i64,
    pub producers: i64,
    pub consumers: i64,
    pub roster: i64,
    pub lookup_cache: i64,
    pub owner_connections: i64,
    pub rss_bytes: i64,
}

/// Process-local Prometheus collectors for one Proxy.
pub struct ProxyMetrics {
    registry: Registry,
    up: IntGauge,
    connections: IntGauge,
    producers: IntGauge,
    consumers: IntGauge,
    roster: IntGauge,
    lookup_cache: IntGauge,
    owner_connections: IntGauge,
    rss_bytes: IntGauge,
    tokio_workers: IntGauge,
    tokio_live_tasks: IntGauge,
    tokio_global_queue: IntGauge,
    tokio_busy_seconds: Counter,
    tokio_park: IntCounter,
    lookup_refresh: IntCounter,
    lookup_hit: IntCounter,
    lookup_fail: IntCounter,
    upstream_errors: IntCounter,
    roster_refresh_fail: IntCounter,
    partition_probe_fail: IntCounter,
    errors: IntCounterVec,
    forward_latency: Histogram,
    lookup_latency: Histogram,
    requests: IntCounterVec,
    request_latency: HistogramVec,
    live_producers: AtomicI64,
    live_consumers: AtomicI64,
    live_owners: AtomicI64,
    last_tokio_busy_us: AtomicU64,
    last_tokio_park: AtomicU64,
}

impl ProxyMetrics {
    /// Purpose: Register the Proxy scrape series on a dedicated registry.
    ///
    /// Steps:
    /// 1. Create gauges, counters, and latency histograms with `om_proxy_*` names.
    /// 2. Pre-touch client `op` labels at 0.
    /// 3. Register every collector; panic only if the process registers a duplicate name.
    pub fn new() -> Self {
        let registry = Registry::new();
        let requests = IntCounterVec::new(
            Opts::new(names::REQUESTS, "Client frames handled by Header.type"),
            &[labels::OP],
        )
        .expect("requests");
        let request_latency = HistogramVec::new(
            HistogramOpts::new(names::REQUEST_LATENCY, "Client op latency seconds")
                .buckets(LATENCY_BUCKETS.to_vec()),
            &[labels::OP],
        )
        .expect("request_latency");
        for op in CLIENT_OPS {
            requests.with_label_values(&[op]);
            request_latency.with_label_values(&[op]);
        }
        let errors = IntCounterVec::new(
            Opts::new(
                names::ERRORS,
                "Owner/bootstrap replies that carried broker_err, by reply type and code",
            ),
            &[labels::OP, labels::CODE],
        )
        .expect("errors");
        for op in ERROR_OPS {
            for code in ERROR_CODES {
                errors.with_label_values(&[op, code]);
            }
        }
        let m = Self {
            registry: registry.clone(),
            up: IntGauge::new(names::UP, "1 while the Proxy process serves /metrics").expect("up"),
            connections: IntGauge::new(names::CONNECTIONS, "Live client TCP sessions")
                .expect("connections"),
            producers: IntGauge::new(names::PRODUCERS, "Open client producers on this Proxy")
                .expect("producers"),
            consumers: IntGauge::new(names::CONSUMERS, "Open client consumers on this Proxy")
                .expect("consumers"),
            roster: IntGauge::new(names::ROSTER, "Brokers currently in the Proxy roster")
                .expect("roster"),
            lookup_cache: IntGauge::new(names::LOOKUP_CACHE, "Cached topic Owner entries")
                .expect("lookup_cache"),
            owner_connections: IntGauge::new(
                names::OWNER_CONNECTIONS,
                "Live Proxy→Broker Owner TCP sessions",
            )
            .expect("owner_connections"),
            rss_bytes: IntGauge::new(names::RSS, "Proxy process resident set size in bytes")
                .expect("rss"),
            tokio_workers: IntGauge::new(names::TOKIO_WORKERS, "Tokio runtime worker threads")
                .expect("tokio_workers"),
            tokio_live_tasks: IntGauge::new(
                names::TOKIO_LIVE_TASKS,
                "Live tasks on the Proxy Tokio runtime",
            )
            .expect("tokio_live_tasks"),
            tokio_global_queue: IntGauge::new(
                names::TOKIO_GLOBAL_QUEUE,
                "Tokio runtime global injection-queue depth",
            )
            .expect("tokio_queue"),
            tokio_busy_seconds: Counter::new(
                names::TOKIO_BUSY_SECONDS,
                "Accumulated Tokio worker busy time in seconds",
            )
            .expect("tokio_busy"),
            tokio_park: IntCounter::new(names::TOKIO_PARK, "Tokio worker park count")
                .expect("tokio_park"),
            lookup_refresh: IntCounter::new(
                names::LOOKUP_REFRESH,
                "Owner Lookup refreshes after a cache miss",
            )
            .expect("lookup_refresh"),
            lookup_hit: IntCounter::new(
                names::LOOKUP_HIT,
                "Owner Lookup cache hits that skipped a Broker round-trip",
            )
            .expect("lookup_hit"),
            lookup_fail: IntCounter::new(names::LOOKUP_FAIL, "Owner Lookup failures")
                .expect("lookup_fail"),
            upstream_errors: IntCounter::new(
                names::UPSTREAM_ERRORS,
                "Owner dial / forward / round-trip failures",
            )
            .expect("upstream"),
            roster_refresh_fail: IntCounter::new(
                names::ROSTER_REFRESH_FAIL,
                "Roster refresh passes that could not read NodeStore",
            )
            .expect("roster"),
            partition_probe_fail: IntCounter::new(
                names::PARTITION_PROBE_FAIL,
                "Admin partition-count probes that all failed",
            )
            .expect("partition"),
            errors,
            forward_latency: Histogram::with_opts(
                HistogramOpts::new(
                    names::FORWARD_LATENCY,
                    "Owner forward write latency seconds",
                )
                .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .expect("forward"),
            lookup_latency: Histogram::with_opts(
                HistogramOpts::new(
                    names::LOOKUP_LATENCY,
                    "Cache-miss Owner Lookup latency seconds",
                )
                .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .expect("lookup_latency"),
            requests,
            request_latency,
            live_producers: AtomicI64::new(0),
            live_consumers: AtomicI64::new(0),
            live_owners: AtomicI64::new(0),
            last_tokio_busy_us: AtomicU64::new(0),
            last_tokio_park: AtomicU64::new(0),
        };
        m.up.set(1);
        register(&registry, &m);
        m
    }

    /// Count one cache-miss Owner Lookup refresh.
    pub fn lookup_refresh(&self) {
        self.lookup_refresh.inc();
    }

    /// Count one Owner Lookup served from the in-memory cache.
    pub fn lookup_hit(&self) {
        self.lookup_hit.inc();
    }

    /// Observe cache-miss Owner Lookup latency.
    pub fn observe_lookup(&self, elapsed: Duration) {
        self.lookup_latency.observe(elapsed.as_secs_f64());
    }

    /// Count one reply `broker_err` by reply `Header.type` and wire code.
    pub fn reply_error(&self, op: &str, code: &str) {
        self.errors.with_label_values(&[op, code]).inc();
    }

    /// Count one newly opened Proxy→Broker Owner session.
    pub fn owner_open(&self) {
        self.live_owners.fetch_add(1, Ordering::Relaxed);
    }

    /// Drop `n` Owner sessions when a client session ends.
    pub fn owner_close_n(&self, n: i64) {
        if n > 0 {
            self.live_owners.fetch_sub(n, Ordering::Relaxed);
        }
    }

    /// Count one Owner Lookup failure.
    pub fn lookup_fail(&self) {
        self.lookup_fail.inc();
    }

    /// Count one Owner dial / forward / round-trip failure.
    pub fn upstream_error(&self) {
        self.upstream_errors.inc();
    }

    /// Count one roster refresh that could not publish NodeStore Serving addrs.
    pub fn roster_refresh_fail(&self) {
        self.roster_refresh_fail.inc();
    }

    /// Count one logical-topic partition probe where every Admin target failed.
    pub fn partition_probe_fail(&self) {
        self.partition_probe_fail.inc();
    }

    /// Record Owner forward write latency.
    pub fn observe_forward(&self, elapsed: Duration) {
        self.forward_latency.observe(elapsed.as_secs_f64());
    }

    /// Count one client frame and observe its handling latency.
    pub fn observe_request(&self, op: &str, elapsed: Duration) {
        self.requests.with_label_values(&[op]).inc();
        self.request_latency
            .with_label_values(&[op])
            .observe(elapsed.as_secs_f64());
    }

    /// Count one newly opened client producer.
    pub fn producer_open(&self) {
        self.live_producers.fetch_add(1, Ordering::Relaxed);
    }

    /// Drop `n` client producers (close or session end).
    pub fn producer_close_n(&self, n: i64) {
        if n > 0 {
            self.live_producers.fetch_sub(n, Ordering::Relaxed);
        }
    }

    /// Count one newly opened client consumer.
    pub fn consumer_open(&self) {
        self.live_consumers.fetch_add(1, Ordering::Relaxed);
    }

    /// Drop `n` client consumers (close or session end).
    pub fn consumer_close_n(&self, n: i64) {
        if n > 0 {
            self.live_consumers.fetch_sub(n, Ordering::Relaxed);
        }
    }

    /// Live producer / consumer counts for scrape.
    pub fn live_clients(&self) -> (i64, i64) {
        (
            self.live_producers.load(Ordering::Relaxed),
            self.live_consumers.load(Ordering::Relaxed),
        )
    }

    /// Live Owner TCP count for scrape.
    pub fn live_owners(&self) -> i64 {
        self.live_owners.load(Ordering::Relaxed)
    }

    /// Copy the latest Tokio runtime sample onto scrape gauges/counters.
    ///
    /// Steps:
    /// 1. Set worker / live-task / queue gauges from `sample`.
    /// 2. Advance busy-seconds and park counters by the delta since the last scrape.
    pub fn apply_runtime(&self, sample: &RuntimeSample) {
        self.tokio_workers
            .set(sample.workers.load(Ordering::Relaxed));
        self.tokio_live_tasks
            .set(sample.live_tasks.load(Ordering::Relaxed));
        self.tokio_global_queue
            .set(sample.global_queue_depth.load(Ordering::Relaxed));
        let busy_us = sample.busy_us_total.load(Ordering::Relaxed);
        let prev_busy = self.last_tokio_busy_us.swap(busy_us, Ordering::Relaxed);
        if busy_us > prev_busy {
            self.tokio_busy_seconds
                .inc_by((busy_us - prev_busy) as f64 / 1_000_000.0);
        }
        let park = sample.park_total.load(Ordering::Relaxed);
        let prev_park = self.last_tokio_park.swap(park, Ordering::Relaxed);
        if park > prev_park {
            self.tokio_park.inc_by(park - prev_park);
        }
    }

    /// Purpose: Refresh session gauges and encode Prometheus text.
    ///
    /// Steps:
    /// 1. Set `om_proxy_up=1` and session / roster / lookup-cache gauges from `snap`.
    /// 2. Encode `registry.gather()` with the Prometheus text encoder.
    pub fn encode(&self, snap: ProxyGaugeSnapshot) -> Result<String, prometheus::Error> {
        self.up.set(1);
        self.connections.set(snap.connections);
        self.producers.set(snap.producers);
        self.consumers.set(snap.consumers);
        self.roster.set(snap.roster);
        self.lookup_cache.set(snap.lookup_cache);
        self.owner_connections.set(snap.owner_connections);
        self.rss_bytes.set(snap.rss_bytes);
        let mut buf = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buf)?;
        Ok(String::from_utf8_lossy(&buf).into_owned())
    }
}

/// Register every collector; duplicate names abort process start.
fn register(registry: &Registry, m: &ProxyMetrics) {
    registry.register(Box::new(m.up.clone())).expect("register");
    registry
        .register(Box::new(m.connections.clone()))
        .expect("register");
    registry
        .register(Box::new(m.producers.clone()))
        .expect("register");
    registry
        .register(Box::new(m.consumers.clone()))
        .expect("register");
    registry
        .register(Box::new(m.roster.clone()))
        .expect("register");
    registry
        .register(Box::new(m.lookup_cache.clone()))
        .expect("register");
    registry
        .register(Box::new(m.owner_connections.clone()))
        .expect("register");
    registry
        .register(Box::new(m.rss_bytes.clone()))
        .expect("register");
    registry
        .register(Box::new(m.tokio_workers.clone()))
        .expect("register");
    registry
        .register(Box::new(m.tokio_live_tasks.clone()))
        .expect("register");
    registry
        .register(Box::new(m.tokio_global_queue.clone()))
        .expect("register");
    registry
        .register(Box::new(m.tokio_busy_seconds.clone()))
        .expect("register");
    registry
        .register(Box::new(m.tokio_park.clone()))
        .expect("register");
    registry
        .register(Box::new(m.lookup_refresh.clone()))
        .expect("register");
    registry
        .register(Box::new(m.lookup_hit.clone()))
        .expect("register");
    registry
        .register(Box::new(m.lookup_fail.clone()))
        .expect("register");
    registry
        .register(Box::new(m.upstream_errors.clone()))
        .expect("register");
    registry
        .register(Box::new(m.roster_refresh_fail.clone()))
        .expect("register");
    registry
        .register(Box::new(m.partition_probe_fail.clone()))
        .expect("register");
    registry
        .register(Box::new(m.errors.clone()))
        .expect("register");
    registry
        .register(Box::new(m.forward_latency.clone()))
        .expect("register");
    registry
        .register(Box::new(m.lookup_latency.clone()))
        .expect("register");
    registry
        .register(Box::new(m.requests.clone()))
        .expect("register");
    registry
        .register(Box::new(m.request_latency.clone()))
        .expect("register");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_lists_proxy_series() {
        let m = ProxyMetrics::new();
        m.lookup_refresh();
        m.upstream_error();
        m.observe_request(types::SEND, Duration::from_millis(2));
        m.lookup_hit();
        m.reply_error(types::SEND_ERROR, err::NOT_OWNER);
        let text = m
            .encode(ProxyGaugeSnapshot {
                connections: 2,
                producers: 1,
                consumers: 1,
                roster: 2,
                lookup_cache: 3,
                owner_connections: 1,
                rss_bytes: 0,
            })
            .expect("encode");
        assert!(text.contains(names::UP));
        assert!(text.contains(names::CONNECTIONS));
        assert!(text.contains(names::LOOKUP_REFRESH));
        assert!(text.contains(names::UPSTREAM_ERRORS));
        assert!(text.contains(names::FORWARD_LATENCY));
        assert!(text.contains(names::REQUESTS));
        assert!(text.contains(names::PRODUCERS));
        assert!(text.contains(names::ERRORS));
        assert!(text.contains(names::LOOKUP_HIT));
        assert!(text.contains(names::TOKIO_WORKERS), "{text}");
    }
}
