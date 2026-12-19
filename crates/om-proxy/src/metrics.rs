//! Proxy Prometheus registry for `GET /metrics` (design/32 §7.2.1).
//!
//! Counters update on lookup / roster / partition / upstream paths. Connection
//! count is sampled from the live session gauge at scrape.

use om_admin::prom_proxy as names;
use prometheus::{Encoder, Histogram, HistogramOpts, IntCounter, IntGauge, Registry, TextEncoder};
use std::time::Duration;

/// Latency buckets for Owner forward writes.
const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Process-local Prometheus collectors for one Proxy.
pub struct ProxyMetrics {
    registry: Registry,
    up: IntGauge,
    connections: IntGauge,
    lookup_refresh: IntCounter,
    lookup_fail: IntCounter,
    upstream_errors: IntCounter,
    roster_refresh_fail: IntCounter,
    partition_probe_fail: IntCounter,
    forward_latency: Histogram,
}

impl ProxyMetrics {
    /// Purpose: Register the Proxy scrape series on a dedicated registry.
    ///
    /// Steps:
    /// 1. Create gauges, counters, and the forward-latency histogram with `om_proxy_*` names.
    /// 2. Register every collector; panic only if the process registers a duplicate name.
    pub fn new() -> Self {
        let registry = Registry::new();
        let m = Self {
            registry: registry.clone(),
            up: IntGauge::new(names::UP, "1 while the Proxy process serves /metrics").expect("up"),
            connections: IntGauge::new(names::CONNECTIONS, "Live client TCP sessions")
                .expect("connections"),
            lookup_refresh: IntCounter::new(
                names::LOOKUP_REFRESH,
                "Owner Lookup refreshes after a cache miss",
            )
            .expect("lookup_refresh"),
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
            forward_latency: Histogram::with_opts(
                HistogramOpts::new(
                    names::FORWARD_LATENCY,
                    "Owner forward write latency seconds",
                )
                .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .expect("forward"),
        };
        m.up.set(1);
        register(&registry, &m);
        m
    }

    /// Count one cache-miss Owner Lookup refresh.
    pub fn lookup_refresh(&self) {
        self.lookup_refresh.inc();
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

    /// Purpose: Refresh the connection gauge and encode Prometheus text.
    ///
    /// Steps:
    /// 1. Set `om_proxy_up=1` and `om_proxy_connections` from the live session count.
    /// 2. Encode `registry.gather()` with the Prometheus text encoder.
    pub fn encode(&self, connections: i64) -> Result<String, prometheus::Error> {
        self.up.set(1);
        self.connections.set(connections);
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
        .register(Box::new(m.lookup_refresh.clone()))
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
        .register(Box::new(m.forward_latency.clone()))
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
        let text = m.encode(2).expect("encode");
        assert!(text.contains(names::UP));
        assert!(text.contains(names::CONNECTIONS));
        assert!(text.contains(names::LOOKUP_REFRESH));
        assert!(text.contains(names::UPSTREAM_ERRORS));
        assert!(text.contains(names::FORWARD_LATENCY));
    }
}
