//! Broker Prometheus registry for `GET /metrics` (design/32 §7.2.1).
//!
//! Counters/histograms update on the hot path. Gauges are refreshed at scrape
//! from live Broker / OL snapshots. `/admin/v1/stats` stays a separate JSON face.

use om_admin::prom_broker as names;
use om_admin::{labels, meta_code, meta_op, reason};
use om_telemetry::RuntimeSample;
use om_wire::{err, types};
use prometheus::{
    Counter, Encoder, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge,
    Opts, Registry, TextEncoder,
};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

/// Latency buckets covering sub-millisecond produce through multi-second failover.
const LATENCY_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Wire ops pre-touched so a scrape lists them at 0.
const WIRE_OPS: &[&str] = &[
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

/// Wire error codes pre-touched on produce and wire error series.
const WIRE_ERROR_CODES: &[&str] = &[
    err::NOT_OWNER,
    err::FENCED,
    err::UNAVAILABLE,
    err::QUOTA_EXCEEDED,
    err::INVALID_FRAME,
    err::AUTH_FAILED,
    err::CONSUMER_BUSY,
    err::PRODUCER_BUSY,
    err::TOPIC_NOT_FOUND,
    err::UNSUPPORTED_VERSION,
    err::INCOMPATIBLE_SUBSCRIPTION_MODE,
];

/// Live gauges sampled once per scrape.
pub struct GaugeSnapshot {
    pub ready: bool,
    pub draining: bool,
    pub owned: i64,
    pub topics: i64,
    pub connections: i64,
    pub producers: i64,
    pub consumers: i64,
    pub inflight_produce: i64,
    pub subscriptions: i64,
    pub unacked: i64,
    pub prefetch: i64,
    pub rss_bytes: i64,
    pub bookie_known: i64,
    pub bookie_writable: i64,
    pub bookie_highwater: i64,
    pub bookie_create_floor: i64,
    pub cursor_pending: i64,
    pub cursor_cas_conflicts: u64,
    pub density_alert: bool,
    pub create_refused: u64,
    pub fenced: u64,
    pub ol_append_errors: u64,
    pub entry_cache_hits: u64,
    pub entry_cache_misses: u64,
    pub entry_cache_bytes: i64,
    pub entry_cache_entries: i64,
}

/// Process-local Prometheus collectors for one Broker.
pub struct BrokerMetrics {
    registry: Registry,
    up: IntGauge,
    ready: IntGauge,
    draining: IntGauge,
    owned: IntGauge,
    topics: IntGauge,
    connections: IntGauge,
    producers: IntGauge,
    consumers: IntGauge,
    inflight_produce: IntGauge,
    subscriptions: IntGauge,
    unacked: IntGauge,
    prefetch: IntGauge,
    rss_bytes: IntGauge,
    tokio_workers: IntGauge,
    tokio_live_tasks: IntGauge,
    tokio_global_queue: IntGauge,
    tokio_busy_seconds: Counter,
    tokio_park: IntCounter,
    produce_requests: IntCounter,
    produce_errors: IntCounterVec,
    produce_latency: Histogram,
    produce_bytes: IntCounter,
    consume_messages: IntCounter,
    consume_bytes: IntCounter,
    consume_latency: Histogram,
    consume_read_errors: IntCounter,
    entry_cache_hits: IntCounter,
    entry_cache_misses: IntCounter,
    entry_cache_bytes: IntGauge,
    entry_cache_entries: IntGauge,
    last_entry_cache_hits: AtomicU64,
    last_entry_cache_misses: AtomicU64,
    acks: IntCounter,
    nacks: IntCounter,
    redeliver: IntCounter,
    batch_send: IntCounter,
    wire_requests: IntCounterVec,
    wire_errors: IntCounterVec,
    wire_latency: HistogramVec,
    not_owner: IntCounter,
    fenced: IntCounter,
    quota_exceeded: IntCounter,
    failover_duration: Histogram,
    failover: IntCounterVec,
    lease_renew_fail: IntCounter,
    idempotent_hit: IntCounter,
    orphan_marked: IntCounter,
    trim_deleted: IntCounter,
    ledger_rolls: IntCounter,
    bookie_known: IntGauge,
    bookie_writable: IntGauge,
    bookie_highwater: IntGauge,
    bookie_create_floor: IntGauge,
    create_refused: IntCounter,
    ol_append_latency: Histogram,
    ol_append_errors: IntCounter,
    cursor_pending: IntGauge,
    cursor_cas_conflict: IntCounter,
    density_alert: IntGauge,
    meta_ops: IntCounterVec,
    meta_errors: IntCounterVec,
    meta_latency: HistogramVec,
    meta_up: IntGauge,
    meta_probe_fail: IntCounter,
    live_connections: AtomicI64,
    live_producers: AtomicI64,
    live_consumers: AtomicI64,
    last_create_refused: AtomicU64,
    last_fenced: AtomicU64,
    last_ol_append_errors: AtomicU64,
    last_cursor_cas: AtomicU64,
    last_tokio_busy_us: AtomicU64,
    last_tokio_park: AtomicU64,
    orphan_pending: IntGauge,
    index_ledger_missing_ol: IntGauge,
    /// False until the first successful full reconcile; scrape must omit the gauges.
    reconcile_published: AtomicBool,
}

impl BrokerMetrics {
    /// Purpose: Register the Broker scrape series on a dedicated registry.
    ///
    /// Steps:
    /// 1. Create counters, gauges, and latency histograms with `om_*` names.
    /// 2. Pre-touch known produce error `code` labels and wire `op` labels at 0.
    /// 3. Register every collector; panic only if the process registers a duplicate name.
    pub fn new() -> Self {
        let registry = Registry::new();
        let produce_errors = IntCounterVec::new(
            Opts::new(names::PRODUCE_ERRORS, "Produce failures by wire error code"),
            &[labels::CODE],
        )
        .expect("produce_errors");
        for code in WIRE_ERROR_CODES {
            produce_errors.with_label_values(&[code]);
        }
        let failover = IntCounterVec::new(
            Opts::new(names::FAILOVER, "Topic/bundle loads that open a write path"),
            &[labels::REASON],
        )
        .expect("failover");
        failover.with_label_values(&[reason::LOAD]);
        let wire_requests = IntCounterVec::new(
            Opts::new(
                names::WIRE_REQUESTS,
                "OM wire frames received by Header.type",
            ),
            &[labels::OP],
        )
        .expect("wire_requests");
        for op in WIRE_OPS {
            wire_requests.with_label_values(&[op]);
        }
        let wire_errors = IntCounterVec::new(
            Opts::new(
                names::WIRE_ERRORS,
                "OM wire replies that carried a broker_err, by Header.type and code",
            ),
            &[labels::OP, labels::CODE],
        )
        .expect("wire_errors");
        let wire_latency = HistogramVec::new(
            HistogramOpts::new(names::WIRE_LATENCY, "OM wire handler latency seconds")
                .buckets(LATENCY_BUCKETS.to_vec()),
            &[labels::OP],
        )
        .expect("wire_latency");
        for op in WIRE_OPS {
            wire_latency.with_label_values(&[op]);
            for code in WIRE_ERROR_CODES {
                wire_errors.with_label_values(&[op, code]);
            }
        }
        const META_OPS: &[&str] = &[meta_op::GET, meta_op::CAS, meta_op::DELETE, meta_op::LIST];
        const META_CODES: &[&str] = &[
            meta_code::VERSION_CONFLICT,
            meta_code::CAS_REJECTED,
            meta_code::SHARD_MOVING,
            meta_code::UNAVAILABLE,
        ];
        let meta_ops = IntCounterVec::new(
            Opts::new(names::META_OPS, "Metadata RawStore calls by op"),
            &[labels::OP],
        )
        .expect("meta_ops");
        let meta_errors = IntCounterVec::new(
            Opts::new(
                names::META_ERRORS,
                "Metadata RawStore failures by op and code",
            ),
            &[labels::OP, labels::CODE],
        )
        .expect("meta_errors");
        let meta_latency = HistogramVec::new(
            HistogramOpts::new(names::META_LATENCY, "Metadata RawStore latency seconds")
                .buckets(LATENCY_BUCKETS.to_vec()),
            &[labels::OP],
        )
        .expect("meta_latency");
        for op in META_OPS {
            meta_ops.with_label_values(&[op]);
            meta_latency.with_label_values(&[op]);
            for code in META_CODES {
                meta_errors.with_label_values(&[op, code]);
            }
        }

        let m = Self {
            registry: registry.clone(),
            up: IntGauge::new(names::UP, "1 while the Broker process serves /metrics").expect("up"),
            ready: IntGauge::new(names::READY, "1 when Broker status is Serving").expect("ready"),
            draining: IntGauge::new(names::DRAINING, "1 when Broker status is Draining")
                .expect("draining"),
            owned: IntGauge::new(names::OWNED_BUNDLES, "Owned namespace bundles").expect("owned"),
            topics: IntGauge::new(names::TOPICS, "Locally loaded topics").expect("topics"),
            connections: IntGauge::new(names::CONNECTIONS, "Live data-plane TCP sessions")
                .expect("connections"),
            producers: IntGauge::new(names::PRODUCERS, "Open producers on this Broker")
                .expect("producers"),
            consumers: IntGauge::new(names::CONSUMERS, "Open consumers on this Broker")
                .expect("consumers"),
            inflight_produce: IntGauge::new(
                names::INFLIGHT_PRODUCE,
                "Produce calls currently in flight",
            )
            .expect("inflight"),
            subscriptions: IntGauge::new(
                names::SUBSCRIPTIONS,
                "Loaded subscription dispatchers on this Broker",
            )
            .expect("subscriptions"),
            unacked: IntGauge::new(
                names::UNACKED,
                "Shared/Key_Shared unacked pending entries across subscriptions",
            )
            .expect("unacked"),
            prefetch: IntGauge::new(
                names::PREFETCH,
                "Prefetched ledger entries waiting for dispatch",
            )
            .expect("prefetch"),
            rss_bytes: IntGauge::new(names::RSS, "Broker process resident set size in bytes")
                .expect("rss"),
            tokio_workers: IntGauge::new(names::TOKIO_WORKERS, "Tokio runtime worker threads")
                .expect("tokio_workers"),
            tokio_live_tasks: IntGauge::new(
                names::TOKIO_LIVE_TASKS,
                "Live tasks on the Broker Tokio runtime",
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
            produce_requests: IntCounter::new(
                names::PRODUCE_REQUESTS,
                "Produce attempts that reached the owner path",
            )
            .expect("produce_requests"),
            produce_errors,
            produce_latency: Histogram::with_opts(
                HistogramOpts::new(names::PRODUCE_LATENCY, "Produce latency seconds")
                    .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .expect("produce_latency"),
            produce_bytes: IntCounter::new(names::PRODUCE_BYTES, "Produce payload bytes accepted")
                .expect("produce_bytes"),
            consume_messages: IntCounter::new(
                names::CONSUME_MESSAGES,
                "Message frames written to consumers",
            )
            .expect("consume"),
            consume_bytes: IntCounter::new(
                names::CONSUME_BYTES,
                "Message payload bytes written to consumers",
            )
            .expect("consume_bytes"),
            consume_latency: Histogram::with_opts(
                HistogramOpts::new(
                    names::CONSUME_LATENCY,
                    "Managed-ledger ReadEntry latency on the consume path",
                )
                .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .expect("consume_latency"),
            consume_read_errors: IntCounter::new(
                names::CONSUME_READ_ERRORS,
                "Consume-path ReadEntry failures and timeouts",
            )
            .expect("consume_read_errors"),
            entry_cache_hits: IntCounter::new(
                names::ENTRY_CACHE_HITS,
                "EntryCache hits on the consume path",
            )
            .expect("entry_cache_hits"),
            entry_cache_misses: IntCounter::new(
                names::ENTRY_CACHE_MISSES,
                "EntryCache misses on the consume path",
            )
            .expect("entry_cache_misses"),
            entry_cache_bytes: IntGauge::new(
                names::ENTRY_CACHE_BYTES,
                "EntryCache payload bytes currently held",
            )
            .expect("entry_cache_bytes"),
            entry_cache_entries: IntGauge::new(
                names::ENTRY_CACHE_ENTRIES,
                "EntryCache entries currently held",
            )
            .expect("entry_cache_entries"),
            last_entry_cache_hits: AtomicU64::new(0),
            last_entry_cache_misses: AtomicU64::new(0),
            acks: IntCounter::new(names::ACKS, "Ack frames handled").expect("acks"),
            nacks: IntCounter::new(names::NACKS, "Nack frames handled").expect("nacks"),
            redeliver: IntCounter::new(
                names::REDELIVER,
                "Message frames delivered with redelivery>0",
            )
            .expect("redeliver"),
            batch_send: IntCounter::new(
                names::BATCH_SEND,
                "BatchSend frames accepted onto produce",
            )
            .expect("batch"),
            wire_requests,
            wire_errors,
            wire_latency,
            not_owner: IntCounter::new(names::NOT_OWNER, "Ensure-owner NotOwner outcomes")
                .expect("not_owner"),
            fenced: IntCounter::new(names::FENCED, "OL Fenced observations").expect("fenced"),
            quota_exceeded: IntCounter::new(names::QUOTA_EXCEEDED, "Produce quota rejections")
                .expect("quota"),
            failover_duration: Histogram::with_opts(
                HistogramOpts::new(names::FAILOVER_DURATION, "Managed-ledger load duration")
                    .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .expect("failover_duration"),
            failover,
            lease_renew_fail: IntCounter::new(
                names::LEASE_RENEW_FAIL,
                "Owned-bundle lease renew failures",
            )
            .expect("renew"),
            idempotent_hit: IntCounter::new(names::IDEMPOTENT_HIT, "Idempotent produce hits")
                .expect("idem"),
            orphan_marked: IntCounter::new(names::ORPHAN_MARKED, "MarkOrphan successes")
                .expect("orphan"),
            trim_deleted: IntCounter::new(names::TRIM_DELETED, "Trim-deleted CLOSED ledgers")
                .expect("trim"),
            ledger_rolls: IntCounter::new(names::LEDGER_ROLLS, "Successful ledger rolls")
                .expect("rolls"),
            bookie_known: IntGauge::new(names::BOOKIE_KNOWN, "Dialed bookie connections")
                .expect("known"),
            bookie_writable: IntGauge::new(names::BOOKIE_WRITABLE, "Create-writable bookies")
                .expect("writable"),
            bookie_highwater: IntGauge::new(
                names::BOOKIE_WRITABLE_HIGHWATER,
                "Writable bookie high-water",
            )
            .expect("highwater"),
            bookie_create_floor: IntGauge::new(
                names::BOOKIE_CREATE_FLOOR,
                "Minimum writable bookies required to Create",
            )
            .expect("floor"),
            create_refused: IntCounter::new(
                names::CREATE_REFUSED,
                "Ledger Create refused by bookie admission",
            )
            .expect("create_refused"),
            ol_append_latency: Histogram::with_opts(
                HistogramOpts::new(names::OL_APPEND_LATENCY, "Managed-ledger append latency")
                    .buckets(LATENCY_BUCKETS.to_vec()),
            )
            .expect("ol_append"),
            ol_append_errors: IntCounter::new(
                names::OL_APPEND_ERRORS,
                "Managed-ledger append errors",
            )
            .expect("ol_append_err"),
            cursor_pending: IntGauge::new(
                names::CURSOR_PENDING,
                "Cursor ack events waiting for Meta flush",
            )
            .expect("cursor_pending"),
            cursor_cas_conflict: IntCounter::new(
                names::CURSOR_CAS_CONFLICT,
                "Cursor Meta flush CAS failures",
            )
            .expect("cursor_cas"),
            density_alert: IntGauge::new(
                names::LOAD_DENSITY_ALERT,
                "1 when this Broker currently holds more topics than the density cap",
            )
            .expect("density"),
            meta_ops,
            meta_errors,
            meta_latency,
            meta_up: IntGauge::new(
                names::META_UP,
                "1 when the last Meta heartbeat probe succeeded",
            )
            .expect("meta_up"),
            meta_probe_fail: IntCounter::new(
                names::META_PROBE_FAIL,
                "Meta NodeStore heartbeat probe failures",
            )
            .expect("meta_probe_fail"),
            live_connections: AtomicI64::new(0),
            live_producers: AtomicI64::new(0),
            live_consumers: AtomicI64::new(0),
            last_create_refused: AtomicU64::new(0),
            last_fenced: AtomicU64::new(0),
            last_ol_append_errors: AtomicU64::new(0),
            last_cursor_cas: AtomicU64::new(0),
            last_tokio_busy_us: AtomicU64::new(0),
            last_tokio_park: AtomicU64::new(0),
            orphan_pending: IntGauge::new(
                names::ORPHAN_PENDING,
                "Unreferenced OL ledgers from the full Index reconcile job",
            )
            .expect("orphan_pending"),
            index_ledger_missing_ol: IntGauge::new(
                names::INDEX_LEDGER_MISSING_OL,
                "Index ledger ids missing OL meta from the full reconcile job",
            )
            .expect("index_ledger_missing_ol"),
            reconcile_published: AtomicBool::new(false),
        };
        m.up.set(1);
        register(&registry, &m);
        m
    }

    /// Count one accepted data-plane TCP session.
    pub fn conn_open(&self) {
        self.live_connections.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one ended data-plane TCP session.
    pub fn conn_close(&self) {
        self.live_connections.fetch_sub(1, Ordering::Relaxed);
    }

    /// Count one newly opened producer.
    pub fn producer_open(&self) {
        self.live_producers.fetch_add(1, Ordering::Relaxed);
    }

    /// Drop `n` producers from the live gauge (close or disconnect).
    pub fn producer_close_n(&self, n: i64) {
        if n > 0 {
            self.live_producers.fetch_sub(n, Ordering::Relaxed);
        }
    }

    /// Count one newly opened consumer.
    pub fn consumer_open(&self) {
        self.live_consumers.fetch_add(1, Ordering::Relaxed);
    }

    /// Drop `n` consumers from the live gauge (close or disconnect).
    pub fn consumer_close_n(&self, n: i64) {
        if n > 0 {
            self.live_consumers.fetch_sub(n, Ordering::Relaxed);
        }
    }

    /// Count one received wire frame by `Header.type`.
    pub fn wire_request(&self, op: &str) {
        self.wire_requests.with_label_values(&[op]).inc();
    }

    /// Count one reply that carried `broker_err` for this request `op`.
    pub fn wire_error(&self, op: &str, code: &str) {
        self.wire_errors.with_label_values(&[op, code]).inc();
    }

    /// Observe handler latency for one wire `op`.
    pub fn observe_wire(&self, op: &str, elapsed: Duration) {
        self.wire_latency
            .with_label_values(&[op])
            .observe(elapsed.as_secs_f64());
    }

    /// Record a successful produce and its latency / payload bytes.
    pub fn produce_ok(&self, elapsed: Duration) {
        self.produce_requests.inc();
        self.produce_latency.observe(elapsed.as_secs_f64());
    }

    /// Add accepted produce payload bytes.
    pub fn produce_bytes(&self, n: u64) {
        self.produce_bytes.inc_by(n);
    }

    /// Count one BatchSend that entered the produce path.
    pub fn batch_send(&self) {
        self.batch_send.inc();
    }

    /// Record a failed produce, its wire code, and latency.
    ///
    /// Also bumps `om_quota_exceeded_total` when `code` is QuotaExceeded.
    pub fn produce_err(&self, code: &str, elapsed: Duration) {
        self.produce_requests.inc();
        self.produce_errors.with_label_values(&[code]).inc();
        self.produce_latency.observe(elapsed.as_secs_f64());
        if code == err::QUOTA_EXCEEDED {
            self.quota_exceeded.inc();
        }
    }

    /// Count one Message frame written to a consumer, plus payload bytes.
    ///
    /// `redelivery > 0` also increments `om_redeliver_total`.
    #[allow(dead_code)]
    pub fn consume_message(&self, bytes: u64, redelivery: u32) {
        self.consume_messages(bytes, redelivery, 1);
    }

    /// Count `n` unpacked business messages for one wire `Message` frame.
    ///
    /// Packed deliveries increment `consume_messages` by `n` and charge `bytes` once.
    /// `redelivery > 0` increments `om_redeliver_total` once per frame.
    pub fn consume_messages(&self, bytes: u64, redelivery: u32, n: u32) {
        self.consume_messages.inc_by(u64::from(n.max(1)));
        self.consume_bytes.inc_by(bytes);
        if redelivery > 0 {
            self.redeliver.inc();
        }
    }

    /// Observe one consume-path managed-ledger ReadEntry.
    pub fn observe_consume_read(&self, elapsed: Duration) {
        self.consume_latency.observe(elapsed.as_secs_f64());
    }

    /// Count one consume-path ReadEntry miss or timeout.
    pub fn consume_read_error(&self) {
        self.consume_read_errors.inc();
    }

    /// Count one Ack frame.
    pub fn ack(&self) {
        self.acks.inc();
    }

    /// Count one Nack frame that reached a live consumer.
    pub fn nack(&self) {
        self.nacks.inc();
    }

    /// Count an ensure-owner NotOwner outcome.
    pub fn not_owner(&self) {
        self.not_owner.inc();
    }

    /// Count an idempotent produce hit.
    pub fn idempotent_hit(&self) {
        self.idempotent_hit.inc();
    }

    /// Record managed-ledger load duration as the failover/load window.
    pub fn observe_load(&self, elapsed: Duration) {
        self.failover_duration.observe(elapsed.as_secs_f64());
        self.failover.with_label_values(&[reason::LOAD]).inc();
    }

    /// Count a lease renew failure.
    pub fn lease_renew_fail(&self) {
        self.lease_renew_fail.inc();
    }

    /// Record one metadata RawStore call.
    ///
    /// Steps:
    /// 1. Increment `om_meta_ops_total{op}` and observe `om_meta_latency_seconds{op}`.
    /// 2. If `err` is present and is not `NotFound`, increment `om_meta_errors_total{op,code}`.
    ///
    /// Inputs: `op` is `get` / `cas` / `delete` / `list`. `err` is the RawStore result error.
    pub fn observe_meta(&self, op: &str, elapsed: Duration, err: Option<&om_metadata::Error>) {
        self.meta_ops.with_label_values(&[op]).inc();
        self.meta_latency
            .with_label_values(&[op])
            .observe(elapsed.as_secs_f64());
        if let Some(err) = err {
            if let Some(code) = crate::meta_store::meta_error_code(err) {
                self.meta_errors.with_label_values(&[op, code]).inc();
            }
        }
    }

    /// Mark the last Meta heartbeat probe as successful.
    ///
    /// Steps: set `om_meta_up` to 1.
    pub fn meta_probe_ok(&self) {
        self.meta_up.set(1);
    }

    /// Mark the last Meta heartbeat probe as failed.
    ///
    /// Steps: increment `om_meta_probe_fail_total` and set `om_meta_up` to 0.
    pub fn meta_probe_fail(&self) {
        self.meta_probe_fail.inc();
        self.meta_up.set(0);
    }

    /// Record managed-ledger append latency.
    ///
    /// Append-error and Fenced totals are sourced from OL atomics at scrape.
    pub fn observe_append(&self, elapsed: Duration, _failed: bool) {
        self.ol_append_latency.observe(elapsed.as_secs_f64());
    }

    /// Purpose: Refresh gauges from a live snapshot and encode Prometheus text.
    ///
    /// Steps:
    /// 1. Set up/ready/owned/topics/session/bookie/cursor/density gauges from `snap`.
    /// 2. Advance Create-refused / Fenced / OL-append-error counters by the delta
    ///    since the previous scrape so OL atomics stay the source of truth.
    /// 3. Encode `registry.gather()` with the Prometheus text encoder.
    pub fn encode(&self, snap: GaugeSnapshot) -> Result<String, prometheus::Error> {
        self.up.set(1);
        self.ready.set(if snap.ready { 1 } else { 0 });
        self.draining.set(if snap.draining { 1 } else { 0 });
        self.owned.set(snap.owned);
        self.topics.set(snap.topics);
        self.connections.set(snap.connections);
        self.producers.set(snap.producers);
        self.consumers.set(snap.consumers);
        self.inflight_produce.set(snap.inflight_produce);
        self.subscriptions.set(snap.subscriptions);
        self.unacked.set(snap.unacked);
        self.prefetch.set(snap.prefetch);
        self.rss_bytes.set(snap.rss_bytes);
        self.bookie_known.set(snap.bookie_known);
        self.bookie_writable.set(snap.bookie_writable);
        self.bookie_highwater.set(snap.bookie_highwater);
        self.bookie_create_floor.set(snap.bookie_create_floor);
        self.cursor_pending.set(snap.cursor_pending);
        self.density_alert
            .set(if snap.density_alert { 1 } else { 0 });
        bump_counter(
            &self.create_refused,
            &self.last_create_refused,
            snap.create_refused,
        );
        bump_counter(&self.fenced, &self.last_fenced, snap.fenced);
        bump_counter(
            &self.ol_append_errors,
            &self.last_ol_append_errors,
            snap.ol_append_errors,
        );
        bump_counter(
            &self.cursor_cas_conflict,
            &self.last_cursor_cas,
            snap.cursor_cas_conflicts,
        );
        self.entry_cache_bytes.set(snap.entry_cache_bytes);
        self.entry_cache_entries.set(snap.entry_cache_entries);
        bump_counter(
            &self.entry_cache_hits,
            &self.last_entry_cache_hits,
            snap.entry_cache_hits,
        );
        bump_counter(
            &self.entry_cache_misses,
            &self.last_entry_cache_misses,
            snap.entry_cache_misses,
        );
        let mut buf = Vec::new();
        TextEncoder::new().encode(&self.registry.gather(), &mut buf)?;
        Ok(String::from_utf8_lossy(&buf).into_owned())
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
        bump_counter(
            &self.tokio_park,
            &self.last_tokio_park,
            sample.park_total.load(Ordering::Relaxed),
        );
    }

    /// Live connection / producer / consumer counts for scrape.
    pub fn live_sessions(&self) -> (i64, i64, i64) {
        (
            self.live_connections.load(Ordering::Relaxed),
            self.live_producers.load(Ordering::Relaxed),
            self.live_consumers.load(Ordering::Relaxed),
        )
    }
}

/// Advance `counter` by `now - last` when the source total grew.
fn bump_counter(counter: &IntCounter, last: &AtomicU64, now: u64) {
    let prev = last.swap(now, Ordering::Relaxed);
    if now > prev {
        counter.inc_by(now - prev);
    }
}

/// Register every collector; duplicate names abort process start.
fn register(registry: &Registry, m: &BrokerMetrics) {
    registry.register(Box::new(m.up.clone())).expect("register");
    registry
        .register(Box::new(m.ready.clone()))
        .expect("register");
    registry
        .register(Box::new(m.draining.clone()))
        .expect("register");
    registry
        .register(Box::new(m.owned.clone()))
        .expect("register");
    registry
        .register(Box::new(m.topics.clone()))
        .expect("register");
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
        .register(Box::new(m.inflight_produce.clone()))
        .expect("register");
    registry
        .register(Box::new(m.subscriptions.clone()))
        .expect("register");
    registry
        .register(Box::new(m.unacked.clone()))
        .expect("register");
    registry
        .register(Box::new(m.prefetch.clone()))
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
        .register(Box::new(m.produce_requests.clone()))
        .expect("register");
    registry
        .register(Box::new(m.produce_errors.clone()))
        .expect("register");
    registry
        .register(Box::new(m.produce_latency.clone()))
        .expect("register");
    registry
        .register(Box::new(m.produce_bytes.clone()))
        .expect("register");
    registry
        .register(Box::new(m.consume_messages.clone()))
        .expect("register");
    registry
        .register(Box::new(m.consume_bytes.clone()))
        .expect("register");
    registry
        .register(Box::new(m.consume_latency.clone()))
        .expect("register");
    registry
        .register(Box::new(m.consume_read_errors.clone()))
        .expect("register");
    registry
        .register(Box::new(m.entry_cache_hits.clone()))
        .expect("register");
    registry
        .register(Box::new(m.entry_cache_misses.clone()))
        .expect("register");
    registry
        .register(Box::new(m.entry_cache_bytes.clone()))
        .expect("register");
    registry
        .register(Box::new(m.entry_cache_entries.clone()))
        .expect("register");
    registry
        .register(Box::new(m.acks.clone()))
        .expect("register");
    registry
        .register(Box::new(m.nacks.clone()))
        .expect("register");
    registry
        .register(Box::new(m.redeliver.clone()))
        .expect("register");
    registry
        .register(Box::new(m.batch_send.clone()))
        .expect("register");
    registry
        .register(Box::new(m.wire_requests.clone()))
        .expect("register");
    registry
        .register(Box::new(m.wire_errors.clone()))
        .expect("register");
    registry
        .register(Box::new(m.wire_latency.clone()))
        .expect("register");
    registry
        .register(Box::new(m.not_owner.clone()))
        .expect("register");
    registry
        .register(Box::new(m.fenced.clone()))
        .expect("register");
    registry
        .register(Box::new(m.quota_exceeded.clone()))
        .expect("register");
    registry
        .register(Box::new(m.failover_duration.clone()))
        .expect("register");
    registry
        .register(Box::new(m.failover.clone()))
        .expect("register");
    registry
        .register(Box::new(m.lease_renew_fail.clone()))
        .expect("register");
    registry
        .register(Box::new(m.idempotent_hit.clone()))
        .expect("register");
    registry
        .register(Box::new(m.orphan_marked.clone()))
        .expect("register");
    registry
        .register(Box::new(m.trim_deleted.clone()))
        .expect("register");
    registry
        .register(Box::new(m.ledger_rolls.clone()))
        .expect("register");
    registry
        .register(Box::new(m.bookie_known.clone()))
        .expect("register");
    registry
        .register(Box::new(m.bookie_writable.clone()))
        .expect("register");
    registry
        .register(Box::new(m.bookie_highwater.clone()))
        .expect("register");
    registry
        .register(Box::new(m.bookie_create_floor.clone()))
        .expect("register");
    registry
        .register(Box::new(m.create_refused.clone()))
        .expect("register");
    registry
        .register(Box::new(m.ol_append_latency.clone()))
        .expect("register");
    registry
        .register(Box::new(m.ol_append_errors.clone()))
        .expect("register");
    registry
        .register(Box::new(m.cursor_pending.clone()))
        .expect("register");
    registry
        .register(Box::new(m.cursor_cas_conflict.clone()))
        .expect("register");
    registry
        .register(Box::new(m.density_alert.clone()))
        .expect("register");
    registry
        .register(Box::new(m.meta_ops.clone()))
        .expect("register");
    registry
        .register(Box::new(m.meta_errors.clone()))
        .expect("register");
    registry
        .register(Box::new(m.meta_latency.clone()))
        .expect("register");
    registry
        .register(Box::new(m.meta_up.clone()))
        .expect("register");
    registry
        .register(Box::new(m.meta_probe_fail.clone()))
        .expect("register");
}

/// Purpose: Keep JSON `stats` counters and Prometheus series in lockstep for
/// orphan/trim/roll events that already increment Broker atomics.
impl BrokerMetrics {
    /// Purpose: Publish reconcile gauges after a successful full Index scan.
    ///
    /// Steps: store pending / missing counts, then mark the job as published so
    /// the next scrape emits the series. Do not call this with fake zeros before
    /// the job has run.
    pub fn publish_reconcile(&self, orphan_pending: i64, index_ledger_missing_ol: i64) {
        self.orphan_pending.set(orphan_pending);
        self.index_ledger_missing_ol.set(index_ledger_missing_ol);
        if !self.reconcile_published.swap(true, Ordering::Relaxed) {
            let _ = self
                .registry
                .register(Box::new(self.orphan_pending.clone()));
            let _ = self
                .registry
                .register(Box::new(self.index_ledger_missing_ol.clone()));
        }
    }

    /// Mirror the Broker `orphan_marked` atomic onto Prometheus after a scrape snapshot.
    pub fn sync_orphan_marked(&self, total: u64) {
        let current = self.orphan_marked.get();
        if total > current {
            self.orphan_marked.inc_by(total - current);
        }
    }

    /// Mirror trim-deleted / ledger-roll atomics onto Prometheus.
    pub fn sync_trim_roll(&self, trim: u64, rolls: u64) {
        let t = self.trim_deleted.get();
        if trim > t {
            self.trim_deleted.inc_by(trim - t);
        }
        let r = self.ledger_rolls.get();
        if rolls > r {
            self.ledger_rolls.inc_by(rolls - r);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_snap() -> GaugeSnapshot {
        GaugeSnapshot {
            ready: true,
            draining: false,
            owned: 0,
            topics: 0,
            connections: 0,
            producers: 0,
            consumers: 0,
            inflight_produce: 0,
            subscriptions: 0,
            unacked: 0,
            prefetch: 0,
            rss_bytes: 0,
            bookie_known: 0,
            bookie_writable: 0,
            bookie_highwater: 0,
            bookie_create_floor: 0,
            cursor_pending: 0,
            cursor_cas_conflicts: 0,
            density_alert: false,
            create_refused: 0,
            fenced: 0,
            ol_append_errors: 0,
            entry_cache_hits: 0,
            entry_cache_misses: 0,
            entry_cache_bytes: 0,
            entry_cache_entries: 0,
        }
    }

    #[test]
    fn encode_lists_produce_failover_and_error_codes() {
        let m = BrokerMetrics::new();
        m.produce_ok(Duration::from_millis(3));
        m.produce_err(err::QUOTA_EXCEEDED, Duration::from_millis(1));
        m.observe_load(Duration::from_millis(12));
        m.lease_renew_fail();
        m.wire_request(types::SEND);
        m.wire_error(types::SEND, err::NOT_OWNER);
        m.observe_wire(types::SEND, Duration::from_millis(2));
        m.observe_consume_read(Duration::from_millis(1));
        m.ack();
        m.observe_meta(meta_op::CAS, Duration::from_millis(2), None);
        m.observe_meta(
            meta_op::CAS,
            Duration::from_millis(1),
            Some(&om_metadata::Error::ShardMoving),
        );
        m.meta_probe_fail();
        let text = m.encode(empty_snap()).expect("encode");
        assert!(text.contains(names::PRODUCE_REQUESTS));
        assert!(text.contains(names::PRODUCE_LATENCY));
        assert!(text.contains(names::FAILOVER_DURATION));
        assert!(text.contains(names::LEASE_RENEW_FAIL));
        assert!(text.contains(names::WIRE_REQUESTS));
        assert!(text.contains(names::WIRE_ERRORS));
        assert!(text.contains(names::WIRE_LATENCY));
        assert!(text.contains(names::CONSUME_LATENCY));
        assert!(text.contains(names::ACKS));
        assert!(text.contains(names::META_OPS));
        assert!(text.contains(names::META_LATENCY));
        assert!(text.contains(names::META_UP));
        assert!(text.contains(names::META_PROBE_FAIL));
        assert!(text.contains(names::META_ERRORS), "{text}");
        assert!(text.contains(meta_code::SHARD_MOVING), "{text}");
        assert!(text.contains(meta_op::CAS), "{text}");
        assert!(text.contains(&format!(
            "{}{{{}=\"{}\"}}",
            names::PRODUCE_ERRORS,
            labels::CODE,
            err::QUOTA_EXCEEDED
        )));
        assert!(!text.contains(names::INDEX_LEDGER_MISSING_OL));
        assert!(!text.contains(names::ORPHAN_PENDING));
        assert!(text.contains(names::TOKIO_WORKERS), "{text}");
        assert!(text.contains(names::TOKIO_LIVE_TASKS), "{text}");
    }

    #[test]
    fn scrape_bumps_ol_and_cursor_deltas() {
        let m = BrokerMetrics::new();
        let mut snap = empty_snap();
        snap.create_refused = 2;
        snap.fenced = 1;
        snap.ol_append_errors = 4;
        snap.cursor_cas_conflicts = 3;
        let first = m.encode(snap).expect("encode");
        assert!(first.contains(&format!("{} 2", names::CREATE_REFUSED)));
        assert!(first.contains(&format!("{} 1", names::FENCED)));
        assert!(first.contains(&format!("{} 4", names::OL_APPEND_ERRORS)));
        assert!(first.contains(&format!("{} 3", names::CURSOR_CAS_CONFLICT)));
    }
}

#[cfg(test)]
impl BrokerMetrics {
    /// Zeroed scrape snapshot for unit tests that only assert counter text.
    pub(crate) fn empty_snap_for_test() -> GaugeSnapshot {
        GaugeSnapshot {
            ready: true,
            draining: false,
            owned: 0,
            topics: 0,
            connections: 0,
            producers: 0,
            consumers: 0,
            inflight_produce: 0,
            subscriptions: 0,
            unacked: 0,
            prefetch: 0,
            rss_bytes: 0,
            bookie_known: 0,
            bookie_writable: 0,
            bookie_highwater: 0,
            bookie_create_floor: 0,
            cursor_pending: 0,
            cursor_cas_conflicts: 0,
            density_alert: false,
            create_refused: 0,
            fenced: 0,
            ol_append_errors: 0,
            entry_cache_hits: 0,
            entry_cache_misses: 0,
            entry_cache_bytes: 0,
            entry_cache_entries: 0,
        }
    }
}
