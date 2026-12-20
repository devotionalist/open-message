//! Sustained-traffic fault drill driver for `scripts/k8s-fault-drill.sh`.
//!
//! Env:
//!   OM_SERVICE_URL / BROKER   Proxy or Broker bootstrap
//!   OM_TOPIC                  topic under test
//!   OM_AUTH_TOKEN             optional
//!   DRILL_DURATION            e.g. 10m / 120s (default 10m)
//!   PRODUCE_EVERY             produce interval (default 80ms)
//!   STATS_ADDR                HTTP listen (default :9090)
//!
//! HTTP:
//!   GET /stats                windowed produce/consume counters + rate
//!   GET /phase?name=...       mark phase (resets window counters)
//!   GET /stop                 stop traffic, run safety verifier, exit

use anyhow::{anyhow, bail, Context};
use axum::extract::{Query, State};
use axum::routing::get;
use axum::{Json, Router};
use dashmap::DashSet;
use om_wire::{
    client_msg, env, err, fields, modes, read_frame, retryable, types, write_frame, Header,
};
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

const ENV_DRILL_DURATION: &str = "DRILL_DURATION";
const ENV_PRODUCE_EVERY: &str = "PRODUCE_EVERY";
const ENV_STATS_ADDR: &str = "STATS_ADDR";
/// Bound TCP connect so Lookup→dead Owner after kill cannot hang the produce loop.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
/// Bound a single produce/handshake I/O so a half-open Owner TCP cannot stall stop/failover.
const IO_TIMEOUT: Duration = Duration::from_secs(5);
use tokio::sync::{oneshot, Mutex as AsyncMutex};

/// Purpose: Bound a produce/consume frame read so a dead Owner cannot pin the loop.
///
/// Steps:
/// 1. Await [`read_frame`] under [`IO_TIMEOUT`].
/// 2. Map timeout to `io timeout`; propagate decode / EOF errors unchanged.
///
/// Failure: timeout or the inner `read_frame` error. Does not reconnect.
async fn read_frame_timeout<R: tokio::io::AsyncBufRead + Unpin>(
    r: &mut R,
) -> anyhow::Result<om_wire::Frame> {
    match tokio::time::timeout(IO_TIMEOUT, read_frame(r)).await {
        Ok(Ok(fr)) => Ok(fr),
        Ok(Err(e)) => Err(e.into()),
        Err(_) => Err(anyhow!("io timeout")),
    }
}

/// Purpose: Bound a produce/consume frame write so half-open TCP cannot pin stop/failover.
///
/// Steps:
/// 1. Await [`write_frame`] under [`IO_TIMEOUT`].
/// 2. Map timeout to `io timeout`; propagate write errors unchanged.
///
/// Failure: timeout or the inner `write_frame` error. Caller drops the session.
async fn write_frame_timeout<W: AsyncWriteExt + Unpin>(
    w: &mut W,
    header: &Header,
    payload: &[u8],
) -> anyhow::Result<()> {
    match tokio::time::timeout(IO_TIMEOUT, write_frame(w, header, payload)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e.into()),
        Err(_) => Err(anyhow!("io timeout")),
    }
}

/// TCP connect with a hard timeout (dead Owner after kill must not block forever).
///
/// Steps: `timeout(CONNECT_TIMEOUT, TcpStream::connect)` → set nodelay → return stream.
async fn connect_tcp(addr: &str) -> anyhow::Result<TcpStream> {
    let stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
        .await
        .map_err(|_| anyhow!("connect timeout {addr}"))?
        .with_context(|| format!("connect {addr}"))?;
    let _ = stream.set_nodelay(true);
    Ok(stream)
}

/// Ledger/entry identity used for receipt ⊆ consumed safety checks.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
struct MsgId {
    ledger: u64,
    entry: i64,
}

impl MsgId {
    /// Stable string key (`ledger:entry`) for set membership.
    ///
    /// Steps: format `ledger` and `entry` joined by `:`.
    fn key(self) -> String {
        format!("{}:{}", self.ledger, self.entry)
    }
    /// Parse `ledgerId` / `entryId` from a SendReceipt or Message body.
    ///
    /// Steps: require body → read `ledgerId` as u64 → read `entryId` as i64 → build `MsgId`.
    fn from_body(body: Option<&Value>) -> Option<Self> {
        let b = body?;
        let ledger = b.get(fields::LEDGER_ID)?.as_u64()?;
        let entry = b.get(fields::ENTRY_ID)?.as_i64()?;
        Some(Self { ledger, entry })
    }
}

/// Windowed counters for `/stats` (reset on `/phase`).
struct Window {
    produce_ok: AtomicU64,
    produce_err: AtomicU64,
    consume_ok: AtomicU64,
    consume_err: AtomicU64,
    started: Mutex<Instant>,
    phase: Mutex<String>,
}

impl Window {
    /// Allocate a zeroed window in phase `"init"`.
    ///
    /// Steps: zero counters → stamp `started` now → set phase to `"init"`.
    fn new() -> Self {
        Self {
            produce_ok: AtomicU64::new(0),
            produce_err: AtomicU64::new(0),
            consume_ok: AtomicU64::new(0),
            consume_err: AtomicU64::new(0),
            started: Mutex::new(Instant::now()),
            phase: Mutex::new("init".into()),
        }
    }

    /// Clear counters and start a named phase window.
    ///
    /// Steps: zero produce/consume counters → reset `started` → store phase name.
    fn reset(&self, phase: &str) {
        self.produce_ok.store(0, Ordering::Relaxed);
        self.produce_err.store(0, Ordering::Relaxed);
        self.consume_ok.store(0, Ordering::Relaxed);
        self.consume_err.store(0, Ordering::Relaxed);
        *self.started.lock() = Instant::now();
        *self.phase.lock() = phase.to_string();
    }

    /// JSON snapshot for HTTP `/stats`.
    ///
    /// Steps:
    /// 1. Load produce ok/err and compute ok-rate (1.0 when total is 0).
    /// 2. Measure elapsed since window start (floor 1e-9s).
    /// 3. Emit phase, rates, consume counters, and global receipt/unique counts.
    fn snapshot(&self, receipts: u64, consumed_unique: u64) -> Value {
        let ok = self.produce_ok.load(Ordering::Relaxed);
        let err = self.produce_err.load(Ordering::Relaxed);
        let total = ok + err;
        let rate = if total == 0 {
            1.0
        } else {
            ok as f64 / total as f64
        };
        let elapsed = self.started.lock().elapsed().as_secs_f64().max(1e-9);
        json!({
            "phase": self.phase.lock().clone(),
            "elapsed_s": elapsed,
            "produce_ok": ok,
            "produce_err": err,
            "produce_ok_rate": rate,
            "produce_rps": ok as f64 / elapsed,
            "consume_ok": self.consume_ok.load(Ordering::Relaxed),
            "consume_err": self.consume_err.load(Ordering::Relaxed),
            "consumed_unique": consumed_unique,
            "receipts": receipts,
        })
    }
}

/// Shared drill state: produce/consume loops, stats window, and stop channels.
struct Drill {
    bootstrap: String,
    topic: String,
    auth: String,
    produce_every: Duration,
    window: Window,
    /// Successful SendReceipt ids (keys).
    receipts: DashSet<String>,
    /// Distinct Message ids observed by the consumer.
    consumed: DashSet<String>,
    /// Stop new produces (set first).
    stop_produce: AtomicBool,
    /// Soft-pause produces (dual-bookie window) without ending the drill.
    pause_produce: AtomicBool,
    /// Stop consume sessions (set after drain).
    stop_consume: AtomicBool,
    /// Signaled by HTTP `/stop` to end the duration select early.
    stop_tx: Mutex<Option<oneshot::Sender<()>>>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let bootstrap = std::env::var(env::SERVICE_URL)
        .or_else(|_| std::env::var(env::BROKER))
        .unwrap_or_else(|_| "127.0.0.1:6650".into());
    let topic = std::env::var(env::TOPIC).unwrap_or_else(|_| "public/default/fault".into());
    let auth = std::env::var(env::AUTH_TOKEN).unwrap_or_default();
    let duration =
        parse_duration(&std::env::var(ENV_DRILL_DURATION).unwrap_or_else(|_| "10m".into()))?;
    let produce_every =
        parse_duration(&std::env::var(ENV_PRODUCE_EVERY).unwrap_or_else(|_| "80ms".into()))?;
    let stats_addr = std::env::var(ENV_STATS_ADDR).unwrap_or_else(|_| ":9090".into());

    let (tx, rx) = oneshot::channel();
    let drill = Arc::new(Drill {
        bootstrap,
        topic,
        auth,
        produce_every,
        window: Window::new(),
        receipts: DashSet::new(),
        consumed: DashSet::new(),
        stop_produce: AtomicBool::new(false),
        pause_produce: AtomicBool::new(false),
        stop_consume: AtomicBool::new(false),
        stop_tx: Mutex::new(Some(tx)),
    });
    drill.window.reset("baseline");

    let http = spawn_http(drill.clone(), &stats_addr).await?;
    tracing::info!(%stats_addr, topic=%drill.topic, ?duration, "faultdrill started");

    let produce = {
        let d = Arc::clone(&drill);
        tokio::spawn(async move { produce_loop(d).await })
    };
    let consume = {
        let d = Arc::clone(&drill);
        tokio::spawn(async move { consume_loop(d).await })
    };

    tokio::select! {
        _ = tokio::time::sleep(duration) => {
            tracing::info!("duration elapsed; stopping produce");
        }
        _ = rx => {
            tracing::info!("/stop received; stopping produce");
        }
    }
    drill.stop_produce.store(true, Ordering::SeqCst);
    let _ = produce.await;

    // Drain consume until receipts ⊆ consumed or timeout.
    let drain_deadline = Instant::now() + Duration::from_secs(90);
    while Instant::now() < drain_deadline {
        if safety_ok(&drill) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    drill.stop_consume.store(true, Ordering::SeqCst);
    let _ = consume.await;

    let report = verify_safety(&drill);
    println!("{report}");
    let _ = http;
    Ok(())
}

/// True when every receipt key appears in the consumed set (and receipts non-empty).
///
/// Steps:
/// 1. Fail fast if no receipts yet.
/// 2. For each receipt key, require membership in `consumed`.
fn safety_ok(d: &Drill) -> bool {
    if d.receipts.is_empty() {
        return false;
    }
    d.receipts.iter().all(|r| d.consumed.contains(r.key()))
}

/// Build the final PASS/FAIL report after produce stop + consume drain.
///
/// Steps:
/// 1. Count receipt keys missing from `consumed`.
/// 2. Pass only when receipts > 0 and missing == 0.
/// 3. Format a one-line REPORT JSON plus PASS/FAIL banner.
fn verify_safety(d: &Drill) -> String {
    let mut missing = 0u64;
    for r in d.receipts.iter() {
        if !d.consumed.contains(r.key()) {
            missing += 1;
        }
    }
    let receipts = d.receipts.len() as u64;
    let consumed_unique = d.consumed.len() as u64;
    let safety_pass = missing == 0 && receipts > 0;
    let report = json!({
        "receipts": receipts,
        "consumed_unique": consumed_unique,
        "missing_receipts": missing,
        "safety_pass": safety_pass,
    });
    if safety_pass {
        format!("REPORT {report}\nfaultdrill: PASS")
    } else {
        format!("safety FAIL: {missing} receipts not consumed\nREPORT {report}")
    }
}

/// Serve `/stats`, `/phase`, `/pause_produce`, `/resume_produce`, and `/stop`.
///
/// Steps:
/// 1. Normalize `:port` listen forms to `0.0.0.0:port`.
/// 2. Build axum routes with shared `Drill` state.
/// 3. Bind and spawn `axum::serve` on a background task.
async fn spawn_http(drill: Arc<Drill>, addr: &str) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    let listen: SocketAddr = if let Some(stripped) = addr.strip_prefix(':') {
        format!("0.0.0.0:{stripped}").parse()?
    } else {
        addr.parse()?
    };
    let app = Router::new()
        .route("/stats", get(stats_handler))
        .route("/phase", get(phase_handler))
        .route("/pause_produce", get(pause_produce_handler))
        .route("/resume_produce", get(resume_produce_handler))
        .route("/stop", get(stop_handler))
        .with_state(drill);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    Ok(tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    }))
}

/// HTTP `/stats`: return the current window snapshot.
///
/// Steps: load receipt/unique sizes → `Window::snapshot` → JSON.
async fn stats_handler(State(d): State<Arc<Drill>>) -> Json<Value> {
    Json(
        d.window
            .snapshot(d.receipts.len() as u64, d.consumed.len() as u64),
    )
}

#[derive(Deserialize)]
struct PhaseQ {
    name: Option<String>,
}

/// HTTP `/phase`: mark a named fault phase and reset window counters.
///
/// Steps: take `name` (default `"unnamed"`) → `window.reset` → ack JSON.
async fn phase_handler(State(d): State<Arc<Drill>>, Query(q): Query<PhaseQ>) -> Json<Value> {
    let name = q.name.unwrap_or_else(|| "unnamed".into());
    d.window.reset(&name);
    Json(json!({"ok": true, "phase": name}))
}

/// HTTP `/pause_produce`: soft-pause Sends (keep consume running for catch-up).
///
/// Purpose: Before under-replicated bookie faults, stop minting new receipts that
/// may become unreadable so Safety (Receipt ⊆ consumed) stays meaningful.
async fn pause_produce_handler(State(d): State<Arc<Drill>>) -> Json<Value> {
    d.pause_produce.store(true, Ordering::SeqCst);
    Json(json!({"ok": true, "pause_produce": true}))
}

/// HTTP `/resume_produce`: clear soft-pause so OL write-recovery probes can run.
async fn resume_produce_handler(State(d): State<Arc<Drill>>) -> Json<Value> {
    d.pause_produce.store(false, Ordering::SeqCst);
    Json(json!({"ok": true, "pause_produce": false}))
}

/// HTTP `/stop`: halt produce and wake the duration select early.
///
/// Steps: set `stop_produce` → fire oneshot `stop_tx` if present → ack JSON.
async fn stop_handler(State(d): State<Arc<Drill>>) -> Json<Value> {
    d.pause_produce.store(false, Ordering::SeqCst);
    d.stop_produce.store(true, Ordering::SeqCst);
    if let Some(tx) = d.stop_tx.lock().take() {
        let _ = tx.send(());
    }
    Json(json!({"ok": true}))
}

/// Sustained produce until `stop_produce`; record receipts and window counters.
///
/// Steps:
/// 1. Keep one Owner Producer session open (reconnect on error / NotOwner).
///    Per-message Lookup+Connect was a connection storm that starved Exclusive
///    consume delivery under default `PRODUCE_EVERY=80ms`.
/// 2. When not paused, Send on the live session; on receipt record key / bump ok.
/// 3. Sleep `produce_every` between attempts (extra backoff after session drops).
async fn produce_loop(d: Arc<Drill>) {
    let mut seq = 1u64;
    let mut session: Option<ProduceSession> = None;
    while !d.stop_produce.load(Ordering::Relaxed) {
        if d.pause_produce.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        }
        if session.is_none() {
            match ProduceSession::open(&d).await {
                Ok(s) => session = Some(s),
                Err(e) => {
                    d.window.produce_err.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error=%e, "produce session open failed; retry");
                    tokio::time::sleep(Duration::from_millis(300)).await;
                    continue;
                }
            }
        }
        let sess = session.as_mut().expect("session just ensured");
        match sess.send(seq).await {
            Ok(Some(id)) => {
                d.receipts.insert(id.key());
                d.window.produce_ok.fetch_add(1, Ordering::Relaxed);
                seq += 1;
            }
            Ok(None) => {
                d.window.produce_err.fetch_add(1, Ordering::Relaxed);
                session = None;
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            Err(e) => {
                d.window.produce_err.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(error=%e, "produce send failed; drop session");
                session = None;
                tokio::time::sleep(Duration::from_millis(300)).await;
                continue;
            }
        }
        tokio::time::sleep(d.produce_every).await;
    }
}

/// Long-lived Owner Producer connection used by [`produce_loop`].
struct ProduceSession {
    w: tokio::net::tcp::OwnedWriteHalf,
    r: BufReader<tokio::net::tcp::OwnedReadHalf>,
    req: u64,
}

impl ProduceSession {
    /// Lookup Owner, Connect, open Producer id=1 (non-idempotent).
    ///
    /// Steps: Lookup → dial Owner → Connect → Producer → require success (retryable → err).
    async fn open(d: &Drill) -> anyhow::Result<Self> {
        let owner = lookup_owner(&d.bootstrap, &d.auth, &d.topic).await?;
        let stream = connect_tcp(&owner)
            .await
            .with_context(|| format!("connect owner {owner}"))?;
        let (r, mut w) = stream.into_split();
        let mut r = BufReader::new(r);
        connect(&mut w, &mut r, &d.auth, "faultdrill-p").await?;
        write_frame_timeout(
            &mut w,
            &Header {
                type_: types::PRODUCER.into(),
                request_id: 2,
                correlation: None,
                broker_err: None,
                body: Some(json!({
                    (fields::TOPIC): d.topic,
                    (fields::PRODUCER_NAME): "faultdrill",
                    (fields::PRODUCER_ID): 1,
                    (fields::ENABLE_IDEMPOTENCY): false,
                })),
            },
            &[],
        )
        .await?;
        let prod = read_frame_timeout(&mut r).await?;
        if let Some(code) = prod.header.broker_err.as_deref() {
            if code != err::OK && !code.is_empty() {
                bail!("producer failed: {code}");
            }
        }
        Ok(Self { w, r, req: 3 })
    }

    /// Send one payload on this session; `Ok(None)` = retryable broker signal (drop session).
    async fn send(&mut self, seq: u64) -> anyhow::Result<Option<MsgId>> {
        let payload = format!("fault-{seq}").into_bytes();
        let req = self.req;
        self.req = self.req.saturating_add(1);
        write_frame_timeout(
            &mut self.w,
            &Header {
                type_: types::SEND.into(),
                request_id: req,
                correlation: None,
                broker_err: None,
                body: Some(json!({ (fields::PRODUCER_ID): 1, (fields::SEQUENCE_ID): seq })),
            },
            &payload,
        )
        .await?;
        let fr = read_frame_timeout(&mut self.r).await?;
        match fr.header.type_.as_str() {
            types::SEND_RECEIPT => Ok(MsgId::from_body(fr.header.body.as_ref())),
            types::SEND_ERROR => {
                let code = fr
                    .header
                    .broker_err
                    .as_deref()
                    .or_else(|| {
                        fr.header
                            .body
                            .as_ref()
                            .and_then(|b| b.get(fields::CODE))
                            .and_then(|v| v.as_str())
                    })
                    .unwrap_or("");
                if retryable(code) {
                    Ok(None)
                } else {
                    Ok(None)
                }
            }
            other => bail!("unexpected produce frame {other}"),
        }
    }
}

/// Reconnecting consume loop until `stop_consume`.
///
/// Steps: while consume allowed → run `consume_session` → on error bump consume_err, sleep, retry.
async fn consume_loop(d: Arc<Drill>) {
    while !d.stop_consume.load(Ordering::Relaxed) {
        if let Err(e) = consume_session(&d).await {
            d.window.consume_err.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(error=%e, "consume session ended; reconnect");
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    }
}

/// Single Exclusive subscribe session with periodic Flow and cumulative Ack.
///
/// Steps:
/// 1. Lookup Owner, Connect, Subscribe Exclusive, grant initial Flow permits.
/// 2. Spawn a Flow refresher every 250ms.
/// 3. Read Messages (2s timeout): record id, bump consume_ok, Ack cumulative.
/// 4. Exit (so the outer loop re-Lookups) on stop, retryable broker signals, IO
///    errors, Flow writer death, or sustained idle while receipts are still missing
///    (half-open TCP after owner kill must not stall catch-up forever).
async fn consume_session(d: &Drill) -> anyhow::Result<()> {
    let owner = lookup_owner(&d.bootstrap, &d.auth, &d.topic).await?;
    let stream = connect_tcp(&owner)
        .await
        .with_context(|| format!("connect owner {owner}"))?;
    let (r, w) = stream.into_split();
    let mut r = BufReader::new(r);
    let w = Arc::new(AsyncMutex::new(w));

    {
        let mut wg = w.lock().await;
        connect(&mut *wg, &mut r, &d.auth, "faultdrill-c").await?;
        write_frame_timeout(
            &mut *wg,
            &Header {
                type_: types::SUBSCRIBE.into(),
                request_id: 2,
                correlation: None,
                broker_err: None,
                body: Some(json!({
                    (fields::TOPIC): d.topic,
                    (fields::SUBSCRIPTION): format!("faultdrill-sub-{}", std::process::id()),
                    (fields::CONSUMER_ID): 1,
                    (fields::MODE): modes::EXCLUSIVE,
                    (fields::INITIAL_POSITION): om_wire::initial_position::EARLIEST,
                })),
            },
            &[],
        )
        .await?;
    }
    let sub = read_frame_timeout(&mut r).await?;
    if sub.header.type_ != types::SUBSCRIBE_SUCCESS {
        if let Some(code) = sub.header.broker_err.as_deref() {
            if retryable(code) {
                bail!("subscribe retryable: {code}");
            }
            bail!("subscribe failed: {code}");
        }
        bail!("expected SubscribeSuccess, got {}", sub.header.type_);
    }
    if let Some(code) = sub.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            if retryable(code) {
                bail!("subscribe retryable: {code}");
            }
            bail!("subscribe failed: {code}");
        }
    }

    {
        let mut wg = w.lock().await;
        write_frame_timeout(
            &mut *wg,
            &Header {
                type_: types::FLOW.into(),
                request_id: 0,
                correlation: None,
                broker_err: None,
                body: Some(json!({ (fields::CONSUMER_ID): 1, (fields::PERMITS): 1000 })),
            },
            &[],
        )
        .await?;
    }

    let flow_w = Arc::clone(&w);
    let stop_consume = Arc::new(AtomicBool::new(false));
    let stop_flow = Arc::clone(&stop_consume);
    let flow = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(250));
        loop {
            if stop_flow.load(Ordering::Relaxed) {
                break;
            }
            tick.tick().await;
            let mut wg = flow_w.lock().await;
            if write_frame_timeout(
                &mut *wg,
                &Header {
                    type_: types::FLOW.into(),
                    request_id: 0,
                    correlation: None,
                    broker_err: None,
                    body: Some(json!({ (fields::CONSUMER_ID): 1, (fields::PERMITS): 500 })),
                },
                &[],
            )
            .await
            .is_err()
            {
                break;
            }
        }
    });

    // ~6s idle while behind → re-Lookup; ~20s idle always → unstick half-open sockets.
    const IDLE_BEHIND: u32 = 3;
    const IDLE_ALWAYS: u32 = 10;
    let mut idle_timeouts = 0u32;

    while !d.stop_consume.load(Ordering::Relaxed) {
        if flow.is_finished() {
            stop_consume.store(true, Ordering::Relaxed);
            bail!("flow writer ended; reconnect");
        }
        let wait = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut r)).await;
        match wait {
            Ok(Ok(fr)) if fr.header.type_ == types::MESSAGE => {
                idle_timeouts = 0;
                if let Some(id) = MsgId::from_body(fr.header.body.as_ref()) {
                    d.consumed.insert(id.key());
                    d.window.consume_ok.fetch_add(1, Ordering::Relaxed);
                    let mut wg = w.lock().await;
                    write_frame_timeout(
                        &mut *wg,
                        &Header {
                            type_: types::ACK.into(),
                            request_id: 0,
                            correlation: None,
                            broker_err: None,
                            body: Some(json!({
                                (fields::CONSUMER_ID): 1,
                                (fields::CUMULATIVE): {
                                    (fields::LEDGER_ID): id.ledger,
                                    (fields::ENTRY_ID): id.entry
                                }
                            })),
                        },
                        &[],
                    )
                    .await?;
                }
            }
            Ok(Ok(fr)) => {
                idle_timeouts = 0;
                if let Some(code) = fr.header.broker_err.as_deref() {
                    if retryable(code) {
                        stop_consume.store(true, Ordering::Relaxed);
                        flow.abort();
                        bail!("broker signal {code}");
                    }
                }
            }
            Ok(Err(e)) => {
                stop_consume.store(true, Ordering::Relaxed);
                flow.abort();
                return Err(anyhow!(e));
            }
            Err(_) => {
                idle_timeouts = idle_timeouts.saturating_add(1);
                let behind = d.receipts.iter().any(|r| !d.consumed.contains(r.key()));
                if (behind && idle_timeouts >= IDLE_BEHIND) || idle_timeouts >= IDLE_ALWAYS {
                    stop_consume.store(true, Ordering::Relaxed);
                    flow.abort();
                    bail!("idle reconnect after {idle_timeouts} timeouts (behind={behind})");
                }
            }
        }
    }
    stop_consume.store(true, Ordering::Relaxed);
    flow.abort();
    Ok(())
}

/// Wire `Connect` handshake; fail on `AuthFailed`.
///
/// Steps: write Connect with auth/clientVersion → read Connected → reject `AuthFailed`.
async fn connect<W: AsyncWriteExt + Unpin>(
    w: &mut W,
    r: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    auth: &str,
    client: &str,
) -> anyhow::Result<()> {
    write_frame_timeout(
        w,
        &Header {
            type_: types::CONNECT.into(),
            request_id: 1,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::PROTOCOL_VERSION): 1,
                (fields::CLIENT_VERSION): client,
                (fields::AUTH_TOKEN): auth,
            })),
        },
        &[],
    )
    .await?;
    let connected = read_frame_timeout(r).await?;
    if connected.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
        bail!("{}", client_msg::AUTH_FAILED);
    }
    Ok(())
}

/// Resolve topic Owner `brokerUrl` via bootstrap Lookup.
///
/// Steps:
/// 1. Connect to bootstrap and complete wire `Connect`.
/// 2. Send `Lookup` for `topic` and reject non-OK broker errors.
/// 3. Extract non-empty `brokerUrl` from the response body.
async fn lookup_owner(addr: &str, auth: &str, topic: &str) -> anyhow::Result<String> {
    let stream = connect_tcp(addr)
        .await
        .with_context(|| format!("connect bootstrap {addr}"))?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    connect(&mut w, &mut r, auth, "faultdrill-lookup").await?;
    write_frame_timeout(
        &mut w,
        &Header {
            type_: types::LOOKUP.into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({ (fields::TOPIC): topic })),
        },
        &[],
    )
    .await?;
    let fr = read_frame_timeout(&mut r).await?;
    if let Some(code) = fr.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            bail!("lookup failed: {code}");
        }
    }
    let url = fr
        .header
        .body
        .as_ref()
        .and_then(|b| b.get(fields::BROKER_URL))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if url.is_empty() {
        bail!("lookup returned empty brokerUrl");
    }
    Ok(url)
}

/// Parse `80ms` / `120s` / `10m` / `1h` (or bare seconds) into a [`Duration`].
///
/// Steps: trim → match unit suffix (`ms`/`s`/`m`/`h`) → else treat as whole seconds.
fn parse_duration(s: &str) -> anyhow::Result<Duration> {
    let s = s.trim();
    if let Some(ms) = s.strip_suffix("ms") {
        return Ok(Duration::from_millis(ms.parse()?));
    }
    if let Some(sec) = s.strip_suffix('s') {
        return Ok(Duration::from_secs_f64(sec.parse()?));
    }
    if let Some(m) = s.strip_suffix('m') {
        return Ok(Duration::from_secs_f64(m.parse::<f64>()? * 60.0));
    }
    if let Some(h) = s.strip_suffix('h') {
        return Ok(Duration::from_secs_f64(h.parse::<f64>()? * 3600.0));
    }
    Ok(Duration::from_secs(s.parse()?))
}
