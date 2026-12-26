//! Single-partition produce (+ optional consume) stress harness.
//!
//! Env:
//!   OM_SERVICE_URL / BROKER   bootstrap (Proxy or Broker)
//!   OM_TOPIC                  topic
//!   OM_AUTH_TOKEN             optional
//!   OM_MSG_COUNT              default 20000
//!   OM_MSG_BYTES              default 256
//!   OM_CONCURRENCY            parallel owner connections (default 8)
//!   OM_PIPELINE               in-flight Sends per connection (default 32)
//!   OM_BATCH_LINGER_MS        >0 enables BatchSend auto-flush (default 0 = single Send)
//!   OM_BATCH_MAX_MESSAGES     max messages per BatchSend (Pulsar default 1000 when batching)
//!   OM_BATCH_MAX_BYTES        max payload bytes per BatchSend (Pulsar default 128 KiB when batching)
//!   OM_CONSUME                1 = drain consume after produce
//!   OM_CONSUME_CONCURRENCY    parallel Shared / Key_Shared consumers (default 8);
//!                             Exclusive / Failover stay at 1
//!   OM_CONSUME_EXPECT         override consume expect count (default = produce ok);
//!                             with `OM_MSG_COUNT=0` drains backlog without producing
//!   OM_REPORT                 JSON summary path
//!   OM_OWNER_MAP              rewrite owner host, e.g.
//!                             `broker-0=127.0.0.1:16651,broker-1=127.0.0.1:16652`

use anyhow::{anyhow, bail, Context};
use futures::future::join_all;
use om_wire::{
    batch_send_messages_json, batch_send_receipt_results, client_msg, defaults, env, err, fields,
    is_packed_batch_payload, modes, pack_batch_payload, read_frame, retryable, types,
    unpack_stored_entry, write_frame, BatchSendItem, Header,
};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncWriteExt, BufReader};

const CLIENT_VERSION: &str = "omstress";
const CLIENT_VERSION_CONSUME: &str = "omstress-consume";
const ENV_REPORT: &str = "OM_REPORT";
const ENV_OWNER_MAP: &str = "OM_OWNER_MAP";
const ENV_MSG_COUNT: &str = "OM_MSG_COUNT";
const ENV_MSG_BYTES: &str = "OM_MSG_BYTES";
const ENV_CONCURRENCY: &str = "OM_CONCURRENCY";
const ENV_PIPELINE: &str = "OM_PIPELINE";
const ENV_CONSUME: &str = "OM_CONSUME";
const ENV_CONSUME_CONCURRENCY: &str = "OM_CONSUME_CONCURRENCY";
const ENV_CONSUME_EXPECT: &str = "OM_CONSUME_EXPECT";
/// Subscribe mode for drain (`Shared` default; avoids Exclusive busy on reconnect).
const ENV_SUB_MODE: &str = "OM_SUB_MODE";
use tokio::net::TcpStream;
use tokio::sync::Mutex;

/// Client BatchSend knobs (multi-message wire frame → one packed ledger entry).
#[derive(Clone, Copy, Debug)]
struct BatchCfg {
    /// When true, coalesce Sends into BatchSend frames.
    enabled: bool,
    linger: Duration,
    max_messages: usize,
    max_bytes: usize,
}

impl BatchCfg {
    /// Read `OM_BATCH_*` env; linger>0 or max_messages override enables batching.
    ///
    /// When batching is on and a knob is unset, use Pulsar producer defaults
    /// (1000 messages / 128 KiB). `OM_BATCH_MAX_BYTES=0` keeps the byte cap off.
    fn from_env() -> Self {
        let linger_ms = env_u64(env::BATCH_LINGER_MS, 0);
        let max_messages =
            env_u64(env::BATCH_MAX_MESSAGES, defaults::BATCH_MAX_MESSAGES).max(1) as usize;
        let enabled = linger_ms > 0 || std::env::var(env::BATCH_MAX_MESSAGES).is_ok();
        let max_bytes = if std::env::var(env::BATCH_MAX_BYTES).is_ok() {
            env_u64(env::BATCH_MAX_BYTES, 0) as usize
        } else if enabled {
            defaults::BATCH_MAX_BYTES as usize
        } else {
            0
        };
        Self {
            enabled,
            linger: Duration::from_millis(linger_ms),
            max_messages: if enabled { max_messages } else { 1 },
            max_bytes,
        }
    }
}

/// Latency histogram of produce round-trips (microseconds).
#[derive(Default)]
struct Hist {
    samples: Vec<u64>,
}

impl Hist {
    /// Append one latency sample in microseconds.
    ///
    /// Steps: push `us` onto `samples`.
    fn record(&mut self, us: u64) {
        self.samples.push(us);
    }
    /// Absorb another histogram's samples into this one.
    ///
    /// Steps: extend `samples` with `other.samples`.
    fn merge(&mut self, other: Hist) {
        self.samples.extend(other.samples);
    }
    /// Approximate percentile after sorting samples in place.
    ///
    /// Steps: empty → 0; else sort → index at `p` of last → return that sample.
    fn percentile(&mut self, p: f64) -> u64 {
        if self.samples.is_empty() {
            return 0;
        }
        self.samples.sort_unstable();
        let idx = ((self.samples.len() as f64 - 1.0) * p).round() as usize;
        self.samples[idx.min(self.samples.len() - 1)]
    }
    /// Arithmetic mean of samples in microseconds (0 if empty).
    ///
    /// Steps: empty → 0; else sum / len as f64.
    fn mean_us(&self) -> f64 {
        if self.samples.is_empty() {
            return 0.0;
        }
        self.samples.iter().sum::<u64>() as f64 / self.samples.len() as f64
    }
}

/// Per-worker produce counters and latency samples.
#[derive(Default)]
struct WorkerStats {
    ok: u64,
    err: u64,
    hist: Hist,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let bootstrap = std::env::var(env::SERVICE_URL)
        .or_else(|_| std::env::var(env::BROKER))
        .unwrap_or_else(|_| "127.0.0.1:6650".into());
    let topic = std::env::var(env::TOPIC).unwrap_or_else(|_| "public/default/stress".into());
    let auth = std::env::var(env::AUTH_TOKEN).unwrap_or_default();
    let msg_count: u64 = env_u64(ENV_MSG_COUNT, 20_000);
    let msg_bytes: usize = env_u64(ENV_MSG_BYTES, 256) as usize;
    let concurrency: usize = env_u64(ENV_CONCURRENCY, 8) as usize;
    let pipeline: usize = env_u64(ENV_PIPELINE, 32).max(1) as usize;
    let batch = BatchCfg::from_env();
    let do_consume = env_truthy(ENV_CONSUME);
    let consume_concurrency: usize = env_u64(ENV_CONSUME_CONCURRENCY, 8).max(1) as usize;
    let report = std::env::var(ENV_REPORT).ok().map(PathBuf::from);
    let owner_map = parse_owner_map(std::env::var(ENV_OWNER_MAP).unwrap_or_default());

    let initial_owner = lookup_owner(&bootstrap, &auth, &topic).await?;
    let initial_target = rewrite_owner(&initial_owner, &owner_map);
    println!("lookup owner={initial_owner} target={initial_target}");

    let payload = vec![b'x'; msg_bytes];
    let per = msg_count / concurrency as u64;
    let rem = msg_count % concurrency as u64;

    println!(
        "omstress bootstrap={bootstrap} topic={topic} count={msg_count} bytes={msg_bytes} conc={concurrency} pipeline={pipeline} batch={} linger_ms={} max_msg={} consume={do_consume} consume_conc={consume_concurrency}",
        batch.enabled,
        batch.linger.as_millis(),
        batch.max_messages,
    );

    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(concurrency);
    for i in 0..concurrency {
        let n = per + if (i as u64) < rem { 1 } else { 0 };
        let bootstrap = bootstrap.clone();
        let owner_map = owner_map.clone();
        let topic = topic.clone();
        let auth = auth.clone();
        let payload = payload.clone();
        handles.push(tokio::spawn(async move {
            produce_worker(
                &bootstrap, &owner_map, &topic, &auth, i as u64, n, &payload, pipeline, batch,
            )
            .await
        }));
    }
    let results = join_all(handles).await;
    let produce_secs = t0.elapsed().as_secs_f64().max(1e-9);

    let mut ok = 0u64;
    let mut err = 0u64;
    let mut hist = Hist::default();
    for r in results {
        let st = r.context("join worker")??;
        ok += st.ok;
        err += st.err;
        hist.merge(st.hist);
    }
    let produce_qps = ok as f64 / produce_secs;
    let p50 = hist.percentile(0.50) as f64 / 1000.0;
    let p99 = hist.percentile(0.99) as f64 / 1000.0;
    let mean = hist.mean_us() / 1000.0;

    println!(
        "produce ok={ok} err={err} secs={produce_secs:.3} qps={produce_qps:.1} latency_ms mean={mean:.3} p50={p50:.3} p99={p99:.3}"
    );

    let mut consume_ok = 0u64;
    let mut consume_secs = 0.0f64;
    let mut consume_qps = 0.0f64;
    if do_consume {
        let expect = std::env::var(ENV_CONSUME_EXPECT)
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(ok);
        let t1 = Instant::now();
        consume_ok = consume_all(
            &bootstrap,
            &owner_map,
            &topic,
            &auth,
            expect,
            consume_concurrency,
        )
        .await?;
        consume_secs = t1.elapsed().as_secs_f64().max(1e-9);
        consume_qps = consume_ok as f64 / consume_secs;
        println!("consume ok={consume_ok} secs={consume_secs:.3} qps={consume_qps:.1}");
        if consume_ok < expect {
            bail!("consume shortfall: got {consume_ok} want {expect}");
        }
    }

    if let Some(path) = report {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let body = json!({
            "stamp": chrono_like(),
            "bootstrap": bootstrap,
            "owner": initial_owner,
            "target": initial_target,
            "topic": topic,
            "batchEnabled": batch.enabled,
            "batchLingerMs": batch.linger.as_millis(),
            "batchMaxMessages": batch.max_messages,
            "msgCount": msg_count,
            "msgBytes": msg_bytes,
            "concurrency": concurrency,
            "consumeConcurrency": consume_concurrency,
            "pipeline": pipeline,
            "produce": {
                "ok": ok,
                "err": err,
                "secs": produce_secs,
                "qps": produce_qps,
                "latencyMs": { "mean": mean, "p50": p50, "p99": p99 }
            },
            "consume": if do_consume {
                json!({ "ok": consume_ok, "secs": consume_secs, "qps": consume_qps })
            } else {
                json!(null)
            }
        });
        std::fs::write(&path, serde_json::to_vec_pretty(&body)?)?;
        println!("report {}", path.display());
    }

    if err > 0 {
        bail!("produce errors: {err}");
    }
    Ok(())
}

/// Parse `k` as `u64`, or return `default` if missing/invalid.
///
/// Steps: read env → parse u64 → else `default`.
fn env_u64(k: &str, default: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

/// True for common truthy env values (`1`, `true`, `yes`).
///
/// Steps: read env → match against known truthy spellings.
fn env_truthy(k: &str) -> bool {
    matches!(
        std::env::var(k).ok().as_deref(),
        Some("1" | "true" | "TRUE" | "yes" | "YES")
    )
}

/// Unix-seconds stamp used in reports and unique subscription names.
///
/// Steps: `SystemTime::now` since UNIX_EPOCH → seconds string (or `"0"`).
fn chrono_like() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs().to_string())
        .unwrap_or_else(|_| "0".into())
}

/// Parse `OM_OWNER_MAP` (`host=addr,...`) for port-forward rewrites.
///
/// Steps: split on `,` → for each `k=v` trim and insert into the map.
fn parse_owner_map(raw: String) -> HashMap<String, String> {
    let mut m = HashMap::new();
    for part in raw.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((k, v)) = part.split_once('=') {
            m.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    m
}

/// Rewrite Owner host via `OM_OWNER_MAP` (short hostname or full host key).
///
/// Steps:
/// 1. Empty map → return `owner` unchanged.
/// 2. Split host (before `:`) and short hostname (before `.`).
/// 3. Prefer short-key then full-host map hit; else return original.
fn rewrite_owner(owner: &str, map: &HashMap<String, String>) -> String {
    if map.is_empty() {
        return owner.to_string();
    }
    let host = owner.split(':').next().unwrap_or(owner);
    let short = host.split('.').next().unwrap_or(host);
    if let Some(v) = map.get(short).or_else(|| map.get(host)) {
        return v.clone();
    }
    owner.to_string()
}

/// Resolve topic Owner `brokerUrl` via bootstrap Lookup.
///
/// Steps:
/// 1. Connect + wire `Connect` (fail on `AuthFailed`).
/// 2. Send `Lookup` for `topic` and reject non-OK broker errors.
/// 3. Extract non-empty `brokerUrl` from the response body.
async fn lookup_owner(addr: &str, auth: &str, topic: &str) -> anyhow::Result<String> {
    let stream = TcpStream::connect(addr).await?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    write_frame(
        &mut w,
        &Header {
            type_: types::CONNECT.into(),
            request_id: 1,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::PROTOCOL_VERSION): 1,
                (fields::CLIENT_VERSION): CLIENT_VERSION,
                (fields::AUTH_TOKEN): auth,
            })),
        },
        &[],
    )
    .await?;
    let connected = read_frame(&mut r).await?;
    if connected.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
        bail!("{}", client_msg::AUTH_FAILED);
    }
    write_frame(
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
    let fr = read_frame(&mut r).await?;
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

/// Pipelined Sends with Owner re-Lookup on failover / Unavailable.
///
/// Steps:
/// 1. Early-return empty stats when `count == 0`.
/// 2. Until `ok == count`: Lookup Owner → connect → Producer → pipeline Sends.
/// 3. On IO / retryable broker errors, drop the session, sleep briefly, re-Lookup,
///    and resend sequences that did not get a receipt (do not count those as hard err).
/// 4. Non-retryable `SendError` increments `err` and advances past that sequence.
async fn produce_worker(
    bootstrap: &str,
    owner_map: &HashMap<String, String>,
    topic: &str,
    auth: &str,
    worker_id: u64,
    count: u64,
    payload: &[u8],
    pipeline: usize,
    batch: BatchCfg,
) -> anyhow::Result<WorkerStats> {
    if count == 0 {
        return Ok(WorkerStats::default());
    }
    let mut stats = WorkerStats::default();
    // Sequences still needing a receipt (1..=count).
    let mut pending: Vec<u64> = (1..=count).collect();
    let mut session_failures = 0u32;
    const MAX_SESSION_FAILURES: u32 = 64;

    while !pending.is_empty() {
        let owner = lookup_owner(bootstrap, auth, topic).await?;
        let addr = rewrite_owner(&owner, owner_map);
        match produce_session(
            &addr,
            topic,
            auth,
            worker_id,
            payload,
            pipeline,
            batch,
            &mut pending,
            &mut stats,
        )
        .await
        {
            Ok(()) => session_failures = 0,
            Err(e) => {
                session_failures += 1;
                tracing::warn!(
                    error=%e,
                    remaining=pending.len(),
                    session_failures,
                    "produce session ended; re-lookup"
                );
                if session_failures >= MAX_SESSION_FAILURES {
                    return Err(e).context("produce session retries exhausted");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    Ok(stats)
}

/// One Owner connection: pipeline `pending` sequences until drained or retryable failure.
///
/// Steps:
/// 1. Connect + Producer handshake.
/// 2. Fill pipeline from `pending` (single `Send` or `BatchSend` when batching).
/// 3. On receipt(s), remove sequence(s) from `pending` and bump ok.
/// 4. On retryable error / IO, return Err so caller re-Lookups (sequences stay).
/// 5. On hard error, remove failed sequence(s), bump err, continue.
async fn produce_session(
    addr: &str,
    topic: &str,
    auth: &str,
    worker_id: u64,
    payload: &[u8],
    pipeline: usize,
    batch: BatchCfg,
    pending: &mut Vec<u64>,
    stats: &mut WorkerStats,
) -> anyhow::Result<()> {
    let stream = TcpStream::connect(addr)
        .await
        .with_context(|| format!("connect {addr}"))?;
    let _ = stream.set_nodelay(true);
    let (r, w) = stream.into_split();
    let mut r = BufReader::new(r);
    let w = Arc::new(Mutex::new(w));

    connect_and_producer(w.clone(), &mut r, auth, topic, worker_id + 1).await?;

    // request_id → (sequences in this request, start)
    let mut in_flight: HashMap<u64, (Vec<u64>, Instant)> = HashMap::new();
    // In-flight wire frames (one BatchSend or one Send each). Matches Broker's 1 permit / BatchSend.
    let mut in_flight_frames = 0usize;
    let mut req = 10u64;
    let mut send_idx = 0usize;
    let mut linger_deadline: Option<Instant> = None;
    let mut linger_buf: Vec<u64> = Vec::new();

    while send_idx < pending.len() || !linger_buf.is_empty() || !in_flight.is_empty() {
        // Fill linger buffer / flush BatchSend or Send while under pipeline.
        loop {
            let room = pipeline.saturating_sub(in_flight_frames);
            if room == 0 {
                break;
            }
            if batch.enabled {
                while linger_buf.len() < batch.max_messages && send_idx < pending.len() {
                    let next_bytes = linger_buf.len().saturating_mul(payload.len()) + payload.len();
                    if batch.max_bytes > 0 && next_bytes > batch.max_bytes && !linger_buf.is_empty()
                    {
                        break;
                    }
                    linger_buf.push(pending[send_idx]);
                    send_idx += 1;
                    if linger_deadline.is_none() && batch.linger > Duration::ZERO {
                        linger_deadline = Some(Instant::now() + batch.linger);
                    }
                }
                let ready = batch_flush_ready(
                    &linger_buf,
                    batch,
                    payload.len(),
                    send_idx >= pending.len(),
                    linger_deadline,
                );
                if !ready {
                    break;
                }
                let batch_seqs = std::mem::take(&mut linger_buf);
                linger_deadline = None;
                req += 1;
                let t = Instant::now();
                write_batch_send(w.clone(), worker_id + 1, req, &batch_seqs, payload).await?;
                in_flight.insert(req, (batch_seqs, t));
                in_flight_frames += 1;
            } else {
                if send_idx >= pending.len() {
                    break;
                }
                let seq = pending[send_idx];
                send_idx += 1;
                req += 1;
                let t = Instant::now();
                {
                    let mut wg = w.lock().await;
                    write_frame(
                        &mut *wg,
                        &Header {
                            type_: types::SEND.into(),
                            request_id: req,
                            correlation: None,
                            broker_err: None,
                            body: Some(json!({
                                (fields::PRODUCER_ID): worker_id + 1,
                                (fields::SEQUENCE_ID): seq
                            })),
                        },
                        payload,
                    )
                    .await
                    .context("write Send")?;
                }
                in_flight.insert(req, (vec![seq], t));
                in_flight_frames += 1;
            }
        }

        if in_flight.is_empty() {
            if batch.enabled && !linger_buf.is_empty() {
                // Wait for linger before flushing a partial batch.
                if let Some(d) = linger_deadline {
                    let wait = d.saturating_duration_since(Instant::now());
                    if !wait.is_zero() {
                        tokio::time::sleep(wait).await;
                    }
                    continue;
                }
            }
            break;
        }

        let fr = read_frame(&mut r).await.context("read produce response")?;
        let Some((seqs, started)) = in_flight.remove(&fr.header.request_id) else {
            tracing::warn!(req=fr.header.request_id, ty=%fr.header.type_, "orphan response");
            continue;
        };
        in_flight_frames = in_flight_frames.saturating_sub(1);
        stats.hist.record(started.elapsed().as_micros() as u64);
        match fr.header.type_.as_str() {
            types::SEND_RECEIPT | types::BATCH_SEND_RECEIPT => {
                let done = if fr.header.type_ == types::BATCH_SEND_RECEIPT {
                    parse_batch_result_seqs(&fr).unwrap_or(seqs)
                } else {
                    seqs
                };
                for seq in done {
                    remove_pending(pending, &mut send_idx, seq);
                    stats.ok += 1;
                }
            }
            types::SEND_ERROR | types::BATCH_SEND_ERROR => {
                let code = fr.header.broker_err.as_deref().unwrap_or("");
                if retryable(code) {
                    return Err(anyhow!("retryable send error: {code}"));
                }
                let ok_seqs = parse_batch_result_seqs(&fr).unwrap_or_default();
                for seq in &ok_seqs {
                    remove_pending(pending, &mut send_idx, *seq);
                    stats.ok += 1;
                }
                for seq in seqs.into_iter().filter(|s| !ok_seqs.contains(s)) {
                    remove_pending(pending, &mut send_idx, seq);
                    stats.err += 1;
                }
                tracing::warn!(body=?fr.header.body, err=?fr.header.broker_err, "send error");
            }
            other => {
                for seq in seqs {
                    remove_pending(pending, &mut send_idx, seq);
                    stats.err += 1;
                }
                tracing::warn!(%other, "unexpected frame");
            }
        }
    }
    Ok(())
}

/// Whether the linger buffer should flush (full / timed out / draining tail).
fn batch_flush_ready(
    buf: &[u64],
    batch: BatchCfg,
    payload_len: usize,
    drain_tail: bool,
    deadline: Option<Instant>,
) -> bool {
    if buf.is_empty() {
        return false;
    }
    let full = buf.len() >= batch.max_messages
        || (batch.max_bytes > 0 && buf.len().saturating_mul(payload_len) >= batch.max_bytes);
    let timed_out = deadline.map(|d| Instant::now() >= d).unwrap_or(false);
    full || timed_out || drain_tail
}

/// Remove `seq` from `pending` and fix `send_idx` if it pointed past the removal.
fn remove_pending(pending: &mut Vec<u64>, send_idx: &mut usize, seq: u64) {
    if let Some(i) = pending.iter().position(|s| *s == seq) {
        pending.remove(i);
        if *send_idx > i {
            *send_idx -= 1;
        }
    }
}

/// Read `results[].sequenceId` from a BatchSendReceipt / Error frame.
///
/// Steps:
/// 1. Prefer header `body.results` (small batches).
/// 2. If absent, parse receipt payload JSON (large N overflow path).
/// 3. Collect each element's `sequenceId`.
fn parse_batch_result_seqs(fr: &om_wire::Frame) -> Option<Vec<u64>> {
    let results = if fr.header.type_ == types::BATCH_SEND_RECEIPT {
        batch_send_receipt_results(&fr.header, &fr.payload).ok()?
    } else {
        fr.header.body.as_ref()?.get(fields::RESULTS)?.clone()
    };
    let arr = results.as_array()?;
    Some(
        arr.iter()
            .filter_map(|el| el.get(fields::SEQUENCE_ID)?.as_u64())
            .collect(),
    )
}

/// Write one BatchSend for `seqs` sharing the same payload bytes each.
async fn write_batch_send(
    w: Arc<Mutex<impl tokio::io::AsyncWriteExt + Unpin>>,
    producer_id: u64,
    req: u64,
    seqs: &[u64],
    payload: &[u8],
) -> anyhow::Result<()> {
    let items: Vec<BatchSendItem> = seqs
        .iter()
        .map(|seq| BatchSendItem {
            sequence_id: *seq,
            payload_len: payload.len() as u32,
            header: om_wire::MessageHeader::default(),
        })
        .collect();
    let parts: Vec<&[u8]> = seqs.iter().map(|_| payload).collect();
    let packed = pack_batch_payload(&parts);
    let mut wg = w.lock().await;
    write_frame(
        &mut *wg,
        &Header {
            type_: types::BATCH_SEND.into(),
            request_id: req,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::PRODUCER_ID): producer_id,
                (fields::MESSAGES): batch_send_messages_json(&items),
            })),
        },
        &packed,
    )
    .await
    .context("write BatchSend")?;
    Ok(())
}

/// Connect + Producer handshake for a stress worker connection.
///
/// Steps:
/// 1. Write `Connect` with auth; reject `AuthFailed`.
/// 2. Write `Producer` for `topic` / `producer_id`.
/// 3. Require a non-error ProducerSuccess-style response.
async fn connect_and_producer<W>(
    w: Arc<Mutex<W>>,
    r: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    auth: &str,
    topic: &str,
    producer_id: u64,
) -> anyhow::Result<()>
where
    W: AsyncWriteExt + Unpin,
{
    {
        let mut wg = w.lock().await;
        write_frame(
            &mut *wg,
            &Header {
                type_: types::CONNECT.into(),
                request_id: 1,
                correlation: None,
                broker_err: None,
                body: Some(json!({
                    (fields::PROTOCOL_VERSION): 1,
                    (fields::CLIENT_VERSION): CLIENT_VERSION,
                    (fields::AUTH_TOKEN): auth,
                })),
            },
            &[],
        )
        .await?;
    }
    let connected = read_frame(r).await?;
    if connected.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
        bail!("{}", client_msg::AUTH_FAILED);
    }
    {
        let mut wg = w.lock().await;
        write_frame(
            &mut *wg,
            &Header {
                type_: types::PRODUCER.into(),
                request_id: 2,
                correlation: None,
                broker_err: None,
                body: Some(json!({
                    (fields::TOPIC): topic,
                    (fields::PRODUCER_NAME): format!("stress-{producer_id}"),
                    (fields::PRODUCER_ID): producer_id,
                    (fields::ENABLE_IDEMPOTENCY): false,
                })),
            },
            &[],
        )
        .await?;
    }
    let prod = read_frame(r).await?;
    if let Some(code) = prod.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            if retryable(code) {
                bail!("producer retryable: {code}");
            }
            bail!("producer failed: {code}");
        }
    }
    Ok(())
}

/// Subscribe drain until `expect` messages or a timeout; return count.
///
/// Steps:
/// 1. Shared / Key_Shared: spawn `consume_concurrency` consumers on one subscription.
///    Exclusive / Failover: one consumer (extra attaches would hit ConsumerBusy).
/// 2. Each worker Lookups, Subscribes, Flows, unpacks packed frames, and Acks.
/// 3. Unique `(ledgerId, entryId, batchIndex)` across workers; stop at `expect` or 300s.
/// 4. On IO / retryable signals / sustained idle, end that session and re-Lookup.
async fn consume_all(
    bootstrap: &str,
    owner_map: &HashMap<String, String>,
    topic: &str,
    auth: &str,
    expect: u64,
    consume_concurrency: usize,
) -> anyhow::Result<u64> {
    let got = Arc::new(AtomicU64::new(0));
    let seen = Arc::new(Mutex::new(HashSet::<(u64, u64, u32)>::new()));
    let mode = std::env::var(ENV_SUB_MODE).unwrap_or_else(|_| modes::SHARED.to_string());
    let deadline = Instant::now() + Duration::from_secs(300);
    let exclusive = matches!(mode.as_str(), modes::EXCLUSIVE | modes::FAILOVER);
    let workers = if exclusive {
        1
    } else {
        consume_concurrency.max(1)
    };
    // Shared / Key_Shared keep one durable subscription across reconnects and workers.
    let shared_sub = format!("stress-sub-{}", chrono_like());
    println!("consume workers={workers} mode={mode} sub={shared_sub}");

    let mut handles = Vec::with_capacity(workers);
    for i in 0..workers {
        let bootstrap = bootstrap.to_string();
        let owner_map = owner_map.clone();
        let topic = topic.to_string();
        let auth = auth.to_string();
        let mode = mode.clone();
        let shared_sub = shared_sub.clone();
        let got = Arc::clone(&got);
        let seen = Arc::clone(&seen);
        handles.push(tokio::spawn(async move {
            consume_worker(
                i,
                &bootstrap,
                &owner_map,
                &topic,
                &auth,
                &shared_sub,
                &mode,
                exclusive,
                expect,
                deadline,
                got,
                seen,
            )
            .await
        }));
    }
    for h in handles {
        h.await.context("join consume worker")??;
    }
    Ok(got.load(Ordering::Relaxed))
}

/// One Shared/Exclusive drain worker: reconnect until `expect` or `deadline`.
///
/// Steps:
/// 1. Exclusive / Failover rotate the subscription name after a session failure.
/// 2. Shared / Key_Shared reuse `shared_sub` so all workers compete on one cursor.
/// 3. Lookup → consume_session; retry with backoff up to 64 failures.
async fn consume_worker(
    worker_id: usize,
    bootstrap: &str,
    owner_map: &HashMap<String, String>,
    topic: &str,
    auth: &str,
    shared_sub: &str,
    mode: &str,
    exclusive: bool,
    expect: u64,
    deadline: Instant,
    got: Arc<AtomicU64>,
    seen: Arc<Mutex<HashSet<(u64, u64, u32)>>>,
) -> anyhow::Result<()> {
    let mut session_failures = 0u32;
    while got.load(Ordering::Relaxed) < expect {
        if Instant::now() > deadline {
            break;
        }
        let sub_name = if exclusive {
            format!(
                "stress-sub-{}-{}-{}",
                chrono_like(),
                worker_id,
                session_failures
            )
        } else {
            shared_sub.to_string()
        };
        let owner = lookup_owner(bootstrap, auth, topic).await?;
        let addr = rewrite_owner(&owner, owner_map);
        match consume_session(
            &addr,
            topic,
            auth,
            &sub_name,
            mode,
            expect,
            deadline,
            Arc::clone(&got),
            Arc::clone(&seen),
        )
        .await
        {
            Ok(()) => session_failures = 0,
            Err(e) => {
                session_failures += 1;
                tracing::warn!(
                    worker_id,
                    error=%e,
                    got=got.load(Ordering::Relaxed),
                    "consume session ended; re-lookup"
                );
                if session_failures >= 64 {
                    return Err(e).context("consume session retries exhausted");
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
    Ok(())
}

/// One consume session until expect/deadline/idle/error.
async fn consume_session(
    addr: &str,
    topic: &str,
    auth: &str,
    sub_name: &str,
    mode: &str,
    expect: u64,
    deadline: Instant,
    got: Arc<AtomicU64>,
    seen: Arc<Mutex<HashSet<(u64, u64, u32)>>>,
) -> anyhow::Result<()> {
    let stream = TcpStream::connect(addr)
        .await
        .with_context(|| format!("connect {addr}"))?;
    let _ = stream.set_nodelay(true);
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);

    write_frame(
        &mut w,
        &Header {
            type_: types::CONNECT.into(),
            request_id: 1,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::PROTOCOL_VERSION): 1,
                (fields::CLIENT_VERSION): CLIENT_VERSION_CONSUME,
                (fields::AUTH_TOKEN): auth,
            })),
        },
        &[],
    )
    .await?;
    let _ = read_frame(&mut r).await?;

    write_frame(
        &mut w,
        &Header {
            type_: types::SUBSCRIBE.into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::TOPIC): topic,
                (fields::SUBSCRIPTION): sub_name,
                (fields::CONSUMER_ID): 1,
                (fields::MODE): mode,
                (fields::INITIAL_POSITION): om_wire::initial_position::EARLIEST,
            })),
        },
        &[],
    )
    .await?;
    let sub = read_frame(&mut r).await?;
    if let Some(code) = sub.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            if retryable(code) {
                bail!("subscribe retryable: {code}");
            }
            bail!("subscribe failed: {code}");
        }
    }

    let w = Arc::new(Mutex::new(w));
    {
        let mut wg = w.lock().await;
        write_frame(
            &mut *wg,
            &Header {
                type_: types::FLOW.into(),
                request_id: 0,
                correlation: None,
                broker_err: None,
                body: Some(json!({ (fields::CONSUMER_ID): 1, (fields::PERMITS): 10_000 })),
            },
            &[],
        )
        .await?;
    }

    // Pipelined grouped acks (Pulsar 100ms / 1000): never block the read loop on Ack RTT.
    // Shared/Key_Shared need individual acks (packed entries carry batchIndex); Exclusive uses cumulative.
    let ack_individual = mode == modes::SHARED || mode == modes::KEY_SHARED;
    let (ack_tx, mut ack_rx) = tokio::sync::mpsc::channel::<(u64, i64, Option<u32>)>(8192);
    let ack_w = Arc::clone(&w);
    let ack_task = tokio::spawn(async move {
        let group_ms = defaults::ACK_GROUP_TIME_MS;
        let group_max = defaults::ACK_GROUP_MAX_MESSAGES;
        while let Some(first) = ack_rx.recv().await {
            let mut batch = vec![first];
            let wait = Duration::from_millis(group_ms);
            let start = Instant::now();
            while batch.len() < group_max {
                let left = wait.saturating_sub(start.elapsed());
                if left.is_zero() {
                    break;
                }
                match tokio::time::timeout(left, ack_rx.recv()).await {
                    Ok(Some(more)) => batch.push(more),
                    _ => break,
                }
            }
            let body = if ack_individual {
                let mut inds = Vec::with_capacity(batch.len());
                for (lid, eid, bi) in &batch {
                    let mut item = json!({
                        (fields::LEDGER_ID): lid,
                        (fields::ENTRY_ID): eid
                    });
                    if let Some(i) = bi {
                        item[fields::BATCH_INDEX] = json!(i);
                    }
                    inds.push(item);
                }
                json!({
                    (fields::CONSUMER_ID): 1,
                    (fields::INDIVIDUAL): inds
                })
            } else {
                let (lid, eid, _) = batch.last().copied().unwrap_or((0, 0, None));
                json!({
                    (fields::CONSUMER_ID): 1,
                    (fields::CUMULATIVE): {
                        (fields::LEDGER_ID): lid,
                        (fields::ENTRY_ID): eid
                    }
                })
            };
            let mut wg = ack_w.lock().await;
            if write_frame(
                &mut *wg,
                &Header {
                    type_: types::ACK.into(),
                    request_id: 0,
                    correlation: None,
                    broker_err: None,
                    body: Some(body),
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

    let flow_w = Arc::clone(&w);
    let flow = tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(200));
        loop {
            tick.tick().await;
            let mut wg = flow_w.lock().await;
            if write_frame(
                &mut *wg,
                &Header {
                    type_: types::FLOW.into(),
                    request_id: 0,
                    correlation: None,
                    broker_err: None,
                    body: Some(json!({ (fields::CONSUMER_ID): 1, (fields::PERMITS): 2000 })),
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

    let mut idle_timeouts = 0u32;
    while got.load(Ordering::Relaxed) < expect {
        if Instant::now() > deadline {
            break;
        }
        if flow.is_finished() {
            flow.abort();
            ack_task.abort();
            bail!("flow writer ended; reconnect");
        }
        let wait = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut r)).await;
        match wait {
            Ok(Ok(fr)) if fr.header.type_ == types::MESSAGE => {
                idle_timeouts = 0;
                let body = fr.header.body.clone().unwrap_or(json!({}));
                let lid = body
                    .get(fields::LEDGER_ID)
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let eid = body
                    .get(fields::ENTRY_ID)
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                let ack_set: HashSet<u32> = body
                    .get(fields::ACK_SET)
                    .and_then(|v| v.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|x| x.as_u64().map(|n| n as u32))
                            .collect()
                    })
                    .unwrap_or_default();
                let unpacked = if is_packed_batch_payload(&fr.payload) {
                    match unpack_stored_entry(&fr.payload) {
                        Ok(m) => m.len().max(1),
                        Err(e) => {
                            flow.abort();
                            ack_task.abort();
                            return Err(anyhow!(e));
                        }
                    }
                } else {
                    1
                };
                for i in 0..unpacked as u32 {
                    if ack_set.contains(&i) {
                        continue;
                    }
                    let key = (lid, eid as u64, i);
                    let fresh = {
                        let mut g = seen.lock().await;
                        g.insert(key)
                    };
                    let n = if fresh {
                        got.fetch_add(1, Ordering::Relaxed) + 1
                    } else {
                        got.load(Ordering::Relaxed)
                    };
                    if ack_individual {
                        let bi = if unpacked > 1 { Some(i) } else { None };
                        if ack_tx.send((lid, eid, bi)).await.is_err() {
                            flow.abort();
                            ack_task.abort();
                            bail!("ack writer ended; reconnect");
                        }
                    }
                    if n % 1000 == 0 && fresh {
                        tracing::info!(n, expect, "consume progress");
                    }
                }
                if !ack_individual {
                    // Exclusive / Failover: cumulative-ack the packed entry only after
                    // every unpacked index in this frame has been counted.
                    if ack_tx.send((lid, eid, None)).await.is_err() {
                        flow.abort();
                        ack_task.abort();
                        bail!("ack writer ended; reconnect");
                    }
                }
            }
            Ok(Ok(fr)) => {
                idle_timeouts = 0;
                if let Some(code) = fr.header.broker_err.as_deref() {
                    if retryable(code) {
                        flow.abort();
                        ack_task.abort();
                        bail!("broker signal {code}");
                    }
                }
            }
            Ok(Err(e)) => {
                flow.abort();
                ack_task.abort();
                return Err(anyhow!(e));
            }
            Err(_) => {
                idle_timeouts = idle_timeouts.saturating_add(1);
                if idle_timeouts >= 5 {
                    flow.abort();
                    ack_task.abort();
                    bail!("idle reconnect after {idle_timeouts} timeouts");
                }
            }
        }
    }
    flow.abort();
    drop(ack_tx);
    let _ = ack_task.await;
    Ok(())
}
