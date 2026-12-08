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
//!   OM_CONSUME                1 = drain consume after produce
//!   OM_REPORT                 JSON summary path
//!   OM_OWNER_MAP              rewrite owner host, e.g.
//!                             `broker-0=127.0.0.1:16651,broker-1=127.0.0.1:16652`

use anyhow::{anyhow, bail, Context};
use futures::future::join_all;
use om_wire::{client_msg, env, err, fields, modes, read_frame, types, write_frame, Header};
use serde_json::json;
use std::collections::HashMap;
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
use tokio::net::TcpStream;
use tokio::sync::Mutex;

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
    let do_consume = env_truthy(ENV_CONSUME);
    let report = std::env::var(ENV_REPORT).ok().map(PathBuf::from);
    let owner_map = parse_owner_map(std::env::var(ENV_OWNER_MAP).unwrap_or_default());

    let owner = lookup_owner(&bootstrap, &auth, &topic).await?;
    let target = rewrite_owner(&owner, &owner_map);
    println!("lookup owner={owner} target={target}");

    let payload = vec![b'x'; msg_bytes];
    let per = msg_count / concurrency as u64;
    let rem = msg_count % concurrency as u64;

    println!(
        "omstress bootstrap={bootstrap} topic={topic} count={msg_count} bytes={msg_bytes} conc={concurrency} pipeline={pipeline} consume={do_consume}"
    );

    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(concurrency);
    for i in 0..concurrency {
        let n = per + if (i as u64) < rem { 1 } else { 0 };
        let target = target.clone();
        let topic = topic.clone();
        let auth = auth.clone();
        let payload = payload.clone();
        handles.push(tokio::spawn(async move {
            produce_worker(&target, &topic, &auth, i as u64, n, &payload, pipeline).await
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
        let t1 = Instant::now();
        consume_ok = consume_all(&target, &topic, &auth, ok).await?;
        consume_secs = t1.elapsed().as_secs_f64().max(1e-9);
        consume_qps = consume_ok as f64 / consume_secs;
        println!("consume ok={consume_ok} secs={consume_secs:.3} qps={consume_qps:.1}");
        if consume_ok < ok {
            bail!("consume shortfall: got {consume_ok} want {ok}");
        }
    }

    if let Some(path) = report {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let body = json!({
            "stamp": chrono_like(),
            "bootstrap": bootstrap,
            "owner": owner,
            "target": target,
            "topic": topic,
            "msgCount": msg_count,
            "msgBytes": msg_bytes,
            "concurrency": concurrency,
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

/// Pipelined Sends on one Owner connection; return ok/err and latency hist.
///
/// Steps:
/// 1. Early-return empty stats when `count == 0`.
/// 2. Connect + Producer handshake for this worker's producer id.
/// 3. Fill the pipeline with Sends, then drain receipts/errors until all done;
///    record per-request latency into the histogram.
async fn produce_worker(
    addr: &str,
    topic: &str,
    auth: &str,
    worker_id: u64,
    count: u64,
    payload: &[u8],
    pipeline: usize,
) -> anyhow::Result<WorkerStats> {
    if count == 0 {
        return Ok(WorkerStats::default());
    }
    let stream = TcpStream::connect(addr)
        .await
        .with_context(|| format!("connect {addr}"))?;
    let (r, w) = stream.into_split();
    let mut r = BufReader::new(r);
    let w = Arc::new(Mutex::new(w));

    connect_and_producer(w.clone(), &mut r, auth, topic, worker_id + 1).await?;

    let mut stats = WorkerStats::default();
    let mut next_seq = 1u64;
    let mut in_flight: HashMap<u64, Instant> = HashMap::new();
    let mut req = 10u64;

    while stats.ok + stats.err < count || !in_flight.is_empty() {
        while in_flight.len() < pipeline && next_seq <= count {
            let seq = next_seq;
            next_seq += 1;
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
                .await?;
            }
            in_flight.insert(req, t);
        }
        if in_flight.is_empty() {
            break;
        }
        let fr = read_frame(&mut r).await?;
        let Some(started) = in_flight.remove(&fr.header.request_id) else {
            tracing::warn!(req=fr.header.request_id, ty=%fr.header.type_, "orphan response");
            continue;
        };
        stats.hist.record(started.elapsed().as_micros() as u64);
        match fr.header.type_.as_str() {
            types::SEND_RECEIPT => stats.ok += 1,
            types::SEND_ERROR => {
                stats.err += 1;
                tracing::warn!(body=?fr.header.body, err=?fr.header.broker_err, "send error");
            }
            other => {
                stats.err += 1;
                tracing::warn!(%other, "unexpected frame");
            }
        }
    }
    Ok(stats)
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
            bail!("producer failed: {code}");
        }
    }
    Ok(())
}

/// Exclusive subscribe drain until `expect` messages or a timeout; return count.
///
/// Steps:
/// 1. Connect + Subscribe Exclusive with a unique subscription name.
/// 2. Grant Flow permits and spawn a refresher every 200ms.
/// 3. Read Messages up to `expect` or 300s: Ack cumulative each, return got count.
async fn consume_all(addr: &str, topic: &str, auth: &str, expect: u64) -> anyhow::Result<u64> {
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
                (fields::SUBSCRIPTION): format!("stress-sub-{}", chrono_like()),
                (fields::CONSUMER_ID): 1,
                (fields::MODE): modes::EXCLUSIVE,
            })),
        },
        &[],
    )
    .await?;
    let sub = read_frame(&mut r).await?;
    if let Some(code) = sub.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            bail!("subscribe failed: {code}");
        }
    }

    let got = Arc::new(AtomicU64::new(0));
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
    let flow_w = Arc::clone(&w);
    tokio::spawn(async move {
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

    let deadline = Instant::now() + Duration::from_secs(300);
    while got.load(Ordering::Relaxed) < expect {
        if Instant::now() > deadline {
            break;
        }
        let wait = tokio::time::timeout(Duration::from_secs(2), read_frame(&mut r)).await;
        match wait {
            Ok(Ok(fr)) if fr.header.type_ == types::MESSAGE => {
                let n = got.fetch_add(1, Ordering::Relaxed) + 1;
                let lid = fr
                    .header
                    .body
                    .as_ref()
                    .and_then(|b| b.get(fields::LEDGER_ID))
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0);
                let eid = fr
                    .header
                    .body
                    .as_ref()
                    .and_then(|b| b.get(fields::ENTRY_ID))
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0);
                let mut wg = w.lock().await;
                write_frame(
                    &mut *wg,
                    &Header {
                        type_: types::ACK.into(),
                        request_id: 0,
                        correlation: None,
                        broker_err: None,
                        body: Some(json!({
                            (fields::CONSUMER_ID): 1,
                            (fields::CUMULATIVE): {
                                (fields::LEDGER_ID): lid,
                                (fields::ENTRY_ID): eid
                            }
                        })),
                    },
                    &[],
                )
                .await?;
                if n % 100 == 0 {
                    tracing::info!(n, expect, "consume progress");
                }
            }
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(anyhow!(e)),
            Err(_) => {}
        }
    }
    Ok(got.load(Ordering::Relaxed))
}
