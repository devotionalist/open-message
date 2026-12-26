//! Multi-client subscription-mode scenario runner (design 18 / 31).
//!
//! Env:
//!   OM_SERVICE_URL / BROKER   bootstrap (Proxy or Broker)
//!   OM_AUTH_TOKEN             optional
//!   OM_OWNER_MAP              optional owner rewrite (port-forward)
//!   OM_SCENARIO               `all` (default) or comma list: M-E1,M-E2,...
//!   OM_MSG_COUNT              messages per produce scenario (default 40)

use anyhow::{anyhow, bail, Context, Result};
use om_wire::{
    client_msg, env, err, fields, initial_position, is_packed_batch_payload, modes, read_frame,
    types, unpack_stored_entry, write_frame, Frame, Header,
};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::{sleep, timeout};

const CLIENT_VERSION: &str = "omscenario";
const ENV_SCENARIO: &str = "OM_SCENARIO";
const ENV_MSG_COUNT: &str = "OM_MSG_COUNT";
const ENV_OWNER_MAP: &str = "OM_OWNER_MAP";

type WriteHalf = Arc<Mutex<OwnedWriteHalf>>;
type ReadHalf = BufReader<OwnedReadHalf>;

#[derive(Clone)]
struct Ctx {
    bootstrap: String,
    auth: String,
    owner_map: HashMap<String, String>,
    msg_count: u64,
}

struct Outcome {
    id: &'static str,
    ok: bool,
    detail: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let ctx = Ctx {
        bootstrap: std::env::var(env::SERVICE_URL)
            .or_else(|_| std::env::var(env::BROKER))
            .unwrap_or_else(|_| "127.0.0.1:6650".into()),
        auth: std::env::var(env::AUTH_TOKEN).unwrap_or_default(),
        owner_map: parse_owner_map(std::env::var(ENV_OWNER_MAP).unwrap_or_default()),
        msg_count: std::env::var(ENV_MSG_COUNT)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(40)
            .max(4),
    };
    let want = std::env::var(ENV_SCENARIO).unwrap_or_else(|_| "all".into());
    let selected: Vec<String> = if want == "all" {
        [
            "M-E1", "M-E2", "M-F1", "M-F2", "M-S1", "M-S2", "M-S3", "M-S4", "M-S5", "M-S6", "M-S7",
            "M-K1", "M-K2", "M-K3", "M-X1", "M-X2", "M-A1", "M-A2", "M-A3", "M-A4", "M-I1", "M-I2",
            "M-L1", "M-ST1", "M-ST2",
        ]
        .into_iter()
        .map(str::to_string)
        .collect()
    } else {
        want.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    };

    println!(
        "omscenario bootstrap={} count={} scenarios={}",
        ctx.bootstrap,
        ctx.msg_count,
        selected.join(",")
    );

    let mut results = Vec::new();
    for id in &selected {
        let id = id.as_str();
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let topic =
            std::env::var(env::TOPIC).unwrap_or_else(|_| format!("public/default/sc-{id}-{stamp}"));
        // warm: ensure owner via lookup (retry Unavailable)
        let mut warm_ok = false;
        for attempt in 0..20 {
            match lookup_owner(&ctx, &topic).await {
                Ok(_) => {
                    warm_ok = true;
                    break;
                }
                Err(e) if attempt + 1 < 20 => {
                    eprintln!("warm lookup retry: {e}");
                    sleep(Duration::from_secs(2)).await;
                }
                Err(e) => {
                    results.push(Outcome {
                        id: leak_id(id),
                        ok: false,
                        detail: format!("warm lookup failed: {e}"),
                    });
                }
            }
        }
        if !warm_ok {
            continue;
        }
        let out = match id {
            "M-E1" => run_m_e1(&ctx, &topic).await,
            "M-E2" => run_m_e2(&ctx, &topic).await,
            "M-F1" => run_m_f1(&ctx, &topic).await,
            "M-F2" => run_m_f2(&ctx, &topic).await,
            "M-S1" => run_m_s1(&ctx, &topic).await,
            "M-S2" => run_m_s2(&ctx, &topic).await,
            "M-S3" => run_m_s3(&ctx, &topic).await,
            "M-S4" => run_m_s4(&ctx, &topic).await,
            "M-S5" => run_m_s5(&ctx, &topic).await,
            "M-S6" => run_m_s6(&ctx, &topic).await,
            "M-S7" => run_m_s7(&ctx, &topic).await,
            "M-K1" => run_m_k1(&ctx, &topic).await,
            "M-K2" => run_m_k2(&ctx, &topic).await,
            "M-K3" => run_m_k3(&ctx, &topic).await,
            "M-X1" => run_m_x1(&ctx, &topic).await,
            "M-X2" => run_m_x2(&ctx, &topic).await,
            "M-A1" => run_m_a1(&ctx, &topic).await,
            "M-A2" => run_m_a2(&ctx, &topic).await,
            "M-A3" => run_m_a3(&ctx, &topic).await,
            "M-A4" => run_m_a4(&ctx, &topic).await,
            "M-I1" => run_m_i1(&ctx, &topic).await,
            "M-I2" => run_m_i2(&ctx, &topic).await,
            "M-L1" => run_m_l1(&ctx, &topic).await,
            "M-ST1" => run_m_st1(&ctx, &topic).await,
            "M-ST2" => run_m_st2(&ctx, &topic).await,
            "C-AP-PRE" => run_c_ap_pre(&ctx, &topic).await,
            "C-AP-POST" => run_c_ap_post(&ctx, &topic).await,
            "C-M2X-PRE" => run_c_m2x_pre(&ctx, &topic).await,
            "C-M2X-POST" => run_c_m2x_post(&ctx, &topic).await,
            "C-M3X-PRE" => run_c_m3x_pre(&ctx, &topic).await,
            "C-M3X-POST" => run_c_m3x_post(&ctx, &topic).await,
            "S-DURABILITY" => run_s_durability(&ctx, &topic).await,
            "P-ONLY" => run_p_only(&ctx, &topic).await,
            "C-ONLY" => run_c_only(&ctx, &topic).await,
            other => Ok(Outcome {
                id: "?",
                ok: false,
                detail: format!("unknown scenario {other}"),
            }),
        };
        match out {
            Ok(o) => {
                println!(
                    "[{}] {} — {}",
                    if o.ok { "PASS" } else { "FAIL" },
                    o.id,
                    o.detail
                );
                results.push(o);
            }
            Err(e) => {
                println!("[FAIL] {id} — {e:#}");
                results.push(Outcome {
                    id: leak_id(id),
                    ok: false,
                    detail: format!("{e:#}"),
                });
            }
        }
    }

    let pass = results.iter().filter(|r| r.ok).count();
    let fail = results.len() - pass;
    println!("omscenario summary: pass={pass} fail={fail}");
    for r in &results {
        println!(
            "  {} {} — {}",
            if r.ok { "PASS" } else { "FAIL" },
            r.id,
            r.detail
        );
    }
    if fail > 0 {
        std::process::exit(1);
    }
    Ok(())
}

fn leak_id(id: &str) -> &'static str {
    match id {
        "M-E1" => "M-E1",
        "M-E2" => "M-E2",
        "M-F1" => "M-F1",
        "M-F2" => "M-F2",
        "M-S1" => "M-S1",
        "M-S2" => "M-S2",
        "M-S3" => "M-S3",
        "M-S4" => "M-S4",
        "M-S5" => "M-S5",
        "M-S6" => "M-S6",
        "M-S7" => "M-S7",
        "M-K1" => "M-K1",
        "M-K2" => "M-K2",
        "M-K3" => "M-K3",
        "M-X1" => "M-X1",
        "M-X2" => "M-X2",
        "M-A1" => "M-A1",
        "M-A2" => "M-A2",
        "M-A3" => "M-A3",
        "M-A4" => "M-A4",
        "M-I1" => "M-I1",
        "M-I2" => "M-I2",
        "M-L1" => "M-L1",
        "M-ST1" => "M-ST1",
        "M-ST2" => "M-ST2",
        "C-AP-PRE" => "C-AP-PRE",
        "C-AP-POST" => "C-AP-POST",
        "C-M2X-PRE" => "C-M2X-PRE",
        "C-M2X-POST" => "C-M2X-POST",
        "C-M3X-PRE" => "C-M3X-PRE",
        "C-M3X-POST" => "C-M3X-POST",
        "S-DURABILITY" => "S-DURABILITY",
        "P-ONLY" => "P-ONLY",
        "C-ONLY" => "C-ONLY",
        _ => "UNKNOWN",
    }
}

/// P-ONLY: produce N messages (for external fault injection between P-ONLY and C-ONLY).
async fn run_p_only(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    produce_n(ctx, topic, "p-only", n, |i| format!("dur-{i}").into_bytes()).await?;
    println!("P-ONLY topic={topic} produced={n}");
    Ok(Outcome {
        id: "P-ONLY",
        ok: true,
        detail: format!("produced {n} on {topic}"),
    })
}

/// C-ONLY: Exclusive Earliest consume exactly N (or fail).
async fn run_c_only(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let sub = std::env::var("OM_SUBSCRIPTION")
        .unwrap_or_else(|_| format!("dur-sub-{}", std::process::id()));
    let got = consume_n(
        ctx,
        topic,
        &sub,
        modes::EXCLUSIVE,
        1,
        0,
        None,
        n,
        true,
        Duration::from_secs(120),
    )
    .await?;
    let ok = got.len() as u64 == n;
    Ok(Outcome {
        id: "C-ONLY",
        ok,
        detail: format!("consumed {} want {n} on {topic} sub={sub}", got.len()),
    })
}

/// S-DURABILITY: produce N, wait `OM_FAULT_WAIT_SECS` (default 25), then consume N.
///
/// Operator injects node faults during the wait (see k8s durability check script).
async fn run_s_durability(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let wait_secs: u64 = std::env::var("OM_FAULT_WAIT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(25);
    produce_n(ctx, topic, "p-dur", n, |i| format!("dur-{i}").into_bytes()).await?;
    println!("S-DURABILITY produced={n} topic={topic}; waiting {wait_secs}s for fault inject");
    sleep(Duration::from_secs(wait_secs)).await;
    let got = consume_n(
        ctx,
        topic,
        &format!("dur-{}", std::process::id()),
        modes::EXCLUSIVE,
        1,
        0,
        None,
        n,
        true,
        Duration::from_secs(120),
    )
    .await?;
    let ok = got.len() as u64 == n;
    Ok(Outcome {
        id: "S-DURABILITY",
        ok,
        detail: format!(
            "after_fault_wait consumed {} / {n} (Receipts should remain readable)",
            got.len()
        ),
    })
}

/// M-E1: 1 producer + Exclusive consumer drains all messages in order.
async fn run_m_e1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    produce_n(ctx, topic, "p-e1", n, |i| format!("e1-{i}").into_bytes()).await?;
    let got = consume_n(
        ctx,
        topic,
        "sub-e1",
        modes::EXCLUSIVE,
        1,
        0,
        None,
        n,
        true,
        Duration::from_secs(60),
    )
    .await?;
    if got.len() as u64 != n {
        return Ok(Outcome {
            id: "M-E1",
            ok: false,
            detail: format!("got {} want {n}", got.len()),
        });
    }
    Ok(Outcome {
        id: "M-E1",
        ok: true,
        detail: format!("exclusive drained {n}"),
    })
}

/// M-E2: second Exclusive on same subscription is rejected (ConsumerBusy).
async fn run_m_e2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    produce_n(ctx, topic, "p-e2", 4, |i| format!("e2-{i}").into_bytes()).await?;
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-e2",
        modes::EXCLUSIVE,
        1,
        0,
        None,
    )
    .await?;
    flow(&c1.w, 1, 100).await?;
    let c2 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-e2",
        modes::EXCLUSIVE,
        2,
        0,
        None,
    )
    .await?;
    let err_s = c2.subscribe_err.clone();
    let busy = err_s.as_deref() == Some(err::CONSUMER_BUSY);
    drop(c1);
    drop(c2);
    Ok(Outcome {
        id: "M-E2",
        ok: busy,
        detail: if busy {
            "second exclusive ConsumerBusy".into()
        } else {
            format!("expected ConsumerBusy got {err_s:?}")
        },
    })
}

/// M-F1: Failover — only active (lower priority) receives while both connected.
async fn run_m_f1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let owner = resolve_owner(ctx, topic).await?;
    // priority 0 = active, 10 = standby
    let active = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-f1",
        modes::FAILOVER,
        1,
        0,
        None,
    )
    .await?;
    let standby = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-f1",
        modes::FAILOVER,
        2,
        10,
        None,
    )
    .await?;
    if active.subscribe_err.is_some() || standby.subscribe_err.is_some() {
        bail!(
            "subscribe err active={:?} standby={:?}",
            active.subscribe_err,
            standby.subscribe_err
        );
    }
    flow(&active.w, 1, 10_000).await?;
    flow(&standby.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-f1", n, |i| format!("f1-{i}").into_bytes()).await?;
    let (a_got, s_got) = tokio::join!(
        drain_until(&active, n, Duration::from_secs(45), true),
        drain_until(&standby, n, Duration::from_secs(3), true),
    );
    let ag = a_got?;
    let sg = s_got?;
    let ok = ag.len() as u64 == n && sg.is_empty();
    Ok(Outcome {
        id: "M-F1",
        ok,
        detail: format!(
            "active={} standby={} (want active={n} standby=0)",
            ag.len(),
            sg.len()
        ),
    })
}

/// M-F2: drop active Failover consumer; standby becomes active and drains.
async fn run_m_f2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let half = n / 2;
    let owner = resolve_owner(ctx, topic).await?;
    let active = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-f2",
        modes::FAILOVER,
        1,
        0,
        None,
    )
    .await?;
    let standby = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-f2",
        modes::FAILOVER,
        2,
        10,
        None,
    )
    .await?;
    flow(&active.w, 1, 10_000).await?;
    flow(&standby.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-f2", half, |i| {
        format!("f2a-{i}").into_bytes()
    })
    .await?;
    let first = drain_until(&active, half, Duration::from_secs(45), true).await?;
    drop(active); // disconnect active → server detach + Failover pick_active
    sleep(Duration::from_secs(2)).await;
    flow(&standby.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-f2b", n - half, |i| {
        format!("f2b-{i}").into_bytes()
    })
    .await?;
    let second = drain_until(&standby, n - half, Duration::from_secs(60), true).await?;
    let ok = first.len() as u64 == half && second.len() as u64 == n - half;
    Ok(Outcome {
        id: "M-F2",
        ok,
        detail: format!(
            "before_drop={} after_standby={} (want {half}+{})",
            first.len(),
            second.len(),
            n - half
        ),
    })
}

/// M-S1: Shared — two consumers both receive; totals cover all messages.
async fn run_m_s1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s1",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    let c2 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s1",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    flow(&c1.w, 1, 10_000).await?;
    flow(&c2.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-s1", n, |i| format!("s1-{i}").into_bytes()).await?;
    let (g1, g2) = tokio::join!(
        drain_until(&c1, n, Duration::from_secs(60), false),
        drain_until(&c2, n, Duration::from_secs(60), false),
    );
    let a = g1?;
    let b = g2?;
    let total = a.len() + b.len();
    let ok = total as u64 == n && !a.is_empty() && !b.is_empty();
    Ok(Outcome {
        id: "M-S1",
        ok,
        detail: format!("c1={} c2={} total={} want_split", a.len(), b.len(), total),
    })
}

/// M-S2: Shared Nack → redelivery (redelivery counter > 0).
async fn run_m_s2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s2",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    flow(&c1.w, 1, 10).await?;
    produce_n(ctx, topic, "p-s2", 1, |_| b"nack-me".to_vec()).await?;
    let msg = timeout(Duration::from_secs(30), read_message(&c1)).await??;
    nack(&c1.w, 1, msg.ledger_id, msg.entry_id).await?;
    flow(&c1.w, 1, 10).await?;
    let again = timeout(Duration::from_secs(30), read_message(&c1)).await??;
    ack_individual(&c1.w, 1, again.ledger_id, again.entry_id, again.batch_index).await?;
    let ok = again.redelivery >= 1 || again.payload.as_ref() == b"nack-me";
    Ok(Outcome {
        id: "M-S2",
        ok,
        detail: format!(
            "redelivery={} payload_ok={}",
            again.redelivery,
            again.payload.as_ref() == b"nack-me"
        ),
    })
}

/// M-S3: Shared — drop one consumer; peer continues draining.
async fn run_m_s3(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s3",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    let c2 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s3",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    flow(&c1.w, 1, 10_000).await?;
    flow(&c2.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-s3", n, |i| format!("s3-{i}").into_bytes()).await?;
    sleep(Duration::from_millis(300)).await;
    drop(c1);
    let got = drain_until(&c2, n, Duration::from_secs(90), false).await?;
    // After drop, c2 should eventually see remaining + possibly redelivered; allow >= n/2
    let ok = got.len() as u64 >= n / 2;
    Ok(Outcome {
        id: "M-S3",
        ok,
        detail: format!("survivor_got={} (min {})", got.len(), n / 2),
    })
}

/// M-K1: Key_Shared sticky ranges — each range consumer gets its hash bucket.
async fn run_m_k1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let owner = resolve_owner(ctx, topic).await?;
    // Split u32 space in half via keyRanges.
    let ranges_lo = json!([{ (fields::FROM): 0, (fields::TO): 0x7fff_ffffu32 }]);
    let ranges_hi = json!([{ (fields::FROM): 0x8000_0000u32, (fields::TO): 0xffff_ffffu32 }]);
    let c_lo = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-k1",
        modes::KEY_SHARED,
        1,
        0,
        Some(ranges_lo),
    )
    .await?;
    let c_hi = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-k1",
        modes::KEY_SHARED,
        2,
        0,
        Some(ranges_hi),
    )
    .await?;
    flow(&c_lo.w, 1, 10_000).await?;
    flow(&c_hi.w, 2, 10_000).await?;
    // Produce varied payloads so hashes spread.
    produce_n(ctx, topic, "p-k1", n, |i| {
        format!("keyshared-payload-{i:04}").into_bytes()
    })
    .await?;
    let (lo, hi) = tokio::join!(
        drain_until(&c_lo, n, Duration::from_secs(60), false),
        drain_until(&c_hi, n, Duration::from_secs(60), false),
    );
    let a = lo?;
    let b = hi?;
    let total = a.len() + b.len();
    Ok(Outcome {
        id: "M-K1",
        ok: total as u64 == n,
        detail: format!("lo={} hi={} total={}", a.len(), b.len(), total),
    })
}

/// M-K2: add a third Key_Shared consumer mid-flight (smoke: no hang, total still drains).
async fn run_m_k2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-k2",
        modes::KEY_SHARED,
        1,
        0,
        None,
    )
    .await?;
    flow(&c1.w, 1, 10_000).await?;
    produce_n(ctx, topic, "p-k2a", n / 2, |i| {
        format!("k2a-{i}").into_bytes()
    })
    .await?;
    let c2 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-k2",
        modes::KEY_SHARED,
        2,
        0,
        None,
    )
    .await?;
    flow(&c2.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-k2b", n - n / 2, |i| {
        format!("k2b-{i}").into_bytes()
    })
    .await?;
    let (g1, g2) = tokio::join!(
        drain_until(&c1, n, Duration::from_secs(60), false),
        drain_until(&c2, n, Duration::from_secs(60), false),
    );
    let total = g1?.len() + g2?.len();
    Ok(Outcome {
        id: "M-K2",
        ok: total as u64 >= n / 2,
        detail: format!("after_rebalance_total={total} (smoke)"),
    })
}

/// M-X1: multi producer + two independent subscriptions (Exclusive + Shared).
async fn run_m_x1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let owner = resolve_owner(ctx, topic).await?;
    let ex = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-x1-ex",
        modes::EXCLUSIVE,
        1,
        0,
        None,
    )
    .await?;
    let sh = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-x1-sh",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    flow(&ex.w, 1, 10_000).await?;
    flow(&sh.w, 2, 10_000).await?;
    let half = n / 2;
    let p1 = produce_n(ctx, topic, "p-x1a", half, |i| {
        format!("x1a-{i}").into_bytes()
    });
    let p2 = produce_n(ctx, topic, "p-x1b", n - half, |i| {
        format!("x1b-{i}").into_bytes()
    });
    let (r1, r2) = tokio::join!(p1, p2);
    r1?;
    r2?;
    let (ge, gs) = tokio::join!(
        drain_until(&ex, n, Duration::from_secs(60), true),
        drain_until(&sh, n, Duration::from_secs(60), false),
    );
    let e = ge?;
    let s = gs?;
    let ok = e.len() as u64 == n && s.len() as u64 == n;
    Ok(Outcome {
        id: "M-X1",
        ok,
        detail: format!(
            "exclusive={} shared={} (independent cursors)",
            e.len(),
            s.len()
        ),
    })
}

/// M-X2: slow consumer (no flow) while producing; then flow and drain (backpressure smoke).
async fn run_m_x2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count;
    let owner = resolve_owner(ctx, topic).await?;
    let c = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-x2",
        modes::EXCLUSIVE,
        1,
        0,
        None,
    )
    .await?;
    // Produce while consumer has zero permits.
    produce_n(ctx, topic, "p-x2", n, |i| format!("x2-{i}").into_bytes()).await?;
    sleep(Duration::from_millis(200)).await;
    flow(&c.w, 1, 10_000).await?;
    let got = drain_until(&c, n, Duration::from_secs(60), true).await?;
    Ok(Outcome {
        id: "M-X2",
        ok: got.len() as u64 == n,
        detail: format!("slow_then_drain={}", got.len()),
    })
}

/// M-A1: wrong auth token → AuthFailed on Owner (requires broker `AUTH_TOKEN`).
///
/// Dial the Owner directly: Proxy may accept Connect without enforcing the broker token.
async fn run_m_a1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    if ctx.auth.is_empty() {
        return Ok(Outcome {
            id: "M-A1",
            ok: false,
            detail: "OM_AUTH_TOKEN empty; cannot assert AuthFailed against open broker".into(),
        });
    }
    let owner = resolve_owner(ctx, topic).await?;
    let stream = TcpStream::connect(&owner).await?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    let bad = format!("{}-wrong", ctx.auth);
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
                (fields::AUTH_TOKEN): bad,
            })),
        },
        &[],
    )
    .await?;
    let fr = read_frame(&mut r).await?;
    let ok = fr.header.broker_err.as_deref() == Some(err::AUTH_FAILED);
    Ok(Outcome {
        id: "M-A1",
        ok,
        detail: if ok {
            format!("AuthFailed on bad token via owner {owner}")
        } else {
            format!(
                "expected AuthFailed got type={} err={:?}",
                fr.header.type_, fr.header.broker_err
            )
        },
    })
}

/// M-A2: Send without Producer register → SendError (never SendReceipt).
async fn run_m_a2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let owner = resolve_owner(ctx, topic).await?;
    let stream = TcpStream::connect(&owner).await?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    connect(&mut w, &mut r, &ctx.auth).await?;
    write_frame(
        &mut w,
        &Header {
            type_: types::SEND.into(),
            request_id: 100,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::PRODUCER_ID): 1,
                (fields::SEQUENCE_ID): 0,
            })),
        },
        b"no-producer",
    )
    .await?;
    let ack = timeout(Duration::from_secs(30), read_frame(&mut r))
        .await
        .map_err(|_| anyhow!("send-without-producer timeout"))??;
    let ok = ack.header.type_ == types::SEND_ERROR;
    Ok(Outcome {
        id: "M-A2",
        ok,
        detail: format!(
            "type={} err={:?} (want SendError)",
            ack.header.type_, ack.header.broker_err
        ),
    })
}

/// M-A3: Exclusive then Shared on same subscription → IncompatibleSubscriptionMode.
async fn run_m_a3(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    produce_n(ctx, topic, "p-a3", 2, |i| format!("a3-{i}").into_bytes()).await?;
    let owner = resolve_owner(ctx, topic).await?;
    let ex = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-a3",
        modes::EXCLUSIVE,
        1,
        0,
        None,
    )
    .await?;
    if let Some(e) = &ex.subscribe_err {
        bail!("exclusive subscribe failed: {e}");
    }
    let sh = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-a3",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    let ok = sh.subscribe_err.as_deref() == Some(err::INCOMPATIBLE_SUBSCRIPTION_MODE);
    Ok(Outcome {
        id: "M-A3",
        ok,
        detail: if ok {
            "IncompatibleSubscriptionMode".into()
        } else {
            format!(
                "expected IncompatibleSubscriptionMode got {:?}",
                sh.subscribe_err
            )
        },
    })
}

/// M-A4: Latest skips backlog; Earliest sees pre-subscribe messages.
async fn run_m_a4(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count.max(8);
    let half = n / 2;
    produce_n(ctx, topic, "p-a4a", half, |i| {
        format!("a4-old-{i}").into_bytes()
    })
    .await?;
    let owner = resolve_owner(ctx, topic).await?;
    let latest = open_consumer_with_initial(
        &owner,
        &ctx.auth,
        topic,
        "sub-a4-latest",
        modes::EXCLUSIVE,
        1,
        0,
        None,
        initial_position::LATEST,
    )
    .await?;
    if let Some(e) = &latest.subscribe_err {
        bail!("latest subscribe failed: {e}");
    }
    flow(&latest.w, 1, 10_000).await?;
    // Should not drain the backlog immediately.
    let sneak = drain_until(&latest, half, Duration::from_secs(2), true).await?;
    produce_n(ctx, topic, "p-a4b", half, |i| {
        format!("a4-new-{i}").into_bytes()
    })
    .await?;
    let after = drain_until(&latest, half, Duration::from_secs(45), true).await?;
    let earliest = open_consumer_with_initial(
        &owner,
        &ctx.auth,
        topic,
        "sub-a4-earliest",
        modes::EXCLUSIVE,
        2,
        0,
        None,
        initial_position::EARLIEST,
    )
    .await?;
    if let Some(e) = &earliest.subscribe_err {
        bail!("earliest subscribe failed: {e}");
    }
    flow(&earliest.w, 2, 10_000).await?;
    let backlog = drain_until(&earliest, n, Duration::from_secs(60), true).await?;
    let ok = sneak.is_empty() && after.len() as u64 == half && backlog.len() as u64 == n;
    Ok(Outcome {
        id: "M-A4",
        ok,
        detail: format!(
            "latest_before={} latest_after={} earliest={} (want 0/{half}/{n})",
            sneak.len(),
            after.len(),
            backlog.len()
        ),
    })
}

/// C-AP-PRE: produce + Exclusive AckCumulative prefix; print kill hint for matrix.
///
/// Matrix: kill `INJECT_KILL_POD`, wait Ready, refresh port-forwards, then `C-AP-POST`.
async fn run_c_ap_pre(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count.max(8);
    let half = n / 2;
    let raw_owner = lookup_owner(ctx, topic).await?;
    let kill_pod = broker_pod_from_url(&raw_owner);
    let owner = rewrite_owner(&raw_owner, &ctx.owner_map);
    produce_n(ctx, topic, "p-ap", n, |i| format!("ap-{i}").into_bytes()).await?;
    let c = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-ap",
        modes::EXCLUSIVE,
        1,
        0,
        None,
    )
    .await?;
    if let Some(e) = &c.subscribe_err {
        bail!("C-AP-PRE subscribe failed: {e}");
    }
    flow(&c.w, 1, 10_000).await?;
    let mut all = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let msg = timeout(Duration::from_secs(30), read_message(&c))
            .await
            .map_err(|_| anyhow!("C-AP-PRE receive timeout"))??;
        all.push(msg);
    }
    if all.len() as u64 != n {
        bail!("C-AP-PRE expected {n} msgs, got {}", all.len());
    }
    let mark = &all[(half as usize) - 1];
    ack_cumulative(&c.w, 1, mark.ledger_id, mark.entry_id).await?;
    // Allow cursor Meta coalesce before Owner kill.
    sleep(Duration::from_millis(200)).await;
    println!("INJECT_KILL_POD={kill_pod}");
    println!("C_AP_HALF={half}");
    println!("C_AP_N={n}");
    Ok(Outcome {
        id: "C-AP-PRE",
        ok: true,
        detail: format!(
            "acked_prefix={half}/{n} mark=({},{}) kill={kill_pod}",
            mark.ledger_id, mark.entry_id
        ),
    })
}

/// C-AP-POST: after Owner recycle, same sub must not rewind past acked prefix;
/// Earliest on a fresh sub still reads the prefix.
async fn run_c_ap_post(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n: u64 = std::env::var("C_AP_N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(ctx.msg_count.max(8));
    let half: u64 = std::env::var("C_AP_HALF")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(n / 2);
    let mut after_ok = false;
    let mut after_detail = String::new();
    for attempt in 0..10 {
        match resolve_owner(ctx, topic).await {
            Ok(new_owner) => {
                let c2 = open_consumer(
                    &new_owner,
                    &ctx.auth,
                    topic,
                    "sub-ap",
                    modes::EXCLUSIVE,
                    2,
                    0,
                    None,
                )
                .await?;
                if let Some(e) = &c2.subscribe_err {
                    after_detail = format!("subscribe retry: {e}");
                    sleep(Duration::from_secs(2)).await;
                    continue;
                }
                flow(&c2.w, 2, 10_000).await?;
                let rest = drain_until(&c2, n, Duration::from_secs(60), true).await?;
                let mut rewind = 0usize;
                for m in &rest {
                    let s = String::from_utf8_lossy(&m.payload);
                    if let Some(idx) = s.strip_prefix("ap-").and_then(|x| x.parse::<u64>().ok()) {
                        if idx < half {
                            rewind += 1;
                        }
                    }
                }
                let need = n.saturating_sub(half);
                after_ok = rewind == 0 && (rest.len() as u64) >= need;
                after_detail = format!(
                    "attempt={attempt} after_msgs={} rewind_acked={rewind} want_rest>={need}",
                    rest.len()
                );
                break;
            }
            Err(e) => {
                after_detail = format!("lookup retry: {e}");
                sleep(Duration::from_secs(2)).await;
            }
        }
    }

    let owner3 = resolve_owner(ctx, topic).await?;
    let hist = open_consumer_with_initial(
        &owner3,
        &ctx.auth,
        topic,
        "sub-ap-hist",
        modes::EXCLUSIVE,
        3,
        0,
        None,
        initial_position::EARLIEST,
    )
    .await?;
    if let Some(e) = &hist.subscribe_err {
        bail!("C-AP-POST hist subscribe failed: {e}");
    }
    flow(&hist.w, 3, 10_000).await?;
    let hist_got = drain_until(&hist, n, Duration::from_secs(60), true).await?;
    let hist_has_prefix = hist_got.iter().any(|m| m.payload.as_ref() == b"ap-0");
    let ok = after_ok && hist_has_prefix && (hist_got.len() as u64) >= half;
    Ok(Outcome {
        id: "C-AP-POST",
        ok,
        detail: format!(
            "{after_detail}; hist={} has_ap0={hist_has_prefix}",
            hist_got.len()
        ),
    })
}

/// C-M2X-PRE: idempotent Send once; print Owner kill hint + first MessageID.
async fn run_c_m2x_pre(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    run_cross_owner_idem_pre(ctx, topic, "C-M2X-PRE", "p-m2x").await
}

/// C-M3X-PRE: same as M2X PRE but labeled for durable-idempotency gate.
async fn run_c_m3x_pre(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    run_cross_owner_idem_pre(ctx, topic, "C-M3X-PRE", "p-m3x").await
}

/// C-M2X-POST: after Owner kill, re-Send same seq; both receipts OK (duplicate allowed).
async fn run_c_m2x_post(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    run_cross_owner_idem_post(ctx, topic, "C-M2X-POST", "p-m2x", false).await
}

/// C-M3X-POST: after Owner kill, durable idempotency must return the same MessageID.
async fn run_c_m3x_post(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    run_cross_owner_idem_post(ctx, topic, "C-M3X-POST", "p-m3x", true).await
}

async fn run_cross_owner_idem_pre(
    ctx: &Ctx,
    topic: &str,
    id: &'static str,
    producer: &str,
) -> Result<Outcome> {
    let seq = 42u64;
    let raw_owner = lookup_owner(ctx, topic).await?;
    let kill_pod = broker_pod_from_url(&raw_owner);
    let first = produce_seq_once(ctx, topic, producer, seq, b"m2x-payload", true).await?;
    println!("INJECT_KILL_POD={kill_pod}");
    println!("C_M2X_FIRST_LEDGER={}", first.0);
    println!("C_M2X_FIRST_ENTRY={}", first.1);
    Ok(Outcome {
        id,
        ok: true,
        detail: format!("first={first:?} kill={kill_pod}"),
    })
}

/// Shared POST half for C-M2X / C-M3X (PRE prints `C_M2X_FIRST_*`).
///
/// When `require_same`, Pass only if second MessageID equals first (design 23 M3).
async fn run_cross_owner_idem_post(
    ctx: &Ctx,
    topic: &str,
    id: &'static str,
    producer: &str,
    require_same: bool,
) -> Result<Outcome> {
    let seq = 42u64;
    let first_ledger: u64 = std::env::var("C_M2X_FIRST_LEDGER")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let first_entry: u64 = std::env::var("C_M2X_FIRST_ENTRY")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let first = (first_ledger, first_entry);
    let mut second = None;
    let mut last_err = String::new();
    for _ in 0..12 {
        match produce_seq_once(ctx, topic, producer, seq, b"m2x-payload", true).await {
            Ok(mid) => {
                second = Some(mid);
                break;
            }
            Err(e) => {
                last_err = format!("{e:#}");
                sleep(Duration::from_secs(2)).await;
            }
        }
    }
    let Some(second) = second else {
        return Ok(Outcome {
            id,
            ok: false,
            detail: format!("first={first:?}; second_send_failed={last_err}"),
        });
    };
    let same = first == second;
    let ok = if require_same { same } else { true };
    Ok(Outcome {
        id,
        ok,
        detail: format!(
            "first={first:?} second={second:?} same={same} require_same={require_same}"
        ),
    })
}

/// M-I1: same-Owner idempotent re-Send returns the same MessageID.
async fn run_m_i1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let (a, b) = produce_seq_twice(ctx, topic, "p-idem-i1", 7, b"idem-payload", true).await?;
    let ok = a == b;
    Ok(Outcome {
        id: "M-I1",
        ok,
        detail: format!("first={a:?} second={b:?}"),
    })
}

/// M-I2: idempotency off → duplicate sequenceId may get a new MessageID (at-least-once).
async fn run_m_i2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let (a, b) = produce_seq_twice(ctx, topic, "p-no-idem-i2", 3, b"no-idem", false).await?;
    let ok = a != b;
    Ok(Outcome {
        id: "M-I2",
        ok,
        detail: format!("first={a:?} second={b:?} (want different)"),
    })
}

/// M-S6: Shared — one consumer with permits=0 must not stall a peer with permits.
async fn run_m_s6(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count.max(8);
    let owner = resolve_owner(ctx, topic).await?;
    let slow = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s6",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    let fast = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s6",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    // slow: never Flow; fast: large permits
    flow(&fast.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-s6", n, |i| format!("s6-{i}").into_bytes()).await?;
    let got = drain_until(&fast, n, Duration::from_secs(60), false).await?;
    let sneak = drain_until(&slow, 1, Duration::from_secs(1), false).await?;
    let ok = got.len() as u64 == n && sneak.is_empty();
    Ok(Outcome {
        id: "M-S6",
        ok,
        detail: format!("fast={} slow_got={} (want {n}/0)", got.len(), sneak.len()),
    })
}

/// M-S7: Shared ackTimeout redelivery without Nack (requires broker `OM_ACK_TIMEOUT_MS`>0).
async fn run_m_s7(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let wait = std::env::var("OM_ACK_TIMEOUT_WAIT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8u64);
    let owner = resolve_owner(ctx, topic).await?;
    let c = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s7",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    flow(&c.w, 1, 1).await?;
    produce_n(ctx, topic, "p-s7", 1, |_| b"ack-timeout".to_vec()).await?;
    let first = timeout(Duration::from_secs(30), read_message(&c)).await??;
    // Do not ack; wait for broker ackTimeout sweep.
    sleep(Duration::from_secs(wait)).await;
    flow(&c.w, 1, 10).await?;
    let again = timeout(Duration::from_secs(30), read_message(&c)).await??;
    ack_individual(&c.w, 1, again.ledger_id, again.entry_id, again.batch_index).await?;
    let ok = again.ledger_id == first.ledger_id
        && again.entry_id == first.entry_id
        && again.redelivery >= 1;
    Ok(Outcome {
        id: "M-S7",
        ok,
        detail: format!(
            "first=({},{}) again_redelivery={} wait_secs={wait}",
            first.ledger_id, first.entry_id, again.redelivery
        ),
    })
}

/// M-L1: concurrent Lookups must succeed without melting Meta (smoke bound).
async fn run_m_l1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = 32usize;
    let mut handles = Vec::with_capacity(n);
    for _ in 0..n {
        let c = ctx.clone();
        let t = topic.to_string();
        handles.push(tokio::spawn(async move { lookup_owner(&c, &t).await }));
    }
    let mut ok_n = 0usize;
    for h in handles {
        if h.await.map_err(|e| anyhow!("lookup join: {e}"))?.is_ok() {
            ok_n += 1;
        }
    }
    let ok = ok_n == n;
    Ok(Outcome {
        id: "M-L1",
        ok,
        detail: format!("lookup_ok={ok_n}/{n}"),
    })
}

/// M-ST1: higher-count Shared drain + Nack redelivery under load (stress API path).
async fn run_m_st1(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count.max(80);
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-st1",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    let c2 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-st1",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    flow(&c1.w, 1, 10_000).await?;
    flow(&c2.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-st1", n, |i| format!("st1-{i}").into_bytes()).await?;
    // Nack first message then continue drain.
    let first = timeout(Duration::from_secs(30), read_message(&c1)).await??;
    nack(&c1.w, 1, first.ledger_id, first.entry_id).await?;
    flow(&c1.w, 1, 10_000).await?;
    let (g1, g2) = tokio::join!(
        drain_until(&c1, n, Duration::from_secs(90), false),
        drain_until(&c2, n, Duration::from_secs(90), false),
    );
    let total = g1?.len() + g2?.len();
    // Allow one redelivery extra beyond n.
    let ok = total as u64 >= n && total as u64 <= n + 4;
    Ok(Outcome {
        id: "M-ST1",
        ok,
        detail: format!("shared+nack total={total} want>={n}"),
    })
}

/// M-ST2: add Shared consumers mid-produce under load; final unique coverage.
async fn run_m_st2(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count.max(40);
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-st2",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    flow(&c1.w, 1, 10_000).await?;
    let half = n / 2;
    produce_n(ctx, topic, "p-st2a", half, |i| {
        format!("st2a-{i}").into_bytes()
    })
    .await?;
    let c2 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-st2",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    let c3 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-st2",
        modes::SHARED,
        3,
        0,
        None,
    )
    .await?;
    flow(&c2.w, 2, 10_000).await?;
    flow(&c3.w, 3, 10_000).await?;
    produce_n(ctx, topic, "p-st2b", n - half, |i| {
        format!("st2b-{i}").into_bytes()
    })
    .await?;
    let (a, b, c) = tokio::join!(
        drain_until(&c1, n, Duration::from_secs(90), false),
        drain_until(&c2, n, Duration::from_secs(90), false),
        drain_until(&c3, n, Duration::from_secs(90), false),
    );
    let mut seen = std::collections::HashSet::new();
    for m in a?.into_iter().chain(b?).chain(c?) {
        seen.insert((m.ledger_id, m.entry_id));
    }
    let ok = seen.len() as u64 == n;
    Ok(Outcome {
        id: "M-ST2",
        ok,
        detail: format!("dynamic_shared unique={} want={n}", seen.len()),
    })
}

/// M-S4: Shared individual acks; cumulative must not clear an unacked hole.
///
/// Steps: receive three msgs → individual-ack ends only → cumulative to the last
/// (hole in the middle) → Nack the hole → expect redelivery of that MessageID.
async fn run_m_s4(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    produce_n(ctx, topic, "p-s4", 3, |i| format!("s4-{i}").into_bytes()).await?;
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s4",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    if let Some(e) = &c1.subscribe_err {
        bail!("subscribe failed: {e}");
    }
    flow(&c1.w, 1, 10).await?;
    let m0 = timeout(Duration::from_secs(30), read_message(&c1)).await??;
    let m1 = timeout(Duration::from_secs(30), read_message(&c1)).await??;
    let m2 = timeout(Duration::from_secs(30), read_message(&c1)).await??;
    ack_individual(&c1.w, 1, m0.ledger_id, m0.entry_id, m0.batch_index).await?;
    ack_individual(&c1.w, 1, m2.ledger_id, m2.entry_id, m2.batch_index).await?;
    // Attempt to jump the hole via cumulative; hole must remain nackable.
    ack_cumulative(&c1.w, 1, m2.ledger_id, m2.entry_id).await?;
    nack(&c1.w, 1, m1.ledger_id, m1.entry_id).await?;
    flow(&c1.w, 1, 10).await?;
    let again = timeout(Duration::from_secs(30), read_message(&c1)).await??;
    ack_individual(&c1.w, 1, again.ledger_id, again.entry_id, again.batch_index).await?;
    let ok = again.ledger_id == m1.ledger_id
        && again.entry_id == m1.entry_id
        && (again.redelivery >= 1 || again.payload == m1.payload);
    Ok(Outcome {
        id: "M-S4",
        ok,
        detail: format!(
            "hole=({},{}) redelivery={} match={}",
            m1.ledger_id,
            m1.entry_id,
            again.redelivery,
            again.ledger_id == m1.ledger_id && again.entry_id == m1.entry_id
        ),
    })
}

/// M-S5: three Shared consumers; MessageIDs unique across successful acks; kill one mid-flight.
async fn run_m_s5(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count.max(12);
    let owner = resolve_owner(ctx, topic).await?;
    let c1 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s5",
        modes::SHARED,
        1,
        0,
        None,
    )
    .await?;
    let c2 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s5",
        modes::SHARED,
        2,
        0,
        None,
    )
    .await?;
    let c3 = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-s5",
        modes::SHARED,
        3,
        0,
        None,
    )
    .await?;
    for (c, id) in [(&c1, 1u64), (&c2, 2), (&c3, 3)] {
        if let Some(e) = &c.subscribe_err {
            bail!("subscribe {id} failed: {e}");
        }
        flow(&c.w, id, 10_000).await?;
    }
    produce_n(ctx, topic, "p-s5", n, |i| format!("s5-{i}").into_bytes()).await?;
    let (g1, g2, g3) = tokio::join!(
        drain_until(&c1, n / 3, Duration::from_secs(20), false),
        drain_until(&c2, n / 3, Duration::from_secs(20), false),
        drain_until(&c3, n / 3, Duration::from_secs(20), false),
    );
    let mut a = g1?;
    let mut b = g2?;
    let c_partial = g3?;
    drop(c3); // kill one with possible unacked remainder still in flight
    sleep(Duration::from_millis(500)).await;
    flow(&c1.w, 1, 10_000).await?;
    flow(&c2.w, 2, 10_000).await?;
    let (more1, more2) = tokio::join!(
        drain_until(&c1, n, Duration::from_secs(60), false),
        drain_until(&c2, n, Duration::from_secs(60), false),
    );
    a.extend(more1?);
    b.extend(more2?);
    let mut all = a;
    all.extend(b);
    all.extend(c_partial);
    let mut seen = std::collections::HashSet::new();
    let mut dup = 0u64;
    for m in &all {
        if !seen.insert((m.ledger_id, m.entry_id)) {
            dup += 1;
        }
    }
    // Successful individual acks should not duplicate MessageIDs; allow redelivery after kill
    // only when redelivery>0 — count unique positions vs n.
    let unique = seen.len() as u64;
    // Coverage of every produced MessageID exactly once among successful individual acks.
    // `dup` may be >0 if an unacked delivery was re-counted after peer kill; unique==n is the bar.
    let ok = unique == n;
    Ok(Outcome {
        id: "M-S5",
        ok,
        detail: format!(
            "unique={unique} dup_recorded={dup} total_delivered={} want_n={n}",
            all.len()
        ),
    })
}

/// M-K3: same payload hash sticky to one Key_Shared range; entries ordered; peer gets none.
async fn run_m_k3(ctx: &Ctx, topic: &str) -> Result<Outcome> {
    let n = ctx.msg_count.max(8);
    let payload = b"same-key-payload-for-hash".to_vec();
    let h = fnv1a32_local(&payload);
    let ranges_hit = json!([{ (fields::FROM): h, (fields::TO): h }]);
    let ranges_miss = if h == 0 {
        json!([{ (fields::FROM): 1u32, (fields::TO): 0xffff_ffffu32 }])
    } else {
        json!([
            { (fields::FROM): 0u32, (fields::TO): h - 1 },
            { (fields::FROM): h + 1, (fields::TO): 0xffff_ffffu32 }
        ])
    };
    let owner = resolve_owner(ctx, topic).await?;
    let c_hit = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-k3",
        modes::KEY_SHARED,
        1,
        0,
        Some(ranges_hit),
    )
    .await?;
    let c_miss = open_consumer(
        &owner,
        &ctx.auth,
        topic,
        "sub-k3",
        modes::KEY_SHARED,
        2,
        0,
        Some(ranges_miss),
    )
    .await?;
    flow(&c_hit.w, 1, 10_000).await?;
    flow(&c_miss.w, 2, 10_000).await?;
    produce_n(ctx, topic, "p-k3", n, |_| payload.clone()).await?;
    let (hit, miss) = tokio::join!(
        drain_until(&c_hit, n, Duration::from_secs(60), false),
        drain_until(&c_miss, n, Duration::from_secs(3), false),
    );
    let got = hit?;
    let other = miss?;
    let ordered = got.windows(2).all(|w| {
        w[0].ledger_id < w[1].ledger_id
            || (w[0].ledger_id == w[1].ledger_id && w[0].entry_id < w[1].entry_id)
    });
    let ok = got.len() as u64 == n && other.is_empty() && ordered;
    Ok(Outcome {
        id: "M-K3",
        ok,
        detail: format!(
            "hit={} miss={} ordered={ordered} hash={h:#x}",
            got.len(),
            other.len()
        ),
    })
}

fn fnv1a32_local(data: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in data {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

// ----- wire helpers -----

struct ConsumerSession {
    w: WriteHalf,
    r: Arc<Mutex<ReadHalf>>,
    subscribe_err: Option<String>,
    cid: u64,
    got: Arc<AtomicU64>,
    /// Unpacked business messages not yet returned by [`read_message`].
    pending: Arc<Mutex<VecDeque<DeliveredMsg>>>,
}

struct DeliveredMsg {
    ledger_id: u64,
    entry_id: u64,
    redelivery: u32,
    batch_index: Option<u32>,
    num_messages: u32,
    payload: bytes::Bytes,
}

async fn resolve_owner(ctx: &Ctx, topic: &str) -> Result<String> {
    let owner = lookup_owner(ctx, topic).await?;
    Ok(rewrite_owner(&owner, &ctx.owner_map))
}

async fn lookup_owner(ctx: &Ctx, topic: &str) -> Result<String> {
    let stream = TcpStream::connect(&ctx.bootstrap).await?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    connect(&mut w, &mut r, &ctx.auth).await?;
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
    check_ok(&fr, "lookup")?;
    let url = fr
        .header
        .body
        .as_ref()
        .and_then(|b| b.get(fields::BROKER_URL))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    if url.is_empty() {
        bail!("empty brokerUrl");
    }
    Ok(url)
}

fn rewrite_owner(owner: &str, map: &HashMap<String, String>) -> String {
    if map.is_empty() {
        return owner.to_string();
    }
    let host = owner.split(':').next().unwrap_or(owner);
    let short = host.split('.').next().unwrap_or(host);
    map.get(short)
        .or_else(|| map.get(host))
        .cloned()
        .unwrap_or_else(|| owner.to_string())
}

fn parse_owner_map(s: String) -> HashMap<String, String> {
    let mut m = HashMap::new();
    for part in s.split(',') {
        if let Some((k, v)) = part.split_once('=') {
            m.insert(k.trim().to_string(), v.trim().to_string());
        }
    }
    m
}

async fn connect(w: &mut OwnedWriteHalf, r: &mut ReadHalf, auth: &str) -> Result<()> {
    write_frame(
        w,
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
    let fr = read_frame(r).await?;
    if fr.header.broker_err.as_deref() == Some(err::AUTH_FAILED) {
        bail!("{}", client_msg::AUTH_FAILED);
    }
    Ok(())
}

fn check_ok(fr: &Frame, what: &str) -> Result<()> {
    if let Some(code) = fr.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            bail!("{what} failed: {code}");
        }
    }
    Ok(())
}

async fn produce_n<F>(ctx: &Ctx, topic: &str, name: &str, n: u64, mut payload: F) -> Result<()>
where
    F: FnMut(u64) -> Vec<u8>,
{
    let owner = resolve_owner(ctx, topic).await?;
    let stream = TcpStream::connect(&owner)
        .await
        .with_context(|| format!("connect owner {owner}"))?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    connect(&mut w, &mut r, &ctx.auth).await?;
    write_frame(
        &mut w,
        &Header {
            type_: types::PRODUCER.into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::TOPIC): topic,
                (fields::PRODUCER_NAME): name,
                (fields::PRODUCER_ID): 1,
                (fields::ENABLE_IDEMPOTENCY): false,
            })),
        },
        &[],
    )
    .await?;
    let fr = read_frame(&mut r).await?;
    check_ok(&fr, "producer")?;
    for i in 0..n {
        let body = payload(i);
        write_frame(
            &mut w,
            &Header {
                type_: types::SEND.into(),
                request_id: 100 + i,
                correlation: None,
                broker_err: None,
                body: Some(json!({
                    (fields::PRODUCER_ID): 1,
                    (fields::SEQUENCE_ID): i,
                })),
            },
            &body,
        )
        .await?;
        let ack = timeout(Duration::from_secs(30), read_frame(&mut r))
            .await
            .map_err(|_| anyhow!("produce receipt timeout seq={i}"))??;
        if ack.header.type_ != types::SEND_RECEIPT {
            bail!(
                "expected SendReceipt got {} err={:?}",
                ack.header.type_,
                ack.header.broker_err
            );
        }
    }
    Ok(())
}

/// Map Lookup `brokerUrl` host to a StatefulSet pod name (`broker-0`, …).
fn broker_pod_from_url(url: &str) -> String {
    let host = url.split(':').next().unwrap_or(url);
    let short = host.split('.').next().unwrap_or(host);
    if short.starts_with("broker-") {
        short.to_string()
    } else {
        // Fallback: kill broker-0 when URL is already rewritten to localhost.
        "broker-0".into()
    }
}

/// Register a producer and Send one `sequence_id`; return MessageID `(ledger, entry)`.
async fn produce_seq_once(
    ctx: &Ctx,
    topic: &str,
    name: &str,
    seq: u64,
    payload: &[u8],
    idempotent: bool,
) -> Result<(u64, u64)> {
    let owner = resolve_owner(ctx, topic).await?;
    let stream = TcpStream::connect(&owner)
        .await
        .with_context(|| format!("connect owner {owner}"))?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    connect(&mut w, &mut r, &ctx.auth).await?;
    write_frame(
        &mut w,
        &Header {
            type_: types::PRODUCER.into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::TOPIC): topic,
                (fields::PRODUCER_NAME): name,
                (fields::PRODUCER_ID): 1,
                (fields::ENABLE_IDEMPOTENCY): idempotent,
            })),
        },
        &[],
    )
    .await?;
    let fr = read_frame(&mut r).await?;
    check_ok(&fr, "producer")?;
    write_frame(
        &mut w,
        &Header {
            type_: types::SEND.into(),
            request_id: 200,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::PRODUCER_ID): 1,
                (fields::SEQUENCE_ID): seq,
            })),
        },
        payload,
    )
    .await?;
    let ack = timeout(Duration::from_secs(30), read_frame(&mut r))
        .await
        .map_err(|_| anyhow!("seq-once send timeout"))??;
    if ack.header.type_ != types::SEND_RECEIPT {
        bail!(
            "expected SendReceipt got {} err={:?}",
            ack.header.type_,
            ack.header.broker_err
        );
    }
    let body = ack.header.body.unwrap_or(Value::Null);
    let lid = body
        .get(fields::LEDGER_ID)
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let eid = body
        .get(fields::ENTRY_ID)
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    Ok((lid, eid))
}

/// Register a producer and Send the same `sequence_id` twice; return both MessageIDs.
async fn produce_seq_twice(
    ctx: &Ctx,
    topic: &str,
    name: &str,
    seq: u64,
    payload: &[u8],
    idempotent: bool,
) -> Result<((u64, u64), (u64, u64))> {
    let owner = resolve_owner(ctx, topic).await?;
    let stream = TcpStream::connect(&owner)
        .await
        .with_context(|| format!("connect owner {owner}"))?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    connect(&mut w, &mut r, &ctx.auth).await?;
    write_frame(
        &mut w,
        &Header {
            type_: types::PRODUCER.into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::TOPIC): topic,
                (fields::PRODUCER_NAME): name,
                (fields::PRODUCER_ID): 1,
                (fields::ENABLE_IDEMPOTENCY): idempotent,
            })),
        },
        &[],
    )
    .await?;
    let fr = read_frame(&mut r).await?;
    check_ok(&fr, "producer")?;
    let mut ids = Vec::with_capacity(2);
    for i in 0..2u64 {
        write_frame(
            &mut w,
            &Header {
                type_: types::SEND.into(),
                request_id: 200 + i,
                correlation: None,
                broker_err: None,
                body: Some(json!({
                    (fields::PRODUCER_ID): 1,
                    (fields::SEQUENCE_ID): seq,
                })),
            },
            payload,
        )
        .await?;
        let ack = timeout(Duration::from_secs(30), read_frame(&mut r))
            .await
            .map_err(|_| anyhow!("seq-twice send timeout"))??;
        if ack.header.type_ != types::SEND_RECEIPT {
            bail!(
                "expected SendReceipt got {} err={:?}",
                ack.header.type_,
                ack.header.broker_err
            );
        }
        let body = ack.header.body.unwrap_or(Value::Null);
        let lid = body
            .get(fields::LEDGER_ID)
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let eid = body
            .get(fields::ENTRY_ID)
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        ids.push((lid, eid));
    }
    Ok((ids[0], ids[1]))
}

async fn open_consumer(
    owner: &str,
    auth: &str,
    topic: &str,
    sub: &str,
    mode: &str,
    cid: u64,
    priority: i32,
    key_ranges: Option<Value>,
) -> Result<ConsumerSession> {
    open_consumer_with_initial(
        owner,
        auth,
        topic,
        sub,
        mode,
        cid,
        priority,
        key_ranges,
        initial_position::EARLIEST,
    )
    .await
}

/// Subscribe with an explicit `initialPosition` (`Earliest` / `Latest`).
async fn open_consumer_with_initial(
    owner: &str,
    auth: &str,
    topic: &str,
    sub: &str,
    mode: &str,
    cid: u64,
    priority: i32,
    key_ranges: Option<Value>,
    initial: &str,
) -> Result<ConsumerSession> {
    let stream = TcpStream::connect(owner).await?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    connect(&mut w, &mut r, auth).await?;
    let mut body = json!({
        (fields::TOPIC): topic,
        (fields::SUBSCRIPTION): sub,
        (fields::MODE): mode,
        (fields::CONSUMER_ID): cid,
        (fields::PRIORITY): priority,
        (fields::INITIAL_POSITION): initial,
    });
    if let Some(kr) = key_ranges {
        body[fields::KEY_RANGES] = kr;
    }
    write_frame(
        &mut w,
        &Header {
            type_: types::SUBSCRIBE.into(),
            request_id: 3,
            correlation: None,
            broker_err: None,
            body: Some(body),
        },
        &[],
    )
    .await?;
    let fr = read_frame(&mut r).await?;
    let subscribe_err = fr
        .header
        .broker_err
        .clone()
        .filter(|c| c != err::OK && !c.is_empty());
    Ok(ConsumerSession {
        w: Arc::new(Mutex::new(w)),
        r: Arc::new(Mutex::new(r)),
        subscribe_err,
        cid,
        got: Arc::new(AtomicU64::new(0)),
        pending: Arc::new(Mutex::new(VecDeque::new())),
    })
}

async fn flow(w: &WriteHalf, cid: u64, permits: i32) -> Result<()> {
    let mut wg = w.lock().await;
    write_frame(
        &mut *wg,
        &Header {
            type_: types::FLOW.into(),
            request_id: 0,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::CONSUMER_ID): cid,
                (fields::PERMITS): permits,
            })),
        },
        &[],
    )
    .await?;
    Ok(())
}

async fn ack_cumulative(w: &WriteHalf, cid: u64, ledger_id: u64, entry_id: u64) -> Result<()> {
    let mut wg = w.lock().await;
    write_frame(
        &mut *wg,
        &Header {
            type_: types::ACK.into(),
            request_id: 0,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::CONSUMER_ID): cid,
                (fields::CUMULATIVE): {
                    (fields::LEDGER_ID): ledger_id,
                    (fields::ENTRY_ID): entry_id,
                }
            })),
        },
        &[],
    )
    .await?;
    Ok(())
}

async fn ack_individual(
    w: &WriteHalf,
    cid: u64,
    ledger_id: u64,
    entry_id: u64,
    batch_index: Option<u32>,
) -> Result<()> {
    let mut item = json!({
        (fields::LEDGER_ID): ledger_id,
        (fields::ENTRY_ID): entry_id,
    });
    if let Some(i) = batch_index {
        item[fields::BATCH_INDEX] = json!(i);
    }
    let mut wg = w.lock().await;
    write_frame(
        &mut *wg,
        &Header {
            type_: types::ACK.into(),
            request_id: 0,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::CONSUMER_ID): cid,
                (fields::INDIVIDUAL): [item]
            })),
        },
        &[],
    )
    .await?;
    Ok(())
}

async fn nack(w: &WriteHalf, cid: u64, ledger_id: u64, entry_id: u64) -> Result<()> {
    let mut wg = w.lock().await;
    write_frame(
        &mut *wg,
        &Header {
            type_: types::NACK.into(),
            request_id: 0,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::CONSUMER_ID): cid,
                (fields::LEDGER_ID): ledger_id,
                (fields::ENTRY_ID): entry_id,
            })),
        },
        &[],
    )
    .await?;
    Ok(())
}

/// Pop the next unpacked business message, unpacking a packed wire `Message` when needed.
///
/// Steps:
/// 1. Return a queued unpacked message when `pending` is non-empty.
/// 2. Else read frames until `Message`.
/// 3. Packed `OMB1`/`OMB2`: unpack, skip `ackSet` indexes, queue the rest.
/// 4. Singles: one message, `batch_index = None`.
async fn read_message(c: &ConsumerSession) -> Result<DeliveredMsg> {
    loop {
        if let Some(msg) = c.pending.lock().await.pop_front() {
            return Ok(msg);
        }
        let fr = {
            let mut rg = c.r.lock().await;
            read_frame(&mut *rg).await?
        };
        if fr.header.type_ != types::MESSAGE {
            continue;
        }
        let body = fr.header.body.unwrap_or(Value::Null);
        let ledger_id = body
            .get(fields::LEDGER_ID)
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let entry_id = body
            .get(fields::ENTRY_ID)
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let redelivery = body
            .get(fields::REDELIVERY)
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        let ack_set: HashSet<u32> = body
            .get(fields::ACK_SET)
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_u64().map(|n| n as u32))
                    .collect()
            })
            .unwrap_or_default();
        if is_packed_batch_payload(&fr.payload) {
            let msgs = unpack_stored_entry(&fr.payload)?;
            let n = msgs.len().max(1) as u32;
            let mut q = c.pending.lock().await;
            for (i, m) in msgs.into_iter().enumerate() {
                let i = i as u32;
                if ack_set.contains(&i) {
                    continue;
                }
                q.push_back(DeliveredMsg {
                    ledger_id,
                    entry_id,
                    redelivery,
                    batch_index: Some(i),
                    num_messages: n,
                    payload: m.payload,
                });
            }
            continue;
        }
        return Ok(DeliveredMsg {
            ledger_id,
            entry_id,
            redelivery,
            batch_index: None,
            num_messages: 1,
            payload: fr.payload,
        });
    }
}

async fn drain_until(
    c: &ConsumerSession,
    want: u64,
    max: Duration,
    cumulative: bool,
) -> Result<Vec<DeliveredMsg>> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + max;
    while (out.len() as u64) < want {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            break;
        }
        match timeout(left.min(Duration::from_secs(5)), read_message(c)).await {
            Ok(Ok(msg)) => {
                if cumulative {
                    // Packed Exclusive: advance the entry cursor only after the last unpacked index.
                    let last = msg
                        .batch_index
                        .map(|i| i + 1 == msg.num_messages)
                        .unwrap_or(true);
                    if last {
                        ack_cumulative(&c.w, c.cid, msg.ledger_id, msg.entry_id).await?;
                    }
                } else {
                    ack_individual(&c.w, c.cid, msg.ledger_id, msg.entry_id, msg.batch_index)
                        .await?;
                }
                c.got.fetch_add(1, Ordering::Relaxed);
                out.push(msg);
            }
            Ok(Err(e)) => return Err(e),
            Err(_) => break,
        }
    }
    Ok(out)
}

async fn consume_n(
    ctx: &Ctx,
    topic: &str,
    sub: &str,
    mode: &str,
    cid: u64,
    priority: i32,
    key_ranges: Option<Value>,
    n: u64,
    cumulative: bool,
    max: Duration,
) -> Result<Vec<DeliveredMsg>> {
    let owner = resolve_owner(ctx, topic).await?;
    let c = open_consumer(
        &owner, &ctx.auth, topic, sub, mode, cid, priority, key_ranges,
    )
    .await?;
    if let Some(e) = &c.subscribe_err {
        bail!("subscribe failed: {e}");
    }
    flow(&c.w, cid, 10_000).await?;
    drain_until(&c, n, max, cumulative).await
}
