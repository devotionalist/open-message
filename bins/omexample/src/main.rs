//! Runnable produce→consume example against Proxy or Broker (wire frames).
//!
//! Env:
//!   OM_SERVICE_URL / BROKER   bootstrap address (default `127.0.0.1:6650`)
//!   OM_TOPIC                  topic (default `public/default/demo`)
//!   OM_AUTH_TOKEN             optional auth token
//!   OM_SUBSCRIPTION           subscription name (default `demo-sub`)

use om_wire::{
    client_msg, env, err, fields, modes, read_frame, types, write_frame, Header,
};
use serde_json::json;
use tokio::io::BufReader;
use tokio::net::TcpStream;
use tokio::time::{timeout, Duration};

const CLIENT_VERSION: &str = "omexample";

/// Purpose: End-to-end demo — Connect → Produce/Send → Subscribe/Flow → Message → Ack.
///
/// Steps:
/// 1. Resolve bootstrap (`OM_SERVICE_URL` / `BROKER`), topic, auth, and subscription env.
/// 2. TCP connect; send Connect (optional auth); fail on AuthFailed.
/// 3. Open an idempotent Producer; Send one payload; require SendReceipt.
/// 4. Subscribe Exclusive; Flow(1); wait for Message (timeout 10s).
/// 5. Ack cumulative at the delivered position; print PASS.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let addr = std::env::var(env::SERVICE_URL)
        .or_else(|_| std::env::var(env::BROKER))
        .unwrap_or_else(|_| "127.0.0.1:6650".into());
    let topic = std::env::var(env::TOPIC).unwrap_or_else(|_| "public/default/demo".into());
    let auth = std::env::var(env::AUTH_TOKEN).unwrap_or_default();
    let sub = std::env::var("OM_SUBSCRIPTION").unwrap_or_else(|_| "demo-sub".into());

    println!("omexample: connect {addr} topic={topic}");

    let stream = TcpStream::connect(&addr).await?;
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
        anyhow::bail!("{}", client_msg::AUTH_FAILED);
    }
    println!("omexample: Connected");

    write_frame(
        &mut w,
        &Header {
            type_: types::PRODUCER.into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::TOPIC): topic,
                (fields::PRODUCER_NAME): "omexample-p1",
                (fields::PRODUCER_ID): 1,
                (fields::ENABLE_IDEMPOTENCY): true
            })),
        },
        &[],
    )
    .await?;
    let prod = read_frame(&mut r).await?;
    if let Some(code) = prod.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            anyhow::bail!("producer failed: {code}");
        }
    }
    println!("omexample: ProducerSuccess");

    let payload = b"hello-rust";
    write_frame(
        &mut w,
        &Header {
            type_: types::SEND.into(),
            request_id: 3,
            correlation: None,
            broker_err: None,
            body: Some(json!({ (fields::PRODUCER_ID): 1, (fields::SEQUENCE_ID): 1 })),
        },
        payload,
    )
    .await?;
    let receipt = read_frame(&mut r).await?;
    if receipt.header.type_ != types::SEND_RECEIPT {
        anyhow::bail!("expected SendReceipt, got {}", receipt.header.type_);
    }
    println!(
        "omexample: SendReceipt {:?}",
        receipt.header.body
    );

    write_frame(
        &mut w,
        &Header {
            type_: types::SUBSCRIBE.into(),
            request_id: 4,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::TOPIC): topic,
                (fields::SUBSCRIPTION): sub,
                (fields::MODE): modes::EXCLUSIVE,
                (fields::CONSUMER_ID): 1,
            })),
        },
        &[],
    )
    .await?;
    let sub_ok = read_frame(&mut r).await?;
    if sub_ok.header.type_ != types::SUBSCRIBE_SUCCESS {
        anyhow::bail!("expected SubscribeSuccess, got {}", sub_ok.header.type_);
    }
    if let Some(code) = sub_ok.header.broker_err.as_deref() {
        if code != err::OK && !code.is_empty() {
            anyhow::bail!("subscribe failed: {code}");
        }
    }
    println!("omexample: SubscribeSuccess");

    write_frame(
        &mut w,
        &Header {
            type_: types::FLOW.into(),
            request_id: 5,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::CONSUMER_ID): 1,
                (fields::PERMITS): 1,
            })),
        },
        &[],
    )
    .await?;
    println!("omexample: Flow(1)");

    let msg = timeout(Duration::from_secs(10), async {
        loop {
            let fr = read_frame(&mut r).await?;
            if fr.header.type_ == types::MESSAGE {
                return Ok::<_, anyhow::Error>(fr);
            }
            // Ignore unrelated frames (e.g. late control) while waiting for push.
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("timeout waiting for Message"))??;

    let body = msg.header.body.clone().unwrap_or(json!({}));
    let ledger_id = body
        .get(fields::LEDGER_ID)
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    let entry_id = body
        .get(fields::ENTRY_ID)
        .and_then(|v| v.as_i64())
        .unwrap_or(0);
    let got = String::from_utf8_lossy(&msg.payload);
    println!(
        "omexample: Message ledgerId={ledger_id} entryId={entry_id} payload={got:?}"
    );
    if msg.payload != payload {
        anyhow::bail!("payload mismatch: got {got:?}");
    }

    write_frame(
        &mut w,
        &Header {
            type_: types::ACK.into(),
            request_id: 6,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::CONSUMER_ID): 1,
                (fields::CUMULATIVE): {
                    (fields::LEDGER_ID): ledger_id,
                    (fields::ENTRY_ID): entry_id,
                }
            })),
        },
        &[],
    )
    .await?;
    let ack = read_frame(&mut r).await?;
    if ack.header.type_ != types::ACK_RESPONSE {
        anyhow::bail!("expected AckResponse, got {}", ack.header.type_);
    }
    println!("omexample: AckResponse");
    println!("customer-acceptance: PASS");
    Ok(())
}
