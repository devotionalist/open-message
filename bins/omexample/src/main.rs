//! Minimal produce example: Connect → Producer → Send against Proxy or Broker.
//!
//! Env:
//!   OM_SERVICE_URL / BROKER   bootstrap address (default `127.0.0.1:6650`)
//!   OM_TOPIC                  topic (default `public/default/demo`)
//!   OM_AUTH_TOKEN             optional auth token

use om_wire::{client_msg, env, err, fields, read_frame, types, write_frame, Header};
use serde_json::json;
use tokio::io::BufReader;
use tokio::net::TcpStream;

const CLIENT_VERSION: &str = "omexample";

/// Purpose: Minimal client demo — Connect, open a Producer, Send one payload.
///
/// Steps:
/// 1. Resolve bootstrap (`OM_SERVICE_URL` / `BROKER`) and topic/auth env.
/// 2. TCP connect; send Connect (optional auth); fail on AuthFailed.
/// 3. Send Producer for the topic with idempotency enabled; fail on broker error.
/// 4. Send one message (`hello-rust`) with `sequenceId=1`; print the receipt frame.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().init();
    let addr = std::env::var(env::SERVICE_URL)
        .or_else(|_| std::env::var(env::BROKER))
        .unwrap_or_else(|_| "127.0.0.1:6650".into());
    let topic = std::env::var(env::TOPIC).unwrap_or_else(|_| "public/default/demo".into());
    let auth = std::env::var(env::AUTH_TOKEN).unwrap_or_default();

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

    write_frame(
        &mut w,
        &Header {
            type_: types::PRODUCER.into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                (fields::TOPIC): topic,
                (fields::PRODUCER_NAME): "p1",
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

    write_frame(
        &mut w,
        &Header {
            type_: types::SEND.into(),
            request_id: 3,
            correlation: None,
            broker_err: None,
            body: Some(json!({ (fields::PRODUCER_ID): 1, (fields::SEQUENCE_ID): 1 })),
        },
        b"hello-rust",
    )
    .await?;
    let fr = read_frame(&mut r).await?;
    println!("send => {} {:?}", fr.header.type_, fr.header.body);
    if fr.header.type_ != types::SEND_RECEIPT {
        anyhow::bail!("expected SendReceipt, got {}", fr.header.type_);
    }
    Ok(())
}
