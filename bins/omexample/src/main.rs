//! Minimal produce example: Connect → Producer → Send against Proxy or Broker.
//!
//! Env:
//!   OM_SERVICE_URL / BROKER   bootstrap address (default `127.0.0.1:6650`)
//!   OM_TOPIC                  topic (default `public/default/demo`)
//!   OM_AUTH_TOKEN             optional auth token

use om_wire::{read_frame, write_frame, Header};
use serde_json::json;
use tokio::io::BufReader;
use tokio::net::TcpStream;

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
    let addr = std::env::var("OM_SERVICE_URL")
        .or_else(|_| std::env::var("BROKER"))
        .unwrap_or_else(|_| "127.0.0.1:6650".into());
    let topic = std::env::var("OM_TOPIC").unwrap_or_else(|_| "public/default/demo".into());
    let auth = std::env::var("OM_AUTH_TOKEN").unwrap_or_default();

    let stream = TcpStream::connect(&addr).await?;
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);

    write_frame(
        &mut w,
        &Header {
            type_: "Connect".into(),
            request_id: 1,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                "protocolVersion": 1,
                "clientVersion": "omexample",
                "authToken": auth,
            })),
        },
        &[],
    )
    .await?;
    let connected = read_frame(&mut r).await?;
    if connected.header.broker_err.as_deref() == Some("AuthFailed") {
        anyhow::bail!("auth failed");
    }

    write_frame(
        &mut w,
        &Header {
            type_: "Producer".into(),
            request_id: 2,
            correlation: None,
            broker_err: None,
            body: Some(json!({
                "topic": topic,
                "producerName": "p1",
                "producerId": 1,
                "enableIdempotency": true
            })),
        },
        &[],
    )
    .await?;
    let prod = read_frame(&mut r).await?;
    if let Some(err) = prod.header.broker_err.as_deref() {
        if err != "OK" && !err.is_empty() {
            anyhow::bail!("producer failed: {err}");
        }
    }

    write_frame(
        &mut w,
        &Header {
            type_: "Send".into(),
            request_id: 3,
            correlation: None,
            broker_err: None,
            body: Some(json!({"producerId": 1, "sequenceId": 1})),
        },
        b"hello-rust",
    )
    .await?;
    let fr = read_frame(&mut r).await?;
    println!("send => {} {:?}", fr.header.type_, fr.header.body);
    if fr.header.type_ != "SendReceipt" {
        anyhow::bail!("expected SendReceipt, got {}", fr.header.type_);
    }
    Ok(())
}
