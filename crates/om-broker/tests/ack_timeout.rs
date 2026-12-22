//! Unacked ackTimeout redelivery (design 18).
//!
//! Exclusive / Failover rewind to the cumulative mark and replay in order.
//! Shared still redelivers a timed-out entry. Requires remote OL.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::RemoteOl;
use om_wire::{fields, initial_position, modes, read_frame, types, write_frame, Header};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::TcpStream;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip ack_timeout: remote OL unavailable ({e})");
            None
        }
    }
}

fn listen_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

async fn start_broker(id: &str, listen: &str, ol: Arc<RemoteOl>) -> Arc<Broker> {
    let meta = Arc::new(Store::with_memory());
    let b = Broker::new(
        Config {
            broker_id: id.into(),
            advertise: listen.into(),
            listen_addr: listen.into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 1,
            ack_timeout: Some(Duration::from_millis(300)),
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    );
    b.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    b
}

fn hdr(type_: &str, request_id: u64, body: serde_json::Value) -> Header {
    Header {
        type_: type_.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body: Some(body),
    }
}

async fn connect(
    listen: &str,
) -> (
    BufReader<tokio::net::tcp::OwnedReadHalf>,
    tokio::net::tcp::OwnedWriteHalf,
) {
    let stream = TcpStream::connect(listen).await.unwrap();
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    write_frame(
        &mut w,
        &hdr(
            types::CONNECT,
            1,
            json!({ (fields::PROTOCOL_VERSION): 1, (fields::CLIENT_VERSION): "ack-timeout" }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(&mut r).await.unwrap().header.type_,
        types::CONNECTED
    );
    (r, w)
}

async fn produce_n(listen: &str, topic: &str, n: u64) {
    let (mut r, mut w) = connect(listen).await;
    write_frame(
        &mut w,
        &hdr(
            types::PRODUCER,
            2,
            json!({
                (fields::TOPIC): topic,
                (fields::PRODUCER_NAME): "p-ack-to",
                (fields::PRODUCER_ID): 1,
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(&mut r).await.unwrap().header.type_,
        types::PRODUCER_SUCCESS
    );
    for i in 0..n {
        write_frame(
            &mut w,
            &hdr(
                types::SEND,
                10 + i,
                json!({
                    (fields::PRODUCER_ID): 1,
                    (fields::SEQUENCE_ID): i + 1,
                }),
            ),
            format!("m{i}").as_bytes(),
        )
        .await
        .unwrap();
        assert_eq!(
            read_frame(&mut r).await.unwrap().header.type_,
            types::SEND_RECEIPT
        );
    }
}

async fn subscribe(
    r: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    w: &mut tokio::net::tcp::OwnedWriteHalf,
    topic: &str,
    sub: &str,
    mode: &str,
    consumer_id: u64,
    req: u64,
) {
    write_frame(
        w,
        &hdr(
            types::SUBSCRIBE,
            req,
            json!({
                (fields::TOPIC): topic,
                (fields::SUBSCRIPTION): sub,
                (fields::MODE): mode,
                (fields::INITIAL_POSITION): initial_position::EARLIEST,
                (fields::CONSUMER_ID): consumer_id,
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(r).await.unwrap().header.type_,
        types::SUBSCRIBE_SUCCESS
    );
}

async fn flow(w: &mut tokio::net::tcp::OwnedWriteHalf, consumer_id: u64, permits: u64, req: u64) {
    write_frame(
        w,
        &hdr(
            types::FLOW,
            req,
            json!({ (fields::CONSUMER_ID): consumer_id, (fields::PERMITS): permits }),
        ),
        &[],
    )
    .await
    .unwrap();
}

async fn read_messages(
    r: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    n: usize,
) -> Vec<(Vec<u8>, u32)> {
    let mut out = Vec::new();
    for _ in 0..n {
        let fr = tokio::time::timeout(Duration::from_secs(5), read_frame(r))
            .await
            .expect("message timeout")
            .unwrap();
        assert_eq!(fr.header.type_, types::MESSAGE);
        let redelivery = fr
            .header
            .body
            .as_ref()
            .and_then(|b| b.get(fields::REDELIVERY))
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32;
        out.push((fr.payload.to_vec(), redelivery));
    }
    out
}

#[tokio::test]
async fn exclusive_ack_timeout_redelivers_in_order_without_acking() {
    let Some(ol) = require_ol() else {
        return;
    };
    let listen = listen_addr();
    let b = start_broker("ack-ex", &listen, ol).await;
    let topic = format!("public/default/ack-to-ex-{}", std::process::id());
    produce_n(&listen, &topic, 3).await;

    let (mut r, mut w) = connect(&listen).await;
    subscribe(&mut r, &mut w, &topic, "ex-sub", modes::EXCLUSIVE, 9, 2).await;
    flow(&mut w, 9, 3, 3).await;
    let first = read_messages(&mut r, 3).await;
    assert_eq!(
        first.iter().map(|(p, _)| p.as_slice()).collect::<Vec<_>>(),
        vec![b"m0".as_slice(), b"m1".as_slice(), b"m2".as_slice()]
    );

    tokio::time::sleep(Duration::from_millis(1200)).await;
    let again = read_messages(&mut r, 3).await;
    assert_eq!(
        again.iter().map(|(p, _)| p.as_slice()).collect::<Vec<_>>(),
        vec![b"m0".as_slice(), b"m1".as_slice(), b"m2".as_slice()]
    );
    assert!(again.iter().all(|(_, n)| *n >= 1));

    b.stop().await.unwrap();
}

#[tokio::test]
async fn failover_ack_timeout_redelivers_to_same_active() {
    let Some(ol) = require_ol() else {
        return;
    };
    let listen = listen_addr();
    let b = start_broker("ack-fo", &listen, ol).await;
    let topic = format!("public/default/ack-to-fo-{}", std::process::id());
    produce_n(&listen, &topic, 2).await;

    let (mut r_active, mut w_active) = connect(&listen).await;
    subscribe(
        &mut r_active,
        &mut w_active,
        &topic,
        "fo-sub",
        modes::FAILOVER,
        1,
        2,
    )
    .await;
    let (mut r_standby, mut w_standby) = connect(&listen).await;
    subscribe(
        &mut r_standby,
        &mut w_standby,
        &topic,
        "fo-sub",
        modes::FAILOVER,
        2,
        2,
    )
    .await;

    flow(&mut w_active, 1, 2, 3).await;
    flow(&mut w_standby, 2, 2, 3).await;
    let first = read_messages(&mut r_active, 2).await;
    assert_eq!(
        first.iter().map(|(p, _)| p.as_slice()).collect::<Vec<_>>(),
        vec![b"m0".as_slice(), b"m1".as_slice()]
    );
    let standby_got =
        tokio::time::timeout(Duration::from_millis(200), read_frame(&mut r_standby)).await;
    assert!(
        standby_got.is_err(),
        "standby must not receive before timeout"
    );

    tokio::time::sleep(Duration::from_millis(1200)).await;
    let again = read_messages(&mut r_active, 2).await;
    assert_eq!(
        again.iter().map(|(p, _)| p.as_slice()).collect::<Vec<_>>(),
        vec![b"m0".as_slice(), b"m1".as_slice()]
    );
    assert!(again.iter().all(|(_, n)| *n >= 1));
    let standby_again =
        tokio::time::timeout(Duration::from_millis(200), read_frame(&mut r_standby)).await;
    assert!(
        standby_again.is_err(),
        "ackTimeout must not switch Failover active"
    );

    b.stop().await.unwrap();
}
