//! Client-side DLQ wire: `requireExisting`, unlimited Broker redelivery, and client write/ack.
//!
//! Requires remote OL. Skips when `RemoteOl::from_env` fails.
//! Broker must not auto-create a missing DLQ topic and must keep redelivering
//! after more than 16 Nacks (design 18 §5.1). After the DLQ topic is created,
//! a client-style Producer with `requireExisting` writes overflow and Acks the original.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::RemoteOl;
use om_wire::{
    defaults, err, fields, initial_position, modes, read_frame, types, write_frame, Frame, Header,
};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip client_dlq: remote OL unavailable ({e})");
            None
        }
    }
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

async fn connect(listen: &str) -> (BufReader<OwnedReadHalf>, OwnedWriteHalf) {
    let stream = TcpStream::connect(listen).await.unwrap();
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);
    write_frame(
        &mut w,
        &hdr(
            types::CONNECT,
            1,
            json!({ (fields::PROTOCOL_VERSION): 1, (fields::CLIENT_VERSION): "t" }),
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

async fn start_broker(id: &str, listen: &str, ol: Arc<RemoteOl>) -> (Arc<Broker>, Arc<Store>) {
    let meta = Arc::new(Store::with_memory());
    let b = Broker::new(
        Config {
            broker_id: id.into(),
            advertise: listen.into(),
            listen_addr: listen.into(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 1,
            ..Default::default()
        },
        BrokerDeps {
            meta: Arc::clone(&meta),
            ol,
        },
    );
    b.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    (b, meta)
}

fn listen_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}

fn ok_or_empty(broker_err: Option<&str>) -> bool {
    matches!(broker_err, None | Some("") | Some(err::OK))
}

fn apply_require_existing(body: &mut serde_json::Value, require_existing: bool) {
    if require_existing {
        body[fields::REQUIRE_EXISTING] = json!(true);
    }
}

async fn producer(
    r: &mut BufReader<OwnedReadHalf>,
    w: &mut OwnedWriteHalf,
    req: u64,
    topic: &str,
    name: &str,
    pid: u64,
    require_existing: bool,
) -> Frame {
    let mut body = json!({
        (fields::TOPIC): topic,
        (fields::PRODUCER_NAME): name,
        (fields::PRODUCER_ID): pid
    });
    apply_require_existing(&mut body, require_existing);
    write_frame(w, &hdr(types::PRODUCER, req, body), &[])
        .await
        .unwrap();
    read_frame(r).await.unwrap()
}

async fn send(
    r: &mut BufReader<OwnedReadHalf>,
    w: &mut OwnedWriteHalf,
    req: u64,
    pid: u64,
    seq: u64,
    payload: &[u8],
) {
    write_frame(
        w,
        &hdr(
            types::SEND,
            req,
            json!({
                (fields::PRODUCER_ID): pid,
                (fields::SEQUENCE_ID): seq
            }),
        ),
        payload,
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(r).await.unwrap().header.type_,
        types::SEND_RECEIPT
    );
}

async fn subscribe(
    r: &mut BufReader<OwnedReadHalf>,
    w: &mut OwnedWriteHalf,
    req: u64,
    topic: &str,
    sub: &str,
    cid: u64,
    require_existing: bool,
) -> Frame {
    let mut body = json!({
        (fields::TOPIC): topic,
        (fields::SUBSCRIPTION): sub,
        (fields::MODE): modes::EXCLUSIVE,
        (fields::INITIAL_POSITION): initial_position::EARLIEST,
        (fields::CONSUMER_ID): cid
    });
    apply_require_existing(&mut body, require_existing);
    write_frame(w, &hdr(types::SUBSCRIBE, req, body), &[])
        .await
        .unwrap();
    read_frame(r).await.unwrap()
}

async fn flow(w: &mut OwnedWriteHalf, req: u64, cid: u64, permits: u32) {
    write_frame(
        w,
        &hdr(
            types::FLOW,
            req,
            json!({ (fields::CONSUMER_ID): cid, (fields::PERMITS): permits }),
        ),
        &[],
    )
    .await
    .unwrap();
}

async fn nack(w: &mut OwnedWriteHalf, req: u64, cid: u64, lid: u64, eid: u64, redelivery: u32) {
    write_frame(
        w,
        &hdr(
            types::NACK,
            req,
            json!({
                (fields::CONSUMER_ID): cid,
                (fields::LEDGER_ID): lid,
                (fields::ENTRY_ID): eid,
                (fields::REDELIVERY): redelivery
            }),
        ),
        &[],
    )
    .await
    .unwrap();
}

async fn close_consumer(
    r: &mut BufReader<OwnedReadHalf>,
    w: &mut OwnedWriteHalf,
    req: u64,
    cid: u64,
) {
    write_frame(
        w,
        &hdr(
            types::CLOSE_CONSUMER,
            req,
            json!({ (fields::CONSUMER_ID): cid }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(r).await.unwrap().header.type_,
        types::CLOSE_CONSUMER_SUCCESS
    );
}

async fn recv_message(r: &mut BufReader<OwnedReadHalf>, timeout_msg: &str) -> Frame {
    tokio::time::timeout(Duration::from_secs(5), read_frame(r))
        .await
        .unwrap_or_else(|_| panic!("{timeout_msg}"))
        .unwrap()
}

fn msg_ids(fr: &Frame) -> (u64, u64, u32) {
    let body = fr.header.body.as_ref().unwrap();
    (
        body.get(fields::LEDGER_ID)
            .and_then(|v| v.as_u64())
            .unwrap(),
        body.get(fields::ENTRY_ID).and_then(|v| v.as_u64()).unwrap(),
        body.get(fields::REDELIVERY)
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as u32,
    )
}

/// Receive 18 messages and Nack the first 17 so Broker redelivery can pass 16.
///
/// Steps:
/// 1. Read one Message (5s timeout); assert type, and payload when `expect_payload` is set.
/// 2. Record `(ledger_id, entry_id, redelivery)` from the frame body.
/// 3. For deliveries `0..17`, send Nack with those ids (`request_id = 10 + i`) and grant one Flow permit (`request_id = 40 + i`).
/// 4. Return the last message ids so the caller can assert `redelivery > 16` and Ack.
async fn redeliver_past_sixteen(
    r: &mut BufReader<OwnedReadHalf>,
    w: &mut OwnedWriteHalf,
    consumer_id: u64,
    timeout_label: &str,
    expect_payload: Option<&[u8]>,
) -> (u64, u64, u32) {
    let mut last = (0, 0, 0);
    for i in 0..18 {
        let fr = recv_message(r, &format!("{timeout_label} timeout at nack {i}")).await;
        assert_eq!(fr.header.type_, types::MESSAGE);
        if let Some(payload) = expect_payload {
            assert_eq!(fr.payload.as_ref(), payload);
        }
        last = msg_ids(&fr);
        if i < 17 {
            nack(w, 10 + i, consumer_id, last.0, last.1, last.2).await;
            flow(w, 40 + i, consumer_id, 1).await;
        }
    }
    last
}

#[tokio::test]
async fn require_existing_missing_topic_and_unlimited_nack() {
    let Some(ol) = require_ol() else {
        return;
    };
    let listen = listen_addr();
    let (b, meta) = start_broker("dlq", &listen, ol).await;
    let (mut r, mut w) = connect(&listen).await;
    let missing = "public/default/never-created-dlq";

    let sub_miss = subscribe(&mut r, &mut w, 2, missing, "dlq-sub", 3, true).await;
    assert_eq!(sub_miss.header.type_, types::SUBSCRIBE_SUCCESS);
    assert_eq!(
        sub_miss.header.broker_err.as_deref(),
        Some(err::TOPIC_NOT_FOUND)
    );
    assert!(meta
        .get_index("public", "default", "never-created-dlq")
        .await
        .is_err());

    let prod_miss = producer(&mut r, &mut w, 3, missing, "dlq-p", 4, true).await;
    assert_eq!(prod_miss.header.type_, types::PRODUCER_SUCCESS);
    assert_eq!(
        prod_miss.header.broker_err.as_deref(),
        Some(err::TOPIC_NOT_FOUND)
    );
    assert!(meta
        .get_index("public", "default", "never-created-dlq")
        .await
        .is_err());

    let topic = "public/default/client-dlq-src";
    let prod = producer(&mut r, &mut w, 4, topic, "p", 1, false).await;
    assert!(ok_or_empty(prod.header.broker_err.as_deref()));
    send(&mut r, &mut w, 5, 1, 1, b"poison").await;

    let exist = producer(&mut r, &mut w, 6, topic, "p2", 2, true).await;
    assert_eq!(exist.header.type_, types::PRODUCER_SUCCESS);
    assert!(ok_or_empty(exist.header.broker_err.as_deref()));

    let sub = subscribe(&mut r, &mut w, 7, topic, "s", 9, false).await;
    assert_eq!(sub.header.type_, types::SUBSCRIBE_SUCCESS);
    flow(&mut w, 8, 9, 32).await;

    let (_, _, last_redelivery) = redeliver_past_sixteen(&mut r, &mut w, 9, "message", None).await;
    assert!(
        last_redelivery > defaults::MAX_REDELIVER_COUNT,
        "broker must keep redelivering past 16; got {last_redelivery}"
    );
    assert!(
        meta.get_index("public", "default", "client-dlq-src-dlq")
            .await
            .is_err(),
        "broker must not auto-create {{topic}}-dlq"
    );

    b.stop().await.unwrap();
}

#[tokio::test]
async fn precreated_dlq_topic_client_write_ack_and_consume() {
    let Some(ol) = require_ol() else {
        return;
    };
    let listen = listen_addr();
    let (b, meta) = start_broker("dlq2", &listen, ol).await;
    let (mut r, mut w) = connect(&listen).await;

    let dlq_topic = "public/default/client-dlq-dest";
    let dlq_sub = "dlq-sub";
    let src = "public/default/client-dlq-src2";

    // Ops/Admin (or an earlier ordinary produce) creates the DLQ topic first.
    let created = producer(&mut r, &mut w, 2, dlq_topic, "create-dlq", 1, false).await;
    assert!(ok_or_empty(created.header.broker_err.as_deref()));
    assert!(meta
        .get_index("public", "default", "client-dlq-dest")
        .await
        .is_ok());

    let pin = subscribe(&mut r, &mut w, 3, dlq_topic, dlq_sub, 10, true).await;
    assert_eq!(pin.header.type_, types::SUBSCRIBE_SUCCESS);
    assert!(ok_or_empty(pin.header.broker_err.as_deref()));
    close_consumer(&mut r, &mut w, 4, 10).await;

    let dlq_prod = producer(&mut r, &mut w, 5, dlq_topic, "dlq-writer", 2, true).await;
    assert!(ok_or_empty(dlq_prod.header.broker_err.as_deref()));

    let src_prod = producer(&mut r, &mut w, 6, src, "src-p", 3, false).await;
    assert!(ok_or_empty(src_prod.header.broker_err.as_deref()));
    send(&mut r, &mut w, 7, 3, 1, b"poison").await;

    let src_sub = subscribe(&mut r, &mut w, 8, src, "s", 20, false).await;
    assert_eq!(src_sub.header.type_, types::SUBSCRIBE_SUCCESS);
    flow(&mut w, 9, 20, 32).await;

    let (last_lid, last_eid, last_redelivery) =
        redeliver_past_sixteen(&mut r, &mut w, 20, "src", Some(b"poison")).await;
    assert!(last_redelivery > defaults::MAX_REDELIVER_COUNT);

    // Client SDK overflow path: write original payload to the pre-created DLQ, then Ack.
    send(&mut r, &mut w, 80, 2, 1, b"poison").await;
    write_frame(
        &mut w,
        &hdr(
            types::ACK,
            81,
            json!({
                (fields::CONSUMER_ID): 20,
                (fields::CUMULATIVE): {
                    (fields::LEDGER_ID): last_lid,
                    (fields::ENTRY_ID): last_eid
                }
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(&mut r).await.unwrap().header.type_,
        types::ACK_RESPONSE
    );

    let biz = subscribe(&mut r, &mut w, 82, dlq_topic, dlq_sub, 30, true).await;
    assert_eq!(biz.header.type_, types::SUBSCRIBE_SUCCESS);
    assert!(ok_or_empty(biz.header.broker_err.as_deref()));
    flow(&mut w, 83, 30, 8).await;
    let dlq_msg = recv_message(&mut r, "dlq consume timeout").await;
    assert_eq!(dlq_msg.header.type_, types::MESSAGE);
    assert_eq!(dlq_msg.payload.as_ref(), b"poison");

    // Original subscription continues after overflow is moved to DLQ.
    send(&mut r, &mut w, 84, 3, 2, b"next").await;
    flow(&mut w, 85, 20, 1).await;
    let next = recv_message(&mut r, "original subscription continue timeout").await;
    assert_eq!(next.header.type_, types::MESSAGE);
    assert_eq!(next.payload.as_ref(), b"next");

    b.stop().await.unwrap();
}
