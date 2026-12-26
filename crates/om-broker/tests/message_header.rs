//! Persist and deliver message headers over the OM wire (design 21 §4.2.1).
//!
//! Requires remote OL. Skips when `RemoteOl::from_env` fails.

use om_broker::{Broker, BrokerDeps, Config};
use om_metadata::Store;
use om_ol::RemoteOl;
use om_wire::{
    fields, pack_batch_payload, read_frame, types, unpack_stored_entry, write_frame, BatchSendItem,
    Header, MessageHeader,
};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::TcpStream;

fn require_ol() -> Option<Arc<RemoteOl>> {
    match RemoteOl::from_env() {
        Ok(ol) => Some(ol),
        Err(e) => {
            eprintln!("skip message_header: remote OL unavailable ({e})");
            None
        }
    }
}

#[tokio::test]
async fn send_header_roundtrip_and_batch_per_message() {
    let Some(ol) = require_ol() else {
        return;
    };
    let listen = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    };
    let meta = Arc::new(Store::with_memory());
    let b = Broker::new(
        Config {
            broker_id: "hdr".into(),
            advertise: listen.clone(),
            listen_addr: listen.clone(),
            admin_addr: String::new(),
            renew_every: Duration::from_secs(3600),
            num_bundles: 1,
            ..Default::default()
        },
        BrokerDeps { meta, ol },
    );
    b.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let stream = TcpStream::connect(&listen).await.unwrap();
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

    let topic = "public/default/msg-hdr";
    write_frame(
        &mut w,
        &hdr(
            types::PRODUCER,
            2,
            json!({
                (fields::TOPIC): topic,
                (fields::PRODUCER_NAME): "p",
                (fields::PRODUCER_ID): 1,
                (fields::ENABLE_IDEMPOTENCY): false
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

    write_frame(
        &mut w,
        &hdr(
            types::SEND,
            3,
            json!({
                (fields::PRODUCER_ID): 1,
                (fields::SEQUENCE_ID): 1,
                (fields::PARTITION_KEY): "pk",
                (fields::PROPERTIES): { "tenant": "acme" }
            }),
        ),
        b"one",
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(&mut r).await.unwrap().header.type_,
        types::SEND_RECEIPT
    );

    let mut p0 = BTreeMap::new();
    p0.insert("i".into(), "0".into());
    let mut p1 = BTreeMap::new();
    p1.insert("i".into(), "1".into());
    let items = vec![
        BatchSendItem {
            sequence_id: 2,
            payload_len: 1,
            header: MessageHeader {
                partition_key: Some("a".into()),
                ordering_key: None,
                properties: p0,
                publish_time_ms: None,
            },
        },
        BatchSendItem {
            sequence_id: 3,
            payload_len: 1,
            header: MessageHeader {
                partition_key: Some("b".into()),
                ordering_key: Some("o".into()),
                properties: p1,
                publish_time_ms: None,
            },
        },
    ];
    write_frame(
        &mut w,
        &hdr(
            types::BATCH_SEND,
            4,
            json!({
                (fields::PRODUCER_ID): 1,
                (fields::MESSAGES): om_wire::batch_send_messages_json(&items),
            }),
        ),
        &pack_batch_payload(&[b"x", b"y"]),
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(&mut r).await.unwrap().header.type_,
        types::BATCH_SEND_RECEIPT
    );

    write_frame(
        &mut w,
        &hdr(
            types::SUBSCRIBE,
            5,
            json!({
                (fields::TOPIC): topic,
                (fields::SUBSCRIPTION): "s",
                (fields::MODE): "Exclusive",
                (fields::INITIAL_POSITION): "Earliest",
                (fields::CONSUMER_ID): 9
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_frame(&mut r).await.unwrap().header.type_,
        types::SUBSCRIBE_SUCCESS
    );

    write_frame(
        &mut w,
        &hdr(
            types::FLOW,
            6,
            json!({ (fields::CONSUMER_ID): 9, (fields::PERMITS): 8 }),
        ),
        &[],
    )
    .await
    .unwrap();

    let first_fr = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut r))
        .await
        .expect("message timeout")
        .unwrap();
    assert_eq!(first_fr.header.type_, types::MESSAGE);
    let first = MessageHeader::from_body(first_fr.header.body.as_ref().unwrap()).unwrap();
    assert_eq!(first.partition_key.as_deref(), Some("pk"));
    assert_eq!(
        first.properties.get("tenant").map(String::as_str),
        Some("acme")
    );
    assert_eq!(first_fr.payload.as_ref(), b"one");

    let packed_fr = tokio::time::timeout(Duration::from_secs(5), read_frame(&mut r))
        .await
        .expect("packed message timeout")
        .unwrap();
    assert_eq!(packed_fr.header.type_, types::MESSAGE);
    let n = packed_fr
        .header
        .body
        .as_ref()
        .and_then(|b| b.get(fields::NUM_MESSAGES))
        .and_then(|v| v.as_u64())
        .unwrap_or(0);
    assert_eq!(n, 2);
    let unpacked = unpack_stored_entry(packed_fr.payload.as_ref()).unwrap();
    assert_eq!(unpacked.len(), 2);
    assert_eq!(
        unpacked[0].header.properties.get("i").map(String::as_str),
        Some("0")
    );
    assert_eq!(unpacked[1].header.ordering_key.as_deref(), Some("o"));
    assert_eq!(unpacked[0].payload.as_ref(), b"x");
    assert_eq!(unpacked[1].payload.as_ref(), b"y");

    b.stop().await.unwrap();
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
