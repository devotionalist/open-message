//! Proxy must copy Send / BatchSend message headers to the Owner (design 21 §4.2.1).

use om_proxy::{Config, Proxy};
use om_wire::{
    fields, pack_batch_payload, read_raw_frame, types, write_frame, BatchSendItem, Header,
    MessageHeader,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn proxy_forwards_send_and_batch_headers() {
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let owner_addr = spawn_owner(Arc::clone(&captured)).await;
    let bootstrap = spawn_bootstrap(owner_addr).await;

    let proxy = Proxy::new(Config {
        listen_addr: "127.0.0.1:0".into(),
        brokers: vec![bootstrap],
        shutdown_grace: Duration::from_millis(200),
        lookup_ttl: Duration::from_secs(30),
        broker_refresh: Duration::ZERO,
        ..Config::default()
    });
    proxy.clone().start().await.unwrap();
    let proxy_addr = proxy.listen_addr().unwrap();

    let stream = TcpStream::connect(&proxy_addr).await.unwrap();
    let (r, mut w) = stream.into_split();
    let mut r = BufReader::new(r);

    write_frame(
        &mut w,
        &hdr(
            types::CONNECT,
            1,
            json!({
                (fields::PROTOCOL_VERSION): 1,
                (fields::CLIENT_VERSION): "t"
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_raw_frame(&mut r).await.unwrap().header.type_,
        types::CONNECTED
    );

    write_frame(
        &mut w,
        &hdr(
            types::PRODUCER,
            2,
            json!({
                (fields::TOPIC): "public/default/hdr",
                (fields::PRODUCER_NAME): "p",
                (fields::PRODUCER_ID): 7,
                (fields::ENABLE_IDEMPOTENCY): false
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_raw_frame(&mut r).await.unwrap().header.type_,
        types::PRODUCER_SUCCESS
    );

    write_frame(
        &mut w,
        &hdr(
            types::SEND,
            3,
            json!({
                (fields::PRODUCER_ID): 7,
                (fields::SEQUENCE_ID): 1,
                (fields::PARTITION_KEY): "user-1",
                (fields::ORDERING_KEY): "ord-1",
                (fields::PROPERTIES): { "tenant": "acme", "om.traceparent": "00-abc" }
            }),
        ),
        b"hi",
    )
    .await
    .unwrap();
    assert_eq!(
        read_raw_frame(&mut r).await.unwrap().header.type_,
        types::SEND_RECEIPT
    );

    let mut props = BTreeMap::new();
    props.insert("k".into(), "v".into());
    let items = vec![
        BatchSendItem {
            sequence_id: 2,
            payload_len: 1,
            header: MessageHeader {
                partition_key: Some("user-1".into()),
                ordering_key: None,
                properties: props.clone(),
                publish_time_ms: None,
            },
        },
        BatchSendItem {
            sequence_id: 3,
            payload_len: 1,
            header: MessageHeader {
                partition_key: Some("user-1".into()),
                ordering_key: Some("ord-2".into()),
                properties: props,
                publish_time_ms: None,
            },
        },
    ];
    let packed = pack_batch_payload(&[b"a", b"b"]);
    write_frame(
        &mut w,
        &hdr(
            types::BATCH_SEND,
            4,
            json!({
                (fields::PRODUCER_ID): 7,
                (fields::MESSAGES): om_wire::batch_send_messages_json(&items),
            }),
        ),
        &packed,
    )
    .await
    .unwrap();
    assert_eq!(
        read_raw_frame(&mut r).await.unwrap().header.type_,
        types::BATCH_SEND_RECEIPT
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    let got = captured.lock().unwrap().clone();
    assert!(
        got.iter().any(|b| {
            b.get(fields::PROPERTIES)
                .and_then(|p| p.get("tenant"))
                .and_then(|v| v.as_str())
                == Some("acme")
                && b.get(fields::PARTITION_KEY).and_then(|v| v.as_str()) == Some("user-1")
                && b.get(fields::ORDERING_KEY).and_then(|v| v.as_str()) == Some("ord-1")
        }),
        "owner Send body missing header: {got:?}"
    );
    assert!(
        got.iter().any(|b| {
            b.get(fields::MESSAGES)
                .and_then(|m| m.as_array())
                .map(|arr| {
                    arr.len() == 2
                        && arr[0]
                            .get(fields::PROPERTIES)
                            .and_then(|p| p.get("k"))
                            .and_then(|v| v.as_str())
                            == Some("v")
                        && arr[1].get(fields::ORDERING_KEY).and_then(|v| v.as_str())
                            == Some("ord-2")
                })
                .unwrap_or(false)
        }),
        "owner BatchSend messages missing per-item headers: {got:?}"
    );

    proxy.stop().await;
}

fn hdr(type_: &str, request_id: u64, body: Value) -> Header {
    Header {
        type_: type_.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body: Some(body),
    }
}

async fn reply(w: &mut OwnedWriteHalf, type_: &str, request_id: u64, body: Option<Value>) {
    let _ = write_frame(
        w,
        &Header {
            type_: type_.into(),
            request_id,
            correlation: None,
            broker_err: None,
            body,
        },
        &[],
    )
    .await;
}

async fn spawn_owner(captured: Arc<Mutex<Vec<Value>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((c, _)) = listener.accept().await {
            let captured = Arc::clone(&captured);
            tokio::spawn(async move {
                let (r, mut w) = c.into_split();
                let mut r = BufReader::new(r);
                while let Ok(fr) = read_raw_frame(&mut r).await {
                    match fr.header.type_.as_str() {
                        types::CONNECT => {
                            reply(&mut w, types::CONNECTED, fr.header.request_id, None).await;
                        }
                        types::PRODUCER => {
                            let pid = fr
                                .header
                                .body
                                .as_ref()
                                .and_then(|b| b.get(fields::PRODUCER_ID))
                                .and_then(|v| v.as_u64())
                                .unwrap_or(1);
                            reply(
                                &mut w,
                                types::PRODUCER_SUCCESS,
                                fr.header.request_id,
                                Some(json!({
                                    (fields::PRODUCER_ID): pid,
                                    (fields::PRODUCER_NAME): "p"
                                })),
                            )
                            .await;
                        }
                        types::SEND => {
                            if let Some(b) = fr.header.body.clone() {
                                captured.lock().unwrap().push(b);
                            }
                            reply(
                                &mut w,
                                types::SEND_RECEIPT,
                                fr.header.request_id,
                                Some(json!({
                                    (fields::PRODUCER_ID): 7,
                                    (fields::SEQUENCE_ID): 1,
                                    (fields::LEDGER_ID): 1,
                                    (fields::ENTRY_ID): 0
                                })),
                            )
                            .await;
                        }
                        types::BATCH_SEND => {
                            if let Some(b) = fr.header.body.clone() {
                                captured.lock().unwrap().push(b);
                            }
                            reply(
                                &mut w,
                                types::BATCH_SEND_RECEIPT,
                                fr.header.request_id,
                                Some(json!({
                                    (fields::PRODUCER_ID): 7,
                                    (fields::RESULTS): [{
                                        (fields::SEQUENCE_ID): 2,
                                        (fields::LEDGER_ID): 1,
                                        (fields::ENTRY_ID): 1,
                                        (fields::BATCH_INDEX): 0
                                    }, {
                                        (fields::SEQUENCE_ID): 3,
                                        (fields::LEDGER_ID): 1,
                                        (fields::ENTRY_ID): 1,
                                        (fields::BATCH_INDEX): 1
                                    }]
                                })),
                            )
                            .await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    addr
}

async fn spawn_bootstrap(owner_url: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((c, _)) = listener.accept().await {
            let owner_url = owner_url.clone();
            tokio::spawn(async move {
                let (r, mut w) = c.into_split();
                let mut r = BufReader::new(r);
                while let Ok(fr) = read_raw_frame(&mut r).await {
                    match fr.header.type_.as_str() {
                        types::CONNECT => {
                            reply(&mut w, types::CONNECTED, fr.header.request_id, None).await;
                        }
                        types::LOOKUP => {
                            let topic = fr
                                .header
                                .body
                                .as_ref()
                                .and_then(|b| b.get(fields::TOPIC))
                                .and_then(|v| v.as_str())
                                .unwrap_or("");
                            reply(
                                &mut w,
                                types::LOOKUP_RESPONSE,
                                fr.header.request_id,
                                Some(json!({
                                    (fields::TOPIC): topic,
                                    (fields::BROKER_URL): owner_url
                                })),
                            )
                            .await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    addr
}
