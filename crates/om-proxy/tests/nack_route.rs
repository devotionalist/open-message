//! Logical consumer Ack/Nack must reach the partition Owner that delivered the ledger.

use om_proxy::{Config, Proxy};
use om_wire::{fields, modes, read_raw_frame, types, write_frame, Header};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

#[tokio::test]
async fn logical_nack_and_individual_ack_hit_delivering_owner() {
    let nack0 = Arc::new(AtomicUsize::new(0));
    let nack1 = Arc::new(AtomicUsize::new(0));
    let ack0 = Arc::new(AtomicUsize::new(0));
    let ack1 = Arc::new(AtomicUsize::new(0));
    let last_nack_cid0 = Arc::new(Mutex::new(0u64));
    let last_nack_cid1 = Arc::new(Mutex::new(0u64));

    let owner0 = spawn_consume_owner(
        10,
        Arc::clone(&nack0),
        Arc::clone(&ack0),
        Arc::clone(&last_nack_cid0),
    )
    .await;
    let owner1 = spawn_consume_owner(
        20,
        Arc::clone(&nack1),
        Arc::clone(&ack1),
        Arc::clone(&last_nack_cid1),
    )
    .await;

    let admin_n = Arc::new(AtomicUsize::new(2));
    let admin_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_port = admin_listener.local_addr().unwrap().port();
    {
        let admin_n = Arc::clone(&admin_n);
        tokio::spawn(async move {
            serve_partitions_admin(admin_listener, admin_n).await;
        });
    }

    let bootstrap = spawn_bootstrap_partitioned(owner0, owner1).await;
    let proxy = Proxy::new(Config {
        listen_addr: "127.0.0.1:0".into(),
        brokers: vec![bootstrap],
        shutdown_grace: Duration::from_millis(300),
        lookup_ttl: Duration::from_secs(60),
        broker_refresh: Duration::ZERO,
        admin_port,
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
            types::SUBSCRIBE,
            2,
            json!({
                (fields::TOPIC): "public/default/demo",
                (fields::SUBSCRIPTION): "s",
                (fields::CONSUMER_ID): 7,
                (fields::MODE): modes::SHARED
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        read_raw_frame(&mut r).await.unwrap().header.type_,
        types::SUBSCRIBE_SUCCESS
    );

    write_frame(
        &mut w,
        &hdr(
            types::FLOW,
            3,
            json!({
                (fields::CONSUMER_ID): 7,
                (fields::PERMITS): 2
            }),
        ),
        &[],
    )
    .await
    .unwrap();

    let mut saw = Vec::new();
    for _ in 0..2 {
        let msg = tokio::time::timeout(Duration::from_secs(2), read_raw_frame(&mut r))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.header.type_, types::MESSAGE);
        let lid = msg
            .header
            .body
            .as_ref()
            .and_then(|b| b.get(fields::LEDGER_ID))
            .and_then(|v| v.as_u64())
            .unwrap();
        let eid = msg
            .header
            .body
            .as_ref()
            .and_then(|b| b.get(fields::ENTRY_ID))
            .and_then(|v| v.as_u64())
            .unwrap();
        assert_eq!(
            msg.header
                .body
                .as_ref()
                .and_then(|b| b.get(fields::CONSUMER_ID))
                .and_then(|v| v.as_u64()),
            Some(7)
        );
        saw.push((lid, eid));
    }
    saw.sort();
    assert_eq!(saw, vec![(10, 0), (20, 0)]);

    write_frame(
        &mut w,
        &hdr(
            types::NACK,
            4,
            json!({
                (fields::CONSUMER_ID): 7,
                (fields::LEDGER_ID): 10,
                (fields::ENTRY_ID): 0
            }),
        ),
        &[],
    )
    .await
    .unwrap();

    write_frame(
        &mut w,
        &hdr(
            types::ACK,
            5,
            json!({
                (fields::CONSUMER_ID): 7,
                (fields::INDIVIDUAL): [
                    { (fields::LEDGER_ID): 20, (fields::ENTRY_ID): 0 }
                ]
            }),
        ),
        &[],
    )
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(nack0.load(Ordering::SeqCst), 1, "nack for ledger 10");
    assert_eq!(nack1.load(Ordering::SeqCst), 0, "nack must not hit owner1");
    assert_eq!(
        ack0.load(Ordering::SeqCst),
        0,
        "individual ack for ledger 20"
    );
    assert_eq!(
        ack1.load(Ordering::SeqCst),
        1,
        "individual ack must hit owner1"
    );
    assert_ne!(
        *last_nack_cid0.lock().await,
        7,
        "proxy must rewrite consumerId"
    );
    assert_eq!(*last_nack_cid1.lock().await, 0);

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

/// Fake Owner: SubscribeSuccess, then on Flow push one Message with `ledger_id`.
async fn spawn_consume_owner(
    ledger_id: u64,
    nacks: Arc<AtomicUsize>,
    acks: Arc<AtomicUsize>,
    last_nack_cid: Arc<Mutex<u64>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let (c, _) = match listener.accept().await {
                Ok(v) => v,
                Err(_) => break,
            };
            let nacks = Arc::clone(&nacks);
            let acks = Arc::clone(&acks);
            let last_nack_cid = Arc::clone(&last_nack_cid);
            tokio::spawn(async move {
                let (r, w) = c.into_split();
                let mut r = BufReader::new(r);
                let w = Arc::new(Mutex::new(w));
                while let Ok(fr) = read_raw_frame(&mut r).await {
                    match fr.header.type_.as_str() {
                        types::CONNECT => {
                            let mut ww = w.lock().await;
                            reply(&mut ww, types::CONNECTED, fr.header.request_id, None).await;
                        }
                        types::SUBSCRIBE => {
                            let cid = fr
                                .header
                                .body
                                .as_ref()
                                .and_then(|b| b.get(fields::CONSUMER_ID))
                                .and_then(|v| v.as_u64())
                                .unwrap_or(1);
                            let mut ww = w.lock().await;
                            reply(
                                &mut ww,
                                types::SUBSCRIBE_SUCCESS,
                                fr.header.request_id,
                                Some(json!({ (fields::CONSUMER_ID): cid })),
                            )
                            .await;
                        }
                        types::FLOW => {
                            let cid = fr
                                .header
                                .body
                                .as_ref()
                                .and_then(|b| b.get(fields::CONSUMER_ID))
                                .and_then(|v| v.as_u64())
                                .unwrap_or(1);
                            let mut ww = w.lock().await;
                            let _ = write_frame(
                                &mut *ww,
                                &Header {
                                    type_: types::MESSAGE.into(),
                                    request_id: 0,
                                    correlation: None,
                                    broker_err: None,
                                    body: Some(json!({
                                        (fields::CONSUMER_ID): cid,
                                        (fields::LEDGER_ID): ledger_id,
                                        (fields::ENTRY_ID): 0
                                    })),
                                },
                                b"m",
                            )
                            .await;
                        }
                        types::NACK => {
                            nacks.fetch_add(1, Ordering::SeqCst);
                            if let Some(cid) = fr
                                .header
                                .body
                                .as_ref()
                                .and_then(|b| b.get(fields::CONSUMER_ID))
                                .and_then(|v| v.as_u64())
                            {
                                *last_nack_cid.lock().await = cid;
                            }
                        }
                        types::ACK => {
                            acks.fetch_add(1, Ordering::SeqCst);
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    addr
}

/// Bootstrap Lookup: `…-partition-0` → owner0, `…-partition-1` → owner1.
async fn spawn_bootstrap_partitioned(owner0: String, owner1: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((c, _)) = listener.accept().await {
            let owner0 = owner0.clone();
            let owner1 = owner1.clone();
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
                            let url = if topic.ends_with("-partition-1") {
                                owner1.clone()
                            } else {
                                owner0.clone()
                            };
                            reply(
                                &mut w,
                                types::LOOKUP_RESPONSE,
                                fr.header.request_id,
                                Some(json!({
                                    (fields::TOPIC): topic,
                                    (fields::BROKER_URL): url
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

async fn serve_partitions_admin(listener: TcpListener, n: Arc<AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    while let Ok((mut c, _)) = listener.accept().await {
        let n = Arc::clone(&n);
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            let _ = c.read(&mut buf).await;
            let cur = n.load(Ordering::SeqCst).max(1);
            let body = format!(r#"{{"partitions":{cur}}}"#);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = c.write_all(resp.as_bytes()).await;
        });
    }
}
