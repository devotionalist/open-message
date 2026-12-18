//! Logical Producer fan-out: key routes to distinct Owners (design/14 M2.1).

use om_proxy::{Config, Proxy};
use om_wire::{fields, read_raw_frame, types, write_frame, Header};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn logical_send_with_keys_hits_both_owners() {
    let hits0 = Arc::new(AtomicUsize::new(0));
    let hits1 = Arc::new(AtomicUsize::new(0));

    let owner0 = spawn_owner(Arc::clone(&hits0)).await;
    let owner1 = spawn_owner(Arc::clone(&hits1)).await;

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
            types::PRODUCER,
            2,
            json!({
                (fields::TOPIC): "public/default/demo",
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

    for (i, key) in ["a", "b", "c", "d", "e", "f", "g", "h"].iter().enumerate() {
        write_frame(
            &mut w,
            &hdr(
                types::SEND,
                10 + i as u64,
                json!({
                    (fields::PRODUCER_ID): 7,
                    (fields::SEQUENCE_ID): i as u64 + 1,
                    (fields::PARTITION_KEY): key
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
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    let h0 = hits0.load(Ordering::SeqCst);
    let h1 = hits1.load(Ordering::SeqCst);
    assert!(h0 >= 1, "owner0 sends={h0}");
    assert!(h1 >= 1, "owner1 sends={h1}");
    assert!(h0 + h1 >= 10, "total owner hits {h0}+{h1}");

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

async fn spawn_owner(hits: Arc<AtomicUsize>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((c, _)) = listener.accept().await {
            let hits = Arc::clone(&hits);
            tokio::spawn(async move {
                let (r, mut w) = c.into_split();
                let mut r = BufReader::new(r);
                while let Ok(fr) = read_raw_frame(&mut r).await {
                    match fr.header.type_.as_str() {
                        types::CONNECT => {
                            reply(&mut w, types::CONNECTED, fr.header.request_id, None).await;
                        }
                        types::PRODUCER => {
                            hits.fetch_add(1, Ordering::SeqCst);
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
                            hits.fetch_add(1, Ordering::SeqCst);
                            let seq = fr
                                .header
                                .body
                                .as_ref()
                                .and_then(|b| b.get(fields::SEQUENCE_ID))
                                .and_then(|v| v.as_u64())
                                .unwrap_or(1);
                            let pid = fr
                                .header
                                .body
                                .as_ref()
                                .and_then(|b| b.get(fields::PRODUCER_ID))
                                .and_then(|v| v.as_u64())
                                .unwrap_or(7);
                            reply(
                                &mut w,
                                types::SEND_RECEIPT,
                                fr.header.request_id,
                                Some(json!({
                                    (fields::PRODUCER_ID): pid,
                                    (fields::SEQUENCE_ID): seq,
                                    (fields::LEDGER_ID): 1,
                                    (fields::ENTRY_ID): 0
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

#[tokio::test]
async fn producer_hot_expands_when_admin_n_grows() {
    let hits0 = Arc::new(AtomicUsize::new(0));
    let hits1 = Arc::new(AtomicUsize::new(0));
    let owner0 = spawn_owner(Arc::clone(&hits0)).await;
    let owner1 = spawn_owner(Arc::clone(&hits1)).await;

    let admin_n = Arc::new(AtomicUsize::new(1));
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
            types::PRODUCER,
            2,
            json!({
                (fields::TOPIC): "public/default/grow",
                (fields::PRODUCER_NAME): "p",
                (fields::PRODUCER_ID): 9,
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

    // Only partition-0 open so far.
    write_frame(
        &mut w,
        &hdr(
            types::SEND,
            3,
            json!({
                (fields::PRODUCER_ID): 9,
                (fields::SEQUENCE_ID): 1,
                (fields::PARTITION_KEY): "only0"
            }),
        ),
        b"a",
    )
    .await
    .unwrap();
    assert_eq!(
        read_raw_frame(&mut r).await.unwrap().header.type_,
        types::SEND_RECEIPT
    );
    assert!(hits0.load(Ordering::SeqCst) >= 1);
    let before1 = hits1.load(Ordering::SeqCst);

    // Ops increases N; next Send must hot-expand without recreating Producer.
    admin_n.store(2, Ordering::SeqCst);
    proxy.invalidate_partition_n_cache();

    for (i, key) in ["x", "y", "z", "w", "v", "u", "t", "s"].iter().enumerate() {
        write_frame(
            &mut w,
            &hdr(
                types::SEND,
                20 + i as u64,
                json!({
                    (fields::PRODUCER_ID): 9,
                    (fields::SEQUENCE_ID): i as u64 + 2,
                    (fields::PARTITION_KEY): key
                }),
            ),
            b"b",
        )
        .await
        .unwrap();
        assert_eq!(
            read_raw_frame(&mut r).await.unwrap().header.type_,
            types::SEND_RECEIPT
        );
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        hits1.load(Ordering::SeqCst) > before1,
        "owner1 should receive traffic after hot-expand, before={before1} after={}",
        hits1.load(Ordering::SeqCst)
    );

    proxy.stop().await;
}
