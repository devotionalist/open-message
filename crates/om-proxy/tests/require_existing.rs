//! Proxy must forward Producer / Subscribe `requireExisting` and surface `TopicNotFound`.

use om_proxy::{Config, Proxy};
use om_wire::{err, fields, initial_position, modes, read_raw_frame, types, write_frame, Header};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::BufReader;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn proxy_forwards_require_existing_and_topic_not_found() {
    let captured = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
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
            types::SUBSCRIBE,
            2,
            json!({
                (fields::TOPIC): "public/default/dlq-missing",
                (fields::SUBSCRIPTION): "dlq-sub",
                (fields::MODE): modes::EXCLUSIVE,
                (fields::INITIAL_POSITION): initial_position::EARLIEST,
                (fields::CONSUMER_ID): 3,
                (fields::REQUIRE_EXISTING): true
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    let sub = read_raw_frame(&mut r).await.unwrap();
    assert_eq!(sub.header.type_, types::SUBSCRIBE_SUCCESS);
    assert_eq!(sub.header.broker_err.as_deref(), Some(err::TOPIC_NOT_FOUND));

    write_frame(
        &mut w,
        &hdr(
            types::PRODUCER,
            3,
            json!({
                (fields::TOPIC): "public/default/dlq-missing",
                (fields::PRODUCER_NAME): "dlq-p",
                (fields::PRODUCER_ID): 7,
                (fields::ENABLE_IDEMPOTENCY): false,
                (fields::REQUIRE_EXISTING): true
            }),
        ),
        &[],
    )
    .await
    .unwrap();
    let prod = read_raw_frame(&mut r).await.unwrap();
    assert_eq!(prod.header.type_, types::PRODUCER_SUCCESS);
    assert_eq!(
        prod.header.broker_err.as_deref(),
        Some(err::TOPIC_NOT_FOUND)
    );

    let got = captured.lock().unwrap().clone();
    assert!(
        owner_saw_require_existing(&got, types::SUBSCRIBE),
        "owner Subscribe missing requireExisting: {got:?}"
    );
    assert!(
        owner_saw_require_existing(&got, types::PRODUCER),
        "owner Producer missing requireExisting: {got:?}"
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

/// True when the stub Owner captured `type_` with `requireExisting` on a `-partition-0` topic.
fn owner_saw_require_existing(got: &[(String, Value)], type_: &str) -> bool {
    got.iter().any(|(t, body)| {
        t == type_
            && body.get(fields::REQUIRE_EXISTING).and_then(|v| v.as_bool()) == Some(true)
            && body
                .get(fields::TOPIC)
                .and_then(|v| v.as_str())
                .is_some_and(|s| s.ends_with("-partition-0"))
    })
}

async fn reply(
    w: &mut OwnedWriteHalf,
    type_: &str,
    request_id: u64,
    broker_err: Option<&str>,
    body: Option<Value>,
) {
    let _ = write_frame(
        w,
        &Header {
            type_: type_.into(),
            request_id,
            correlation: None,
            broker_err: broker_err.map(|s| s.into()),
            body,
        },
        &[],
    )
    .await;
}

fn capture_body(captured: &Mutex<Vec<(String, Value)>>, type_: &str, body: Option<Value>) {
    if let Some(b) = body {
        captured.lock().unwrap().push((type_.into(), b));
    }
}

async fn spawn_owner(captured: Arc<Mutex<Vec<(String, Value)>>>) -> String {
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
                            reply(&mut w, types::CONNECTED, fr.header.request_id, None, None).await;
                        }
                        types::SUBSCRIBE => {
                            capture_body(&captured, types::SUBSCRIBE, fr.header.body);
                            reply(
                                &mut w,
                                types::SUBSCRIBE_SUCCESS,
                                fr.header.request_id,
                                Some(err::TOPIC_NOT_FOUND),
                                None,
                            )
                            .await;
                        }
                        types::PRODUCER => {
                            capture_body(&captured, types::PRODUCER, fr.header.body);
                            reply(
                                &mut w,
                                types::PRODUCER_SUCCESS,
                                fr.header.request_id,
                                Some(err::TOPIC_NOT_FOUND),
                                None,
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
                            reply(&mut w, types::CONNECTED, fr.header.request_id, None, None).await;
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
                                None,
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
