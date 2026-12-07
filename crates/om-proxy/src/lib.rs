//! Proxy: accept clients, bootstrap to a broker, pipe OM frames.
//! Intercepts Lookup for a short TTL cache + singleflight (design/30).

use om_wire::{read_frame, write_frame, Header};
use parking_lot::Mutex as SyncMutex;
use serde_json::json;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex, Notify};

#[derive(Clone, Debug)]
pub struct Config {
    pub listen_addr: String,
    pub brokers: Vec<String>,
    pub shutdown_grace: Duration,
    pub lookup_ttl: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:6650".into(),
            brokers: vec!["127.0.0.1:6651".into()],
            shutdown_grace: Duration::from_secs(15),
            lookup_ttl: Duration::from_secs(2),
        }
    }
}

struct LookupCache {
    ttl: Duration,
    entries: SyncMutex<HashMap<String, (String, Instant)>>,
    inflight: SyncMutex<HashMap<String, Arc<Notify>>>,
}

impl LookupCache {
    fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            entries: SyncMutex::new(HashMap::new()),
            inflight: SyncMutex::new(HashMap::new()),
        }
    }

    fn get(&self, topic: &str) -> Option<String> {
        let mut g = self.entries.lock();
        if let Some((url, at)) = g.get(topic) {
            if at.elapsed() < self.ttl {
                return Some(url.clone());
            }
            g.remove(topic);
        }
        None
    }

    fn put(&self, topic: &str, url: &str) {
        self.entries
            .lock()
            .insert(topic.to_string(), (url.to_string(), Instant::now()));
    }
}

pub struct Proxy {
    cfg: Config,
    stopping: AtomicBool,
    active: AtomicUsize,
    drained: Notify,
    stop_tx: SyncMutex<Option<oneshot::Sender<()>>>,
    bound: SyncMutex<Option<String>>,
    lookup: LookupCache,
}

impl Proxy {
    pub fn new(cfg: Config) -> Arc<Self> {
        let ttl = cfg.lookup_ttl;
        Arc::new(Self {
            cfg,
            stopping: AtomicBool::new(false),
            active: AtomicUsize::new(0),
            drained: Notify::new(),
            stop_tx: SyncMutex::new(None),
            bound: SyncMutex::new(None),
            lookup: LookupCache::new(ttl),
        })
    }

    pub fn listen_addr(&self) -> Option<String> {
        self.bound.lock().clone()
    }

    pub async fn start(self: Arc<Self>) -> anyhow::Result<()> {
        let listener = TcpListener::bind(&self.cfg.listen_addr).await?;
        let addr = listener.local_addr()?.to_string();
        *self.bound.lock() = Some(addr.clone());
        tracing::info!(%addr, brokers=?self.cfg.brokers, "proxy started");

        let (tx, mut rx) = oneshot::channel();
        *self.stop_tx.lock() = Some(tx);

        let p = Arc::clone(&self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    acc = listener.accept() => {
                        match acc {
                            Ok((c, _)) => {
                                if p.stopping.load(Ordering::Relaxed) {
                                    drop(c);
                                    continue;
                                }
                                let p2 = Arc::clone(&p);
                                tokio::spawn(async move {
                                    p2.active.fetch_add(1, Ordering::Relaxed);
                                    let _ = Proxy::serve_client(Arc::clone(&p2), c).await;
                                    if p2.active.fetch_sub(1, Ordering::Relaxed) == 1 {
                                        p2.drained.notify_waiters();
                                    }
                                });
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        });
        Ok(())
    }

    pub async fn stop(&self) {
        self.stopping.store(true, Ordering::Relaxed);
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(());
        }
        if let Some(addr) = self.bound.lock().clone() {
            let _ = TcpStream::connect(addr).await;
        }
        if self.active.load(Ordering::Relaxed) == 0 {
            return;
        }
        tokio::select! {
            _ = self.drained.notified() => {}
            _ = tokio::time::sleep(self.cfg.shutdown_grace) => {
                tracing::warn!("proxy stop grace elapsed");
            }
        }
    }

    async fn dial_bootstrap(&self) -> anyhow::Result<(TcpStream, String)> {
        let n = self.cfg.brokers.len();
        let start = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as usize)
            % n.max(1);
        let mut last = anyhow::anyhow!("no brokers");
        for i in 0..n {
            let addr = &self.cfg.brokers[(start + i) % n];
            match tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
                Ok(Ok(s)) => return Ok((s, addr.clone())),
                Ok(Err(e)) => last = e.into(),
                Err(e) => last = e.into(),
            }
        }
        Err(last)
    }

    async fn serve_client(self: Arc<Self>, client: TcpStream) -> anyhow::Result<()> {
        let (upstream, addr) = self.dial_bootstrap().await?;
        tracing::debug!(broker=%addr, "client bound");
        let (cr, cw) = client.into_split();
        let (ur, mut uw) = upstream.into_split();
        let mut cr = BufReader::new(cr);
        let mut ur = BufReader::new(ur);
        let cw = Arc::new(Mutex::new(cw));
        let lookup = Arc::new(LookupCache {
            ttl: self.lookup.ttl,
            entries: SyncMutex::new(HashMap::new()),
            // share process-wide cache via self.lookup instead
            inflight: SyncMutex::new(HashMap::new()),
        });
        let _ = lookup; // use self.lookup
        let cache = &self.lookup;

        let cw_c2u = Arc::clone(&cw);
        let c2u = async {
            loop {
                let fr = read_frame(&mut cr).await?;
                if fr.header.type_ == "Lookup" {
                    let topic = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get("topic"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    if let Some(url) = cache.get(&topic) {
                        let mut w = cw_c2u.lock().await;
                        write_frame(
                            &mut *w,
                            &Header {
                                type_: "LookupResponse".into(),
                                request_id: fr.header.request_id,
                                correlation: None,
                                broker_err: None,
                                body: Some(json!({"topic": topic, "brokerUrl": url})),
                            },
                            &[],
                        )
                        .await?;
                        continue;
                    }
                    let waiter = {
                        let mut g = cache.inflight.lock();
                        if let Some(n) = g.get(&topic) {
                            Some(Arc::clone(n))
                        } else {
                            g.insert(topic.clone(), Arc::new(Notify::new()));
                            None
                        }
                    };
                    if let Some(n) = waiter {
                        n.notified().await;
                        if let Some(url) = cache.get(&topic) {
                            let mut w = cw_c2u.lock().await;
                            write_frame(
                                &mut *w,
                                &Header {
                                    type_: "LookupResponse".into(),
                                    request_id: fr.header.request_id,
                                    correlation: None,
                                    broker_err: None,
                                    body: Some(json!({"topic": topic, "brokerUrl": url})),
                                },
                                &[],
                            )
                            .await?;
                            continue;
                        }
                    }
                }
                write_frame(&mut uw, &fr.header, &fr.payload).await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };

        let cw_u2c = Arc::clone(&cw);
        let u2c = async {
            loop {
                let fr = read_frame(&mut ur).await?;
                if fr.header.type_ == "LookupResponse" {
                    if let Some(topic) = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get("topic"))
                        .and_then(|v| v.as_str())
                    {
                        if let Some(url) = fr
                            .header
                            .body
                            .as_ref()
                            .and_then(|b| b.get("brokerUrl"))
                            .and_then(|v| v.as_str())
                        {
                            cache.put(topic, url);
                        }
                        if let Some(n) = cache.inflight.lock().remove(topic) {
                            n.notify_waiters();
                        }
                    }
                }
                let mut w = cw_u2c.lock().await;
                write_frame(&mut *w, &fr.header, &fr.payload).await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };

        tokio::select! {
            r = c2u => r,
            r = u2c => r,
        }
    }
}
