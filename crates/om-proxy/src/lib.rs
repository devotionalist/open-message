//! Proxy: client ingress, Lookup cache/singleflight, forward to topic Owner (design/14).
//! Data frames are forwarded as raw wire bytes (no re-encode).

use om_wire::{read_raw_frame, write_frame, write_raw, Header, RawFrame};
use parking_lot::Mutex as SyncMutex;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::net::tcp::OwnedWriteHalf;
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
        match g.get(topic) {
            Some((url, at)) if at.elapsed() < self.ttl => Some(url.clone()),
            Some(_) => {
                g.remove(topic);
                None
            }
            None => None,
        }
    }

    fn put(&self, topic: &str, url: &str) {
        self.entries
            .lock()
            .insert(topic.to_string(), (url.to_string(), Instant::now()));
    }

    fn invalidate_url(&self, url: &str) {
        self.entries.lock().retain(|_, (u, _)| u != url);
    }

    /// Returns `Ok(notify)` when this caller leads the lookup, `Err(notify)` when joining.
    fn begin_inflight(&self, topic: &str) -> Result<Arc<Notify>, Arc<Notify>> {
        let mut g = self.inflight.lock();
        if let Some(n) = g.get(topic) {
            Err(Arc::clone(n))
        } else {
            let n = Arc::new(Notify::new());
            g.insert(topic.to_string(), Arc::clone(&n));
            Ok(n)
        }
    }

    fn finish_inflight(&self, topic: &str) {
        if let Some(n) = self.inflight.lock().remove(topic) {
            n.notify_waiters();
        }
    }
}

type SharedWrite = Arc<Mutex<OwnedWriteHalf>>;
type OwnerConns = Arc<Mutex<HashMap<String, SharedWrite>>>;

#[derive(Default)]
struct SessionMaps {
    producers: HashMap<u64, String>,
    consumers: HashMap<u64, String>,
    topics: HashMap<String, String>,
}

impl SessionMaps {
    fn bind_topic(&mut self, topic: String, url: String, producer_id: Option<u64>, consumer_id: Option<u64>) {
        if let Some(pid) = producer_id.filter(|&id| id != 0) {
            self.producers.insert(pid, url.clone());
        }
        if let Some(cid) = consumer_id.filter(|&id| id != 0) {
            self.consumers.insert(cid, url.clone());
        }
        self.topics.insert(topic, url);
    }

    fn route_url(&self, by_id: Option<&String>, boot_addr: &str) -> String {
        by_id
            .cloned()
            .or_else(|| self.topics.values().next().cloned())
            .unwrap_or_else(|| boot_addr.to_string())
    }

    fn clear_url(&mut self, url: &str) {
        self.topics.retain(|_, u| u != url);
        self.producers.retain(|_, u| u != url);
        self.consumers.retain(|_, u| u != url);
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
                                let _ = c.set_nodelay(true);
                                let p2 = Arc::clone(&p);
                                tokio::spawn(async move {
                                    p2.active.fetch_add(1, Ordering::Relaxed);
                                    if let Err(e) = Proxy::serve_client(Arc::clone(&p2), c).await {
                                        tracing::debug!(error=%e, "client session ended");
                                    }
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

    async fn dial(&self, addr: &str) -> anyhow::Result<TcpStream> {
        let s = tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await??;
        let _ = s.set_nodelay(true);
        Ok(s)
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
            match self.dial(addr).await {
                Ok(s) => return Ok((s, addr.clone())),
                Err(e) => last = e,
            }
        }
        Err(last)
    }

    async fn serve_client(self: Arc<Self>, client: TcpStream) -> anyhow::Result<()> {
        let (bootstrap, boot_addr) = self.dial_bootstrap().await?;
        tracing::debug!(broker=%boot_addr, "client bootstrap");

        let (cr, cw) = client.into_split();
        let (br, bw) = bootstrap.into_split();
        let mut cr = BufReader::new(cr);
        let client_w: SharedWrite = Arc::new(Mutex::new(cw));
        let boot_w: SharedWrite = Arc::new(Mutex::new(bw));
        let mut boot_r = BufReader::new(br);

        let connect = read_raw_frame(&mut cr).await?;
        if connect.header.type_ != "Connect" {
            anyhow::bail!("first frame must be Connect");
        }
        let connect_body = connect.header.body.clone();
        write_locked(&boot_w, &connect.raw).await?;
        let connected = read_raw_frame(&mut boot_r).await?;
        write_locked(&client_w, &connected.raw).await?;
        if connected.header.broker_err.as_deref() == Some("AuthFailed") {
            anyhow::bail!("auth failed");
        }

        let owners: OwnerConns = Arc::new(Mutex::new(HashMap::new()));
        let maps: Arc<Mutex<SessionMaps>> = Arc::new(Mutex::new(SessionMaps::default()));

        {
            let cw = Arc::clone(&client_w);
            let proxy = Arc::clone(&self);
            tokio::spawn(async move {
                let mut r = boot_r;
                while let Ok(fr) = read_raw_frame(&mut r).await {
                    if fr.header.type_ == "LookupResponse" {
                        ingest_lookup(&proxy.lookup, &fr);
                    }
                    if write_locked(&cw, &fr.raw).await.is_err() {
                        break;
                    }
                }
            });
        }

        loop {
            let fr = read_raw_frame(&mut cr).await?;
            match fr.header.type_.as_str() {
                "Lookup" => self.handle_lookup(&fr, &boot_w, &client_w).await?,
                "Producer" => {
                    self.forward_bound(
                        &fr,
                        &connect_body,
                        &client_w,
                        &owners,
                        &maps,
                        Binding::Producer,
                    )
                    .await?;
                }
                "Subscribe" => {
                    self.forward_bound(
                        &fr,
                        &connect_body,
                        &client_w,
                        &owners,
                        &maps,
                        Binding::Consumer,
                    )
                    .await?;
                }
                "Send" => {
                    let pid = body_u64(&fr.header.body, "producerId").unwrap_or(0);
                    let url = {
                        let m = maps.lock().await;
                        m.route_url(m.producers.get(&pid), &boot_addr)
                    };
                    write_to_owner_or_boot(&owners, &boot_w, &url, &boot_addr, &fr.raw).await?;
                }
                "Flow" | "Ack" | "AckCumulative" => {
                    let cid = body_u64(&fr.header.body, "consumerId").unwrap_or(0);
                    let url = {
                        let m = maps.lock().await;
                        m.route_url(m.consumers.get(&cid), &boot_addr)
                    };
                    write_to_owner_or_boot(&owners, &boot_w, &url, &boot_addr, &fr.raw).await?;
                }
                _ => write_locked(&boot_w, &fr.raw).await?,
            }
        }
    }

    async fn forward_bound(
        self: &Arc<Self>,
        fr: &RawFrame,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
        binding: Binding,
    ) -> anyhow::Result<()> {
        let topic = body_str(&fr.header.body, "topic").unwrap_or_default();
        let url = self
            .ensure_owner(&topic, connect_body, client_w, owners, maps)
            .await?;
        {
            let mut m = maps.lock().await;
            match binding {
                Binding::Producer => {
                    m.bind_topic(topic, url.clone(), body_u64(&fr.header.body, "producerId"), None);
                }
                Binding::Consumer => {
                    m.bind_topic(topic, url.clone(), None, body_u64(&fr.header.body, "consumerId"));
                }
            }
        }
        forward_to(owners, &url, &fr.raw).await
    }

    async fn handle_lookup(
        &self,
        fr: &RawFrame,
        boot_w: &SharedWrite,
        client_w: &SharedWrite,
    ) -> anyhow::Result<()> {
        let topic = body_str(&fr.header.body, "topic").unwrap_or_default();
        if let Some(url) = self.lookup.get(&topic) {
            return reply_lookup(client_w, fr.header.request_id, &topic, &url).await;
        }

        match self.lookup.begin_inflight(&topic) {
            Ok(_) => {
                // Lead: forward Lookup to bootstrap; response path finishes inflight.
            }
            Err(waiter) => {
                waiter.notified().await;
                if let Some(url) = self.lookup.get(&topic) {
                    return reply_lookup(client_w, fr.header.request_id, &topic, &url).await;
                }
            }
        }
        write_locked(boot_w, &fr.raw).await
    }

    async fn ensure_owner(
        self: &Arc<Self>,
        topic: &str,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<String> {
        if let Some(url) = maps.lock().await.topics.get(topic).cloned() {
            if owners.lock().await.contains_key(&url) {
                return Ok(url);
            }
        }
        let url = self.lookup_owner(topic, connect_body).await?;
        self.open_owner_if_needed(&url, connect_body, client_w, owners, maps)
            .await?;
        maps.lock()
            .await
            .topics
            .insert(topic.to_string(), url.clone());
        Ok(url)
    }

    /// Short-lived bootstrap connection for Owner resolution (keeps client stream clean).
    async fn lookup_owner(
        &self,
        topic: &str,
        connect_body: &Option<Value>,
    ) -> anyhow::Result<String> {
        if let Some(url) = self.lookup.get(topic) {
            return Ok(url);
        }

        match self.lookup.begin_inflight(topic) {
            Ok(_) => {
                let result = self.fetch_owner(topic, connect_body).await;
                self.lookup.finish_inflight(topic);
                result
            }
            Err(waiter) => {
                let deadline = Instant::now() + Duration::from_secs(3);
                loop {
                    if let Some(url) = self.lookup.get(topic) {
                        return Ok(url);
                    }
                    if Instant::now() >= deadline {
                        anyhow::bail!("lookup wait timeout for {topic}");
                    }
                    tokio::select! {
                        _ = waiter.notified() => {}
                        _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                    }
                }
            }
        }
    }

    async fn fetch_owner(
        &self,
        topic: &str,
        connect_body: &Option<Value>,
    ) -> anyhow::Result<String> {
        let (stream, _) = self.dial_bootstrap().await?;
        let (r, mut w) = stream.into_split();
        let mut r = BufReader::new(r);
        write_frame(
            &mut w,
            &hdr(
                "Connect",
                1,
                Some(connect_body.clone().unwrap_or_else(|| {
                    json!({
                        "protocolVersion": 1,
                        "clientVersion": "om-proxy-lookup",
                    })
                })),
            ),
            &[],
        )
        .await?;
        let _ = read_raw_frame(&mut r).await?;
        write_frame(
            &mut w,
            &hdr("Lookup", 2, Some(json!({"topic": topic}))),
            &[],
        )
        .await?;
        let fr = read_raw_frame(&mut r).await?;
        if fr.header.type_ != "LookupResponse" {
            anyhow::bail!("expected LookupResponse, got {}", fr.header.type_);
        }
        ingest_lookup(&self.lookup, &fr);
        self.lookup
            .get(topic)
            .ok_or_else(|| anyhow::anyhow!("lookup returned empty brokerUrl for {topic}"))
    }

    async fn open_owner_if_needed(
        self: &Arc<Self>,
        url: &str,
        connect_body: &Option<Value>,
        client_w: &SharedWrite,
        owners: &OwnerConns,
        maps: &Arc<Mutex<SessionMaps>>,
    ) -> anyhow::Result<()> {
        if owners.lock().await.contains_key(url) {
            return Ok(());
        }
        let stream = self.dial(url).await?;
        let (r, w) = stream.into_split();
        let write = Arc::new(Mutex::new(w));
        let mut r = BufReader::new(r);
        {
            let mut wg = write.lock().await;
            write_frame(
                &mut *wg,
                &hdr(
                    "Connect",
                    1,
                    Some(connect_body.clone().unwrap_or_else(|| {
                        json!({
                            "protocolVersion": 1,
                            "clientVersion": "om-proxy",
                        })
                    })),
                ),
                &[],
            )
            .await?;
        }
        let connected = read_raw_frame(&mut r).await?;
        if connected.header.broker_err.as_deref() == Some("AuthFailed") {
            anyhow::bail!("owner auth failed");
        }

        let cw = Arc::clone(client_w);
        let url_owned = url.to_string();
        let owners_c = Arc::clone(owners);
        let maps_c = Arc::clone(maps);
        let proxy = Arc::clone(self);
        tokio::spawn(async move {
            let mut r = r;
            while let Ok(fr) = read_raw_frame(&mut r).await {
                match fr.header.type_.as_str() {
                    "ProducerSuccess" => {
                        if let Some(pid) = body_u64(&fr.header.body, "producerId") {
                            maps_c.lock().await.producers.insert(pid, url_owned.clone());
                        }
                    }
                    "SubscribeSuccess" => {
                        if let Some(cid) = body_u64(&fr.header.body, "consumerId") {
                            maps_c.lock().await.consumers.insert(cid, url_owned.clone());
                        }
                    }
                    _ => {}
                }
                if is_not_owner(&fr) {
                    proxy.lookup.invalidate_url(&url_owned);
                    maps_c.lock().await.clear_url(&url_owned);
                    owners_c.lock().await.remove(&url_owned);
                }
                if write_locked(&cw, &fr.raw).await.is_err() {
                    break;
                }
            }
            owners_c.lock().await.remove(&url_owned);
        });

        owners.lock().await.insert(url.to_string(), write);
        Ok(())
    }
}

enum Binding {
    Producer,
    Consumer,
}

async fn write_locked(w: &SharedWrite, raw: &[u8]) -> anyhow::Result<()> {
    let mut wg = w.lock().await;
    write_raw(&mut *wg, raw).await?;
    Ok(())
}

async fn write_to_owner_or_boot(
    owners: &OwnerConns,
    boot_w: &SharedWrite,
    url: &str,
    boot_addr: &str,
    raw: &[u8],
) -> anyhow::Result<()> {
    if url != boot_addr {
        if let Some(w) = owners.lock().await.get(url).cloned() {
            return write_locked(&w, raw).await;
        }
    }
    write_locked(boot_w, raw).await
}

async fn forward_to(owners: &OwnerConns, url: &str, raw: &[u8]) -> anyhow::Result<()> {
    let w = owners
        .lock()
        .await
        .get(url)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("missing owner conn {url}"))?;
    write_locked(&w, raw).await
}

fn ingest_lookup(cache: &LookupCache, fr: &RawFrame) {
    let topic = body_str(&fr.header.body, "topic").unwrap_or_default();
    if let Some(url) = body_str(&fr.header.body, "brokerUrl") {
        if !url.is_empty() {
            cache.put(&topic, &url);
        }
    }
    cache.finish_inflight(&topic);
}

fn is_not_owner(fr: &RawFrame) -> bool {
    fr.header.broker_err.as_deref() == Some("NotOwner")
        || body_str(&fr.header.body, "code").as_deref() == Some("NotOwner")
}

async fn reply_lookup(
    client_w: &SharedWrite,
    request_id: u64,
    topic: &str,
    url: &str,
) -> anyhow::Result<()> {
    let mut w = client_w.lock().await;
    write_frame(
        &mut *w,
        &hdr(
            "LookupResponse",
            request_id,
            Some(json!({"topic": topic, "brokerUrl": url})),
        ),
        &[],
    )
    .await?;
    Ok(())
}

fn hdr(type_: &str, request_id: u64, body: Option<Value>) -> Header {
    Header {
        type_: type_.into(),
        request_id,
        correlation: None,
        broker_err: None,
        body,
    }
}

fn body_str(body: &Option<Value>, key: &str) -> Option<String> {
    body.as_ref()
        .and_then(|b| b.get(key))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn body_u64(body: &Option<Value>, key: &str) -> Option<u64> {
    body.as_ref()
        .and_then(|b| b.get(key))
        .and_then(|v| v.as_u64())
}
