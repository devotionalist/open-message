use crate::admin::serve_admin;
use crate::cursor_flush::CursorFlusher;
use crate::dispatcher::{ConsumerState, Delivered, Dispatcher};
use crate::loadmgr::LoadManager;
use crate::managed::ManagedLedger;
use crate::quota::{allow_scale_in, Limiter, Policy};
use crate::topic::TopicName;
use crate::{BrokerDeps, Config};
use om_metadata::{BrokerNode, Position, Store};
use om_ol::OlClient;
use om_wire::{read_frame, write_frame, Frame, Header};
use parking_lot::Mutex;
use serde_json::json;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};

struct OwnedBundle {
    namespace: String,
    bundle_id: String,
    epoch: u64,
}

struct TopicRuntime {
    name: TopicName,
    ml: Arc<ManagedLedger>,
    disp: Arc<Dispatcher>,
    bundle: String,
    epoch: u64,
}

struct Dedup {
    seq: u64,
    ledger_id: u64,
    entry_id: u64,
}

pub struct Broker {
    cfg: Config,
    meta: Arc<Store>,
    ol: Arc<dyn OlClient>,
    status: Mutex<String>,
    owned: Mutex<HashMap<String, OwnedBundle>>,
    topics: Mutex<HashMap<String, Arc<TopicRuntime>>>,
    seq_dedup: Mutex<HashMap<String, Dedup>>,
    accepting: AtomicBool,
    inflight: AtomicI64,
    produce_ok: AtomicU64,
    produce_err: AtomicU64,
    not_owner: AtomicU64,
    idempotent_hit: AtomicU64,
    orphan_marked: AtomicU64,
    stop_tx: Mutex<Option<oneshot::Sender<()>>>,
    quota: Limiter,
    load: LoadManager,
    flush: Arc<CursorFlusher>,
}

impl Broker {
    pub fn new(cfg: Config, deps: BrokerDeps) -> Arc<Self> {
        let flush = CursorFlusher::new(Arc::clone(&deps.meta));
        Arc::new(Self {
            cfg,
            meta: deps.meta,
            ol: deps.ol,
            status: Mutex::new("Serving".into()),
            owned: Mutex::new(HashMap::new()),
            topics: Mutex::new(HashMap::new()),
            seq_dedup: Mutex::new(HashMap::new()),
            accepting: AtomicBool::new(true),
            inflight: AtomicI64::new(0),
            produce_ok: AtomicU64::new(0),
            produce_err: AtomicU64::new(0),
            not_owner: AtomicU64::new(0),
            idempotent_hit: AtomicU64::new(0),
            orphan_marked: AtomicU64::new(0),
            stop_tx: Mutex::new(None),
            quota: Limiter::new(),
            load: LoadManager::new(100),
            flush,
        })
    }

    pub fn cfg(&self) -> &Config {
        &self.cfg
    }

    pub async fn start(self: &Arc<Self>) -> anyhow::Result<()> {
        self.meta
            .put_node(
                &self.cfg.broker_id,
                &BrokerNode {
                    addr: self.cfg.advertise.clone(),
                    status: "Serving".into(),
                    last_heartbeat_at: self.meta.clock.now_unix_milli(),
                    ..Default::default()
                },
            )
            .await?;

        let listener = TcpListener::bind(&self.cfg.listen_addr).await?;
        let local: SocketAddr = listener.local_addr()?;
        tracing::info!(%local, id=%self.cfg.broker_id, "broker listening");

        let (tx, mut rx) = oneshot::channel();
        *self.stop_tx.lock() = Some(tx);

        let b = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    acc = listener.accept() => {
                        match acc {
                            Ok((stream, _)) => {
                                if !b.accepting.load(Ordering::Relaxed) {
                                    drop(stream);
                                    continue;
                                }
                                let b2 = Arc::clone(&b);
                                tokio::spawn(async move {
                                    if let Err(e) = b2.serve_conn(stream).await {
                                        tracing::debug!(error=%e, "conn ended");
                                    }
                                });
                            }
                            Err(e) => {
                                tracing::warn!(error=%e, "accept");
                                break;
                            }
                        }
                    }
                }
            }
        });

        let b = Arc::clone(self);
        tokio::spawn(async move { b.renew_loop().await });

        if !self.cfg.admin_addr.is_empty() {
            let b = Arc::clone(self);
            let addr = self.cfg.admin_addr.clone();
            tokio::spawn(async move {
                if let Err(e) = serve_admin(b, &addr).await {
                    tracing::warn!(error=%e, "admin");
                }
            });
        }
        Ok(())
    }

    async fn renew_loop(self: Arc<Self>) {
        let mut tick = tokio::time::interval(self.cfg.renew_every);
        loop {
            tick.tick().await;
            if self.status.lock().as_str() != "Serving" && self.status.lock().as_str() != "Draining"
            {
                // still renew while draining until unload completes
            }
            let status = self.status.lock().clone();
            if status == "Stopped" {
                break;
            }
            let _ = self
                .meta
                .put_node(
                    &self.cfg.broker_id,
                    &BrokerNode {
                        addr: self.cfg.advertise.clone(),
                        status: status.clone(),
                        last_heartbeat_at: self.meta.clock.now_unix_milli(),
                        ..Default::default()
                    },
                )
                .await;
            let owned: Vec<_> = self
                .owned
                .lock()
                .values()
                .map(|o| (o.namespace.clone(), o.bundle_id.clone(), o.epoch))
                .collect();
            for (ns, bid, epoch) in owned {
                if let Err(e) = self
                    .meta
                    .renew(
                        &ns,
                        &bid,
                        &self.cfg.broker_id,
                        epoch,
                        self.cfg.lease_ttl.as_millis() as i64,
                    )
                    .await
                {
                    tracing::warn!(error=%e, bundle=%bid, "renew failed");
                    let _ = self.unload_bundle(&ns, &bid).await;
                }
            }
        }
    }

    pub async fn drain(&self) -> anyhow::Result<()> {
        {
            let mut st = self.status.lock();
            if st.as_str() == "Draining" || st.as_str() == "Stopped" {
                return Ok(());
            }
            *st = "Draining".into();
        }
        self.accepting.store(false, Ordering::Relaxed);
        let _ = self
            .meta
            .put_node(
                &self.cfg.broker_id,
                &BrokerNode {
                    addr: self.cfg.advertise.clone(),
                    status: "Draining".into(),
                    last_heartbeat_at: self.meta.clock.now_unix_milli(),
                    ..Default::default()
                },
            )
            .await;
        self.wait_inflight().await;
        self.flush.flush_now().await;
        let bundles: Vec<_> = self
            .owned
            .lock()
            .values()
            .map(|o| (o.namespace.clone(), o.bundle_id.clone()))
            .collect();
        for (ns, bid) in bundles {
            if let Err(e) = self.unload_bundle(&ns, &bid).await {
                tracing::warn!(error=%e, "unload");
            }
        }
        Ok(())
    }

    pub async fn stop(&self) -> anyhow::Result<()> {
        let _ = self.drain().await;
        self.flush.stop();
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(());
        }
        *self.status.lock() = "Stopped".into();
        let _ = self
            .meta
            .put_node(
                &self.cfg.broker_id,
                &BrokerNode {
                    addr: self.cfg.advertise.clone(),
                    status: "Stopped".into(),
                    last_heartbeat_at: self.meta.clock.now_unix_milli(),
                    ..Default::default()
                },
            )
            .await;
        Ok(())
    }

    async fn wait_inflight(&self) {
        for _ in 0..2000 {
            if self.inflight.load(Ordering::Relaxed) == 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    pub async fn ensure_owner(&self, tn: &TopicName) -> anyhow::Result<u64> {
        if self.status.lock().as_str() != "Serving" {
            anyhow::bail!("draining");
        }
        let bk = format!("{}/{}", tn.namespace, tn.bundle_id());
        if let Some(o) = self.owned.lock().get(&bk) {
            return Ok(o.epoch);
        }
        match self
            .meta
            .try_acquire(
                &tn.namespace,
                tn.bundle_id(),
                &self.cfg.broker_id,
                &self.cfg.advertise,
                self.cfg.lease_ttl.as_millis() as i64,
            )
            .await
        {
            Ok((rec, _)) => {
                self.owned.lock().insert(
                    bk,
                    OwnedBundle {
                        namespace: tn.namespace.clone(),
                        bundle_id: tn.bundle_id().into(),
                        epoch: rec.epoch,
                    },
                );
                Ok(rec.epoch)
            }
            Err(om_metadata::Error::CasRejected) => {
                self.not_owner.fetch_add(1, Ordering::Relaxed);
                anyhow::bail!("not owner")
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn get_or_load_topic(&self, tn: &TopicName) -> anyhow::Result<Arc<TopicRuntime>> {
        let epoch = self.ensure_owner(tn).await?;
        let key = tn.as_str();
        if let Some(rt) = self.topics.lock().get(&key).cloned() {
            if rt.ml.ready() {
                return Ok(rt);
            }
        }
        let ml = Arc::new(ManagedLedger::new(
            &tn.tenant,
            &tn.namespace,
            &tn.topic,
            Arc::clone(&self.meta),
            Arc::clone(&self.ol),
            self.cfg.quorum,
        ));
        ml.load().await?;
        let disp = Dispatcher::new(Arc::clone(&ml), Arc::clone(&self.meta), tn.clone(), "Exclusive");
        let rt = Arc::new(TopicRuntime {
            name: tn.clone(),
            ml,
            disp,
            bundle: tn.bundle_id().into(),
            epoch,
        });
        self.topics.lock().insert(key, Arc::clone(&rt));
        let n = self.topics.lock().len() as i32;
        self.load.observe(&self.cfg.broker_id, n);
        Ok(rt)
    }

    pub async fn unload_bundle(&self, ns: &str, bundle_id: &str) -> anyhow::Result<()> {
        let bk = format!("{ns}/{bundle_id}");
        let (owned, to_close) = {
            let mut owned_map = self.owned.lock();
            let o = owned_map.remove(&bk);
            let mut topics = self.topics.lock();
            let mut to_close = Vec::new();
            let keys: Vec<_> = topics
                .iter()
                .filter(|(_, rt)| rt.bundle == bundle_id && rt.name.namespace == ns)
                .map(|(k, _)| k.clone())
                .collect();
            for k in keys {
                if let Some(rt) = topics.remove(&k) {
                    to_close.push(rt);
                }
            }
            (o, to_close)
        };
        for rt in &to_close {
            rt.ml.fence_local();
        }
        self.wait_inflight().await;
        for rt in &to_close {
            rt.disp.stop();
            let _ = rt.ml.close_for_unload().await;
        }
        if let Some(o) = owned {
            self.meta
                .unload(ns, bundle_id, &self.cfg.broker_id, o.epoch)
                .await?;
        }
        Ok(())
    }

    pub async fn assign_standby(&self, ns: &str, bundle_id: &str) -> anyhow::Result<()> {
        self.meta
            .assign_standby(ns, bundle_id, &self.cfg.broker_id, &self.cfg.advertise)
            .await?;
        Ok(())
    }

    pub async fn promote_standby(&self, ns: &str, bundle_id: &str) -> anyhow::Result<()> {
        let rec = self
            .meta
            .promote_standby(
                ns,
                bundle_id,
                &self.cfg.broker_id,
                self.cfg.lease_ttl.as_millis() as i64,
            )
            .await?;
        self.owned.lock().insert(
            format!("{ns}/{bundle_id}"),
            OwnedBundle {
                namespace: ns.into(),
                bundle_id: bundle_id.into(),
                epoch: rec.epoch,
            },
        );
        Ok(())
    }

    pub async fn ensure_partitioned_topic(&self, base: &str, n: i32) -> anyhow::Result<()> {
        let tn = TopicName::parse(base).map_err(|e| anyhow::anyhow!(e))?;
        for i in 0..n {
            let pt = TopicName {
                tenant: tn.tenant.clone(),
                namespace: tn.namespace.clone(),
                topic: format!("{}-partition-{i}", tn.topic),
            };
            self.get_or_load_topic(&pt).await?;
        }
        Ok(())
    }

    pub async fn reconcile_orphans(
        &self,
        topic: &str,
        candidates: &[u64],
    ) -> anyhow::Result<(i32, Vec<u64>)> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        let linked: std::collections::HashSet<u64> = match self
            .meta
            .get_index(&tn.tenant, &tn.namespace, &tn.topic)
            .await
        {
            Ok(rec) => rec.value.ledger_ids.into_iter().collect(),
            Err(om_metadata::Error::NotFound) => std::collections::HashSet::new(),
            Err(e) => return Err(e.into()),
        };
        let mut orphans = Vec::new();
        for id in candidates {
            if linked.contains(id) {
                continue;
            }
            self.ol.mark_orphan(*id).await?;
            orphans.push(*id);
        }
        self.orphan_marked
            .fetch_add(orphans.len() as u64, Ordering::Relaxed);
        Ok((orphans.len() as i32, orphans))
    }

    pub fn can_scale_in(&self, ns: &str, brokers_after: i32) -> bool {
        let mut p = self.quota.policy(ns);
        if p.min_brokers == 0 {
            p.min_brokers = self.cfg.min_brokers as i32;
        }
        allow_scale_in(&p, brokers_after)
    }

    pub fn set_policy(&self, ns: &str, p: Policy) {
        self.quota.set_policy(ns, p);
    }

    pub fn policy(&self, ns: &str) -> Policy {
        let mut p = self.quota.policy(ns);
        if p.min_brokers == 0 {
            p.min_brokers = self.cfg.min_brokers as i32;
        }
        p
    }

    pub fn load_alerts(&self) -> Vec<crate::loadmgr::Alert> {
        self.load.alerts()
    }

    pub async fn lookup(&self, topic: &str) -> anyhow::Result<String> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        match self.meta.lookup(&tn.namespace, tn.bundle_id()).await {
            Ok(rec)
                if !rec.broker_id.is_empty()
                    && self.meta.clock.now_unix_milli() <= rec.lease_expire_at =>
            {
                if rec.broker_addr.is_empty() {
                    Ok(self.cfg.advertise.clone())
                } else {
                    Ok(rec.broker_addr)
                }
            }
            _ => {
                if self.ensure_owner(&tn).await.is_ok() {
                    Ok(self.cfg.advertise.clone())
                } else {
                    anyhow::bail!("unavailable")
                }
            }
        }
    }

    pub async fn produce(
        &self,
        topic: &str,
        producer_name: &str,
        sequence_id: u64,
        idempotent: bool,
        payload: &[u8],
    ) -> anyhow::Result<(u64, u64)> {
        let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
        self.inflight.fetch_add(1, Ordering::Relaxed);
        let _guard = InflightGuard(&self.inflight);
        if self.status.lock().as_str() != "Serving" {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("draining");
        }
        if idempotent && !producer_name.is_empty() {
            if self.cfg.persist_idem {
                if let Ok(Some(m)) = self
                    .meta
                    .lookup_idem(&tn.tenant, &tn.namespace, &tn.topic, producer_name, sequence_id)
                    .await
                {
                    self.idempotent_hit.fetch_add(1, Ordering::Relaxed);
                    return Ok((m.ledger_id, m.entry_id));
                }
            }
            let key = format!("{producer_name}/{sequence_id}");
            if let Some(d) = self.seq_dedup.lock().get(&key) {
                self.idempotent_hit.fetch_add(1, Ordering::Relaxed);
                return Ok((d.ledger_id, d.entry_id));
            }
        }
        if !self.quota.backlog_ok(&tn.namespace) || !self.quota.allow_publish(&tn.namespace, payload.len())
        {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("quota");
        }
        let rt = self.get_or_load_topic(&tn).await.map_err(|e| {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            e
        })?;
        if !rt.ml.ready() {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            anyhow::bail!("not ready");
        }
        let (lid, eid) = rt.ml.append(payload).await.map_err(|e| {
            self.produce_err.fetch_add(1, Ordering::Relaxed);
            e
        })?;
        self.quota.add_backlog(&tn.namespace, payload.len() as i64);
        if idempotent && !producer_name.is_empty() {
            let key = format!("{producer_name}/{sequence_id}");
            {
                let mut g = self.seq_dedup.lock();
                g.insert(
                    key.clone(),
                    Dedup {
                        seq: sequence_id,
                        ledger_id: lid,
                        entry_id: eid,
                    },
                );
                if g.len() > 4096 {
                    g.clear();
                    g.insert(
                        key,
                        Dedup {
                            seq: sequence_id,
                            ledger_id: lid,
                            entry_id: eid,
                        },
                    );
                }
            }
            if self.cfg.persist_idem {
                let _ = self
                    .meta
                    .put_idem_receipt(
                        &tn.tenant,
                        &tn.namespace,
                        &tn.topic,
                        producer_name,
                        sequence_id,
                        lid,
                        eid,
                    )
                    .await;
            }
        }
        rt.disp.poke();
        self.produce_ok.fetch_add(1, Ordering::Relaxed);
        Ok((lid, eid))
    }

    pub fn stats_json(&self) -> String {
        let owned = self.owned.lock().len();
        let status = self.status.lock().clone();
        json!({
            "brokerId": self.cfg.broker_id,
            "status": status,
            "owned": owned,
            "produceOk": self.produce_ok.load(Ordering::Relaxed),
            "produceErr": self.produce_err.load(Ordering::Relaxed),
            "notOwner": self.not_owner.load(Ordering::Relaxed),
            "topics": self.topics.lock().len(),
            "idempotentHit": self.idempotent_hit.load(Ordering::Relaxed),
            "orphanMarked": self.orphan_marked.load(Ordering::Relaxed),
        })
        .to_string()
    }

    async fn serve_conn(self: Arc<Self>, stream: TcpStream) -> anyhow::Result<()> {
        let (r, w) = stream.into_split();
        let mut r = BufReader::new(r);
        let write = Arc::new(tokio::sync::Mutex::new(w));
        let mut producers: HashMap<u64, (String, String, bool)> = HashMap::new();
        let mut consumers: HashMap<u64, (String, String, mpsc::Sender<Delivered>)> = HashMap::new();
        let mut next_prod = 1u64;
        let mut next_cons = 1u64;
        // Bound in-flight Sends so one connection cannot unbounded-queue OL work.
        let send_limit = Arc::new(tokio::sync::Semaphore::new(
            std::env::var("OM_SEND_PIPELINE")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(64),
        ));

        loop {
            let fr = read_frame(&mut r).await?;
            match fr.header.type_.as_str() {
                "Connect" => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let token = body.get("authToken").and_then(|v| v.as_str()).unwrap_or("");
                    let mut out = Header {
                        type_: "Connected".into(),
                        request_id: fr.header.request_id,
                        correlation: None,
                        broker_err: None,
                        body: Some(json!({
                            "protocolVersion": 1,
                            "maxMessageSize": 5 << 20,
                            "serverVersion": "open-message/0.1-rust",
                        })),
                    };
                    if !self.cfg.auth_token.is_empty() && token != self.cfg.auth_token {
                        out.broker_err = Some("AuthFailed".into());
                        out.body = None;
                    }
                    let mut w = write.lock().await;
                    write_frame(&mut *w, &out, &[]).await?;
                }
                "Ping" => {
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: "Pong".into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: None,
                            body: None,
                        },
                        &[],
                    )
                    .await?;
                }
                "Lookup" => {
                    let topic = fr
                        .header
                        .body
                        .as_ref()
                        .and_then(|b| b.get("topic"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let (url, err) = match self.lookup(topic).await {
                        Ok(u) => (u, None),
                        Err(_) => (String::new(), Some("Unavailable".into())),
                    };
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: "LookupResponse".into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: err,
                            body: Some(json!({"topic": topic, "brokerUrl": url})),
                        },
                        &[],
                    )
                    .await?;
                }
                "Producer" => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let topic = body.get("topic").and_then(|v| v.as_str()).unwrap_or("");
                    let name = body
                        .get("producerName")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    let idem = body
                        .get("enableIdempotency")
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    let mut pid = body.get("producerId").and_then(|v| v.as_u64()).unwrap_or(0);
                    let err = match TopicName::parse(topic) {
                        Ok(tn) => match self.get_or_load_topic(&tn).await {
                            Ok(_) => None,
                            Err(e) if e.to_string().contains("not owner") => Some("NotOwner"),
                            Err(_) => Some("Unavailable"),
                        },
                        Err(_) => Some("InvalidFrame"),
                    };
                    if err.is_none() {
                        if pid == 0 {
                            pid = next_prod;
                            next_prod += 1;
                        }
                        producers.insert(pid, (topic.into(), name.into(), idem));
                    }
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: "ProducerSuccess".into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: err.map(str::to_string),
                            body: Some(json!({"producerId": pid, "producerName": name})),
                        },
                        &[],
                    )
                    .await?;
                }
                "Send" => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let pid = body.get("producerId").and_then(|v| v.as_u64()).unwrap_or(0);
                    let seq = body.get("sequenceId").and_then(|v| v.as_u64()).unwrap_or(0);
                    let req_id = fr.header.request_id;
                    let (topic, name, idem) = producers
                        .get(&pid)
                        .cloned()
                        .unwrap_or_default();
                    let payload = fr.payload;
                    let b = Arc::clone(&self);
                    let write = Arc::clone(&write);
                    let permit = send_limit.clone().acquire_owned().await?;
                    tokio::spawn(async move {
                        let _permit = permit;
                        let out = b.produce(&topic, &name, seq, idem, &payload).await;
                        let mut w = write.lock().await;
                        match out {
                            Ok((lid, eid)) => {
                                let _ = write_frame(
                                    &mut *w,
                                    &Header {
                                        type_: "SendReceipt".into(),
                                        request_id: req_id,
                                        correlation: None,
                                        broker_err: None,
                                        body: Some(json!({
                                            "producerId": pid,
                                            "sequenceId": seq,
                                            "ledgerId": lid,
                                            "entryId": eid,
                                        })),
                                    },
                                    &[],
                                )
                                .await;
                            }
                            Err(e) => {
                                let code = if e.to_string().contains("not owner") {
                                    "NotOwner"
                                } else if e.to_string().contains("draining") {
                                    "Unavailable"
                                } else if e.to_string().contains("quota") {
                                    "QuotaExceeded"
                                } else {
                                    "Unavailable"
                                };
                                let _ = write_frame(
                                    &mut *w,
                                    &Header {
                                        type_: "SendError".into(),
                                        request_id: req_id,
                                        correlation: None,
                                        broker_err: Some(code.into()),
                                        body: Some(json!({
                                            "producerId": pid,
                                            "sequenceId": seq,
                                            "code": code,
                                            "message": e.to_string(),
                                        })),
                                    },
                                    &[],
                                )
                                .await;
                            }
                        }
                    });
                }
                "Subscribe" => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let topic = body.get("topic").and_then(|v| v.as_str()).unwrap_or("");
                    let sub = body
                        .get("subscription")
                        .and_then(|v| v.as_str())
                        .unwrap_or("sub");
                    let mode = body
                        .get("mode")
                        .and_then(|v| v.as_str())
                        .unwrap_or("Exclusive");
                    let mut cid = body.get("consumerId").and_then(|v| v.as_u64()).unwrap_or(0);
                    let tn = TopicName::parse(topic).map_err(|e| anyhow::anyhow!(e))?;
                    match self.get_or_load_topic(&tn).await {
                        Ok(rt) => {
                            if cid == 0 {
                                cid = next_cons;
                                next_cons += 1;
                            }
                            let (tx, mut rx) = mpsc::channel::<Delivered>(4096);
                            let priority = body.get("priority").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
                            let key_ranges = body
                                .get("keyRanges")
                                .and_then(|v| v.as_array())
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|r| {
                                            let from = r.get("from").and_then(|v| v.as_u64())? as u32;
                                            let to = r.get("to").and_then(|v| v.as_u64())? as u32;
                                            Some((from, to))
                                        })
                                        .collect()
                                })
                                .unwrap_or_default();
                            let cs = Arc::new(Mutex::new(ConsumerState {
                                id: cid,
                                sub: sub.into(),
                                permits: 0,
                                tx: tx.clone(),
                                read: Position {
                                    ledger_id: 0,
                                    entry_id: -1,
                                },
                                mode: mode.into(),
                                started: false,
                                priority,
                                key_ranges,
                            }));
                            let err = if rt.disp.subscribe(Arc::clone(&cs)).is_err() {
                                Some("ConsumerBusy")
                            } else {
                                None
                            };
                            if err.is_none() {
                                consumers.insert(cid, (topic.into(), sub.into(), tx));
                                let w2 = Arc::clone(&write);
                                tokio::spawn(async move {
                                    while let Some(d) = rx.recv().await {
                                        let mut w = w2.lock().await;
                                        let _ = write_frame(
                                            &mut *w,
                                            &Header {
                                                type_: "Message".into(),
                                                request_id: 0,
                                                correlation: None,
                                                broker_err: None,
                                                body: Some(json!({
                                                    "consumerId": cid,
                                                    "ledgerId": d.ledger_id,
                                                    "entryId": d.entry_id,
                                                    "redelivery": 0,
                                                })),
                                            },
                                            &d.payload,
                                        )
                                        .await;
                                    }
                                });
                            }
                            let mut w = write.lock().await;
                            write_frame(
                                &mut *w,
                                &Header {
                                    type_: "SubscribeSuccess".into(),
                                    request_id: fr.header.request_id,
                                    correlation: None,
                                    broker_err: err.map(str::to_string),
                                    body: Some(json!({"consumerId": cid})),
                                },
                                &[],
                            )
                            .await?;
                        }
                        Err(e) => {
                            let code = if e.to_string().contains("not owner") {
                                "NotOwner"
                            } else {
                                "Unavailable"
                            };
                            let mut w = write.lock().await;
                            write_frame(
                                &mut *w,
                                &Header {
                                    type_: "SubscribeSuccess".into(),
                                    request_id: fr.header.request_id,
                                    correlation: None,
                                    broker_err: Some(code.into()),
                                    body: None,
                                },
                                &[],
                            )
                            .await?;
                        }
                    }
                }
                "Flow" => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let cid = body.get("consumerId").and_then(|v| v.as_u64()).unwrap_or(0);
                    let permits = body.get("permits").and_then(|v| v.as_i64()).unwrap_or(0) as i32;
                    if let Some((topic, _, _)) = consumers.get(&cid) {
                        if let Ok(tn) = TopicName::parse(topic) {
                            if let Ok(rt) = self.get_or_load_topic(&tn).await {
                                rt.disp.flow(cid, permits);
                            }
                        }
                    }
                }
                "Ack" => {
                    let body = fr.header.body.clone().unwrap_or(json!({}));
                    let cid = body.get("consumerId").and_then(|v| v.as_u64()).unwrap_or(0);
                    if let Some((topic, sub, _)) = consumers.get(&cid) {
                        if let Ok(tn) = TopicName::parse(topic) {
                            if let Ok(rt) = self.get_or_load_topic(&tn).await {
                                if let Some(cum) = body.get("cumulative") {
                                    let pos = Position {
                                        ledger_id: cum
                                            .get("ledgerId")
                                            .and_then(|v| v.as_u64())
                                            .unwrap_or(0),
                                        entry_id: cum
                                            .get("entryId")
                                            .and_then(|v| v.as_i64())
                                            .unwrap_or(0),
                                    };
                                    self.flush.enqueue(
                                        &tn.tenant,
                                        &tn.namespace,
                                        &tn.topic,
                                        sub,
                                        pos.clone(),
                                    );
                                    let _ = rt.disp.ack_cumulative(cid, pos).await;
                                }
                                if let Some(inds) = body.get("individual").and_then(|v| v.as_array())
                                {
                                    for ind in inds {
                                        let pos = Position {
                                            ledger_id: ind
                                                .get("ledgerId")
                                                .and_then(|v| v.as_u64())
                                                .unwrap_or(0),
                                            entry_id: ind
                                                .get("entryId")
                                                .and_then(|v| v.as_i64())
                                                .unwrap_or(0),
                                        };
                                        let _ = rt.disp.ack_individual(cid, pos).await;
                                    }
                                }
                            }
                        }
                    }
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: "AckResponse".into(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: None,
                            body: Some(json!({"consumerId": cid})),
                        },
                        &[],
                    )
                    .await?;
                }
                _ => {
                    let mut w = write.lock().await;
                    write_frame(
                        &mut *w,
                        &Header {
                            type_: fr.header.type_.clone(),
                            request_id: fr.header.request_id,
                            correlation: None,
                            broker_err: Some("UnsupportedVersion".into()),
                            body: None,
                        },
                        &[],
                    )
                    .await?;
                }
            }
        }
    }
}

struct InflightGuard<'a>(&'a AtomicI64);
impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

// silence unused import
#[allow(dead_code)]
fn _frame(_f: Frame) {}
#[allow(dead_code)]
async fn _flush(w: &mut tokio::net::tcp::OwnedWriteHalf) {
    let _ = w.flush().await;
}