//! Proxy: accept clients, bootstrap to a broker, pipe OM frames.

use om_wire::{read_frame, write_frame};
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Notify};

#[derive(Clone, Debug)]
pub struct Config {
    pub listen_addr: String,
    pub brokers: Vec<String>,
    pub shutdown_grace: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:6650".into(),
            brokers: vec!["127.0.0.1:6651".into()],
            shutdown_grace: Duration::from_secs(15),
        }
    }
}

pub struct Proxy {
    cfg: Config,
    stopping: AtomicBool,
    active: AtomicUsize,
    drained: Notify,
    stop_tx: Mutex<Option<oneshot::Sender<()>>>,
    bound: Mutex<Option<String>>,
}

impl Proxy {
    pub fn new(cfg: Config) -> Arc<Self> {
        Arc::new(Self {
            cfg,
            stopping: AtomicBool::new(false),
            active: AtomicUsize::new(0),
            drained: Notify::new(),
            stop_tx: Mutex::new(None),
            bound: Mutex::new(None),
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
                                    let _ = p2.serve_client(c).await;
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
        // Unblock accept by connecting once.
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

    async fn serve_client(&self, client: TcpStream) -> anyhow::Result<()> {
        let (upstream, addr) = self.dial_bootstrap().await?;
        tracing::debug!(broker=%addr, "client bound");
        let (cr, mut cw) = client.into_split();
        let (ur, mut uw) = upstream.into_split();
        let mut cr = BufReader::new(cr);
        let mut ur = BufReader::new(ur);

        let c2u = async {
            loop {
                let fr = read_frame(&mut cr).await?;
                write_frame(&mut uw, &fr.header, &fr.payload).await?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let u2c = async {
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                let n = ur.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                cw.write_all(&buf[..n]).await?;
            }
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! {
            r = c2u => r,
            r = u2c => r,
        }
    }
}