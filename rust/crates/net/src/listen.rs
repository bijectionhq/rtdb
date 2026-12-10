//! Listener supervision and permit ownership for byte transports.

use std::{future::Future, sync::Arc, sync::atomic::{AtomicU64, Ordering}, time::Duration};

use rtdb_effects::Monotonic;
use rtdb_value::error::Result;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{Acceptance, BoundListener, NetAddress, NetStream};

/// Listener transport configuration.
pub enum ListenerMode {
    Plain,
    Tls {
        acceptance: Acceptance,
        alpn_protocols: Vec<Vec<u8>>,
    },
}

/// Observed counters for one [`Listening`] instance, including TLS handshake failures (I09-19).
#[derive(Debug, Default)]
pub struct AcceptMetrics {
    pub accepted: AtomicU64,
    pub refused_permits: AtomicU64,
    pub accept_errors: AtomicU64,
    pub handshake_failures: AtomicU64,
    pub alpn_mismatches: AtomicU64,
}

impl AcceptMetrics {
    pub fn accepted(&self) -> u64 { self.accepted.load(Ordering::Relaxed) }
    pub fn refused_permits(&self) -> u64 { self.refused_permits.load(Ordering::Relaxed) }
    pub fn handshake_failures(&self) -> u64 { self.handshake_failures.load(Ordering::Relaxed) }
    pub fn alpn_mismatches(&self) -> u64 { self.alpn_mismatches.load(Ordering::Relaxed) }
}

/// Transport tunables for [`Listening`].
#[derive(Clone, Debug)]
pub struct AcceptConfig {
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
}

impl Default for AcceptConfig {
    fn default() -> Self {
        Self {
            max_connections: 256,
            handshake_timeout: Duration::from_secs(10),
            backoff_initial: Duration::from_millis(10),
            backoff_max: Duration::from_secs(1),
        }
    }
}

/// Active Object driving one listener with connection permits, accept backoff and
/// independently scheduled handshakes.
pub struct Listening {
    listener: Box<dyn BoundListener>,
    mode: Arc<ListenerMode>,
    config: AcceptConfig,
    permits: Arc<Semaphore>,
    metrics: Arc<AcceptMetrics>,
    monotonic: Arc<dyn Monotonic>,
    shutdown: CancellationToken,
}

impl Listening {
    pub fn new(
        listener: Box<dyn BoundListener>,
        mode: ListenerMode,
        config: AcceptConfig,
        metrics: Arc<AcceptMetrics>,
        monotonic: Arc<dyn Monotonic>,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            listener,
            mode: Arc::new(mode),
            permits: Arc::new(Semaphore::new(config.max_connections.max(1))),
            config,
            metrics,
            monotonic,
            shutdown,
        }
    }

    pub fn local_addr(&self) -> NetAddress {
        self.listener.local_addr()
    }

    pub async fn run<Serve, ServeFut, Refuse, RefuseFut>(
        mut self,
        serve: Serve,
        refuse: Refuse,
    ) -> Result<()>
    where
        Serve: Fn(NetStream) -> ServeFut + Send + Sync + 'static,
        ServeFut: Future<Output = ()> + Send + 'static,
        Refuse: Fn(NetStream) -> RefuseFut + Send + Sync + 'static,
        RefuseFut: Future<Output = ()> + Send + 'static,
    {
        let serve = Arc::new(serve);
        let refuse = Arc::new(refuse);
        let mut backoff = self.config.backoff_initial;
        let mut tasks = JoinSet::new();
        // Keep saturated clients that wait on protocol refusal from accumulating tasks.
        let refusals = Arc::new(Semaphore::new(self.config.max_connections.max(1)));

        loop {
            let accepted = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                _ = tasks.join_next(), if !tasks.is_empty() => continue,
                result = self.listener.accept() => result,
            };

            let mut stream = match accepted {
                Ok(stream) => {
                    backoff = self.config.backoff_initial;
                    stream
                }
                Err(error) => {
                    self.metrics.accept_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(%error, delay_ms = backoff.as_millis() as u64, "Listener accept failed; backing off");
                    if self.shutdown.run_until_cancelled(self.monotonic.sleep(backoff)).await.is_none() {
                        break;
                    }
                    backoff = backoff.saturating_mul(2).min(self.config.backoff_max);
                    continue;
                }
            };

            let within = self.config.handshake_timeout;
            let shutdown = self.shutdown.clone();
            let Ok(permit) = self.permits.clone().try_acquire_owned() else {
                self.metrics.refused_permits.fetch_add(1, Ordering::Relaxed);
                if let Ok(refusal_permit) = refusals.clone().try_acquire_owned() {
                    let refuse = refuse.clone();
                    let monotonic = self.monotonic.clone();
                    tasks.spawn(async move {
                        let _permit = refusal_permit;
                        shutdown.run_until_cancelled(crate::timeout(monotonic.as_ref(), within, refuse(stream))).await;
                    });
                }
                continue;
            };

            self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
            stream.permit = Some(permit);
            let mode = self.mode.clone();
            let metrics = self.metrics.clone();
            let serve = serve.clone();
            tasks.spawn(async move {
                shutdown.run_until_cancelled(async move {
                    let stream = match &*mode {
                        ListenerMode::Plain => stream,
                        ListenerMode::Tls { acceptance, alpn_protocols } => {
                            let peer = stream.peer_addr().clone();
                            let stream = match stream.secure_server(acceptance, within).await {
                                Ok(stream) => stream,
                                Err(error) => {
                                    metrics.handshake_failures.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(%peer, %error, "TLS handshake failed");
                                    return;
                                }
                            };
                            if !alpn_protocols.is_empty()
                                && !alpn_protocols.iter().any(|alpn| stream.alpn_protocol() == Some(alpn.as_slice()))
                            {
                                metrics.alpn_mismatches.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(%peer, got = ?stream.alpn_protocol(), "TLS ALPN mismatch");
                                return;
                            }
                            stream
                        }
                    };
                    serve(stream).await;
                }).await;
            });
        }
        while tasks.join_next().await.is_some() {}
        Ok(())
    }
}

/// Runs the client front's raw connection tasks until cancelled.
pub async fn serve_tcp<Serve, ServeFut>(
    listener: TcpListener,
    cancellation: CancellationToken,
    serve: Serve,
)
where
    Serve: Fn(TcpStream) -> ServeFut + Send + Sync,
    ServeFut: std::future::Future<Output = ()> + Send + 'static,
{
    let tasks = tokio_util::task::TaskTracker::new();
    loop {
        let (client, _) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            accepted = listener.accept() => match accepted { Ok(accepted) => accepted, Err(_) => continue },
        };
        let _ = client.set_nodelay(true);
        let cancellation = cancellation.child_token();
        let connection = serve(client);
        tasks.spawn(async move {
            cancellation.run_until_cancelled(connection).await;
        });
    }
    tasks.close();
    tasks.wait().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryNetwork, Network};
    use rtdb_crypto::ConnectionProof;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn plain_accept_loop_yields_anonymous_proof_and_invokes_in_protocol_refusal_on_permit_exhaustion() {
        let monotonic = rtdb_effects::system::monotonic();
        let net = MemoryNetwork::new(monotonic.clone());
        let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr();
        let metrics = Arc::new(AcceptMetrics::default());
        let shutdown = CancellationToken::new();
        let (hold_tx, hold_rx) = tokio::sync::oneshot::channel::<()>();
        let hold_rx = Arc::new(tokio::sync::Mutex::new(Some(hold_rx)));

        let loop_actor = Listening::new(
            listener,
            ListenerMode::Plain,
            AcceptConfig { max_connections: 1, ..Default::default() },
            Arc::clone(&metrics),
            monotonic,
            shutdown.clone(),
        );

        let runner = tokio::spawn(async move {
            loop_actor
                .run(
                    move |conn| {
                        let hold_rx = Arc::clone(&hold_rx);
                        async move {
                            assert_eq!(conn.connection_proof().unwrap(), ConnectionProof::Anonymous);
                            assert!(!conn.is_tls());
                            if let Some(rx) = hold_rx.lock().await.take() {
                                let _ = rx.await;
                            }
                        }
                    },
                    |mut stream| async move {
                        let _ = stream.write_all(b"BUSY").await;
                    },
                )
                .await
                .unwrap();
        });

        let _first = net.dial(&addr, Duration::from_secs(5)).await.unwrap();
        // Wait until first connection is admitted.
        while metrics.accepted() == 0 {
            tokio::task::yield_now().await;
        }
        let mut second = net.dial(&addr, Duration::from_secs(5)).await.unwrap();
        let mut reply = [0u8; 4];
        second.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"BUSY");
        assert_eq!(metrics.refused_permits(), 1);

        let _ = hold_tx.send(());
        shutdown.cancel();
        runner.await.unwrap();
    }
}
