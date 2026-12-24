//! Listener supervision and permit ownership for byte transports.

use std::{future::Future, sync::Arc, sync::atomic::{AtomicU64, Ordering}, time::Duration};

use logkeeper_contract::effects::Monotonic;
use rtdb_value::{error::Result, pause::next_pause};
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

/// The next connection of `listener`. A failed accept, as for want of a file descriptor, says nothing of the next one, so it
/// is counted and logged, and the listener is asked again after a pause.
pub async fn next_stream(
    listener: &mut dyn BoundListener, config: &AcceptConfig, metrics: &AcceptMetrics, monotonic: &dyn Monotonic,
) -> NetStream {
    let mut paused = None;
    loop {
        match listener.accept().await {
            Ok(stream) => return stream,
            Err(error) => {
                metrics.accept_errors.fetch_add(1, Ordering::Relaxed);
                let backoff = next_pause(paused, config.backoff_initial, config.backoff_max);
                paused = Some(backoff);
                tracing::warn!(%error, delay_ms = backoff.as_millis() as u64, "Listener accept failed; backing off");
                monotonic.sleep(backoff).await;
            }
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
    shutdown_grace: Duration,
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
            shutdown_grace: Duration::ZERO,
        }
    }

    pub fn with_shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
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
        let mut tasks = JoinSet::new();
        let connections = CancellationToken::new();
        // Keep saturated clients that wait on protocol refusal from accumulating tasks.
        let refusals = Arc::new(Semaphore::new(self.config.max_connections.max(1)));

        loop {
            let mut stream = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                _ = tasks.join_next(), if !tasks.is_empty() => continue,
                stream = next_stream(self.listener.as_mut(), &self.config, &self.metrics, self.monotonic.as_ref()) => stream,
            };

            let within = self.config.handshake_timeout;
            let shutdown = connections.clone();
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
        drop(self.listener);
        if !self.shutdown_grace.is_zero()
            && crate::timeout(self.monotonic.as_ref(), self.shutdown_grace, async {
                while tasks.join_next().await.is_some() {}
            }).await.is_some()
        {
            return Ok(());
        }
        connections.cancel();
        while tasks.join_next().await.is_some() {}
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{MemoryNetwork, Network};
    use rtdb_crypto::ConnectionProof;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Refuses its first accepts, as a process without a free file descriptor does.
    struct Failing(u32, Box<dyn BoundListener>);

    #[async_trait::async_trait]
    impl BoundListener for Failing {
        fn local_addr(&self) -> NetAddress { self.1.local_addr() }

        async fn accept(&mut self) -> Result<NetStream> {
            if self.0 > 0 {
                self.0 -= 1;
                return Err(rtdb_value::error::Anomaly::from_code(crate::errors::ACCEPT_FAILED, "no file descriptor"));
            }
            self.1.accept().await
        }
    }

    #[tokio::test]
    async fn a_failed_accept_ends_no_listener() {
        let monotonic = rtdb_effects::system::monotonic();
        let net = MemoryNetwork::new(monotonic.clone());
        let mut listener = Failing(3, net.bind(NetAddress::ephemeral_memory()).await.unwrap());
        let address = listener.local_addr();
        let metrics = AcceptMetrics::default();
        let config = AcceptConfig::default();
        let (_accepted, dialled) = tokio::join!(
            next_stream(&mut listener, &config, &metrics, monotonic.as_ref()),
            net.dial(&address, Duration::from_secs(5)),
        );
        dialled.unwrap();
        assert_eq!(metrics.accept_errors.load(Ordering::Relaxed), 3);
    }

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
