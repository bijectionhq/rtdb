//! Network-owned listener accept loop (`AcceptLoop`, Pass N §3.3, I09-19, I09-63).
//!
//! One Active Object per listener owning TCP accept, shutdown, exponential backoff on transient
//! accept errors, connection permits (with in-protocol refusal on exhaustion), TLS handshake with
//! observed handshake failures, optional SNI check, ALPN dispatch, and `ConnectionProof` extraction.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use rtdb_crypto::ConnectionProof;
use rtdb_value::error::{Anomaly, Code, Kind, Result, UnavailableKind};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tokio_util::sync::CancellationToken;

const ACCEPT_FAILED: Code = Code::new(
    "rtdb.host/accept-failed",
    Kind::Unavailable(UnavailableKind::Unavailable),
);

/// Listener transport configuration for [`AcceptLoop`].
/// A `Plain` listener produces [`ConnectionProof::Anonymous`] by construction.
pub enum ListenerMode {
    Plain,
    Tls {
        acceptor: TlsAcceptor,
        expected_sni: Option<String>,
        alpn_protocols: Vec<Vec<u8>>,
    },
}

/// Transport stream delivered to a protocol `serve(conn)` handler.
pub enum AcceptedStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AcceptedStream {
    pub fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }
}

impl AsyncRead for AcceptedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for AcceptedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Wraps an accepted stream together with its [`AcceptLoop`] connection permit so the permit is
/// released only when the protocol connection drops the stream.
pub struct PermittedStream {
    stream: AcceptedStream,
    _permit: OwnedSemaphorePermit,
}

impl PermittedStream {
    pub fn new(stream: AcceptedStream, permit: OwnedSemaphorePermit) -> Self {
        Self { stream, _permit: permit }
    }
}

impl AsyncRead for PermittedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for PermittedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

/// An accepted, permit-bound connection ready for protocol `serve`.
pub struct AcceptedConnection {
    pub stream: AcceptedStream,
    pub peer: SocketAddr,
    pub proof: ConnectionProof,
    pub alpn: Option<Vec<u8>>,
    pub _permit: OwnedSemaphorePermit,
}

impl AcceptedConnection {
    pub fn into_permitted(self) -> (PermittedStream, SocketAddr, bool, ConnectionProof) {
        let encrypted = self.stream.is_tls();
        (PermittedStream::new(self.stream, self._permit), self.peer, encrypted, self.proof)
    }
}

/// Observed counters for one [`AcceptLoop`] instance, including TLS handshake failures (I09-19).
#[derive(Debug, Default)]
pub struct AcceptMetrics {
    pub accepted: AtomicU64,
    pub refused_permits: AtomicU64,
    pub accept_errors: AtomicU64,
    pub handshake_failures: AtomicU64,
    pub sni_mismatches: AtomicU64,
    pub alpn_mismatches: AtomicU64,
}

impl AcceptMetrics {
    pub fn accepted(&self) -> u64 { self.accepted.load(Ordering::Relaxed) }
    pub fn refused_permits(&self) -> u64 { self.refused_permits.load(Ordering::Relaxed) }
    pub fn handshake_failures(&self) -> u64 { self.handshake_failures.load(Ordering::Relaxed) }
    pub fn sni_mismatches(&self) -> u64 { self.sni_mismatches.load(Ordering::Relaxed) }
    pub fn alpn_mismatches(&self) -> u64 { self.alpn_mismatches.load(Ordering::Relaxed) }
}

/// Transport tunables for [`AcceptLoop`].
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

/// Active Object driving one TCP/TLS listener with bounded permits, observed handshakes,
/// SNI/ALPN checks, and in-protocol refusal on permit exhaustion.
pub struct AcceptLoop {
    listener: TcpListener,
    mode: ListenerMode,
    config: AcceptConfig,
    permits: Arc<Semaphore>,
    metrics: Arc<AcceptMetrics>,
    shutdown: CancellationToken,
}

impl AcceptLoop {
    pub fn new(
        listener: TcpListener,
        mode: ListenerMode,
        config: AcceptConfig,
        metrics: Arc<AcceptMetrics>,
        shutdown: CancellationToken,
    ) -> Self {
        let permits = Arc::new(Semaphore::new(config.max_connections.max(1)));
        Self {
            listener,
            mode,
            config,
            permits,
            metrics,
            shutdown,
        }
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        self.listener
            .local_addr()
            .map_err(|err| Anomaly::from_code(ACCEPT_FAILED, err.to_string()))
    }

    /// Runs the accept loop until `shutdown` is cancelled, then drains spawned handshake tasks.
    pub async fn run<Serve, ServeFut, Refuse, RefuseFut>(
        self,
        serve: Serve,
        refuse: Refuse,
    ) -> Result<()>
    where
        Serve: Fn(AcceptedConnection) -> ServeFut + Send + Sync + 'static,
        ServeFut: std::future::Future<Output = ()> + Send + 'static,
        Refuse: Fn(TcpStream, SocketAddr) -> RefuseFut + Send + Sync + 'static,
        RefuseFut: std::future::Future<Output = ()> + Send + 'static,
    {
        let serve = Arc::new(serve);
        let refuse = Arc::new(refuse);
        let mut backoff = self.config.backoff_initial;
        let mut tasks = JoinSet::new();

        loop {
            let accepted = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                _ = tasks.join_next(), if !tasks.is_empty() => continue,
                result = self.listener.accept() => result,
            };

            let (stream, peer) = match accepted {
                Ok(pair) => {
                    backoff = self.config.backoff_initial;
                    pair
                }
                Err(err) => {
                    self.metrics.accept_errors.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %err, delay_ms = backoff.as_millis() as u64, "Listener accept failed; backing off");
                    tokio::select! {
                        biased;
                        _ = self.shutdown.cancelled() => break,
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(self.config.backoff_max);
                    continue;
                }
            };

            let _ = stream.set_nodelay(true);
            let Ok(permit) = self.permits.clone().try_acquire_owned() else {
                self.metrics.refused_permits.fetch_add(1, Ordering::Relaxed);
                let refuse = Arc::clone(&refuse);
                tasks.spawn(async move {
                    refuse(stream, peer).await;
                });
                continue;
            };

            self.metrics.accepted.fetch_add(1, Ordering::Relaxed);
            match &self.mode {
                ListenerMode::Plain => {
                    let conn = AcceptedConnection {
                        stream: AcceptedStream::Plain(stream),
                        peer,
                        proof: ConnectionProof::Anonymous,
                        alpn: None,
                        _permit: permit,
                    };
                    let serve = Arc::clone(&serve);
                    tasks.spawn(async move {
                        serve(conn).await;
                    });
                }
                ListenerMode::Tls {
                    acceptor,
                    expected_sni,
                    alpn_protocols,
                } => {
                    let acceptor = acceptor.clone();
                    let expected_sni = expected_sni.clone();
                    let alpn_protocols = alpn_protocols.clone();
                    let timeout = self.config.handshake_timeout;
                    let metrics = Arc::clone(&self.metrics);
                    let serve = Arc::clone(&serve);
                    tasks.spawn(async move {
                        let tls = match tokio::time::timeout(timeout, acceptor.accept(stream)).await {
                            Ok(Ok(tls)) => tls,
                            Ok(Err(err)) => {
                                metrics.handshake_failures.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(peer = %peer, error = %err, "TLS handshake failed");
                                return;
                            }
                            Err(_) => {
                                metrics.handshake_failures.fetch_add(1, Ordering::Relaxed);
                                tracing::warn!(peer = %peer, "TLS handshake timed out");
                                return;
                            }
                        };
                        let conn_state = tls.get_ref().1;
                        if let Some(expected) = expected_sni.as_deref()
                            && conn_state.server_name() != Some(expected)
                        {
                            metrics.sni_mismatches.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(peer = %peer, got = ?conn_state.server_name(), expected, "TLS SNI mismatch");
                            return;
                        }
                        let alpn = conn_state.alpn_protocol().map(|p| p.to_vec());
                        if !alpn_protocols.is_empty()
                            && alpn.as_ref().is_none_or(|proto| !alpn_protocols.contains(proto))
                        {
                            metrics.alpn_mismatches.fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(peer = %peer, got = ?alpn, "TLS ALPN mismatch");
                            return;
                        }
                        let proof = match conn_state.peer_certificates().and_then(|chain| chain.first()) {
                            Some(cert) => match ConnectionProof::from_x509_der(cert.as_ref()) {
                                Ok(proof) => proof,
                                Err(err) => {
                                    metrics.handshake_failures.fetch_add(1, Ordering::Relaxed);
                                    tracing::warn!(peer = %peer, error = %err, "TLS peer certificate SPKI decode failed");
                                    return;
                                }
                            },
                            None => ConnectionProof::Anonymous,
                        };
                        let conn = AcceptedConnection {
                            stream: AcceptedStream::Tls(Box::new(tls)),
                            peer,
                            proof,
                            alpn,
                            _permit: permit,
                        };
                        serve(conn).await;
                    });
                }
            }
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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn plain_accept_loop_yields_anonymous_proof_and_invokes_in_protocol_refusal_on_permit_exhaustion() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let metrics = Arc::new(AcceptMetrics::default());
        let shutdown = CancellationToken::new();
        let (hold_tx, hold_rx) = tokio::sync::oneshot::channel::<()>();
        let hold_rx = Arc::new(tokio::sync::Mutex::new(Some(hold_rx)));

        let loop_actor = AcceptLoop::new(
            listener,
            ListenerMode::Plain,
            AcceptConfig { max_connections: 1, ..Default::default() },
            Arc::clone(&metrics),
            shutdown.clone(),
        );

        let runner = tokio::spawn(async move {
            loop_actor
                .run(
                    move |conn| {
                        let hold_rx = Arc::clone(&hold_rx);
                        async move {
                            assert_eq!(conn.proof, ConnectionProof::Anonymous);
                            assert!(!conn.stream.is_tls());
                            if let Some(rx) = hold_rx.lock().await.take() {
                                let _ = rx.await;
                            }
                        }
                    },
                    |mut stream, _peer| async move {
                        let _ = stream.write_all(b"BUSY").await;
                    },
                )
                .await
                .unwrap();
        });

        let _first = TcpStream::connect(addr).await.unwrap();
        // Wait until first connection is admitted.
        while metrics.accepted() == 0 {
            tokio::task::yield_now().await;
        }
        let mut second = TcpStream::connect(addr).await.unwrap();
        let mut reply = [0u8; 4];
        second.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"BUSY");
        assert_eq!(metrics.refused_permits(), 1);

        let _ = hold_tx.send(());
        shutdown.cancel();
        runner.await.unwrap();
    }
}
