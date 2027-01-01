//! The one way in which RTDB takes connections from clients and peers.
//!
//! [`Listening`] owns what every listener needs: it goes on after a failed accept, it holds no more connections than it has
//! places, it ends a peer that sends or takes nothing, it stops, and it counts. A caller gives its limits and what to do
//! with a stream. No other code accepts a connection (`verification/rtdb/shells/one-listener.json`).
//!
//! What it decides is in [`listen_step`]. Here is the I/O around it.

use std::{future::Future, io, pin::Pin, sync::Arc, sync::atomic::{AtomicU64, Ordering}, task::{Context, Poll}, time::Duration};

use bijection_effects::{Monotonic, Pause, Tick};
use {rtdb_value::error::Result, rtdb_domain::pause::next_pause};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::{Acceptance, BoundListener, NetAddress, NetStream, StreamIo};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod listen_step;
use listen_step::{Alarm, Arrival};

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
    /// Peers that sent no first byte in time.
    pub silent: AtomicU64,
    /// Peers that took nothing of what was written to them for [`AcceptConfig::unread`].
    pub unread: AtomicU64,
}

impl AcceptMetrics {
    pub fn accepted(&self) -> u64 { self.accepted.load(Ordering::Relaxed) }
    pub fn refused_permits(&self) -> u64 { self.refused_permits.load(Ordering::Relaxed) }
    pub fn handshake_failures(&self) -> u64 { self.handshake_failures.load(Ordering::Relaxed) }
    pub fn alpn_mismatches(&self) -> u64 { self.alpn_mismatches.load(Ordering::Relaxed) }
    pub fn silent(&self) -> u64 { self.silent.load(Ordering::Relaxed) }
    pub fn unread(&self) -> u64 { self.unread.load(Ordering::Relaxed) }
}

/// The limits of a [`Listening`].
#[derive(Clone, Debug)]
pub struct AcceptConfig {
    /// The places. As many connections again are told that none is free.
    pub max_connections: usize,
    /// How long a peer has to send its first byte, and to finish its TLS handshake.
    pub handshake_timeout: Duration,
    /// How long a peer may take nothing of what is written to it. A protocol can have less patience.
    pub unread: Duration,
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
}

impl Default for AcceptConfig {
    fn default() -> Self {
        let limits = listen_step::defaults();
        Self {
            max_connections: limits.places,
            handshake_timeout: Duration::from_millis(limits.handshake_ms),
            unread: Duration::from_millis(limits.unread_ms),
            backoff_initial: Duration::from_millis(limits.initial_ms),
            backoff_max: Duration::from_millis(limits.maximum_ms),
        }
    }
}

/// The next connection of `listener`. A failed accept, as for want of a file descriptor, says nothing of the next one, so it
/// is counted and logged, and the listener is asked again after a pause.
async fn next_stream(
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
                tracing::warn!(code = error.code.name, delay_ms = backoff.as_millis() as u64, "Listener accept failed; backing off");
                monotonic.sleep(backoff).await;
            }
        }
    }
}

/// The bytes of an accepted connection, which ends when its peer sends no first byte or takes nothing of what it is offered.
/// A write that waits is the peer's fault alone: its bytes are ready here.
struct Patient {
    inner: Box<dyn StreamIo>,
    monotonic: Arc<dyn Monotonic>,
    metrics: Arc<AcceptMetrics>,
    opened: Tick,
    first: Wait,
    taken: Wait,
}

/// One thing that the peer owes.
struct Wait {
    limit: Duration,
    /// Since when, in nanoseconds after the connection was accepted.
    since: Option<u64>,
    alarm: Option<Pause<'static>>,
}

fn nanos(span: Duration) -> u64 { listen_step::clock_nanos(span.as_nanos()) }

impl Wait {
    fn new(limit: Duration, since: Option<u64>) -> Self { Self { limit, since, alarm: None } }

    /// Notes at `now` whether the peer still owes it, and answers whether it has for too long. The alarm wakes the task, so
    /// that a peer that does nothing is asked about again.
    fn overdue(&mut self, waits: bool, now: u64, monotonic: &Arc<dyn Monotonic>, cx: &mut Context<'_>) -> bool {
        let (since, action) = listen_step::after_poll(self.since, waits, now, nanos(self.limit));
        self.since = since;
        let spent = match action {
            Alarm::Cancel => {
                self.alarm = None;
                return false;
            }
            Alarm::Expire => return true,
            Alarm::Arm(spent) => spent,
        };
        let left = self.limit.saturating_sub(Duration::from_nanos(spent));
        let alarm = self.alarm.get_or_insert_with(|| {
            let monotonic = Arc::clone(monotonic);
            Box::pin(async move { monotonic.sleep(left).await })
        });
        alarm.as_mut().poll(cx).is_ready()
    }
}

impl Patient {
    fn new(inner: Box<dyn StreamIo>, config: &AcceptConfig, metrics: Arc<AcceptMetrics>, monotonic: Arc<dyn Monotonic>) -> Self {
        Self {
            inner, metrics, opened: monotonic.now(), monotonic,
            first: Wait::new(config.handshake_timeout, Some(0)), taken: Wait::new(config.unread, None),
        }
    }

    fn now(&self) -> u64 { nanos(self.monotonic.now().saturating_duration_since(self.opened)) }
}

fn timed_out(text: &'static str) -> io::Error { io::Error::new(io::ErrorKind::TimedOut, text) }

impl AsyncRead for Patient {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        let polled = Pin::new(&mut *this.inner).poll_read(cx, buf);
        // After the first byte the protocol above knows what it waits for.
        if this.first.since.is_some() {
            let now = this.now();
            if this.first.overdue(polled.is_pending(), now, &this.monotonic, cx) {
                this.metrics.silent.fetch_add(1, Ordering::Relaxed);
                return Poll::Ready(Err(timed_out("The peer sent no first byte")));
            }
        }
        polled
    }
}

impl AsyncWrite for Patient {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        let polled = Pin::new(&mut *this.inner).poll_write(cx, buf);
        let now = this.now();
        if this.taken.overdue(polled.is_pending(), now, &this.monotonic, cx) {
            this.metrics.unread.fetch_add(1, Ordering::Relaxed);
            return Poll::Ready(Err(timed_out("The peer stopped reading")));
        }
        polled
    }

    // Neither gives the peer more to take, and a socket answers both at once.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

/// The accept loop of one listener, with its places and its handshakes, each on a task of its own.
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
            permits: Arc::new(Semaphore::new(listen_step::capacity(config.max_connections))),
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

    /// Serves each connection until the shutdown. A connection that finds no place is given to `refuse`, for as long as a
    /// handshake may take. A stream holds its place until it is dropped, also when `serve` hands it to another task.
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
        let places = listen_step::capacity(self.config.max_connections);
        let refusals = Arc::new(Semaphore::new(places));

        loop {
            let mut stream = tokio::select! {
                biased;
                _ = self.shutdown.cancelled() => break,
                _ = tasks.join_next(), if !tasks.is_empty() => continue,
                stream = next_stream(self.listener.as_mut(), &self.config, &self.metrics, self.monotonic.as_ref()) => stream,
            };

            let within = self.config.handshake_timeout;
            let shutdown = connections.clone();
            // Only this loop takes places, so what it reads as free stays free until it takes it.
            let arrival = listen_step::from_permits(
                places as u64, self.permits.available_permits() as u64, refusals.available_permits() as u64,
            );
            let permit = match arrival {
                Arrival::Serve => self.permits.clone().try_acquire_owned().ok(),
                Arrival::Refuse | Arrival::Close => None,
            };
            let Some(permit) = permit else {
                self.metrics.refused_permits.fetch_add(1, Ordering::Relaxed);
                if matches!(arrival, Arrival::Refuse) && let Ok(refusal_permit) = refusals.clone().try_acquire_owned() {
                    let refuse = refuse.clone();
                    let monotonic = self.monotonic.clone();
                    tasks.spawn(async move {
                        let _permit = refusal_permit;
                        shutdown.run_until_cancelled(crate::timeout(monotonic.as_ref(), within, refuse(stream))).await;
                    });
                }
                continue;
            };

            stream.inner = Box::new(Patient::new(stream.inner, &self.config, self.metrics.clone(), self.monotonic.clone()));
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
                                    tracing::warn!(%peer, code = error.code.name, "TLS handshake failed");
                                    return;
                                }
                            };
                            if !listen_step::permits_alpn(alpn_protocols, stream.alpn_protocol()) {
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

#[test]
fn default_listener_prioritises_service_then_refusal_until_both_pools_are_full() {
    use listen_step::from_permits;
    let config = AcceptConfig::default();
    assert_eq!(config.handshake_timeout, Duration::from_secs(10));
    assert_eq!(config.unread, Duration::from_secs(120));
    assert_eq!(config.backoff_initial, Duration::from_millis(10));
    assert_eq!(config.backoff_max, Duration::from_secs(1));
    let places = config.max_connections as u64;
    assert_eq!(places, 256);
    assert_eq!(from_permits(places, 1, places), Arrival::Serve);
    assert_eq!(from_permits(places, 1, 0), Arrival::Serve);
    assert_eq!(from_permits(places, 0, 1), Arrival::Refuse);
    assert_eq!(from_permits(places, 0, 0), Arrival::Close);
    assert_eq!(from_permits(places, u64::MAX, u64::MAX), Arrival::Serve);
    assert_eq!(from_permits(places, 0, u64::MAX), Arrival::Refuse);
    assert_eq!(from_permits(0, u64::MAX, u64::MAX), Arrival::Close);
}

#[test]
fn permit_and_clock_projections_saturate_without_wrapping() {
    use listen_step::{capacity, elapsed, occupied};
    assert_eq!(listen_step::after_poll(Some(11), false, 26, 15), (None, Alarm::Cancel));
    assert_eq!(listen_step::after_poll(Some(11), true, 26, 15), (Some(11), Alarm::Expire));
    assert_eq!(listen_step::after_poll(None, true, 26, 15), (Some(26), Alarm::Arm(0)));
    assert_eq!(listen_step::after_poll(None, true, 26, 0), (Some(26), Alarm::Expire));
    let (active, first) = listen_step::after_poll(None, true, u64::MAX - 2, 2);
    assert_eq!(first, Alarm::Arm(0));
    let (active, second) = listen_step::after_poll(active, true, u64::MAX - 1, 2);
    assert_eq!(second, Alarm::Arm(1));
    assert_eq!(listen_step::after_poll(active, true, u64::MAX, 2).1, Alarm::Expire);
    assert_eq!(listen_step::after_poll(active, false, u64::MAX, 2), (None, Alarm::Cancel));
    assert_eq!(listen_step::after_poll(active, true, u64::MAX, 3).1, Alarm::Arm(2));
    assert_eq!(capacity(0), 1);
    assert_eq!(capacity(9), 9);
    assert_eq!(elapsed(11, 10), 0);
    assert_eq!(elapsed(11, 25), 14);
    assert_eq!(listen_step::alarm(None, 25, 0), Alarm::Cancel);
    assert_eq!(listen_step::alarm(Some(11), 10, 0), Alarm::Arm(0));
    assert_eq!(listen_step::alarm(Some(11), 11, 0), Alarm::Expire);
    assert_eq!(listen_step::alarm(Some(11), 25, 15), Alarm::Arm(14));
    assert_eq!(listen_step::alarm(Some(11), 26, 15), Alarm::Expire);
    assert_eq!(occupied(3, 0), 3);
    assert_eq!(occupied(3, 1), 2);
    assert_eq!(occupied(3, 4), 0);
    assert_eq!(nanos(Duration::from_nanos(u64::MAX - 1)), u64::MAX - 1);
    assert_eq!(nanos(Duration::from_nanos(u64::MAX) + Duration::from_nanos(1)), u64::MAX);
}

#[test]
fn configured_alpn_requires_an_exact_negotiated_protocol() {
    use listen_step::permits_alpn;

    assert!(permits_alpn(&[], None));
    assert!(permits_alpn(&[], Some(b"other")));
    let allowed = [b"h2".to_vec(), b"postgresql".to_vec()];
    assert!(permits_alpn(&allowed, Some(b"postgresql")));
    assert!(!permits_alpn(&allowed, None));
    assert!(!permits_alpn(&allowed, Some(b"postgres")));
    assert!(!permits_alpn(&allowed, Some(b"H2")));
    let other = [b"h3".to_vec(), b"postgresqL".to_vec(), b"h3".to_vec()];
    for protocol in allowed.iter().chain(&other) {
        let negotiated = Some(protocol.as_slice());
        assert_ne!(permits_alpn(&allowed, negotiated), permits_alpn(&other, negotiated));
    }
    assert!(!permits_alpn(&allowed, Some(b"h2\0")));
    assert!(!permits_alpn(&other, Some(b"h2\0")));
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

    /// Serves one connection that sends `greeting`, and writes to it without end. Answers what ended the stream.
    async fn ended_by(greeting: &[u8]) -> (io::ErrorKind, Arc<AcceptMetrics>) {
        let monotonic = rtdb_effects::system::monotonic();
        let net = MemoryNetwork::new(monotonic.clone());
        let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let address = listener.local_addr();
        let metrics = Arc::new(AcceptMetrics::default());
        let stop = CancellationToken::new();
        let limits = AcceptConfig {
            handshake_timeout: Duration::from_millis(50), unread: Duration::from_millis(50), ..Default::default()
        };
        let accept = Listening::new(listener, ListenerMode::Plain, limits, Arc::clone(&metrics), monotonic, stop.clone());
        let (tell, mut ended) = tokio::sync::mpsc::channel(1);
        let serving = tokio::spawn(accept.run(move |mut stream| {
            let tell = tell.clone();
            async move {
                let error = loop {
                    if let Err(error) = stream.read_u8().await { break error; }
                    if let Err(error) = stream.write_all(&[0; 1 << 24]).await { break error; }
                };
                let _ = tell.send(error.kind()).await;
            }
        }, |_| async {}));
        let mut client = net.dial(&address, Duration::from_secs(5)).await.unwrap();
        client.write_all(greeting).await.unwrap();
        let kind = tokio::time::timeout(Duration::from_secs(5), ended.recv()).await.unwrap().unwrap();
        stop.cancel();
        serving.await.unwrap().unwrap();
        (kind, metrics)
    }

    #[tokio::test]
    async fn patient_flushes_buffered_bytes_and_shuts_down_the_writer() {
        let (writer, mut peer) = tokio::io::duplex(8);
        let inner = tokio::io::join(tokio::io::empty(), tokio::io::BufWriter::new(writer));
        let mut patient = Patient::new(
            Box::new(inner), &AcceptConfig::default(), Arc::default(), rtdb_effects::system::monotonic(),
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            patient.write_u8(1).await.unwrap();
            patient.flush().await.unwrap();
            assert_eq!(peer.read_u8().await.unwrap(), 1);
            patient.write_u8(2).await.unwrap();
            patient.shutdown().await.unwrap();
            assert_eq!(peer.read_u8().await.unwrap(), 2);
            assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
        }).await.unwrap();
    }

    #[tokio::test]
    async fn a_peer_that_sends_or_takes_nothing_gives_its_place_back() {
        let (kind, metrics) = ended_by(b"").await;
        assert_eq!((kind, metrics.silent(), metrics.unread()), (io::ErrorKind::TimedOut, 1, 0));
        let (kind, metrics) = ended_by(b"x").await;
        assert_eq!((kind, metrics.silent(), metrics.unread()), (io::ErrorKind::TimedOut, 0, 1));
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
