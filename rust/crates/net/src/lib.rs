//! Network transport port (`Network`), real [`TcpNetwork`], in-memory [`MemoryNetwork`] running the
//! same rustls mTLS over duplex streams, deterministic stream decorator [`faulty::Faulty`], and
//! the `contract` suite that every implementation passes in its tests (Pass O §2, §3.2, N5).
//!
//! A [`NetStream`] is the byte-stream seam (`logkeeper_net::WireStream`) every RTDB protocol codec and
//! session takes: pgwire, gRPC and Flight SQL, cell ingress, health. Sockets are the leaves of
//! [`TcpNetwork`]; [`faulty::Faulty`] drops the one deterministic pipe (`logkeeper_net::SimWire`) under
//! every stream it accepts or dials.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
#[cfg(test)]
mod contract;
#[cfg(any(test, feature = "test-support"))]
pub mod faulty;
pub mod listen;
pub mod memory;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod net_step;
pub mod tcp;

pub mod tls;

use std::{
    fmt, future::Future, io,
    net::SocketAddr,
    pin::Pin,
    str::FromStr,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use logkeeper_net::WireStream;
use rtdb_crypto::ConnectionProof;
use bijection_effects::{Monotonic, Pause, Tick, WallClock, WallTime};
use rtdb_effects::HeldSince;
use rtdb_value::{error::{Anomaly, Result}, stated::Stated};
use rustls_pki_types::CertificateDer;
use tokio::{io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadBuf}, sync::OwnedSemaphorePermit};
use tokio_util::sync::CancellationToken;

use net_step as step;

pub use memory::MemoryNetwork;
pub use tcp::{MemberNetwork, TcpNetwork};
pub use tls::{Acceptance, Hello, HelloPolicy};

/// Address of a listener or dial target on a [`Network`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum NetAddress {
    Tcp(SocketAddr),
    Memory(String),
}

impl NetAddress {
    /// Validates a concrete member endpoint before binding, dialing or admitting it.
    pub fn require_member_family(&self) -> Result<()> {
        match self {
            Self::Tcp(addr) => require_member_address(*addr),
            Self::Memory(_) => Ok(()),
        }
    }

    pub fn memory(name: impl rtdb_value::error::Wording) -> Self {
        Self::Memory(name.worded())
    }

    pub fn ephemeral_memory() -> Self {
        Self::Memory(String::new())
    }

    pub fn as_tcp(&self) -> Option<SocketAddr> {
        match self {
            Self::Tcp(addr) => Some(*addr),
            Self::Memory(_) => None,
        }
    }

    pub fn as_memory(&self) -> Option<&str> {
        match self {
            Self::Memory(name) => Some(name),
            Self::Tcp(_) => None,
        }
    }
}

/// Checks a concrete socket address against the Cell and Logkeeper member address contract.
pub fn require_member_address(address: SocketAddr) -> Result<()> {
    logkeeper_proto::member_address(address).map(drop).map_err(member_address_refusal)
}

/// Checks the syntax of an advertisement and the address family of a literal.
/// DNS names are checked for the address family at resolution.
pub fn check_member_endpoint(endpoint: &str) -> Result<()> {
    if matches!(endpoint.parse(), Ok(NetAddress::Memory(_))) {
        return Ok(());
    }
    match logkeeper_proto::member_endpoint(endpoint) {
        Ok(_) => Ok(()),
        Err(logkeeper_proto::MemberAddressError::NotLiteral) => named_member_endpoint(endpoint).map(drop),
        Err(error) => Err(member_address_refusal(error)),
    }
}

fn named_member_endpoint(endpoint: &str) -> Result<(&str, u16)> {
    endpoint.rsplit_once(':')
        .and_then(|(host, port)| Some((host, port.parse().ok()?)))
        .filter(|(host, port)| {
            let blank_or_control = host.chars().any(|c| c.is_whitespace() || c.is_control());
            step::names_endpoint(*port, host.as_bytes(), blank_or_control)
        })
        .ok_or_else(|| Anomaly::from_code(errors::ADDRESS_KIND, format!("Invalid endpoint {endpoint}")))
}

fn member_address_refusal(error: logkeeper_proto::MemberAddressError) -> Anomaly {
    use logkeeper_proto::MemberAddressError;
    let code = match error {
        MemberAddressError::Ipv4 | MemberAddressError::Ipv4Mapped => errors::MEMBER_IPV4,
        MemberAddressError::NotLiteral | MemberAddressError::NotEndpoint => errors::ADDRESS_KIND,
    };
    Anomaly::from_code(code, error.to_string())
}

impl From<SocketAddr> for NetAddress {
    fn from(addr: SocketAddr) -> Self {
        Self::Tcp(addr)
    }
}

const MEMORY_SCHEME: &str = "mem://";

impl fmt::Display for NetAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(addr) => write!(f, "{addr}"),
            Self::Memory(name) => write!(f, "{MEMORY_SCHEME}{name}"),
        }
    }
}

impl FromStr for NetAddress {
    type Err = Anomaly;

    fn from_str(address: &str) -> Result<Self> {
        if let Some(name) = step::memory_offset(address.as_bytes(), MEMORY_SCHEME.as_bytes())
            .and_then(|start| address.get(start..))
        {
            return Ok(Self::memory(name));
        }
        address.parse::<SocketAddr>().map(Self::Tcp).map_err(|error| {
            Anomaly::from_code(errors::ADDRESS_KIND, format!("Invalid network address {address}: {error}"))
        })
    }
}


struct TlsFacts {
    chain: Option<Vec<CertificateDer<'static>>>,
    sni: Option<String>,
    alpn: Option<Vec<u8>>,
}

/// A connected bidirectional stream returned by [`Network::dial`] or [`BoundListener::accept`].
pub struct NetStream {
    inner: Box<dyn WireStream>,
    peer: NetAddress,
    monotonic: Arc<dyn Monotonic>,
    tls: Option<TlsFacts>,
    permit: Option<OwnedSemaphorePermit>,
    guards: Vec<Box<dyn Send>>,
    expiry: Option<StreamExpiry>,
}

struct StreamExpiry {
    wall: Arc<dyn WallClock>,
    endpoint: WallTime,
    deadline: Tick,
    /// The certificate's remaining lifetime from before the wall sample. The ticks stop while the host is suspended and
    /// the wall clock may be stepped back, so it is also counted through a suspend.
    held: HeldSince,
    lifetime: Duration,
    last_tick: Tick,
    closed: CancellationToken,
    read: Pause<'static>,
    write: Pause<'static>,
}

impl StreamExpiry {
    fn sample_live(&mut self, clock: &dyn Monotonic) -> bool {
        if self.closed.is_cancelled() {
            return false;
        }
        let before = clock.now();
        let wall = self.wall.now();
        let after = clock.now();
        if !step::tick_window(before < self.last_tick, after < before, after >= self.deadline)
            || !step::peer_window(
                self.held.elapsed(clock).as_nanos(), self.lifetime.as_nanos(),
                valid_wall(wall), wall.as_micros(), self.endpoint.as_micros(),
            )
        {
            self.closed.cancel();
            return false;
        }
        self.last_tick = after;
        true
    }

    fn poll(&mut self, clock: &dyn Monotonic, cx: &mut Context<'_>, writing: bool) -> io::Result<()> {
        let timer_ready = self.sample_live(clock).then(|| {
            let timer = if writing { &mut self.write } else { &mut self.read };
            timer.as_mut().poll(cx).is_ready()
        });
        if step::io_after_poll(timer_ready) {
            return Ok(());
        }
        if timer_ready.is_some() {
            self.closed.cancel();
        }
        Err(peer_expired_io())
    }
}

fn valid_wall(time: WallTime) -> bool {
    step::wall_usable(time.as_micros(), time.to_system_time().is_some())
}

fn peer_expired_io() -> io::Error {
    io::Error::new(io::ErrorKind::ConnectionAborted, "The TLS peer certificate expired")
}

impl NetStream {
    pub fn plain(
        inner: impl WireStream,
        peer: NetAddress,
        monotonic: Arc<dyn Monotonic>,
    ) -> Self {
        Self { inner: Box::new(inner), peer, monotonic, tls: None, permit: None, guards: Vec::new(), expiry: None }
    }

    /// Holds a protocol admission guard until the stream closes.
    pub fn with_guard(mut self, guard: impl Send + 'static) -> Self {
        self.guards.push(Box::new(guard));
        self
    }

    /// Verifies the peer at the paired sample and binds the returned certificate lifetime to its stream, which ends as soon as
    /// the certificate's end can have passed ([`rtdb_effects::certificate_cutoff`]).
    pub fn admit_peer_lifetime<T>(
        mut self,
        wall: Arc<dyn WallClock>,
        verify: impl FnOnce(&Self, SystemTime) -> Result<(T, SystemTime)>,
    ) -> Result<(Self, T)> {
        let held = HeldSince::now(self.monotonic.as_ref());
        let before = self.monotonic.now();
        let now = wall.now();
        let after = self.monotonic.now();
        if !step::can_bind(self.is_tls(), self.expiry.is_some(), after < before) {
            return Err(Anomaly::from_code(errors::TLS_PEER_EXPIRED, "The TLS channel cannot admit this peer certificate lifetime"));
        }
        let verified_at = now.to_system_time().filter(|_| valid_wall(now))
            .ok_or_else(|| Anomaly::from_code(errors::TLS_PEER_EXPIRED, "The TLS handshake wall sample is invalid"))?;
        let (peer, endpoint) = verify(&self, verified_at)?;
        let endpoint = rtdb_effects::certificate_cutoff(WallTime::from_system_time(endpoint));
        if !step::stands_at(valid_wall(endpoint), now.as_micros(), endpoint.as_micros()) {
            return Err(Anomaly::from_code(errors::TLS_PEER_EXPIRED, "The TLS peer certificate expired at admission"));
        }
        let deadline = endpoint.duration_since(now).and_then(|remaining| before.checked_add(remaining))
            .ok_or_else(|| Anomaly::from_code(errors::TLS_PEER_EXPIRED, "The TLS certificate lifetime is outside the clock range"))?;
        let lifetime = deadline.saturating_duration_since(before);
        let closed = CancellationToken::new();
        let wait = || -> Pause<'static> {
            let clock = Arc::clone(&self.monotonic);
            let closed = closed.clone();
            Box::pin(async move {
                tokio::select! {
                    biased;
                    _ = clock.sleep_until(deadline) => (),
                    _ = closed.cancelled() => (),
                }
            })
        };
        let mut expiry = StreamExpiry { wall, endpoint, deadline, held, lifetime, last_tick: after, read: wait(), write: wait(), closed };
        if !expiry.sample_live(self.monotonic.as_ref()) {
            return Err(Anomaly::from_code(errors::TLS_PEER_EXPIRED, "The TLS peer certificate expired at admission"));
        }
        self.expiry = Some(expiry);
        Ok((self, peer))
    }

    pub fn peer_deadline(&self) -> Option<Tick> {
        self.expiry.as_ref().map(|expiry| expiry.deadline)
    }

    pub fn check_peer_lifetime(&mut self) -> Result<()> {
        let clock = self.monotonic.as_ref();
        if step::live_peer(self.expiry.as_mut().map(|expiry| expiry.sample_live(clock))) {
            Ok(())
        } else {
            Err(Anomaly::from_code(errors::TLS_PEER_EXPIRED, "The stream has no live peer certificate"))
        }
    }

    fn poll_peer_expiry(&mut self, cx: &mut Context<'_>, writing: bool) -> io::Result<()> {
        if let Some(expiry) = &mut self.expiry {
            expiry.poll(self.monotonic.as_ref(), cx, writing)?;
        }
        Ok(())
    }

    pub fn peer_addr(&self) -> &NetAddress {
        &self.peer
    }

    pub fn peer_chain(&self) -> Option<&[CertificateDer<'static>]> {
        self.tls.as_ref()?.chain.as_deref()
    }

    pub fn connection_proof(&self) -> Result<ConnectionProof> {
        match step::peer_leaf(self.peer_chain()) {
            Some(cert) => ConnectionProof::from_x509_der(cert.as_ref()),
            None => Ok(ConnectionProof::Anonymous),
        }
    }

    pub fn server_name(&self) -> Option<&str> {
        self.tls.as_ref()?.sni.as_deref()
    }

    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.tls.as_ref()?.alpn.as_deref()
    }

    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }
}

impl AsyncRead for NetStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let cut_short = if rtdb_effects::buggify!("net::short_read") { step::short_part(buf.remaining()) } else { None };
        if let Some(limit) = cut_short {
            let mut part = ReadBuf::new(buf.initialize_unfilled_to(limit));
            self.poll_peer_expiry(cx, false)?;
            std::task::ready!(Pin::new(&mut *self.inner).poll_read(cx, &mut part))?;
            let read = part.filled().len();
            buf.advance(read);
            return Poll::Ready(Ok(()));
        }
        self.poll_peer_expiry(cx, false)?;
        Pin::new(&mut *self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for NetStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let buf = step::write_prefix(buf, rtdb_effects::buggify!("net::short_write"));
        self.poll_peer_expiry(cx, true)?;
        Pin::new(&mut *self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_peer_expiry(cx, true)?;
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_peer_expiry(cx, true)?;
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

/// Passive listener bound on a [`Network`].
#[async_trait]
pub trait BoundListener: Send + Sync {
    fn local_addr(&self) -> NetAddress;
    async fn accept(&mut self) -> Result<NetStream>;
}

/// Passive byte transport. Accepting and dialing always return plain streams.
#[async_trait]
pub trait Network: Send + Sync {
    /// Bind on the calling reactor. Simulated networks must never open host sockets.
    fn bind_reuse_port(&self, _address: SocketAddr) -> Result<Box<dyn BoundListener>> {
        Err(Anomaly::from_code(errors::BIND_FAILED, "This network does not support port sharing"))
    }
    fn monotonic(&self) -> &Arc<dyn Monotonic>;
    async fn bind(&self, addr: NetAddress) -> Result<Box<dyn BoundListener>>;
    async fn dial(&self, addr: &NetAddress, within: Duration) -> Result<NetStream>;
    async fn resolve(&self, host: &str, port: u16, within: Duration) -> Result<Vec<NetAddress>>;
}

#[async_trait]
impl<N: Network + ?Sized> Network for Arc<N> {
    fn bind_reuse_port(&self, address: SocketAddr) -> Result<Box<dyn BoundListener>> {
        (**self).bind_reuse_port(address)
    }

    fn monotonic(&self) -> &Arc<dyn Monotonic> {
        (**self).monotonic()
    }

    async fn bind(&self, addr: NetAddress) -> Result<Box<dyn BoundListener>> {
        (**self).bind(addr).await
    }

    async fn dial(&self, addr: &NetAddress, within: Duration) -> Result<NetStream> {
        (**self).dial(addr, within).await
    }

    async fn resolve(&self, host: &str, port: u16, within: Duration) -> Result<Vec<NetAddress>> {
        (**self).resolve(host, port, within).await
    }
}

/// The addresses of a member name, once each is known to be in the member address family.
async fn resolve_members(network: &dyn Network, host: &str, port: u16, within: Duration) -> Result<Vec<NetAddress>> {
    let addrs = network.resolve(host, port, within).await?;
    for addr in &addrs {
        addr.require_member_family()?;
    }
    Ok(addrs)
}

/// Resolve and try an advertised Cell member endpoint within one budget.
/// Every returned address must be in the member address family.
pub async fn dial_name(network: &dyn Network, address: &str, within: Duration) -> Result<NetStream> {
    if let Ok(addr) = address.parse::<NetAddress>() {
        addr.require_member_family()?;
        return network.dial(&addr, within).await;
    }

    let (host, port) = named_member_endpoint(address)?;
    let clock = network.monotonic();
    let deadline = clock.now().saturating_add(within);
    let addrs = resolve_members(network, host, port, within).await?;
    let mut last_error = Anomaly::from_code(errors::DIAL_FAILED, format!("No reachable address for {address}"));
    for addr in addrs {
        let remaining = deadline - clock.now();
        if !step::may_dial(remaining.as_nanos()) { break; }
        match network.dial(&addr, remaining).await {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = error,
        }
    }
    Err(last_error)
}

/// The `stated` bytes that a peer says follow, of which the caller grants `grant`. Room is made as they arrive.
pub async fn read_stated(stream: &mut (impl AsyncRead + Unpin), stated: u32, grant: usize) -> std::io::Result<Vec<u8>> {
    let mut arriving = Stated::new(u64::from(stated)).arriving(grant)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidData, format!("A peer states {stated} bytes, and {grant} are granted")))?;
    let mut bytes = Vec::new();
    while let Some(next) = arriving.step() {
        bytes.resize(next.end, 0);
        stream.read_exact(bytes.split_at_mut(next.start).1).await?;
    }
    Ok(bytes)
}

/// Waits for an operation using the supplied effects clock.
pub async fn timeout<T>(
    monotonic: &dyn Monotonic,
    within: Duration,
    operation: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = monotonic.sleep(within) => None,
        result = operation => Some(result),
    }
}
