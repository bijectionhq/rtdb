use std::{convert::Infallible, future::Future, io::{self, IoSlice}, net::SocketAddr, pin::Pin, sync::{Arc, Mutex}, task::{Context, Poll}};
#[cfg(feature = "multi")]
use std::net::IpAddr;
use arrow_flight::flight_service_server::FlightServiceServer;
use futures::{Stream, StreamExt, task::AtomicWaker};
use rtdb_cell::peer::Transport;
use sha2::{Digest, Sha256};
use rtdb_auth::Authenticator;
use rtdb_session::node_runtime::Node;
use rtdb_auth::Clock;
use rtdb_cell::database_handle::delivery::{DeliveryCutoff, DeliveryGrant};
use rtdb_value::error::{Anomaly, Result};
use tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, net::{TcpListener, TcpStream}, sync::{mpsc, watch}};
use tokio_rustls::{TlsAcceptor, rustls, server::TlsStream};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{body::Body, codegen::{Service as HttpService, http}, server::NamedService, transport::server::{Connected, TcpConnectInfo}};
use crate::{FlightConfig, service::Service};

mod egress_gate;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServerStatus { pub active_calls: usize, pub sessions: usize, pub transactions: usize, pub prepared_statements: usize, pub stopped: bool }
#[derive(Clone)]
pub struct ServerHandle {
    address: SocketAddr, cancellation: CancellationToken, status: watch::Receiver<ServerStatus>,
    pooled: mpsc::Sender<AcceptedFlight>,
}
impl ServerHandle {
    pub fn address(&self) -> SocketAddr { self.address }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
    pub fn status(&self) -> ServerStatus { self.status.borrow().clone() }
    pub fn watch_status(&self) -> watch::Receiver<ServerStatus> { self.status.clone() }
    pub fn accept_pool_client(&self, stream: TlsStream<TcpStream>, remote: SocketAddr) -> Result<()> {
        let certificate = stream.get_ref().1.peer_certificates()
            .and_then(|chain| chain.first()).map(|cert| Sha256::digest(cert.as_ref()).into());
        self.accept_pooled(Box::new(stream), Some(remote), certificate, false)
    }

    pub fn accept_pool_relay(&self, stream: Box<dyn Transport>, certificate: Option<[u8; 32]>, remote: Option<SocketAddr>) -> Result<()> {
        self.accept_pooled(stream, remote, certificate, true)
    }

    fn accept_pooled(&self, stream: Box<dyn Transport>, remote: Option<SocketAddr>, certificate: Option<[u8; 32]>, relayed: bool) -> Result<()> {
        self.pooled.try_send(AcceptedFlight::new(ConnectionIo {
            peer: TcpConnectInfo { local_addr: Some(self.address), remote_addr: remote },
            stream: FlightEgressIo::new(stream, Arc::new(FlightEgress::default())),
            cancellation: Box::pin(self.cancellation.clone().cancelled_owned()),
            client_certificate: certificate,
            relayed,
        })).map_err(|_| network("The pool Flight listener cannot accept this connection"))
    }

}
pub struct ServerDriver {
    listener: Option<TcpListener>, service: Service, tls: Option<TlsAcceptor>,
    pooled: Option<mpsc::Receiver<AcceptedFlight>>,
}

pub(crate) enum Binding {
    Ordinary,
    Standalone,
    #[cfg(feature = "multi")]
    Follower(crate::follower::FollowerRoute),
}

#[cfg(feature = "multi")]
fn timed_store_address(address: IpAddr) -> bool {
    match address.to_canonical() {
        IpAddr::V4(ip) => ip.is_loopback() || ip.is_private(),
        IpAddr::V6(ip) => ip.is_loopback() || ip.is_unique_local(),
    }
}

impl ServerDriver {
    /// Binds the insecure Flight endpoint without spawning a task.
    /// The owner runs this driver and cancels its handle, then joins `run`, before closing the node.
    pub async fn bind(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>) -> Result<(ServerHandle, Self)> {
        let clock = node.clock().clone();
        Self::bind_with_clock(config, node, authenticator, clock).await
    }
    /// Binds the private TLS listener for the installed native database.
    pub async fn bind_standalone(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, tls: rustls::ServerConfig) -> Result<(ServerHandle, Self)> {
        if !config.address.ip().is_loopback()
            || config.forwarded_peer.is_some() || config.playground
        {
            return Err(Anomaly::incorrect("rtdb.flight-sql/standalone", "Installed Flight requires a private native listener"));
        }
        config.validate(Some("xtdb"))?;
        Self::bind_private_tls(config, node, authenticator, tls, Binding::Standalone).await
    }

    pub async fn bind_loopback_tls(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, tls: rustls::ServerConfig) -> Result<(ServerHandle, Self)> {
        if !config.address.ip().is_loopback() {
            return Err(Anomaly::incorrect("rtdb.flight-sql/development-tls", "Development Flight TLS requires a loopback address"));
        }
        config.validate(None)?;
        Self::bind_private_tls(config, node, authenticator, tls, Binding::Ordinary).await
    }

    /// Bind the commissioned timed Store writer to one private TLS interface.
    #[cfg(feature = "multi")]
    pub async fn bind_timed_store_tls(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, tls: rustls::ServerConfig) -> Result<(ServerHandle, Self)> {
        if config.timed_store_writer.is_none() || !timed_store_address(config.address.ip()) {
            return Err(Anomaly::incorrect(
                "rtdb.flight-sql/timed-store-listener",
                "Timed Store requires a commissioned clock and an explicit loopback, RFC 1918 or IPv6 unique-local address",
            ));
        }
        config.validate(None)?;
        Self::bind_private_tls(config, node, authenticator, tls, Binding::Ordinary).await
    }

    async fn bind_private_tls(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, mut tls: rustls::ServerConfig, binding: Binding) -> Result<(ServerHandle, Self)> {
        tls.alpn_protocols = vec![b"h2".to_vec()];
        let listener = TcpListener::bind(config.address).await.map_err(network)?;
        let clock = node.clock().clone();
        Self::bind_listener(config, node, authenticator, clock, Some(TlsAcceptor::from(Arc::new(tls))), listener, binding)
    }
    pub async fn bind_with_clock(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, clock: Arc<dyn Clock>) -> Result<(ServerHandle, Self)> {
        config.validate(None)?;
        let listener = TcpListener::bind(config.address).await.map_err(network)?;
        Self::bind_listener(config, node, authenticator, clock, None, listener, Binding::Ordinary)
    }
    /// Binds TLS Flight for one positively assigned Multi follower.
    /// Run the driver once and join it after shutting down its handle.
    #[cfg(feature = "multi")]
    pub async fn bind_follower(
        address: SocketAddr, node: Node, authenticator: Arc<Authenticator>, mut tls: rustls::ServerConfig,
        assignment: crate::NativeFollowerAssignment, attachment: &Arc<rtdb_session::node_runtime::Database>, reader: rtdb_session::serving::MultiFollower,
    ) -> Result<(ServerHandle, Self)> {
        if !address.ip().is_loopback() {
            return Err(Anomaly::incorrect("rtdb/follower-assignment", "The follower listener requires a loopback address"));
        }
        let config = FlightConfig { address, ..FlightConfig::default() };
        config.validate(None)?;
        let listener = TcpListener::bind(address).await.map_err(network)?;
        let endpoint = listener.local_addr().map_err(network)?;
        let route = crate::follower::FollowerRoute::new(assignment, endpoint, attachment, reader)?;
        route.current(&node)?;
        tls.alpn_protocols = vec![b"h2".to_vec()];
        let clock = node.clock().clone();
        Self::bind_listener(config, node, authenticator, clock, Some(TlsAcceptor::from(Arc::new(tls))), listener, Binding::Follower(route))
    }
    fn bind_listener(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, clock: Arc<dyn Clock>, tls: Option<TlsAcceptor>, listener: TcpListener, binding: Binding) -> Result<(ServerHandle, Self)> {
        #[cfg(feature = "multi")]
        if config.timed_store_writer.is_some() && (tls.is_none() || !matches!(&binding, Binding::Ordinary)) {
            return Err(Anomaly::incorrect("rtdb.flight-sql/timed-store-listener", "Timed Store requires an ordinary TLS writer listener"));
        }
        let address = listener.local_addr().map_err(network)?;
        Self::with_incoming(config, node, authenticator, clock, address, Some(listener), tls, binding)
    }

    fn with_incoming(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, clock: Arc<dyn Clock>, address: SocketAddr, listener: Option<TcpListener>, tls: Option<TlsAcceptor>, binding: Binding) -> Result<(ServerHandle, Self)> {
        let cancellation = node.cancellation().child_token();
        let (sender, receiver) = watch::channel(ServerStatus::default());
        let service = Service::new(node, authenticator, config, clock, cancellation.clone(), sender, binding)?;
        let (send, receive) = mpsc::channel(32);
        Ok((ServerHandle { address, cancellation, status: receiver, pooled: send }, Self { listener, service, tls, pooled: Some(receive) }))
    }

    #[cfg(all(test, feature = "multi"))]
    pub(crate) fn for_dst(config: FlightConfig, node: Node, authenticator: Arc<Authenticator>, clock: Arc<dyn Clock>) -> Result<(ServerHandle, Self)> {
        config.validate(None)?;
        let address = config.address;
        Self::with_incoming(config, node, authenticator, clock, address, None, None, Binding::Ordinary)
    }

    #[cfg(all(test, feature = "multi"))]
    pub(crate) async fn run_dst(
        self,
        incoming: tokio::sync::mpsc::Receiver<tokio::io::DuplexStream>,
        io: rtdb_simulation::scheduler::Io,
        placement: u64,
    ) -> Result<()> {
        let cancellation = self.service.0.cancellation.clone();
        let address = self.service.0.config.address;
        let incoming = tokio_stream::wrappers::ReceiverStream::new(incoming).map(move |stream| Ok(ConnectionIo {
            peer: TcpConnectInfo { local_addr: Some(address), remote_addr: Some(address) },
            stream: FlightEgressIo::new(stream, Arc::new(FlightEgress::default())),
            cancellation: Box::pin(cancellation.clone().cancelled_owned()),
            client_certificate: None, relayed: false,
        }));
        let service = crate::dst::ScheduledFlight::new(self.grpc_service(), io, placement);
        self.run_incoming(incoming, service).await
    }

    pub async fn run(mut self) -> Result<()> {
        let listener = self.listener.take().expect("unstarted Flight driver");
        let cancellation = self.service.0.cancellation.clone();
        let incoming_cancel = cancellation.clone();
        let incoming = TcpListenerStream::new(listener).map(move |result| {
            result.and_then(|stream| stream.set_nodelay(true).map(|()| ConnectionIo {
                peer: stream.connect_info(),
                stream: FlightEgressIo::new(stream, Arc::new(FlightEgress::default())),
                cancellation: Box::pin(incoming_cancel.clone().cancelled_owned()),
                client_certificate: None, relayed: false,
            }))
        });
        let service = self.grpc_service();
        let pooled = tokio_stream::wrappers::ReceiverStream::new(self.pooled.take().expect("unstarted Flight driver")).map(Ok);
        match self.tls.take() {
            Some(tls) => {
                let incoming = incoming.map(move |connection| {
                    let tls = tls.clone();
                    async move {
                        match connection {
                            Ok(connection) => TlsConnection::accept(tls, connection).await.map(Ok),
                            Err(error) => Some(Err(error)),
                        }
                    }
                }).buffer_unordered(32).filter_map(std::future::ready);
                let incoming = incoming.map(|result| result.map(AcceptedFlight::new));
                self.run_incoming(futures::stream::select(incoming, pooled), service).await
            }
            None => {
                let incoming = incoming.map(|result| result.map(AcceptedFlight::new));
                self.run_incoming(futures::stream::select(incoming, pooled), service).await
            }

        }
    }

    fn grpc_service(&self) -> crate::trace_scope::TraceScope<FlightServiceServer<Service>> {
        let server = FlightServiceServer::new(self.service.clone())
            .max_decoding_message_size(self.service.request_bytes())
            .max_encoding_message_size(self.service.0.config.maximum_message_bytes);
        crate::trace_scope::TraceScope(server)
    }

    async fn run_incoming<I, S>(self, incoming: impl Stream<Item = io::Result<I>> + Send + 'static, service: S) -> Result<()>
    where
        I: AsyncRead + AsyncWrite + Connected<ConnectInfo = FlightConnectInfo> + Send + Unpin + 'static,
        S: HttpService<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + NamedService + Clone + Send + Sync + 'static,
        S::Future: Send + 'static,
    {
        let cancellation = self.service.0.cancellation.clone();
        let mut http = tonic::transport::Server::builder().http2_max_header_list_size(8192);
        let server = http.add_service(service);
        let serving = server.serve_with_incoming_shutdown(incoming, cancellation.clone().cancelled_owned());
        tokio::pin!(serving);
        let mut sweep = tokio::time::interval(self.service.0.config.sweep_interval);
        let result = loop { tokio::select! { result = &mut serving => break result.map_err(network), _ = sweep.tick() => self.service.sweep() } };
        cancellation.cancel(); self.service.close();
        let mut status = self.service.0.status.subscribe();
        while status.borrow_and_update().active_calls != 0 { if status.changed().await.is_err() { break; } }
        self.service.0.status.send_modify(|status| status.stopped = true); result
    }
}
impl Drop for ServerDriver { fn drop(&mut self) { self.service.0.cancellation.cancel(); self.service.close(); } }
#[derive(Clone)]
pub(crate) struct FlightConnectInfo {
    pub(crate) peer: TcpConnectInfo,
    pub(crate) egress: Arc<FlightEgress>,
    pub(crate) client_certificate: Option<[u8; 32]>,
    pub(crate) relayed: bool,
}

#[derive(Default)]
pub struct FlightEgress {
    state: Mutex<EgressState>,
    socket: AtomicWaker,
}

#[derive(Default)]
struct EgressState {
    cutoff: Option<DeliveryCutoff>,
    closed: bool,
    grants: Vec<DeliveryGrant>,
    store_replies: Vec<(crate::store::StoreReplyGuard, Option<Arc<rtdb_session::connection::StoreReadLease>>)>,
}

impl FlightEgress {
    pub(crate) fn admit(&self, grant: DeliveryGrant, relay: Option<DeliveryCutoff>) -> Result<()> {
        grant.check()?;
        if let (Some(grant), Some(relay)) = (grant.transport_deadline(), relay) && !grant.covers(relay) {
            return Err(network(expired()));
        }
        let Some(cutoff) = relay.or_else(|| grant.transport_deadline()) else {
            grant.observe_answer();
            return Ok(());
        };
        let mut state = self.state.lock().expect("Flight egress state");
        state.restrict(cutoff).map_err(network)?;
        grant.check()?;
        grant.observe_answer();
        state.grants.push(grant);
        drop(state);
        self.socket.wake();
        Ok(())
    }

    /// Retains the issuer's exclusive cutoff for downstream socket writes.
    pub fn restrict(&self, cutoff: DeliveryCutoff) -> io::Result<()> {
        self.state.lock().expect("Flight egress state").restrict(cutoff)?;
        self.socket.wake();
        Ok(())
    }

    pub(crate) fn retain_store_reply(
        &self,
        guard: crate::store::StoreReplyGuard,
        reader: Option<Arc<rtdb_session::connection::StoreReadLease>>,
    ) -> io::Result<()> {
        let mut state = self.state.lock().expect("Flight egress state");
        let cutoff_live = state.cutoff.is_none_or(|cutoff| cutoff.is_live());
        let grants_live = state.grants.iter().all(|grant| grant.check().is_ok());
        if !egress_gate::admits_egress(state.closed, cutoff_live, grants_live) {
            return Err(expired());
        }
        state.store_replies.push((guard, reader));
        Ok(())
    }

    fn cutoff(&self, cx: &mut Context<'_>) -> io::Result<Option<DeliveryCutoff>> {
        self.socket.register(cx.waker());
        let state = self.state.lock().expect("Flight egress state");
        let cutoff_live = state.cutoff.is_none_or(|cutoff| cutoff.is_live());
        let grants_live = state.grants.iter().all(|grant| grant.check().is_ok());
        if !egress_gate::admits_egress(state.closed, cutoff_live, grants_live) { return Err(expired()); }
        Ok(state.cutoff)
    }

    fn close(&self) {
        let mut state = self.state.lock().expect("Flight egress state");
        state.closed = true;
        let grants = std::mem::take(&mut state.grants);
        let store_replies = std::mem::take(&mut state.store_replies);
        drop(state);
        drop(grants);
        drop(store_replies);
    }
}

impl EgressState {
    fn restrict(&mut self, cutoff: DeliveryCutoff) -> io::Result<()> {
        let prior_live = self.cutoff.is_none_or(|prior| prior.is_live());
        if !egress_gate::admits_restrict(self.closed, cutoff.is_live(), prior_live) {
            return Err(expired());
        }
        self.cutoff = Some(self.cutoff.map_or(cutoff, |prior| prior.earlier(cutoff)));
        Ok(())
    }
}

fn expired() -> io::Error { io::Error::new(io::ErrorKind::TimedOut, "The Flight answer delivery deadline expired") }

/// Guards the connection after HTTP/2 accepts a protected reply into its own queues.
/// A multiplexed connection carries its earliest cutoff until it closes.
pub struct FlightEgressIo<W> {
    stream: W,
    egress: Arc<FlightEgress>,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl<W> FlightEgressIo<W> {
    pub fn new(stream: W, egress: Arc<FlightEgress>) -> Self { Self { stream, egress, timer: None } }

    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if let Some(cutoff) = self.egress.cutoff(cx)? {
            let cutoff = cutoff.instant();
            let timer = self.timer.get_or_insert_with(|| Box::pin(tokio::time::sleep_until(cutoff)));
            if timer.deadline() != cutoff { timer.as_mut().reset(cutoff); }
            if timer.as_mut().poll(cx).is_ready() { return Err(expired()); }
        }
        Ok(())
    }
}

impl<W> Drop for FlightEgressIo<W> { fn drop(&mut self) { self.egress.close(); } }

impl<W: AsyncRead + Unpin> AsyncRead for FlightEgressIo<W> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for FlightEgressIo<W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }
    fn is_write_vectored(&self) -> bool { self.stream.is_write_vectored() }
    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write_vectored(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

struct AcceptedFlight {
    stream: Box<dyn Transport>,
    info: FlightConnectInfo,
}

impl AcceptedFlight {
    fn new(stream: impl Transport + Connected<ConnectInfo = FlightConnectInfo> + 'static) -> Self {
        Self { info: stream.connect_info(), stream: Box::new(stream) }
    }
}

impl Connected for AcceptedFlight {
    type ConnectInfo = FlightConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo { self.info.clone() }
}

impl AsyncRead for AcceptedFlight {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for AcceptedFlight {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

struct ConnectionIo<T = TcpStream> {
    stream: FlightEgressIo<T>,
    peer: TcpConnectInfo,
    cancellation: Pin<Box<dyn Future<Output = ()> + Send>>,
    client_certificate: Option<[u8; 32]>,
    relayed: bool,
}

struct TlsConnection {
    stream: TlsStream<ConnectionIo>,
    info: FlightConnectInfo,
}

impl TlsConnection {
    async fn accept(tls: TlsAcceptor, connection: ConnectionIo) -> Option<Self> {
        let mut info = connection.connect_info();
        let stream = tokio::time::timeout(std::time::Duration::from_secs(5), tls.accept(connection))
            .await.ok()?.ok()?;
        info.client_certificate = stream.get_ref().1.peer_certificates()
            .and_then(|chain| chain.first()).map(|cert| Sha256::digest(cert.as_ref()).into());
        (stream.get_ref().1.alpn_protocol() == Some(b"h2".as_slice())).then_some(Self { stream, info })
    }
}

impl Connected for TlsConnection {
    type ConnectInfo = FlightConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo { self.info.clone() }
}

impl AsyncRead for TlsConnection {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl AsyncWrite for TlsConnection {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

impl<T> Connected for ConnectionIo<T> {
    type ConnectInfo = FlightConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        FlightConnectInfo { peer: self.peer.clone(), egress: self.stream.egress.clone(), client_certificate: self.client_certificate, relayed: self.relayed }
    }
}

impl<T> ConnectionIo<T> {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.cancellation.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "Flight server stopped"));
        }
        Ok(())
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for ConnectionIo<T> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> { self.check(cx)?; Pin::new(&mut self.stream).poll_read(cx, buffer) }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for ConnectionIo<T> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> { self.check(cx)?; Pin::new(&mut self.stream).poll_write(cx, bytes) }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { self.check(cx)?; Pin::new(&mut self.stream).poll_flush(cx) }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> { Pin::new(&mut self.stream).poll_shutdown(cx) }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_unit_store::{HeldView, ReadLease, sealing::PlaintextView};
    use rtdb_budget::memory::MemoryBudget;
    use tokio::io::AsyncWriteExt;

    #[cfg(feature = "multi")]
    #[test]
    fn timed_store_binds_only_explicit_private_addresses() {
        for address in ["127.0.0.1", "::1", "10.0.0.1", "172.16.0.1", "172.31.255.254", "192.168.0.1", "fd00::1", "::ffff:10.0.0.1"] {
            assert!(timed_store_address(address.parse().unwrap()), "{address}");
        }
        for address in ["0.0.0.0", "::", "172.15.0.1", "172.32.0.1", "100.64.0.1", "169.254.0.1", "224.0.0.1", "fe80::1", "2001:db8::1", "::ffff:192.0.2.1"] {
            assert!(!timed_store_address(address.parse().unwrap()), "{address}");
        }
    }

    #[tokio::test]
    async fn queued_flight_bytes_require_the_original_grant_at_the_socket() {
        let time = Arc::new(AtomicI64::new(0));
        let clock = {
            let time = time.clone();
            Arc::new(move || time.load(Ordering::Relaxed))
        };
        let view = PlaintextView::new(MemoryBudget::new(64 << 10), &rtdb_testkit::TestHostClock);
        let grant = view.grant().await.unwrap().holding(
            HeldView::new(Arc::new(())), Some(Arc::new(ReadLease::new(2_000_000, clock))),
        );
        let egress = Arc::new(FlightEgress::default());
        egress.admit(grant.into(), None).unwrap();
        let mut output = Vec::new();

        time.store(2_000_000, Ordering::Relaxed);
        let error = FlightEgressIo::new(&mut output, egress).write_all(b"queued HTTP/2 body").await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(output.is_empty());
    }
}

fn network(error: impl std::fmt::Display) -> Anomaly { Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.flight-sql/transport", error.to_string()) }
