use std::{future::Future, io, net::SocketAddr, pin::Pin, sync::Arc, task::{Context, Poll}};
#[cfg(feature = "multi")]
use std::net::IpAddr;
use arrow_flight::flight_service_server::FlightServiceServer;
use futures::{Stream, StreamExt};
use rtdb_cell::peer::Transport;
use rtdb_crypto::ConnectionProof;
use rtdb_auth::Authenticator;
use rtdb_session::node_runtime::Node;
use rtdb_effects::WallClock;
use rtdb_cell::database_handle::delivery::egress::{ConnectionEgress, EgressIo};
use rtdb_session::admission::origin::{Connection, RequestOrigin};
use rtdb_value::error::{Anomaly, Result};
use tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, net::{TcpListener, TcpStream}, sync::{mpsc, watch}};
use tokio_rustls::{TlsAcceptor, rustls, server::TlsStream};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_util::sync::CancellationToken;
use tonic::{service::Routes, transport::server::{Connected, TcpConnectInfo}};
use rtdb_native_api::grpc::{GrpcPathRouter, GrpcServices};
use crate::{FlightPorts, FlightTransport, service::Service};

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
        let proof = match stream.get_ref().1.peer_certificates().and_then(|chain| chain.first()) {
            Some(cert) => ConnectionProof::from_x509_der(cert.as_ref())?,
            None => ConnectionProof::Anonymous,
        };
        self.accept_pooled(Box::new(stream), Some(remote), proof, false)
    }

    pub fn accept_pool_relay(&self, stream: Box<dyn Transport>, proof: ConnectionProof, remote: Option<SocketAddr>) -> Result<()> {
        self.accept_pooled(stream, remote, proof, true)
    }

    /// Hands an already-accepted stream (from `rtdb-host`'s `AcceptLoop`) to this Flight SQL server.
    pub fn serve_connection(&self, stream: Box<dyn Transport>, remote: Option<SocketAddr>, proof: ConnectionProof) -> Result<()> {
        self.accept_pooled(stream, remote, proof, false)
    }

    fn accept_pooled(&self, stream: Box<dyn Transport>, remote: Option<SocketAddr>, proof: ConnectionProof, relayed: bool) -> Result<()> {
        self.pooled.try_send(AcceptedFlight::new(ConnectionIo {
            peer: TcpConnectInfo { local_addr: Some(self.address), remote_addr: remote },
            stream: EgressIo::new(stream, Arc::new(ConnectionEgress::default())),
            cancellation: Box::pin(self.cancellation.clone().cancelled_owned()),
            proof,
            relayed,
        })).map_err(|_| network("The pool Flight listener cannot accept this connection"))
    }

}
pub struct ServerDriver {
    listener: Option<TcpListener>, service: Service, tls: Option<TlsAcceptor>,
    pooled: Option<mpsc::Receiver<AcceptedFlight>>,
    grpc: GrpcServices,
}

pub(crate) enum Binding {
    Ordinary,
    Standalone,
}

impl ServerDriver {
    /// Binds the insecure Flight endpoint without spawning a task.
    /// The owner runs this driver and cancels its handle, then joins `run`, before closing the node.
    pub async fn bind(transport: FlightTransport, ports: FlightPorts, node: Node, authenticator: Arc<Authenticator>) -> Result<(ServerHandle, Self)> {
        let clock = node.clock().clone();
        Self::bind_with_clock(transport, ports, node, authenticator, clock).await
    }
    /// Binds the private TLS listener for the installed native database.
    pub async fn bind_standalone(transport: FlightTransport, node: Node, authenticator: Arc<Authenticator>, tls: rustls::ServerConfig) -> Result<(ServerHandle, Self)> {
        if !transport.address.ip().is_loopback() {
            return Err(Anomaly::incorrect("rtdb.flight-sql/standalone", "Installed Flight requires a private native listener"));
        }
        transport.validate()?;
        Self::bind_private_tls(transport, FlightPorts::default(), node, authenticator, tls, Binding::Standalone).await
    }

    pub async fn bind_loopback_tls(transport: FlightTransport, ports: FlightPorts, node: Node, authenticator: Arc<Authenticator>, tls: rustls::ServerConfig) -> Result<(ServerHandle, Self)> {
        if !transport.address.ip().is_loopback() {
            return Err(Anomaly::incorrect("rtdb.flight-sql/development-tls", "Development Flight TLS requires a loopback address"));
        }
        transport.validate()?;
        Self::bind_private_tls(transport, ports, node, authenticator, tls, Binding::Ordinary).await
    }

    async fn bind_private_tls(transport: FlightTransport, ports: FlightPorts, node: Node, authenticator: Arc<Authenticator>, mut tls: rustls::ServerConfig, binding: Binding) -> Result<(ServerHandle, Self)> {
        tls.alpn_protocols = vec![b"h2".to_vec()];
        let listener = TcpListener::bind(transport.address).await.map_err(network)?;
        let clock = node.clock().clone();
        Self::bind_listener(transport, ports, node, authenticator, clock, Some(TlsAcceptor::from(Arc::new(tls))), listener, binding)
    }
    /// Builds a Flight SQL server driven solely by accepted connections pushed via [`ServerHandle::serve_connection`],
    /// [`ServerHandle::accept_pool_client`], or [`ServerHandle::accept_pool_relay`] (used when `rtdb-host`'s
    /// `AcceptLoop` owns the listener).
    pub fn without_listener(transport: FlightTransport, ports: FlightPorts, node: Node, authenticator: Arc<Authenticator>) -> Result<(ServerHandle, Self)> {
        transport.validate()?;
        let clock = node.clock().clone();
        let address = transport.address;
        Self::with_incoming(transport, ports, node, authenticator, clock, address, None, None, Binding::Ordinary)
    }

    pub async fn bind_with_clock(transport: FlightTransport, ports: FlightPorts, node: Node, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>) -> Result<(ServerHandle, Self)> {
        transport.validate()?;
        let listener = TcpListener::bind(transport.address).await.map_err(network)?;
        Self::bind_listener(transport, ports, node, authenticator, clock, None, listener, Binding::Ordinary)
    }
    fn bind_listener(transport: FlightTransport, ports: FlightPorts, node: Node, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>, tls: Option<TlsAcceptor>, listener: TcpListener, binding: Binding) -> Result<(ServerHandle, Self)> {
        let address = listener.local_addr().map_err(network)?;
        Self::with_incoming(transport, ports, node, authenticator, clock, address, Some(listener), tls, binding)
    }

    fn with_incoming(transport: FlightTransport, ports: FlightPorts, node: Node, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>, address: SocketAddr, listener: Option<TcpListener>, tls: Option<TlsAcceptor>, binding: Binding) -> Result<(ServerHandle, Self)> {
        let cancellation = node.cancellation().child_token();
        let (sender, receiver) = watch::channel(ServerStatus::default());
        let service = Service::new(node, authenticator, transport, ports, clock, cancellation.clone(), sender, binding)?;
        let (send, receive) = mpsc::channel(32);
        Ok((ServerHandle { address, cancellation, status: receiver, pooled: send }, Self { listener, service, tls, pooled: Some(receive), grpc: GrpcServices::default() }))
    }

    /// Serves `services` beside Flight SQL on this listener's connections, routed by gRPC path (Pass N §3.3).
    pub fn with_grpc(mut self, services: GrpcServices) -> Self {
        self.grpc = services;
        self
    }

    pub async fn run(mut self) -> Result<()> {
        let service = self.grpc_service();
        let pooled = tokio_stream::wrappers::ReceiverStream::new(self.pooled.take().expect("unstarted Flight driver")).map(io::Result::Ok);
        let Some(listener) = self.listener.take() else {
            return self.run_incoming(pooled, service).await;
        };
        let cancellation = self.service.0.cancellation.clone();
        let incoming_cancel = cancellation.clone();
        let incoming = TcpListenerStream::new(listener).map(move |result| {
            result.and_then(|stream| stream.set_nodelay(true).map(|()| ConnectionIo {
                peer: stream.connect_info(),
                stream: EgressIo::new(stream, Arc::new(ConnectionEgress::default())),
                cancellation: Box::pin(incoming_cancel.clone().cancelled_owned()),
                proof: ConnectionProof::Anonymous, relayed: false,
            }))
        });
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

    fn grpc_service(&self) -> GrpcPathRouter<FlightServiceServer<Service>> {
        let flight_sql = FlightServiceServer::new(self.service.clone())
            .max_decoding_message_size(self.service.request_bytes())
            .max_encoding_message_size(self.service.0.transport.maximum_message_bytes);
        GrpcPathRouter::new(self.grpc.clone(), flight_sql)
    }

    async fn run_incoming<I>(self, incoming: impl Stream<Item = io::Result<I>> + Send + 'static, service: GrpcPathRouter<FlightServiceServer<Service>>) -> Result<()>
    where
        I: AsyncRead + AsyncWrite + Connected<ConnectInfo = Connection> + Send + Unpin + 'static,
    {
        let cancellation = self.service.0.cancellation.clone();
        let mut http = tonic::transport::Server::builder().http2_max_header_list_size(8192);
        // Every path reaches the one router; tonic's own routing only dispatches by service name.
        let routes = Routes::default().into_axum_router().fallback_service(service);
        let server = http.add_routes(Routes::from(routes));
        let serving = server.serve_with_incoming_shutdown(incoming, cancellation.clone().cancelled_owned());
        tokio::pin!(serving);
        let mut sweep = tokio::time::interval(self.service.0.transport.sweep_interval);
        let result = loop { tokio::select! { result = &mut serving => break result.map_err(network), _ = sweep.tick() => self.service.sweep() } };
        cancellation.cancel(); self.service.close();
        let mut status = self.service.0.status.subscribe();
        while status.borrow_and_update().active_calls != 0 { if status.changed().await.is_err() { break; } }
        self.service.0.status.send_modify(|status| status.stopped = true); result
    }
}
impl Drop for ServerDriver { fn drop(&mut self) { self.service.0.cancellation.cancel(); self.service.close(); } }

struct AcceptedFlight {
    stream: Box<dyn Transport>,
    info: Connection,
}

impl AcceptedFlight {
    fn new(stream: impl Transport + Connected<ConnectInfo = Connection> + 'static) -> Self {
        Self { info: stream.connect_info(), stream: Box::new(stream) }
    }
}

impl Connected for AcceptedFlight {
    type ConnectInfo = Connection;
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
    stream: EgressIo<T>,
    peer: TcpConnectInfo,
    cancellation: Pin<Box<dyn Future<Output = ()> + Send>>,
    proof: ConnectionProof,
    relayed: bool,
}

struct TlsConnection {
    stream: TlsStream<ConnectionIo>,
    info: Connection,
}

impl TlsConnection {
    async fn accept(tls: TlsAcceptor, connection: ConnectionIo) -> Option<Self> {
        let mut info = connection.connect_info();
        let stream = tokio::time::timeout(std::time::Duration::from_secs(5), tls.accept(connection))
            .await.ok()?.ok()?;
        info.origin.proof = match stream.get_ref().1.peer_certificates().and_then(|chain| chain.first()) {
            Some(cert) => ConnectionProof::from_x509_der(cert.as_ref()).ok()?,
            None => ConnectionProof::Anonymous,
        };
        (stream.get_ref().1.alpn_protocol() == Some(b"h2".as_slice())).then_some(Self { stream, info })
    }
}

impl Connected for TlsConnection {
    type ConnectInfo = Connection;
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
    type ConnectInfo = Connection;
    fn connect_info(&self) -> Self::ConnectInfo {
        Connection {
            origin: RequestOrigin { proof: self.proof, remote: self.peer.remote_addr(), relayed: self.relayed },
            egress: Arc::clone(self.stream.egress()),
        }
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
fn network(error: impl std::fmt::Display) -> Anomaly { Anomaly::new(rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.flight-sql/transport", error.to_string()) }
