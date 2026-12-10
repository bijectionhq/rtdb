use std::{net::SocketAddr, sync::Arc};

use arrow_flight::flight_service_server::FlightServiceServer;
use rtdb_auth::Authenticator;
use rtdb_cell::database_handle::delivery::egress::{ConnectionEgress, EgressIo};
use rtdb_crypto::ConnectionProof;
use rtdb_effects::WallClock;
use rtdb_grpc::{
    origin::RequestOrigin,
    router::GrpcPathRouter,
    server::{ConnectionIngress, Incoming},
};
use rtdb_net::{
    Acceptance, NetStream, Network, TcpNetwork,
    listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening},
};
use rtdb_session::host::SessionHost;
use rtdb_value::error::{Anomaly, Result};
use tokio::{net::TcpStream, sync::watch};
use tokio_rustls::{rustls, server::TlsStream};
use tokio_util::sync::CancellationToken;

use crate::{FlightPorts, FlightTransport, service::Service};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ServerStatus {
    pub active_calls: usize,
    pub sessions: usize,
    pub transactions: usize,
    pub prepared_statements: usize,
    pub stopped: bool,
}

type GuardedTransport = EgressIo<NetStream>;

#[derive(Clone)]
pub struct ServerHandle {
    address: SocketAddr,
    cancellation: CancellationToken,
    status: watch::Receiver<ServerStatus>,
    ingress: ConnectionIngress<GuardedTransport>,
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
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
        self.serve_connection(NetStream::plain(stream, remote.into(), self.monotonic.clone()), Some(remote), proof)
    }

    pub fn accept_pool_relay(&self, stream: NetStream, proof: ConnectionProof, remote: Option<SocketAddr>) -> Result<()> {
        self.serve_pooled(stream, RequestOrigin { proof, remote, relayed: true })
    }

    pub fn serve_connection(&self, stream: NetStream, remote: Option<SocketAddr>, proof: ConnectionProof) -> Result<()> {
        self.serve_pooled(stream, RequestOrigin { proof, remote, relayed: false })
    }

    fn serve_pooled(&self, stream: NetStream, origin: RequestOrigin) -> Result<()> {
        let fence = Arc::new(ConnectionEgress::default());
        let stream = EgressIo::new(stream, Arc::clone(&fence));
        let mut extensions = http::Extensions::new();
        extensions.insert(fence);
        self.ingress.serve(stream, origin, extensions)
    }

    pub async fn listen(&self, listener: Listening) -> Result<()> {
        let handle = self.clone();
        listener.run(
            move |stream| {
                let handle = handle.clone();
                async move {
                    if let Ok(proof) = stream.connection_proof() {
                        let remote = stream.peer_addr().as_tcp();
                        let _ = handle.serve_connection(stream, remote, proof);
                    }
                }
            },
            |_| async {},
        ).await
    }
}

pub struct ServerDriver {
    listener: Option<(ServerHandle, Listening)>,
    service: Service,
    incoming: Option<Incoming<GuardedTransport>>,
    grpc: GrpcPathRouter,
}

impl ServerDriver {
    pub async fn bind_loopback_tls(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>, mut tls: rustls::ServerConfig) -> Result<(ServerHandle, Self)> {
        if !transport.address.ip().is_loopback() {
            return Err(Anomaly::from_code(crate::errors::DEVELOPMENT_TLS, "Development Flight TLS requires a loopback address"));
        }
        tls.alpn_protocols = vec![b"h2".to_vec()];
        let clock = sessions.wall().clone();
        Self::bind(transport, ports, sessions, authenticator, clock, ListenerMode::Tls {
            acceptance: Acceptance::Tls(Arc::new(tls)),
            alpn_protocols: vec![b"h2".to_vec()],
        }).await
    }

    pub async fn bind_with_clock(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>) -> Result<(ServerHandle, Self)> {
        Self::bind(transport, ports, sessions, authenticator, clock, ListenerMode::Plain).await
    }

    async fn bind(mut transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>, mode: ListenerMode) -> Result<(ServerHandle, Self)> {
        transport.validate()?;
        let monotonic = sessions.monotonic();
        let listener = TcpNetwork::new(Arc::clone(&monotonic)).bind(transport.address.into()).await?;
        transport.address = listener.local_addr().as_tcp().expect("TCP listener address");
        let (handle, mut driver) = Self::open(transport, ports, sessions, authenticator, clock)?;
        let config = AcceptConfig { handshake_timeout: std::time::Duration::from_secs(5), ..AcceptConfig::default() };
        let listener = Listening::new(listener, mode, config, Arc::new(AcceptMetrics::default()), monotonic, handle.cancellation.clone());
        driver.listener = Some((handle.clone(), listener));
        Ok((handle, driver))
    }

    pub fn without_listener(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>) -> Result<(ServerHandle, Self)> {
        transport.validate()?;
        let clock = sessions.wall().clone();
        Self::open(transport, ports, sessions, authenticator, clock)
    }

    fn open(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>) -> Result<(ServerHandle, Self)> {
        let address = transport.address;
        let cancellation = sessions.node().cancellation().child_token();
        let (sender, receiver) = watch::channel(ServerStatus::default());
        let monotonic = sessions.monotonic();
        let service = Service::new(sessions, authenticator, transport, ports, clock, cancellation.clone(), sender)?;
        let (ingress, incoming) = Incoming::channel(cancellation.clone());
        Ok((
            ServerHandle { address, cancellation, status: receiver, ingress, monotonic },
            Self { listener: None, service, incoming: Some(incoming), grpc: GrpcPathRouter::default() },
        ))
    }

    /// Serves the supplied gRPC services beside Flight SQL.
    pub fn with_grpc(mut self, router: GrpcPathRouter) -> Self {
        self.grpc = router;
        self
    }

    pub async fn run(mut self) -> Result<()> {
        let flight = FlightServiceServer::new(self.service.clone())
            .max_decoding_message_size(self.service.request_bytes())
            .max_encoding_message_size(self.service.0.transport.maximum_message_bytes);
        let mut router = std::mem::take(&mut self.grpc);
        router.register_flight::<_, Arc<ConnectionEgress>>(flight);
        let serving = self.incoming.take().expect("unstarted Flight driver").serve(router);
        let listener = self.listener.take();
        let listening = async {
            match listener {
                Some((ingress, listener)) => ingress.listen(listener).await,
                None => std::future::pending::<Result<()>>().await,
            }
        };
        tokio::pin!(serving, listening);
        let mut sweep = tokio::time::interval(self.service.0.transport.sweep_interval);
        let result = loop {
            tokio::select! {
                result = &mut serving => break result,
                result = &mut listening => break match result {
                    Ok(()) => serving.as_mut().await,
                    Err(error) => Err(error),
                },
                _ = sweep.tick() => self.service.sweep(),
            }
        };
        self.service.0.cancellation.cancel();
        self.service.close();
        let mut status = self.service.0.status.subscribe();
        while status.borrow_and_update().active_calls != 0 {
            if status.changed().await.is_err() { break; }
        }
        self.service.0.status.send_modify(|status| status.stopped = true);
        result
    }
}

impl Drop for ServerDriver {
    fn drop(&mut self) {
        self.service.0.cancellation.cancel();
        self.service.close();
    }
}
