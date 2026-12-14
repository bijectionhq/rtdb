use std::{net::SocketAddr, sync::Arc};

use arrow_flight::flight_service_server::FlightServiceServer;
use rtdb_auth::{Authenticator, ListenerAuth};
use rtdb_database::delivery::egress::{ConnectionEgress, EgressIo};
use rtdb_crypto::ConnectionProof;
use rtdb_effects::WallClock;
use rtdb_grpc::{
    origin::{CellIngressConnection, RequestOrigin},
    router::GrpcPathRouter,
    server::{ConnectionIngress, Incoming},
};
use rtdb_net::{NetAddress, NetStream, listen::Listening};
use rtdb_session::host::SessionHost;
use rtdb_value::error::Result;
use tokio::sync::watch;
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
    address: NetAddress,
    cancellation: CancellationToken,
    status: watch::Receiver<ServerStatus>,
    ingress: ConnectionIngress<GuardedTransport>,
}

impl ServerHandle {
    pub fn address(&self) -> &NetAddress { &self.address }
    pub fn shutdown(&self) { self.cancellation.cancel(); }
    pub fn status(&self) -> ServerStatus { self.status.borrow().clone() }
    pub fn watch_status(&self) -> watch::Receiver<ServerStatus> { self.status.clone() }

    pub fn accept_pool_relay(&self, stream: NetStream, proof: ConnectionProof, remote: Option<SocketAddr>) -> Result<()> {
        self.serve_pooled(stream, RequestOrigin { proof, remote, relayed: true, ..Default::default() })
    }

    pub fn serve_connection(&self, stream: NetStream, remote: Option<SocketAddr>, proof: ConnectionProof) -> Result<()> {
        self.serve_pooled(stream, RequestOrigin { proof, remote, ..Default::default() })
    }

    fn serve_pooled(&self, stream: NetStream, origin: RequestOrigin) -> Result<()> {
        self.serve_with_extensions(stream, origin, http::Extensions::new())
    }

    pub fn accept_cell_ingress(&self, stream: NetStream, pool: rtdb_value::names::PoolName) -> Result<()> {
        let mut extensions = http::Extensions::new();
        extensions.insert(CellIngressConnection(pool));
        self.serve_with_extensions(stream, RequestOrigin::default(), extensions)
    }

    fn serve_with_extensions(&self, stream: NetStream, mut origin: RequestOrigin, mut extensions: http::Extensions) -> Result<()> {
        origin.listener = ListenerAuth::from_tls(stream.is_tls());
        let fence = Arc::new(ConnectionEgress::default());
        let stream = EgressIo::new(stream, Arc::clone(&fence));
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
    service: Service,
    incoming: Option<Incoming<GuardedTransport>>,
}

impl ServerDriver {
    pub fn without_listener(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>) -> Result<(ServerHandle, Self)> {
        let clock = sessions.wall().clone();
        Self::without_listener_with_clock(transport, ports, sessions, authenticator, clock)
    }

    pub fn without_listener_with_clock(transport: FlightTransport, ports: FlightPorts, sessions: SessionHost, authenticator: Arc<Authenticator>, clock: Arc<dyn WallClock>) -> Result<(ServerHandle, Self)> {
        transport.validate()?;
        let address = transport.address.clone();
        let cancellation = sessions.node().cancellation().child_token();
        let (sender, receiver) = watch::channel(ServerStatus::default());
        let service = Service::new(sessions, authenticator, transport, ports, clock, cancellation.clone(), sender)?;
        let (ingress, incoming) = Incoming::channel(cancellation.clone());
        Ok((
            ServerHandle { address, cancellation, status: receiver, ingress },
            Self { service, incoming: Some(incoming) },
        ))
    }

    /// Adds the Flight SQL service and its egress requirement to the listener's table.
    pub fn register_flight(&self, router: &mut GrpcPathRouter) {
        let flight = FlightServiceServer::new(self.service.clone())
            .max_decoding_message_size(self.service.request_bytes())
            .max_encoding_message_size(self.service.0.transport.maximum_message_bytes);
        router.register_flight::<_, Arc<ConnectionEgress>>(flight);
    }

    pub async fn run(mut self, router: GrpcPathRouter) -> Result<()> {
        let serving = self.incoming.take().expect("unstarted Flight driver").serve(router);
        tokio::pin!(serving);
        let mut sweep = tokio::time::interval(self.service.0.transport.sweep_interval);
        let result = loop {
            tokio::select! {
                result = &mut serving => break result,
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
