//! The node's one HTTP/2 gRPC listener: streams accepted from its own socket, a pool member's relay or the cell
//! ingress, each with its answer-egress fence, served through the assembled [`GrpcPathRouter`].

use std::{
    future::Future, io, net::SocketAddr, pin::Pin, sync::Arc,
    task::{Context, Poll},
};

use futures::StreamExt as _;
use rtdb_auth::ListenerAuth;
use rtdb_crypto::ConnectionProof;
use rtdb_database::delivery::egress::{ConnectionEgress, EgressIo};
use rtdb_net::{NetAddress, NetStream, listen::Listening};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::PoolName};
use tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, sync::mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{service::Routes, transport::server::Connected};

use crate::{origin::{CellIngressConnection, RequestOrigin}, router::GrpcPathRouter};

#[derive(Clone)]
pub(crate) struct ConnectionExtensions(pub http::Extensions);

/// The guarded transport every accepted connection is served over: the answer-egress fence wraps the stream.
type GuardedTransport = EgressIo<NetStream>;

/// The calls one gRPC listener admits at once across every service it serves.
pub const MAXIMUM_CONCURRENT_CALLS: usize = 256;

/// The node's one HTTP/2 gRPC listener: it accepts streams from its own socket, from a pool member's relay or from the
/// cell ingress, fences each one's answer egress, and hands it to the serving loop its [`ServerDriver`] runs.
#[derive(Clone)]
pub struct ServerHandle {
    address: NetAddress,
    cancellation: CancellationToken,
    ingress: ConnectionIngress<GuardedTransport>,
}

impl ServerHandle {
    pub fn address(&self) -> &NetAddress { &self.address }
    pub fn shutdown(&self) { self.cancellation.cancel(); }

    /// Serves a connection a pool member relayed on behalf of its client.
    pub fn accept_pool_relay(&self, stream: NetStream, proof: ConnectionProof, remote: Option<SocketAddr>) -> Result<()> {
        self.serve_with_extensions(stream, RequestOrigin { proof, remote, relayed: true, ..Default::default() }, http::Extensions::new())
    }

    /// Serves a client connection this node accepted itself.
    pub fn serve_connection(&self, stream: NetStream, remote: Option<SocketAddr>, proof: ConnectionProof) -> Result<()> {
        self.serve_with_extensions(stream, RequestOrigin { proof, remote, ..Default::default() }, http::Extensions::new())
    }

    /// Serves a connection the cell ingress opened for `pool` over its private ALPN.
    pub fn accept_cell_ingress(&self, stream: NetStream, pool: PoolName) -> Result<()> {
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

    /// Accepts connections on `listener` until it stops, serving each one that proves its transport.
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

/// Runs the HTTP/2 serving loop for one [`ServerHandle`] over the services its router holds.
pub struct ServerDriver {
    incoming: Incoming<GuardedTransport>,
}

impl ServerDriver {
    /// A listener at `address` that stops when `cancellation` fires or its handle shuts it down.
    pub fn new(address: NetAddress, cancellation: CancellationToken) -> (ServerHandle, Self) {
        let (ingress, incoming) = Incoming::channel(cancellation.clone());
        (ServerHandle { address, cancellation, ingress }, Self { incoming })
    }

    /// Serves every accepted connection through `router` until the listener stops.
    pub async fn run(self, router: GrpcPathRouter) -> Result<()> {
        self.incoming.serve(router).await
    }
}

struct ConnectionIngress<S> {
    connections: mpsc::Sender<ConnectionIo<S>>,
    cancellation: CancellationToken,
}

impl<S> Clone for ConnectionIngress<S> {
    fn clone(&self) -> Self {
        Self { connections: self.connections.clone(), cancellation: self.cancellation.clone() }
    }
}

impl<S> ConnectionIngress<S> {
    fn serve(&self, stream: S, origin: RequestOrigin, mut extensions: http::Extensions) -> Result<()> {
        extensions.insert(origin);
        self.connections.try_send(ConnectionIo {
            stream,
            cancellation: Box::pin(self.cancellation.clone().cancelled_owned()),
            extensions: ConnectionExtensions(extensions),
        }).map_err(|_| network("The gRPC listener cannot accept this connection"))
    }
}

struct Incoming<S> {
    connections: mpsc::Receiver<ConnectionIo<S>>,
    cancellation: CancellationToken,
}

impl<S> Incoming<S>
where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    fn channel(cancellation: CancellationToken) -> (ConnectionIngress<S>, Self) {
        let (send, receive) = mpsc::channel(32);
        (
            ConnectionIngress { connections: send, cancellation: cancellation.clone() },
            Self { connections: receive, cancellation },
        )
    }

    async fn serve(self, router: GrpcPathRouter) -> Result<()> {
        let mut http = tonic::transport::Server::builder().http2_max_header_list_size(8192);
        // Every path reaches the assembled router.
        let routes = Routes::default().into_axum_router().fallback_service(router);
        let incoming = ReceiverStream::new(self.connections).map(io::Result::Ok);
        http.add_routes(Routes::from(routes))
            .serve_with_incoming_shutdown(incoming, self.cancellation.cancelled_owned())
            .await
            .map_err(network)
    }
}

struct ConnectionIo<S> {
    stream: S,
    cancellation: Pin<Box<dyn Future<Output = ()> + Send>>,
    extensions: ConnectionExtensions,
}

impl<S> Connected for ConnectionIo<S> {
    type ConnectInfo = ConnectionExtensions;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.extensions.clone()
    }
}

impl<S> ConnectionIo<S> {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if self.cancellation.as_mut().poll(cx).is_ready() {
            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "gRPC listener stopped"));
        }
        Ok(())
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ConnectionIo<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_read(cx, buffer)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for ConnectionIo<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        self.check(cx)?;
        Pin::new(&mut self.stream).poll_write(cx, bytes)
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

fn network(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::TRANSPORT, error.to_string())
}
