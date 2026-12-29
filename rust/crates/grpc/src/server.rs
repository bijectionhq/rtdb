//! The node's one HTTP/2 gRPC listener: streams accepted from its own socket, a pool member's relay or the cell
//! ingress, served through the assembled [`ListenerRouter`], which fences each call's answer egress.

#[path = "server_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod server_step;

use std::{
    future::Future, io, net::SocketAddr, pin::Pin, sync::{Arc, Mutex, PoisonError},
    task::{Context, Poll},
    time::Duration,
};

use futures::StreamExt as _;
use rtdb_wire::whole_stream::whole_request;
use rtdb_auth::ListenerAuth;
use rtdb_crypto::ConnectionProof;
use rtdb_net::{NetStream, listen::Listening};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::PoolName};
use tokio::{io::{AsyncRead, AsyncWrite, ReadBuf}, sync::mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{body::Body, service::Routes, transport::server::Connected};
use tower::util::MapRequestLayer;

use crate::{deadline::arrived, egress::AnswerConnection, origin::{CellIngressConnection, RequestOrigin}, relayed_call::Opening, router::ListenerRouter};

#[derive(Clone)]
pub(crate) struct ConnectionExtensions(pub http::Extensions);

/// The one call of a relayed session, which every request on its connection carries.
#[derive(Clone)]
pub(crate) struct RelayedCall(Arc<Mutex<Opening>>);

impl RelayedCall {
    pub(crate) fn new() -> Self { Self(Arc::new(Mutex::new(Opening::Unused))) }

    pub(crate) fn takes(&self) -> bool { self.0.lock().unwrap_or_else(PoisonError::into_inner).takes() }
}

/// How long an accepted connection may take to send the HTTP/2 preface. Keepalive watches it from there.
const OPENING: Duration = Duration::from_secs(10);
/// The length of the client's HTTP/2 connection preface.
const PREFACE: usize = 24;
/// A peer that is silent this long is pinged, and is gone when it leaves the ping unanswered for [`KEEPALIVE_ANSWER`].
const KEEPALIVE: Duration = Duration::from_secs(30);
const KEEPALIVE_ANSWER: Duration = Duration::from_secs(20);

/// The calls one gRPC listener admits at once across every service it serves.
pub const MAXIMUM_CONCURRENT_CALLS: usize = 256;

/// The node's one HTTP/2 gRPC listener: it accepts streams from its own socket, from a pool member's relay or from the
/// cell ingress, and hands each to the serving loop its [`ServerDriver`] runs.
#[derive(Clone)]
pub struct ServerHandle {
    cancellation: CancellationToken,
    ingress: ConnectionIngress<NetStream>,
}

impl ServerHandle {
    pub fn shutdown(&self) { self.cancellation.cancel(); }

    /// Serves the one call that a pool member relays on behalf of its client. The router refuses a second call on `stream`.
    pub fn accept_pool_relay(&self, stream: NetStream, proof: ConnectionProof, remote: Option<SocketAddr>) -> Result<()> {
        let mut extensions = http::Extensions::new();
        extensions.insert(RelayedCall::new());
        self.serve_with_extensions(stream, RequestOrigin { proof, remote, relayed: true, ..Default::default() }, extensions)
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

    fn serve_with_extensions(&self, stream: NetStream, mut origin: RequestOrigin, extensions: http::Extensions) -> Result<()> {
        origin.listener = ListenerAuth::from_tls(stream.is_tls());
        self.ingress.serve(Arc::clone(stream.monotonic()), stream, origin, extensions)
    }

    /// Accepts connections on `listener` until it stops, serving each one that proves its transport.
    pub async fn listen(&self, listener: Listening) -> Result<()> {
        let handle = self.clone();
        listener.run(
            move |stream| {
                let handle = handle.clone();
                async move {
                    if rtdb_buggify::buggify!("grpc::delay_connection_dispatch") {
                        rtdb_effects::yield_now().await;
                    }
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
    incoming: Incoming<NetStream>,
}

impl ServerDriver {
    /// A server that stops when `cancellation` fires or its handle shuts it down.
    pub fn new(cancellation: CancellationToken) -> (ServerHandle, Self) {
        let (ingress, incoming) = Incoming::channel(cancellation.clone());
        (ServerHandle { cancellation, ingress }, Self { incoming })
    }

    /// Serves every accepted connection through `router` until the listener stops.
    pub async fn run(self, router: ListenerRouter) -> Result<()> {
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
    fn serve(&self, clock: Arc<dyn bijection_effects::Monotonic>, stream: S, origin: RequestOrigin, mut extensions: http::Extensions) -> Result<()> {
        let connection = AnswerConnection::under(&self.cancellation);
        let ended = connection.ended().clone();
        extensions.insert(origin);
        extensions.insert(connection);
        self.connections.try_send(ConnectionIo {
            stream,
            ended: Box::pin(ended.cancelled_owned()),
            extensions: ConnectionExtensions(extensions),
            opening: Some((crate::request_body::pause(clock, OPENING), PREFACE)),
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
        let capacity = server_step::queue_capacity(rtdb_buggify::buggify!("grpc::single_pending_connection"));
        let (send, receive) = mpsc::channel(capacity);
        (
            ConnectionIngress { connections: send, cancellation: cancellation.clone() },
            Self { connections: receive, cancellation },
        )
    }

    async fn serve(self, router: ListenerRouter) -> Result<()> {
        let clock = Arc::clone(router.clock());
        let mark = move |request: http::Request<Body>| arrived(whole_request(request), clock.as_ref());
        let mut http = tonic::transport::Server::builder().http2_max_header_list_size(rtdb_auth::MAX_REQUEST_HEADER_LIST_BYTES)
            .http2_keepalive_interval(Some(KEEPALIVE)).http2_keepalive_timeout(Some(KEEPALIVE_ANSWER))
            .layer(MapRequestLayer::new(mark));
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
    /// The listener stopped, or an answer of the connection was dropped before its client read it.
    ended: Pin<Box<dyn Future<Output = ()> + Send>>,
    extensions: ConnectionExtensions,
    /// The deadline of the connection preface and the bytes of it still to come, until it has arrived.
    opening: Option<(bijection_effects::Pause<'static>, usize)>,
}

impl<S> Connected for ConnectionIo<S> {
    type ConnectInfo = ConnectionExtensions;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.extensions.clone()
    }
}

impl<S> ConnectionIo<S> {
    fn check(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if !server_step::can_transfer(self.ended.as_mut().poll(cx).is_ready()) {
            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "The gRPC connection ended"));
        }
        Ok(())
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for ConnectionIo<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buffer: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.check(cx)?;
        let before = buffer.filled().len();
        let polled = Pin::new(&mut self.stream).poll_read(cx, buffer);
        let arrived = server_step::received(before, buffer.filled().len());
        if let Some((deadline, remaining)) = &mut self.opening {
            let (left, watch) = server_step::advance(*remaining, arrived, polled.is_pending());
            *remaining = left;
            let timer = watch.then(|| deadline.as_mut().poll(cx).is_ready());
            if server_step::complete(left) {
                self.opening = None;
            } else if server_step::timed_out(timer) {
                return Poll::Ready(Err(io::Error::new(io::ErrorKind::TimedOut, "The client sent no HTTP/2 preface")));
            }
        }
        polled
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
