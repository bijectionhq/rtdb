//! The Mark-only service on the authenticated pool peer listener.

use std::{convert::Infallible, future::Future, io, pin::Pin, sync::Arc, task::{Context, Poll}};

use rtdb_effects::Monotonic;
use rtdb_identity::{Certified, PoolAddress, PoolRole};
use rtdb_net::NetStream;
use rtdb_store::register::{Db, Pool};
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Code, Kind, Result, UnsupportedKind}};
use rtdb_wire::{error_codec::encode_anomaly, idle_owner::{SERVICE, IDLE_OWNER_TIME_PATH, v1::{MarkReply, MarkRequest}}};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::{Request, Response, Status, body::Body, server::{Grpc, NamedService, UnaryService}, transport::server::Connected};
use tonic_prost::ProstCodec;
use tower::Service;

use super::{Dialer, ExtensionProtocol, node::{PlacedPorts, ShardPorts, ShardSession}};
use crate::{agent::Agent, seat::Seat};

const IDLE_OWNER_ALPN: &str = "rtdb-shard/1";
pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnerOpen {
    db_id: DatabaseId,
    shard: Option<u32>,
}

impl Dialer {
    pub(crate) async fn open_idle_owner(&self, addr: &str, pool: &Pool, db_id: DatabaseId) -> Result<NetStream> {
        self.open_owner(addr, pool, OwnerOpen { db_id, shard: None }).await
    }

    pub async fn open_shard(&self, addr: &str, pool: &Pool, db_id: DatabaseId, shard: Option<u32>) -> Result<NetStream> {
        self.open_owner(addr, pool, OwnerOpen { db_id, shard }).await
    }

    async fn open_owner(&self, addr: &str, pool: &Pool, opening: OwnerOpen) -> Result<NetStream> {
        let (stream, peer) = self.dial_alpn(addr, IDLE_OWNER_ALPN).await?;
        if peer.role != PoolRole::Member || peer.scope.pool() != pool.as_str() {
            return Err(super::unauthenticated());
        }
        self.open(stream, addr, IDLE_OWNER_ALPN, &opening).await
    }
}

/// Registers the common wire opening once, with a Mark-only session for a held idle owner.
pub struct IdleOwnerProtocol(Arc<dyn ShardPorts>);

impl IdleOwnerProtocol {
    pub fn new(node: Arc<Agent>, placed: Option<PlacedPorts>) -> Self {
        Self(Arc::new(IdleOwnerPorts { node, placed }))
    }

    #[cfg(test)]
    pub(super) fn with_ports(ports: Arc<dyn ShardPorts>) -> Self { Self(ports) }
}

#[async_trait::async_trait]
impl ExtensionProtocol for IdleOwnerProtocol {
    fn alpn(&self) -> &'static str { IDLE_OWNER_ALPN }

    async fn serve(&self, own: &PoolAddress, peer: &Certified, mut stream: NetStream, monotonic: &dyn Monotonic) -> Result<()> {
        let open: OwnerOpen = super::read_open(&mut stream, self.alpn(), monotonic).await?;
        let admitted = if super::admits_shard(own, peer, open.shard) {
            self.0.admit(peer, open.db_id, open.shard).await
        } else {
            Err(super::open_forbidden())
        };
        let session = super::answer_open(&mut stream, self.alpn(), admitted).await?;
        session.serve(stream).await;
        Ok(())
    }
}

struct IdleOwnerPorts {
    node: Arc<Agent>,
    placed: Option<PlacedPorts>,
}

impl IdleOwnerPorts {
    async fn admits_member(&self, peer: &Certified) -> Result<bool> {
        match &self.placed {
            Some(placed) => placed.admits_member(peer).await,
            None => self.node.admits_pool_node(peer).await,
        }
    }

    fn front(&self) -> Option<&dyn ShardPorts> {
        self.placed.as_ref().and_then(PlacedPorts::front)
    }
}

#[async_trait::async_trait]
impl ShardPorts for IdleOwnerPorts {
    fn has_endpoint(&self, db_id: DatabaseId) -> bool {
        self.front().is_some_and(|front| front.has_endpoint(db_id))
    }

    async fn admit(&self, peer: &Certified, db_id: DatabaseId, shard: Option<u32>) -> Result<Box<dyn ShardSession>> {
        if peer.role == PoolRole::Member && !self.admits_member(peer).await? {
            return Err(super::open_forbidden());
        }
        if shard.is_none() && peer.scope.pool() == self.node.pool().as_str() && !self.has_endpoint(db_id)
            && let Some(seat) = self.node.seats().held(Db(db_id.uuid()))
        {
            return Ok(Box::new(IdleOwnerSession(seat)));
        }
        if let Some(front) = self.front() {
            return front.admit(peer, db_id, shard).await;
        }
        Err(owner_unavailable())
    }
}

/// The opening refusal when this node holds no owner service for the database.
pub fn owner_unavailable() -> Anomaly {
    Anomaly::from_code(
        Code::new("rtdb.host/shard-front-no-home", Kind::Unsupported(UnsupportedKind::Unsupported)),
        "This node holds no home of a database with a shard seated on another node",
    )
}

struct IdleOwnerSession(Arc<Seat>);

#[async_trait::async_trait]
impl ShardSession for IdleOwnerSession {
    async fn serve(self: Box<Self>, stream: NetStream) {
        let incoming = tokio_stream::once(Ok::<_, io::Error>(PeerStream(stream)));
        if let Err(error) = tonic::transport::Server::builder()
            .add_service(IdleOwnerService(self.0)).serve_with_incoming(incoming).await
        {
            tracing::debug!(%error, "A single-log owner reader's connection ended");
        }
    }
}

#[derive(Clone)]
struct IdleOwnerService(Arc<Seat>);

impl NamedService for IdleOwnerService {
    const NAME: &'static str = SERVICE;
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

impl Service<http::Request<Body>> for IdleOwnerService {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        if request.uri().path() != IDLE_OWNER_TIME_PATH {
            return Box::pin(async { Ok(Status::permission_denied("This Home serves owner time").into_http()) });
        }
        let method = IdleOwnerMark(Arc::clone(&self.0));
        Box::pin(async move {
            let mut grpc = Grpc::new(ProstCodec::default())
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES);
            Ok(grpc.unary(method, request).await)
        })
    }
}

struct IdleOwnerMark(Arc<Seat>);

impl UnaryService<MarkRequest> for IdleOwnerMark {
    type Response = MarkReply;
    type Future = BoxFuture<std::result::Result<Response<MarkReply>, Status>>;

    fn call(&mut self, request: Request<MarkRequest>) -> Self::Future {
        let seat = Arc::clone(&self.0);
        Box::pin(async move {
            let through = Version(request.into_inner().through);
            let reply = match seat.advance_idle_owner_time(Version(0), through).await {
                Ok(w) => MarkReply { w: w.map_or(0, |version| version.0), error: None },
                Err(error) => MarkReply { w: 0, error: Some(encode_anomaly(&error)) },
            };
            Ok(Response::new(reply))
        })
    }
}

struct PeerStream(NetStream);

impl Connected for PeerStream {
    type ConnectInfo = ();
    fn connect_info(&self) {}
}

impl AsyncRead for PeerStream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
