//! The Mark-only service on the authenticated pool peer listener.

use std::{convert::Infallible, future::Future, io, pin::Pin, sync::Arc, task::{Context, Poll}};

use bijection_effects::Monotonic;
use rtdb_identity::{Certified, PoolAddress, PoolRole, network_caps::CellChannel};
use rtdb_net::NetStream;
use rtdb_store::register::Db;
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Code, Kind, Result, UnsupportedKind}};
use rtdb_wire::{error_codec::encode_anomaly, idle_owner::{SERVICE, IDLE_OWNER_TIME_PATH, v1::{MarkReply, MarkRequest}}};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tonic::{Request, Response, Status, body::Body, server::{Grpc, NamedService, UnaryService}, transport::server::Connected};
use tower::Service;

use super::{Dialer, ExtensionProtocol, mark_codec::MarkCodec};
use crate::{agent::Agent, seat::Seat};
use rtdb_cell_membership::membership::WriterPeer;

#[path = "idle_owner_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod idle_owner_step;

// The transport negotiates idle-owner sessions before dispatching PeerPort.Mark.
pub(super) const IDLE_OWNER_ALPN: &str = "rtdb-shard/1";
pub(crate) const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OwnerOpen {
    db_id: DatabaseId,
    #[serde(rename = "shard")]
    owner: Option<u32>,
}

impl Dialer {
    pub(crate) async fn open_idle_owner(
        &self, member: &WriterPeer, db_id: DatabaseId, budget: &rtdb_cell_membership::dispatch::DispatchBudget,
    ) -> Result<NetStream> {
        let addr = member.addr();
        let channel = budget.run(self.dial_alpn(addr, IDLE_OWNER_ALPN)).await.ok_or_else(|| super::unreachable(addr))??;
        if !member.authenticates(channel.peer(), rtdb_cell_records::timing::wall_millis(self.wall())) {
            return Err(super::unauthenticated());
        }
        budget.run(self.open(channel, addr, IDLE_OWNER_ALPN, &OwnerOpen { db_id, owner: None }))
            .await.ok_or_else(|| super::unreachable(addr))?.map(CellChannel::into_stream)
    }
}

/// Registers the common wire opening once, with a Mark-only session for a held idle owner.
pub struct IdleOwnerProtocol(Arc<Agent>);

impl IdleOwnerProtocol {
    pub fn new(node: Arc<Agent>) -> Self {
        Self(node)
    }

    async fn admit(&self, own: &PoolAddress, peer: &Certified, opening: OwnerOpen) -> Result<IdleOwnerSession> {
        if !admits_idle_owner(own, peer, &opening) {
            return Err(super::open_forbidden());
        }
        if peer.role == PoolRole::Member && !self.0.admits_pool_node(peer).await? {
            return Err(super::open_forbidden());
        }
        self.0.seats().held(Db(opening.db_id.uuid())).map(IdleOwnerSession).ok_or_else(owner_unavailable)
    }
}

pub(super) fn admits_idle_owner(own: &PoolAddress, peer: &Certified, opening: &OwnerOpen) -> bool {
    super::opens(own, peer, super::Opens::OwnerTime { retired: opening.owner.is_some() })
}

#[async_trait::async_trait]
impl ExtensionProtocol for IdleOwnerProtocol {
    fn alpn(&self) -> &'static str { IDLE_OWNER_ALPN }

    async fn serve(&self, own: &PoolAddress, mut channel: CellChannel, monotonic: &dyn Monotonic) -> Result<()> {
        let open: OwnerOpen = super::read_open(&mut channel, self.alpn(), monotonic).await?;
        let admitted = self.admit(own, channel.peer(), open).await;
        let session = super::answer_open(&mut channel, self.alpn(), admitted).await?;
        session.serve(channel.into_stream()).await;
        Ok(())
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

impl IdleOwnerSession {
    async fn serve(self, stream: NetStream) {
        let incoming = tokio_stream::once(Ok::<_, io::Error>(PeerStream(stream)));
        let ended = tonic::transport::Server::builder()
            .add_service(IdleOwnerService(self.0)).serve_with_incoming(incoming).await;
        if let Some(error) = idle_owner_step::session_failure(ended) {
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
            return Box::pin(async { Ok(non_mark_refusal().into_http()) });
        }
        let method = IdleOwnerMark(Arc::clone(&self.0));
        Box::pin(async move {
            let mut grpc = Grpc::new(MarkCodec::default())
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
                Ok(mark) => MarkReply { w: mark.map_or(0, |mark| mark.at.0), time_micros: mark.map(|mark| mark.time.0), error: None },
                Err(error) => MarkReply { w: 0, time_micros: None, error: Some(encode_anomaly(&error)) },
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

fn non_mark_refusal() -> Status {
    Status::permission_denied("This Home serves owner time")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_same_pool_unseated_opening_can_reach_owner_time() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let member = Certified {
            placement: None,
            node: rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(1)).unwrap(),
            scope: own.clone(),
            role: PoolRole::Member,
            not_after: std::time::SystemTime::UNIX_EPOCH,
            key: [0; 32],
        };
        let open = |shard| serde_json::from_value::<OwnerOpen>(serde_json::json!({
            "db_id": DatabaseId::from_log_number(7), "shard": shard,
        })).unwrap();
        assert!(admits_idle_owner(&own, &member, &open(None)));
        assert!(!admits_idle_owner(&own, &member, &open(Some(1_u32))));
        for scope in [PoolAddress::new("cell-a", "pool-b").unwrap(), PoolAddress::new("cell-b", "pool-a").unwrap()] {
            let outsider = Certified { scope, ..member.clone() };
            assert!(!admits_idle_owner(&own, &outsider, &open(None)));
        }
        assert_eq!(non_mark_refusal().code(), tonic::Code::PermissionDenied);
    }
}
