//! Authenticated opening and routing for the idle-owner port.

use std::sync::Arc;
use bijection_effects::Monotonic;
use rtdb_identity::network_caps::CellChannel;
use rtdb_identity_records::{Certified, PoolAddress, PoolRole};
use rtdb_net::NetStream;
use rtdb_store::register::Db;
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_value::error::{Anomaly, Code, ForbiddenKind, Kind, Result, UnavailableKind, UnsupportedKind};
use serde::{Deserialize, Serialize};

use super::{Dialer, ExtensionProtocol};
use crate::seat::Seat;
use rtdb_cell_membership::membership::WriterPeer;

pub const HOME_UNREACHABLE: Code = Code::new("rtdb.shard/home-unreachable", Kind::Unavailable(UnavailableKind::PeerIo));
pub const FORBIDDEN: Code = Code::new("rtdb.shard-api/forbidden", Kind::Forbidden(ForbiddenKind::PermissionDenied));
pub const UNKNOWN_CALL: Code = Code::new("rtdb.shard-api/unknown-call", Kind::Unsupported(UnsupportedKind::Unsupported));

/// The protocol adapter receives only a stream whose pool and database were authenticated.
#[async_trait::async_trait]
pub trait IdleOwnerTransport: Send + Sync {
    async fn serve(&self, stream: NetStream, seat: Arc<Seat>);
    async fn mark(&self, stream: NetStream, through: Version) -> Result<(u64, Option<i64>)>;
}

// The transport negotiates idle-owner sessions before dispatching PeerPort.Mark.
pub(super) const IDLE_OWNER_ALPN: &str = "rtdb-idle-owner/1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OwnerOpen {
    db_id: DatabaseId,
    owner: Option<u32>,
}

impl Dialer {
    pub(crate) async fn open_idle_owner(
        &self, member: &WriterPeer, db_id: DatabaseId, budget: &rtdb_cell_membership::dispatch::DispatchBudget,
    ) -> Result<NetStream> {
        let addr = member.addr();
        let channel = budget.run(self.dial_alpn(addr, IDLE_OWNER_ALPN)).await.ok_or_else(|| super::unreachable(addr))??;
        if !member.authenticates(channel.peer(), rtdb_cell_registers::timing::wall_millis(self.wall())) {
            return Err(super::unauthenticated());
        }
        budget.run(self.open(channel, addr, IDLE_OWNER_ALPN, &OwnerOpen { db_id, owner: None }))
            .await.ok_or_else(|| super::unreachable(addr))?.map(CellChannel::into_stream)
    }
}

#[async_trait::async_trait]
pub trait IdleAgentPort: Send + Sync {
    async fn admits_pool_node(&self, peer: &Certified) -> Result<bool>;
    fn held(&self, db: Db) -> Option<Arc<Seat>>;
}

/// Registers the common wire opening once, with a Mark-only session for a held idle owner.
pub struct IdleOwnerProtocol(Arc<dyn IdleAgentPort>, Arc<dyn IdleOwnerTransport>);

impl IdleOwnerProtocol {
    pub fn new(node: Arc<impl IdleAgentPort + 'static>, transport: Arc<dyn IdleOwnerTransport>) -> Self {
        Self(node, transport)
    }

    async fn admit(&self, own: &PoolAddress, peer: &Certified, opening: OwnerOpen) -> Result<Arc<Seat>> {
        if !admits_idle_owner(own, peer, &opening) {
            return Err(super::open_forbidden());
        }
        if peer.role == PoolRole::Member && !self.0.admits_pool_node(peer).await? {
            return Err(super::open_forbidden());
        }
        self.0.held(Db(opening.db_id.uuid())).ok_or_else(owner_unavailable)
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
        self.1.serve(channel.into_stream(), session).await;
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
        let open = |owner| serde_json::from_value::<OwnerOpen>(serde_json::json!({
            "db_id": DatabaseId::from_log_number(7), "owner": owner,
        })).unwrap();
        assert!(admits_idle_owner(&own, &member, &open(None)));
        assert!(!admits_idle_owner(&own, &member, &open(Some(1_u32))));
        for scope in [PoolAddress::new("cell-a", "pool-b").unwrap(), PoolAddress::new("cell-b", "pool-a").unwrap()] {
            let outsider = Certified { scope, ..member.clone() };
            assert!(!admits_idle_owner(&own, &outsider, &open(None)));
        }
    }
}
