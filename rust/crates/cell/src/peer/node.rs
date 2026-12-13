//! The node's end of the peer protocol: operator requests, the control process's lifecycle acts, and a planned
//! move's or an adapter handoff's seal from another node of the pool. Clients never come this way: they reach the
//! node's client front (`front`) through the edge.

use std::sync::Arc;

use rtdb_identity::{Certified, PoolAddress, PoolRole};
use rtdb_effects::Monotonic;
use logkeeper_contract::HeadVersion;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::coord::DatabaseId;
use rtdb_net::NetStream;
use rtdb_store::register::{Db, NodeId, Pool};

use crate::membership::{MemberStatus, Membership};
use crate::peer::{self, Answer, Handler, Request, Verdict};

pub trait AdapterIngress: Send + Sync {
    fn peer(
        &self,
        stream: NetStream,
        proof: rtdb_crypto::ConnectionProof,
        client_addr: Option<std::net::SocketAddr>,
    ) -> Result<()>;

    fn accept_cell_ingress(&self, stream: NetStream, pool: rtdb_value::names::PoolName) -> Result<()>;
}

/// A peer adapter connection admitted to the local protocol driver.
pub struct AdapterSession {
    ingress: Arc<dyn AdapterIngress>,
    relay: Option<RelayPermit>,
}

impl AdapterSession {
    pub(super) fn serve(self, mut stream: NetStream, proof: rtdb_crypto::ConnectionProof, remote: Option<std::net::SocketAddr>) -> Result<()> {
        if let Some(relay) = self.relay {
            stream = stream.with_guard(relay);
        }
        self.ingress.peer(stream, proof, remote)
    }
}

/// The node's front for shard peers (SHARD-v2 R4): the node that holds a database's home admits a shard writer or a
/// follower of it, from its verified certificate, and serves `rtdb.shard.v1.ShardPort` on its connection. There is no
/// listener of its own: the connection is one of the node's peer front.
#[async_trait::async_trait]
pub trait ShardPorts: Send + Sync {
    /// Admits `peer` for `db_id`'s home as the shard `shard` names (`None` for a follower), or refuses it.
    async fn admit(&self, peer: &Certified, db_id: DatabaseId, shard: Option<u32>) -> Result<Box<dyn ShardSession>>;
}

/// One admitted shard peer: it serves its connection until the peer closes it.
#[async_trait::async_trait]
pub trait ShardSession: Send {
    async fn serve(self: Box<Self>, stream: NetStream);
}

/// Registers a shard stream on the common TLS listener.
pub struct ShardProtocol(Arc<dyn ShardPorts>);

impl ShardProtocol {
    pub fn new(ports: Arc<dyn ShardPorts>) -> Self { Self(ports) }
}

#[async_trait::async_trait]
impl peer::ExtensionProtocol for ShardProtocol {
    fn alpn(&self) -> &'static str { peer::SHARD_ALPN }

    async fn serve(&self, own: &PoolAddress, peer: &Certified, mut stream: NetStream, monotonic: &dyn Monotonic) -> Result<()> {
        let open: peer::ShardOpen = peer::read_open(&mut stream, self.alpn(), monotonic).await?;
        let admitted = if peer::admits_shard(own, peer, open.shard) {
            self.0.admit(peer, open.db_id, open.shard).await
        } else {
            Err(peer::open_forbidden())
        };
        let session = peer::answer_open(&mut stream, self.alpn(), admitted).await?;
        session.serve(stream).await;
        Ok(())
    }
}

struct ShardMembership {
    node: Arc<crate::agent::Agent>,
    records: crate::records::ControlRecords,
    wall: Arc<dyn rtdb_effects::WallClock>,
}

struct MemberShardPorts {
    access: Arc<ShardMembership>,
    ports: Arc<dyn ShardPorts>,
}

#[async_trait::async_trait]
impl ShardPorts for MemberShardPorts {
    async fn admit(&self, peer: &Certified, db_id: DatabaseId, shard: Option<u32>) -> Result<Box<dyn ShardSession>> {
        if peer.role == PoolRole::Member && !self.access.admits_shard_member(peer).await? {
            return Err(peer::open_forbidden());
        }
        self.ports.admit(peer, db_id, shard).await
    }
}

struct SeatProtocol {
    access: Arc<ShardMembership>,
    requests: Arc<crate::shard_node::forwarded::SeatedRequests>,
}

#[async_trait::async_trait]
impl peer::ExtensionProtocol for SeatProtocol {
    fn alpn(&self) -> &'static str { peer::seat::ALPN }

    async fn serve(&self, own: &PoolAddress, peer: &Certified, mut stream: NetStream, monotonic: &dyn Monotonic) -> Result<()> {
        if !peer::seat::admits(own, peer) {
            return peer::seat::write_reply(&mut stream, Err(peer::open_forbidden())).await;
        }
        let open: peer::seat::ForwardSeat = peer::read_open(&mut stream, self.alpn(), monotonic).await?;
        if self.access.admits_shard_member(peer).await? {
            let cell = super::own_cell(&peer.scope);
            let database = Db(open.database.uuid());
            if peer.scope.pool() == self.access.node.pool().as_str()
                || self.access.records.read_route(&cell, database).await?.is_some_and(|route| route.value.pool.as_str() == peer.scope.pool())
            {
                return self.requests.serve(open, &mut stream).await;
            }
        }
        peer::seat::write_reply(&mut stream, Err(peer::open_forbidden())).await
    }
}

pub fn placed_protocols(
    node: Arc<crate::agent::Agent>, records: crate::records::ControlRecords, wall: Arc<dyn rtdb_effects::WallClock>,
    ports: Arc<dyn ShardPorts>, requests: Option<&Arc<crate::shard_node::forwarded::SeatedRequests>>,
) -> Vec<Arc<dyn peer::ExtensionProtocol>> {
    let access = Arc::new(ShardMembership { node, records, wall });
    let front = Arc::new(MemberShardPorts { access: Arc::clone(&access), ports });
    let mut protocols: Vec<Arc<dyn peer::ExtensionProtocol>> = vec![Arc::new(ShardProtocol::new(front))];
    if let Some(requests) = requests {
        protocols.push(Arc::new(SeatProtocol { access, requests: Arc::clone(requests) }));
    }
    protocols
}

pub struct NodeHandler {
    pub node: Arc<crate::agent::Agent>,
    pub records: crate::records::ControlRecords,
    pub wall: Arc<dyn rtdb_effects::WallClock>,
    pub extension_protocols: Vec<Arc<dyn peer::ExtensionProtocol>>,
    pub seated_requests: Option<Arc<crate::shard_node::forwarded::SeatedRequests>>,
    pub flight: Option<Arc<dyn AdapterIngress>>,
    pub roots_rotated: Arc<dyn Fn(u64) + Send + Sync>,
    pub membership: Arc<crate::membership::Membership>,
}

impl NodeHandler {
    async fn retire_index_stage(
        &self, peer: &Certified, db: Db, seat: crate::routing::seats::ForwardedSeat,
        through: rtdb_value::coord::Version, table: rtdb_value::id::TableRef,
    ) -> Result<bool> {
        let seated = self.seated_requests.as_ref().ok_or_else(peer::unauthenticated)?;
        if !admits_shard_member(&self.node, &self.records, self.wall.as_ref(), peer).await? {
            return Err(peer::unauthenticated());
        }
        let cell = super::own_cell(&peer.scope);
        let route = self.records.read_route(&cell, db).await?.ok_or_else(peer::unauthenticated)?;
        if route.value.pool.as_str() != peer.scope.pool() {
            return Err(peer::unauthenticated());
        }
        let mut log = self.node.seats().pool_log().database(db.0);
        log.db.pool = self.records.log_pool(&route.value.pool).await?;
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        log.check_head(&head.value).map_err(rtdb_log::log_error)?;
        if !matches!(head.value, logkeeper_contract::Head::Hot { writer, .. } if writer == peer.key) {
            return Err(peer::unauthenticated());
        }
        seated.retire_index_stage(db, seat, through, table, self.node.residency().domain_jobs().clone()).await
    }
    async fn owner_scope_job(
        &self, peer: &Certified, db: Db, seat: crate::routing::seats::ForwardedSeat, due: crate::due::ScopeJobDue,
    ) -> Result<crate::due_runner::node_executor::ScopeJobLeft> {
        let seated = self.seated_requests.as_ref().ok_or_else(peer::unauthenticated)?;
        let issuer_pool = self.admit_owner_job(peer, db).await?;
        let marker = crate::due_queue::DueMarker::scope_job(issuer_pool, 0, db, &due);
        let claimant = NodeId::new(peer.node.to_string());
        let now = crate::wall_millis(self.wall.as_ref());
        if !self.node.seats().registers().timers().holds_job_claim(&marker, &claimant, now).await? {
            return Err(peer::unauthenticated());
        }
        seated.run_scope_job(db, seat, due).await
    }

    async fn owner_after_erase(
        &self, peer: &Certified, db: Db, seat: crate::routing::seats::ForwardedSeat, after: crate::due::AfterErase,
    ) -> Result<()> {
        let seated = self.seated_requests.as_ref().ok_or_else(peer::unauthenticated)?;
        let issuer_pool = self.admit_owner_job(peer, db).await?;
        let claimant = NodeId::new(peer.node.to_string());
        let now = crate::wall_millis(self.wall.as_ref());
        let timers = self.node.seats().registers().timers();
        if !timers.holds_after_erase_claim(issuer_pool, db, &after, &claimant, now).await? {
            return Err(peer::unauthenticated());
        }
        seated.run_after_erase(db, seat, after, self.node.seats().opener()).await
    }

    async fn admit_owner_job(&self, peer: &Certified, db: Db) -> Result<Pool> {
        if !admits_shard_member(&self.node, &self.records, self.wall.as_ref(), peer).await? {
            return Err(peer::unauthenticated());
        }
        let cell = super::own_cell(&peer.scope);
        let route = self.records.read_route(&cell, db).await?.ok_or_else(peer::unauthenticated)?;
        let issuer_pool = route.value.pool;
        if issuer_pool.as_str() != peer.scope.pool() || !self.records.same_shard_scope(self.node.seats().pool(), &issuer_pool).await? {
            return Err(peer::unauthenticated());
        }
        Ok(issuer_pool)
    }
}

impl ShardMembership {
    async fn admits_shard_member(&self, peer: &Certified) -> Result<bool> {
        admits_shard_member(&self.node, &self.records, self.wall.as_ref(), peer).await
    }
}

async fn admits_shard_member(
    node: &crate::agent::Agent, records: &crate::records::ControlRecords, wall: &dyn rtdb_effects::WallClock, peer: &Certified,
) -> Result<bool> {
    let pool = Pool::new(peer.scope.pool());
    if &pool == node.pool() {
        return node.admits_pool_node(peer).await;
    }
    if !records.same_shard_scope(node.pool(), &pool).await? {
        return Ok(false);
    }
    let now = crate::wall_millis(wall);
    let Some(view) = Membership::published(records, &pool).await? else { return Ok(false) };
    Ok(matches!(view.by_node(&NodeId::new(peer.node.to_string()), now), MemberStatus::Live(record)
        if record.writer_key() == Some(peer.key)))
}

#[async_trait::async_trait]
impl Handler for NodeHandler {
    fn pool_membership(&self) -> Option<&crate::membership::Membership> { Some(&self.membership) }

    fn ingress_http2(&self) -> Option<&dyn AdapterIngress> { self.flight.as_deref() }

    fn serves_adapter(&self) -> bool { self.flight.is_some() }

    async fn admit_adapter(&self, peer: &Certified) -> Result<AdapterSession> {
        if self.node.admits_pool_node(peer).await? && let Some(ingress) = self.flight.clone() {
            return Ok(AdapterSession { ingress, relay: None });
        }
        Err(Anomaly::from_code(crate::errors::ADAPTER_RELAY, "This member cannot relay Flight"))
    }

    fn extension_protocols(&self) -> &[Arc<dyn peer::ExtensionProtocol>] { &self.extension_protocols }

    async fn handle(&self, peer: Certified, request: Request, mut stream: NetStream) {
        let needs_member = match &request {
            Request::Takeover { .. } | Request::SealHandoff { .. } | Request::Maintain { .. } | Request::RunScopeJob { .. } => true,
            Request::Act(act) => !peer.scope.is_control() && act.follows_pool_writer(),
            Request::Read(_) => !peer.scope.is_control(),
            _ => false,
        };
        let live_member = if needs_member {
            match self.node.admits_pool_node(&peer).await {
                Ok(live) => live,
                Err(error) => {
                    let _ = peer::write_frame(&mut stream, &Answer::refused(&error)).await;
                    return;
                }
            }
        } else {
            false
        };
        let mut held = None;
        let answer = match request {
            Request::Move { db_id, to: Some(to) } => done(self.node.mover().move_to(db_id, &to).await),
            Request::Move { db_id, to: None } => done(self.node.residency().park(db_id).await),
            // Only a node of this pool hands a database over; the activation itself re-reads the head.
            Request::Takeover { db_id } if live_member => {
                match self.node.residency().wake(db_id, crate::agent::residency::WakeKind::Takeover).await {
                    Ok((verdict, hold)) => {
                        held = hold;
                        Answer::Verdict(verdict)
                    }
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Takeover { .. } => Answer::refused(&Anomaly::from_code(crate::errors::TAKEOVER_POOL, "Only a node of this pool hands a database over")),
            // As a takeover: only a node of this pool seals over a handoff here; the seal itself re-reads the head.
            Request::SealHandoff { db_id, handed, last_writer } if live_member => {
                let (handed, last_writer) = (HeadVersion(handed), last_writer);
                match self.node.residency().seal_handoff(db_id, handed, last_writer).await {
                    Ok((verdict, hold)) => {
                        held = hold;
                        Answer::Verdict(verdict)
                    }
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::SealHandoff { .. } => Answer::refused(&Anomaly::from_code(crate::errors::TAKEOVER_POOL, "Only a node of this pool seals over a handoff")),
            Request::DecideEscrow(order) if peer.scope.is_control() => {
                match self.node.seats().decide_escrow(order).await {
                    Ok(decision) => Answer::EscrowDecided(decision),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::DecideEscrow(_) => Answer::refused(&peer::unauthenticated()),
            Request::FenceEscrowIssuer { database, writer_epoch } if peer.scope.is_control() => {
                match self.node.acts().fence_escrow_issuer(self.node.seats(), database, writer_epoch.get()).await {
                    Ok(false) => Answer::Done,
                    Ok(true) => match self.node.residency().wake(DatabaseId::from(database.0), crate::agent::residency::WakeKind::Takeover).await {
                        Ok((Verdict::Accept { .. }, hold)) => { held = hold; Answer::Done }
                        Ok(_) => Answer::refused(&Anomaly::from_code(crate::errors::HANDOFF_SEAL, "The issuer handoff has no seated successor yet")),
                        Err(error) => Answer::refused(&error),
                    },
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::FenceEscrowIssuer { .. } => Answer::refused(&peer::unauthenticated()),
            Request::Maintain { db, work } if live_member => {
                let claimant = NodeId::new(peer.node.to_string());
                match self.node.mover().maintain_here(db, &work, &claimant).await {
                    Ok(owed) => Answer::Maintenance { owed },
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::RunScopeJob { db, due } if live_member => {
                let claimant = NodeId::new(peer.node.to_string());
                match self.node.mover().scope_job_here(db, &due, &claimant).await {
                    Ok(left) => Answer::ScopeJob(left),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::RunOwnerAfterErase { db, seat, after } => {
                match self.owner_after_erase(&peer, db, seat, after).await {
                    Ok(()) => Answer::Done,
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::RunOwnerScopeJob { db, seat, due } => {
                match self.owner_scope_job(&peer, db, seat, due).await {
                    Ok(left) => Answer::ScopeJob(left),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::RetireIndexStage { db, seat, through, table } => {
                match self.retire_index_stage(&peer, db, seat, through, table).await {
                    Ok(owed) => Answer::Maintenance { owed },
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Maintain { .. } | Request::RunScopeJob { .. } => Answer::refused(&peer::unauthenticated()),
            Request::Drain => {
                let node = Arc::clone(&self.node);
                tokio::spawn(async move { node.mover().drain().await });
                Answer::Done
            }
            // Control dispatches any act or read; a same-pool node forwards only pool-hosted acts and reads.
            Request::Act(act) if peer.scope.is_control() || live_member => {
                match self.node.acts().act(act).await {
                    Ok(outcome) => Answer::Acted(outcome),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Read(read) if peer.scope.is_control() || live_member => {
                match self.node.acts().read(read).await {
                    Ok(answer) => Answer::Read(answer),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::FenceRecovery(request) if peer.scope.is_control() => {
                match self.node.seats().recover_fences(request, self.wall.as_ref()).await {
                    Ok(answer) => Answer::FenceRecovery(answer),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::FenceRecovery(_) => Answer::refused(&peer::unauthenticated()),
            Request::RootsRotated { version, .. } => {
                (self.roots_rotated)(version);
                Answer::Done
            }
            Request::Act(_) | Request::Read(_) => Answer::refused(&Anomaly::from_code(crate::errors::CONTROL_ONLY, "Only the control process dispatches lifecycle acts and reads")),
            Request::Admin(_) | Request::DisposeRegisters { .. } | Request::RetirePool { .. } | Request::RotateGrantRoot(_)
            | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::AppendRoutes { .. }
            | Request::CreatePlaced { .. } | Request::AttachPlaced(_) | Request::BindEscrowIssuerEpoch { .. } => {
                Answer::refused(&Anomaly::from_code(crate::errors::NOT_CONTROL, "This request goes to a control process"))
            }
        };
        let _ = peer::write_frame(&mut stream, &answer).await;
        drop(held);
    }
}

/// A read follower's end of the peer protocol: its pool's nodes relay reads to it over the adapter exchange, and the
/// control process announces grant-root rotations. It writes, holds and moves no database, so it refuses every
/// request only a writing node or the control process answers.
pub struct FollowerHandler {
    /// Admits the follower's pool's current nodes.
    pub pool_nodes: Arc<dyn PoolNodes>,
    pub flight: Option<Arc<dyn AdapterIngress>>,
    pub roots_rotated: Arc<dyn Fn(u64) + Send + Sync>,
    /// The relayed reads in flight, and whether the follower still takes new ones.
    pub relays: Arc<FollowerRelays>,
}

/// Where a follower's relayed reads stand: while it admits, each relayed read in flight holds a [`RelayPermit`]; once it
/// drains, it refuses new relays and the ones in flight finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RelayAdmission {
    Admitting { in_flight: usize },
    Draining { in_flight: usize },
}

/// Monitor Object: a read follower's relayed reads in flight. The follower's peer end takes a [`RelayPermit`] for each
/// relayed read it admits and holds it on the read's stream until the stream closes; its drain closes admission and
/// waits until every permit is back ([`FollowerRelays::drained`]), so a follower scaled in stops taking relays and
/// finishes the ones it took before it leaves.
#[derive(Debug)]
pub struct FollowerRelays(tokio::sync::watch::Sender<RelayAdmission>);

impl FollowerRelays {
    pub fn new() -> Arc<Self> {
        Arc::new(Self(tokio::sync::watch::Sender::new(RelayAdmission::Admitting { in_flight: 0 })))
    }

    pub fn admission(&self) -> RelayAdmission { *self.0.borrow() }

    /// A permit for one more relayed read, or `None` once the follower drains.
    pub fn admit(self: &Arc<Self>) -> Option<RelayPermit> {
        let mut admitted = false;
        self.0.send_if_modified(|admission| match admission {
            RelayAdmission::Admitting { in_flight } => {
                *in_flight += 1;
                admitted = true;
                true
            }
            RelayAdmission::Draining { .. } => false,
        });
        admitted.then(|| RelayPermit(Arc::clone(self)))
    }

    /// Stops admitting relayed reads; the ones in flight go on.
    pub fn close(&self) {
        self.0.send_if_modified(|admission| match *admission {
            RelayAdmission::Admitting { in_flight } => {
                *admission = RelayAdmission::Draining { in_flight };
                true
            }
            RelayAdmission::Draining { .. } => false,
        });
    }

    /// Waits until the follower drains with no relayed read in flight.
    pub async fn drained(&self) {
        let mut admission = self.0.subscribe();
        let _ = admission.wait_for(|admission| matches!(admission, RelayAdmission::Draining { in_flight: 0 })).await;
    }

    fn release(&self) {
        self.0.send_modify(|admission| match admission {
            RelayAdmission::Admitting { in_flight } | RelayAdmission::Draining { in_flight } => *in_flight -= 1,
        });
    }
}

/// One relayed read in flight on a follower; dropping it, when the read's stream closes, gives it back.
#[derive(Debug)]
pub struct RelayPermit(Arc<FollowerRelays>);

impl Drop for RelayPermit {
    fn drop(&mut self) { self.0.release(); }
}

/// Whether a peer is a current node of the follower's pool, by its member record.
#[async_trait::async_trait]
pub trait PoolNodes: Send + Sync {
    async fn admits_pool_node(&self, peer: &Certified) -> Result<bool>;
}

#[async_trait::async_trait]
impl Handler for FollowerHandler {
    fn serves_adapter(&self) -> bool { self.flight.is_some() }

    async fn admit_adapter(&self, peer: &Certified) -> Result<AdapterSession> {
        if self.pool_nodes.admits_pool_node(peer).await? && let Some(ingress) = self.flight.clone() {
            let permit = self.relays.admit().ok_or_else(|| {
                Anomaly::from_code(crate::errors::FOLLOWER_DRAINING, "This read follower is draining; relay the read to another")
            })?;
            return Ok(AdapterSession { ingress, relay: Some(permit) });
        }
        Err(Anomaly::from_code(crate::errors::ADAPTER_RELAY, "Only a node of this pool relays a read to its follower"))
    }

    async fn handle(&self, _peer: Certified, request: Request, mut stream: NetStream) {
        let answer = match request {
            Request::RootsRotated { version, .. } => {
                (self.roots_rotated)(version);
                Answer::Done
            }
            Request::Move { .. } | Request::Takeover { .. } | Request::SealHandoff { .. } | Request::Drain
            | Request::FenceEscrowIssuer { .. } | Request::DecideEscrow(_)
            | Request::Act(_) | Request::Read(_) | Request::FenceRecovery(_) | Request::Maintain { .. }
            | Request::RunScopeJob { .. } | Request::RunOwnerScopeJob { .. } | Request::RunOwnerAfterErase { .. }
            | Request::RetireIndexStage { .. } => {
                Answer::refused(&Anomaly::from_code(crate::errors::FOLLOWER_READS, "A read follower writes, holds and moves no database"))
            }
            Request::Admin(_) | Request::DisposeRegisters { .. } | Request::RetirePool { .. } | Request::RotateGrantRoot(_)
            | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::AppendRoutes { .. }
            | Request::CreatePlaced { .. } | Request::AttachPlaced(_) | Request::BindEscrowIssuerEpoch { .. } => {
                Answer::refused(&Anomaly::from_code(crate::errors::NOT_CONTROL, "This request goes to a control process"))
            }
        };
        let _ = peer::write_frame(&mut stream, &answer).await;
    }
}

fn done(result: Result<()>) -> Answer {
    match result {
        Ok(()) => Answer::Done,
        Err(error) => Answer::refused(&error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending<F: std::future::Future>(future: &mut std::pin::Pin<Box<F>>) -> bool {
        future.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())).is_pending()
    }

    #[tokio::test]
    async fn a_draining_follower_admits_no_relayed_read_and_drains_once_those_in_flight_finish() {
        let relays = FollowerRelays::new();
        let first = relays.admit().expect("an admitting follower takes a relayed read");
        let second = relays.admit().expect("an admitting follower takes a relayed read");
        assert_eq!(relays.admission(), RelayAdmission::Admitting { in_flight: 2 });
        relays.close();
        assert!(relays.admit().is_none());
        assert_eq!(relays.admission(), RelayAdmission::Draining { in_flight: 2 });
        let mut drained = Box::pin(relays.drained());
        assert!(pending(&mut drained));
        drop(first);
        assert!(pending(&mut drained));
        drop(second);
        drained.await;
        assert_eq!(relays.admission(), RelayAdmission::Draining { in_flight: 0 });
    }

    #[tokio::test]
    async fn an_admitting_follower_is_not_drained_even_when_idle() {
        let relays = FollowerRelays::new();
        drop(relays.admit());
        let mut drained = Box::pin(relays.drained());
        assert!(pending(&mut drained));
        relays.close();
        drained.await;
    }

    #[tokio::test]
    async fn a_relayed_read_holds_its_permit_until_its_stream_closes() {
        let relays = FollowerRelays::new();
        let (near, _far) = tokio::io::duplex(64);
        let permitted = NetStream::plain(near, rtdb_net::NetAddress::memory("peer"), rtdb_effects::system::monotonic())
            .with_guard(relays.admit().unwrap());
        relays.close();
        assert_eq!(relays.admission(), RelayAdmission::Draining { in_flight: 1 });
        drop(permitted);
        assert_eq!(relays.admission(), RelayAdmission::Draining { in_flight: 0 });
    }
}
