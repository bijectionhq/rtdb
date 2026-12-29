//! The node's end of the peer protocol: the control process's lifecycle acts, and a planned
//! move's or an adapter handoff's seal from another node of the pool. Clients never come this way: they reach the
//! node's client front (`front`) through the edge.

use std::sync::Arc;

use rtdb_identity::network_caps::CellChannel;
use rtdb_identity_records::Certified;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_value::error::{Anomaly, Result};
use rtdb_net::NetStream;
use rtdb_cell_membership::membership::Membership;
use rtdb_store::register::{NodeId, Pool};

use super::ask_step::Asks;
use super::order_step::{Coordinator, Needs, Seen, admitted, coordinator, needs, standing_of};
use crate::lifecycle::acts::ActDispatch;
use crate::peer::{self, Answer, Handler, Request};

pub use super::relay_admission::RelayAdmission;

pub(crate) mod lifecycle_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod node_w42_step;

use lifecycle_read::HostLifecycleRead;
use node_w42_step::{AnalyticalRefusal, FollowerAction};

pub trait AdapterIngress: Send + Sync {
    fn peer(
        &self,
        stream: NetStream,
        proof: rtdb_crypto::ConnectionProof,
        client_addr: Option<std::net::SocketAddr>,
    ) -> Result<()>;

    fn accept_cell_ingress(&self, stream: NetStream, pool: rtdb_domain::names::PoolName) -> Result<()>;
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

/// Retains the attachment until the peer reply or the replacement's final standing check.
#[async_trait::async_trait]
pub trait WriterHold: Send + Sync {
    async fn require_active_writer(
        &self, scope: &rtdb_cell_registers::records::ServingScope, observed: &crate::observed::Observed,
    ) -> Result<()>;
}

pub type HeldVerdict = (peer::Verdict, Option<Box<dyn WriterHold>>);

#[async_trait::async_trait]
pub trait NodeServingPort: Send + Sync {
    fn acts(&self) -> &Arc<crate::lifecycle::acts::LifecycleActs>;
    fn seats(&self) -> &Arc<crate::lifecycle::seats::Seats>;
    fn right_until(&self, deadline: bijection_effects::Tick) -> rtdb_cell_membership::dispatch::DispatchBudget;
    async fn wake_demand(&self, db: DatabaseId) -> Result<HeldVerdict>;
    async fn seal_handoff(&self, db: DatabaseId, version: u64, last_writer: [u8; 32]) -> Result<HeldVerdict>;
    async fn prove_keys(&self, asked: &peer::ProbeKeys, asker: [u8; 32]) -> Result<()>;
    async fn refresh_park_recovery(&self, db: rtdb_store::register::Db, version: u64) -> Result<()>;
}

/// Narrow node-facing port implemented by [`crate::agent::Agent`] for admitted peer dispatch.
#[async_trait::async_trait]
pub trait PeerNode: Send + Sync {
    fn pool(&self) -> &Pool;
    fn seats(&self) -> &Arc<crate::lifecycle::seats::Seats>;
    fn acts(&self) -> &Arc<crate::lifecycle::acts::LifecycleActs>;
    fn residency(&self) -> &dyn NodeServingPort;
    async fn admits_pool_node(&self, peer: &Certified) -> Result<bool>;
    async fn maintain_here(
        &self, db: rtdb_store::register::Db, work: &crate::maintenance::due_types::MaintenanceWork, claimant: &NodeId,
    ) -> Result<crate::peer::MaintenanceProgress>;
    async fn scope_job_here(
        &self, db: rtdb_store::register::Db, due: &rtdb_history::attachment::due::ScopeJobDue, claimant: &NodeId,
    ) -> Result<crate::peer::HoldCloseOutcome>;
}

pub struct NodeHandler {
    pub node: Arc<dyn PeerNode>,
    pub records: rtdb_cell_registers::records::ControlRecords,
    pub wall: Arc<dyn bijection_effects::WallClock>,
    pub extension_protocols: Vec<Arc<dyn peer::ExtensionProtocol>>,
    /// The pool-member protocols this node serves on its peer listener: its zone peer cache, when it serves one.
    pub member_routes: Vec<rtdb_identity::network_caps::MemberRoute>,
    /// The node's gRPC listener, which serves relayed and cell-ingress connections.
    pub grpc: Option<Arc<dyn AdapterIngress>>,
    pub roots_rotated: Arc<dyn Fn(u64) + Send + Sync>,
    pub membership: Arc<Membership>,
    /// The node's own served log, where it keeps the claims of its pool's readers. `None` in a process that keeps none.
    pub served: Option<Arc<rtdb_served::served::Revocations>>,
    /// Shows other nodes of the pool whether its log takes records.
    pub keeper_probe: Option<Arc<rtdb_cell_registers::probe::NodeProbe>>,
    /// The partner Cell's import plane, on the Cell's one designated recovery node.
    pub partner: Option<Arc<crate::lifecycle::region_recovery::partner::PartnerRecovery>>,
    /// A source Cell's recovery images of the databases whose writer seat this node holds.
    pub images: Option<Arc<crate::lifecycle::region_recovery::shipping::HeldImages>>,
    /// The KEK generations of the node's own pool, which only Control asks for.
    pub pool_keks: Arc<dyn rtdb_cell_registers::pool_kek::PoolKeks>,
    /// How much work each other pool asked this node to arm.
    pub asked: peer::pool_dues::AskedWindows,
    /// The Control processes that this node takes orders from.
    pub controls: peer::control_entries::ControlEntries,
}

impl NodeHandler {
    /// The served log that keeps the claims of the pool's readers.
    fn served_log(&self) -> Result<&rtdb_served::served::Revocations> {
        self.served.as_deref().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::SERVED_CLAIMS, "This node keeps no served log")
        })
    }

    /// How many milliseconds ago the probe began that shows that the log takes records, rounded up.
    async fn probe_keepers(&self) -> Result<u64> {
        let probe = self.keeper_probe.as_ref().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::SERVED_CLAIMS, "This node keeps no log of its own")
        })?;
        Ok(node_step::age_millis(probe.ask().await?.as_nanos()))
    }

    /// Arms in this pool what a live node of another one asks for, whose certificate names the asking pool. This pool's records
    /// say whether it may ask. A request counts against its pool's share before anything about the database is read.
    async fn arm_asked_dues(&self, peer: &Certified, asked: &crate::maintenance::asked_dues::AskedDues) -> Result<()> {
        let from = Pool::new(peer.scope.pool());
        self.asked.take(&from, asked.works.len())?;
        self.node.seats().arm_asked_dues(&from, asked).await
    }

    /// Whether the records hold `peer` as what its request needs. Where they need not or cannot help, none is read.
    async fn stands(&self, needed: Needs, request: &Request, peer: &Certified) -> Result<bool> {
        let (records, cell, wall) = (&self.records, self.node.seats().cell(), self.wall.as_ref());
        match needed {
            Needs::Certificate | Needs::Never => Ok(false),
            Needs::PoolNode => self.node.admits_pool_node(peer).await,
            Needs::Reader => Membership::admits_reader(records, cell, self.node.pool(), wall, peer).await,
            Needs::AskingPool => Membership::admits_published_peer(records, cell, wall, peer).await,
            Needs::Coordinator => self.coordinator_stands(request, peer).await,
            Needs::Control(seen) => self.controls.require(peer, seen).await.map(|()| true),
        }
    }

    async fn coordinator_stands(&self, request: &Request, peer: &Certified) -> Result<bool> {
        match coordinator(
            self.images.as_ref().map(|images| images.admits(peer)), matches!(request, Request::ShipRecoveryImage(_)),
        ) {
            Coordinator::CheckMembership => Membership::admits_published_peer(
                &self.records, self.node.seats().cell(), self.wall.as_ref(), peer,
            ).await,
            Coordinator::Deny => Ok(false),
            Coordinator::NoShipper => Err(Anomaly::from_code(rtdb_keys::errors::KEY_HOME, "This node ships no recovery images")),
        }
    }
}

/// What the sender of a request hears that its standing does not admit.
fn refusal(asks: Asks) -> Anomaly {
    match asks {
        Asks::Handoff { .. } => Anomaly::from_code(rtdb_cell_registers::errors::TAKEOVER_POOL, "Only a node of this pool seals over a handoff"),
        Asks::Act { .. } | Asks::Read => {
            Anomaly::from_code(rtdb_cell_registers::errors::CONTROL_ONLY, "Only the control process dispatches lifecycle acts and reads")
        }
        Asks::Records | Asks::Routes => for_control(),
        Asks::KeepClaims | Asks::PoolWork | Asks::Dues | Asks::Roots { .. } | Asks::Recovery | Asks::PoolKey | Asks::Image => peer::unauthenticated(),
    }
}

fn for_control() -> Anomaly { Anomaly::from_code(rtdb_cell_registers::errors::NOT_CONTROL, "This request goes to a control process") }

/// The refusal of a request for dues, which the log of this node tells too.
fn unarmed(peer: &Certified, asked: &crate::maintenance::asked_dues::AskedDues, error: &Anomaly) {
    tracing::warn!(node = %peer.node, pool = peer.scope.pool(), database = %asked.database, asker = %asked.asker,
        works = asked.works.len(), code = %error.code.name, "This node did not arm the dues that another pool asked for");
}

#[async_trait::async_trait]
impl Handler for NodeHandler {
    fn pool_membership(&self) -> Option<&rtdb_cell_membership::membership::Membership> { Some(&self.membership) }

    fn ingress_http2(&self) -> Option<&dyn AdapterIngress> { self.grpc.as_deref() }

    fn serves_adapter(&self) -> bool { self.grpc.is_some() }

    async fn admit_adapter(&self, peer: &Certified) -> Result<AdapterSession> {
        if let Some(ingress) = node_step::offered(self.node.admits_pool_node(peer).await?, self.grpc.clone()) {
            return Ok(AdapterSession { ingress, relay: None });
        }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::ADAPTER_RELAY, "This member cannot relay gRPC"))
    }

    fn extension_protocols(&self) -> &[Arc<dyn peer::ExtensionProtocol>] { &self.extension_protocols }

    fn member_routes(&self) -> &[rtdb_identity::network_caps::MemberRoute] { &self.member_routes }

    async fn handle(&self, request: Request, mut channel: CellChannel) {
        let peer = channel.peer().clone();
        let (answer, held) = match self.answer(request, &peer, channel.deadline()).await {
            Ok(reply) => reply,
            Err(error) => (Answer::Refused(error), None),
        };
        let _ = peer::write_frame(&mut channel, &answer).await;
        drop(held);
    }
}

impl NodeHandler {
    async fn answer(
        &self, request: Request, peer: &Certified, deadline: bijection_effects::Tick,
    ) -> Result<(Answer, Option<Box<dyn WriterHold>>)> {
        let asks = super::asks(&request, peer);
        let starting = matches!(&request, Request::OpenServedClaims);
        let needed = needs(asks, starting, peer.scope.is_control());
        let standing = self.stands(needed, &request, peer).await;
        let looked = standing_of(standing.as_ref().ok().copied());
        if !admitted(needed, looked) {
            let error = standing.err().unwrap_or_else(|| refusal(asks));
            if let Request::ArmDues(asked) = &request { unarmed(peer, asked, &error); }
            return Err(error);
        }
        self.dispatch(request, peer, deadline).await
    }

    async fn dispatch(
        &self, request: Request, peer: &Certified, deadline: bijection_effects::Tick,
    ) -> Result<(Answer, Option<Box<dyn WriterHold>>)> {
        let answer = match request {
            Request::SealHandoff { db_id, handed, last_writer } => {
                let (verdict, held) = self.node.residency().seal_handoff(db_id, handed, last_writer).await?;
                return Ok((Answer::Verdict(verdict), held));
            }
            Request::Act(act) => self.lifecycle_act(act, deadline).await?,
            Request::Read(read) => {
                let right = self.node.residency().right_until(deadline);
                Answer::Read(self.node.acts().read_for_caller(read, &right).await?)
            }
            Request::DisposeRegisters { .. } | Request::ClaimRoute { .. } | Request::SucceedRoute { .. }
            | Request::AppendRoutes { .. } | Request::CreateDatabase { .. } | Request::CreatePlaced { .. }
            | Request::ReadReceiptBirth { .. } | Request::BindReceiptBirth { .. }
            | Request::RegisterReceiptPolicy(_) | Request::ReclaimReceiptBirths { .. }
            | Request::ProbeKeys(_) | Request::Maintain { .. } | Request::RunScopeJob { .. } | Request::ProbeKeepers
            | Request::ArmDues(_) | Request::OpenServedClaims | Request::KeepServedClaim { .. }
            | Request::PartnerRecovery(_) | Request::ShipRecoveryImage(_) | Request::RefreshParkRecovery { .. }
            | Request::RootsRotated { .. } | Request::PoolKek(_) => self.pool_operation(request, peer).await?,
        };
        Ok((answer, None))
    }

    async fn lifecycle_act(&self, act: crate::lifecycle::desk::LifecycleAct, deadline: bijection_effects::Tick) -> Result<Answer> {
        let acts = self.node.acts();
        let right = self.node.residency().right_until(deadline);
        let outcome = match acts.dispatch_for_caller(act, Some(&right)).await? {
            ActDispatch::SealTerminal(seal) => acts.seal_peer_terminal(HostLifecycleRead::admitted(seal), &right).await?,
            ActDispatch::Completed(outcome) => outcome,
        };
        Ok(Answer::Acted(outcome))
    }

    async fn pool_operation(&self, request: Request, peer: &Certified) -> Result<Answer> {
        match request {
            Request::ProbeKeys(asked) => {
                self.node.residency().prove_keys(&asked, peer.key).await?;
                Ok(Answer::KeysProved(asked))
            }
            Request::Maintain { db, work } => {
                let claimant = NodeId::new(peer.node.to_string());
                let progress = self.node.maintain_here(db, &work, &claimant).await?;
                Ok(Answer::Maintenance { progress })
            }
            Request::RunScopeJob { db, due } => {
                let claimant = NodeId::new(peer.node.to_string());
                self.node.scope_job_here(db, &due, &claimant).await.map(Answer::ScopeJob)
            }
            Request::ProbeKeepers => Ok(Answer::KeepersTook { age_millis: self.probe_keepers().await? }),
            Request::ArmDues(asked) => {
                self.arm_asked_dues(peer, &asked).await.inspect_err(|error| unarmed(peer, &asked, error))?;
                Ok(Answer::Done)
            }
            service => self.pool_service(service).await,
        }
    }

    async fn pool_service(&self, request: Request) -> Result<Answer> {
        match request {
            Request::OpenServedClaims => self.served_log()?.open().await?,
            Request::KeepServedClaim { db, position } => {
                self.served_log()?.serve_position(DatabaseId::from(db.0), Lsn(position)).await?;
            }
            Request::RootsRotated { version } => (self.roots_rotated)(version),
            Request::PoolKek(request) => return self.pool_keks.answer(self.node.pool(), request).await.map(Answer::PoolKek),
            order => return self.recovery_or_control(order).await,
        }
        Ok(Answer::Done)
    }

    async fn recovery_or_control(&self, request: Request) -> Result<Answer> {
        match request {
            Request::PartnerRecovery(request) => {
                let partner = self.partner.as_ref().ok_or_else(|| Anomaly::from_code(
                    rtdb_keys::errors::KEY_HOME, "This node is not its Cell's designated recovery node",
                ))?;
                partner.answer(request, self.node.residency()).await.map(Answer::PartnerRecovery)
            }
            Request::ShipRecoveryImage(shipment) => {
                let images = self.images.as_ref().ok_or_else(peer::unauthenticated)?;
                images.ship(&shipment).await.map(Answer::RecoveryImageShipped)
            }
            Request::RefreshParkRecovery { db, expected_version } => {
                self.node.residency().refresh_park_recovery(db, expected_version).await?;
                Ok(Answer::Done)
            }
            // Route, register and creation orders belong to Control.
            _ => Err(for_control()),
        }
    }
}

/// A read follower's end of the peer protocol: its pool's nodes relay reads to it over the adapter exchange, and the
/// control process announces grant-root rotations. It writes, holds and moves no database, so it refuses every
/// request only a writing node or the control process answers.
pub struct FollowerHandler {
    /// Admits the follower's pool's current nodes.
    pub pool_nodes: Arc<dyn PoolNodes>,
    /// The node's gRPC listener, which serves relayed and cell-ingress connections.
    pub grpc: Option<Arc<dyn AdapterIngress>>,
    pub roots_rotated: Arc<dyn Fn(u64) + Send + Sync>,
    /// The Control processes that this follower believes about the roots.
    pub controls: peer::control_entries::ControlEntries,
    /// The relayed reads in flight, and whether the follower still takes new ones.
    pub relays: Arc<FollowerRelays>,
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
        let admitted = self.0.send_if_modified(|admission| {
            let (next, granted) = admission.relay_permit();
            *admission = next;
            granted
        });
        admitted.then(|| RelayPermit(Arc::clone(self)))
    }

    /// Stops admitting relayed reads; the ones in flight go on.
    pub fn close(&self) {
        self.0.send_if_modified(|admission| {
            let closed = admission.closed();
            let changed = closed != *admission;
            *admission = closed;
            changed
        });
    }

    /// Waits until the follower drains with no relayed read in flight.
    pub async fn drained(&self) {
        let mut admission = self.0.subscribe();
        let _ = admission.wait_for(|admission| admission.is_drained()).await;
    }

    fn release(&self) {
        self.0.send_modify(|admission| *admission = admission.released());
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
    fn serves_adapter(&self) -> bool { self.grpc.is_some() }

    async fn admit_adapter(&self, peer: &Certified) -> Result<AdapterSession> {
        if let Some(ingress) = node_step::offered(self.pool_nodes.admits_pool_node(peer).await?, self.grpc.clone()) {
            let permit = self.relays.admit().ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_registers::errors::FOLLOWER_DRAINING, "This read follower is draining; relay the read to another")
            })?;
            return Ok(AdapterSession { ingress, relay: Some(permit) });
        }
        Err(Anomaly::from_code(rtdb_cell_registers::errors::ADAPTER_RELAY, "Only a node of this pool relays a read to its follower"))
    }

    async fn handle(&self, request: Request, mut channel: CellChannel) {
        let answer = match node_w42_step::follower_action(super::asks(&request, channel.peer())) {
            FollowerAction::CheckRoots(version) => match self.controls.require(channel.peer(), Seen::Kept).await {
                Ok(()) => {
                    (self.roots_rotated)(version);
                    Answer::Done
                }
                Err(error) => Answer::refused(&error),
            },
            FollowerAction::ReadsOnly => {
                Answer::refused(&Anomaly::from_code(rtdb_cell_registers::errors::FOLLOWER_READS, "A read follower writes, holds and moves no database"))
            }
            FollowerAction::Control => Answer::refused(&for_control()),
        };
        let _ = peer::write_frame(&mut channel, &answer).await;
    }
}

/// A stateless analytical reader's end of the peer protocol. It is not a read follower: no node relays a read to it, so
/// it admits no adapter session, and it writes, holds and moves no database, so it refuses every peer request. Its
/// reads arrive as Flight SQL tickets on its client listener.
pub struct AnalyticalReaderHandler;

#[async_trait::async_trait]
impl Handler for AnalyticalReaderHandler {
    async fn handle(&self, request: Request, mut channel: CellChannel) {
        let action = node_w42_step::follower_action(super::asks(&request, channel.peer()));
        let answer = match node_w42_step::analytical_refusal(action) {
            AnalyticalRefusal::ReadsOnly => {
                Answer::refused(&Anomaly::from_code(
                    rtdb_cell_registers::errors::FOLLOWER_READS,
                    "A stateless analytical reader serves only Flight SQL reads at pinned cuts",
                ))
            }
            AnalyticalRefusal::Control => Answer::refused(&for_control()),
        };
        let _ = peer::write_frame(&mut channel, &answer).await;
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
