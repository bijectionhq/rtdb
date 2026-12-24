//! The node's end of the peer protocol: the control process's lifecycle acts, and a planned
//! move's or an adapter handoff's seal from another node of the pool. Clients never come this way: they reach the
//! node's client front (`front`) through the edge.

use std::sync::Arc;

use rtdb_identity::{Certified, network_caps::CellChannel};
use logkeeper_contract::{HeadVersion, Lsn, SegmentId};
use rtdb_value::error::{Anomaly, Result};
use rtdb_net::NetStream;
use rtdb_store::register::{Db, NodeId};

use crate::lifecycle::acts::ActDispatch;
use crate::peer::{self, Answer, Handler, Request, control_entries::Seen};

pub use super::relay_admission::RelayAdmission;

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

/// Read authority for exactly one admitted peer operation. The request travels inside the
/// authority so a terminal seal cannot spend a fence recovery's admission or change its target.
pub(crate) struct HostLifecycleRead<T> {
    request: T,
}

impl<T> HostLifecycleRead<T> {
    fn admitted(request: T) -> Self {
        Self { request }
    }

    pub(crate) fn into_request(self) -> T { self.request }
}

pub struct NodeHandler {
    pub node: Arc<crate::agent::Agent>,
    pub records: rtdb_cell_records::records::ControlRecords,
    pub wall: Arc<dyn logkeeper_contract::effects::WallClock>,
    pub extension_protocols: Vec<Arc<dyn peer::ExtensionProtocol>>,
    /// The pool-member protocols this node serves on its peer listener: its zone peer cache, when it serves one.
    pub member_routes: Vec<rtdb_identity::network_caps::MemberRoute>,
    /// The node's gRPC listener, which serves relayed and cell-ingress connections.
    pub grpc: Option<Arc<dyn AdapterIngress>>,
    pub roots_rotated: Arc<dyn Fn(u64) + Send + Sync>,
    pub membership: Arc<rtdb_cell_membership::membership::Membership>,
    /// The pool's log over the node's own served log, where it keeps the claims of its pool's readers.
    pub served: rtdb_log::PoolLog,
    /// Shows other nodes of the pool whether its keepers take a new segment.
    pub keeper_probe: Option<Arc<rtdb_log::probe::NodeProbe>>,
    /// The partner Cell's import plane, on the Cell's one designated recovery node.
    pub partner: Option<Arc<crate::lifecycle::region_recovery::partner::PartnerRecovery>>,
    /// A source Cell's recovery images of the databases whose writer seat this node holds.
    pub images: Option<Arc<crate::lifecycle::region_recovery::shipping::HeldImages>>,
    /// The KEK generations of the node's own pool, which only Control asks for.
    pub pool_keks: Arc<dyn crate::pool_kek::PoolKeks>,
    /// How much work each other pool asked this node to arm.
    pub asked: peer::pool_dues::AskedWindows,
    /// The Control processes that this node takes orders from.
    pub controls: peer::control_entries::ControlEntries,
}

impl NodeHandler {
    async fn open_served_claims(&self) -> Result<()> {
        let own = self.served.claims().own().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::SERVED_CLAIMS, "This node keeps no served log")
        })?;
        own.open().await.map(|_| ())
    }

    /// How many milliseconds ago the roll began that shows that the keepers take a segment, rounded up.
    async fn probe_keepers(&self) -> Result<u64> {
        let probe = self.keeper_probe.as_ref().ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::SERVED_CLAIMS, "This node keeps no log of its own")
        })?;
        let age = probe.ask().await?.as_nanos().div_ceil(1_000_000);
        Ok(u64::try_from(age).unwrap_or(u64::MAX))
    }

    /// Arms in this pool what a node of another one asks for. The certificate names the asking pool, its published
    /// membership says that the node is live, and this pool's records say whether it may ask. A request counts against its
    /// pool's share before anything about the database is read.
    async fn arm_asked_dues(&self, peer: &Certified, asked: &rtdb_cell_due::asked_dues::AskedDues) -> Result<()> {
        let seats = self.node.seats();
        if !rtdb_cell_membership::membership::Membership::admits_published_peer(&self.records, seats.cell(), self.wall.as_ref(), peer).await? {
            return Err(peer::unauthenticated());
        }
        let from = rtdb_store::register::Pool::new(peer.scope.pool());
        self.asked.take(&from, asked.works.len())?;
        seats.arm_asked_dues(&from, asked).await
    }

    /// Whether `peer` is a live node of the pool that this cell's recovery is run by.
    async fn admits_coordinator(&self, images: &crate::lifecycle::region_recovery::shipping::HeldImages, peer: &Certified) -> Result<bool> {
        Ok(images.admits(peer) && rtdb_cell_membership::membership::Membership::admits_published_peer(
            &self.records, self.node.seats().cell(), self.wall.as_ref(), peer,
        ).await?)
    }

    async fn keep_served_claim(&self, peer: &Certified, db: Db, segment: uuid::Uuid, position: u64) -> Result<()> {
        if !rtdb_cell_membership::membership::Membership::admits_reader(
            &self.records, self.node.seats().cell(), self.node.pool(), self.wall.as_ref(), peer,
        ).await? {
            return Err(peer::unauthenticated());
        }
        self.served.keep_for_reader(db.0, SegmentId(segment.as_u128()), Lsn(position)).await
    }
}

#[async_trait::async_trait]
impl Handler for NodeHandler {
    fn pool_membership(&self) -> Option<&rtdb_cell_membership::membership::Membership> { Some(&self.membership) }

    fn ingress_http2(&self) -> Option<&dyn AdapterIngress> { self.grpc.as_deref() }

    fn serves_adapter(&self) -> bool { self.grpc.is_some() }

    async fn admit_adapter(&self, peer: &Certified) -> Result<AdapterSession> {
        if self.node.admits_pool_node(peer).await? && let Some(ingress) = self.grpc.clone() {
            return Ok(AdapterSession { ingress, relay: None });
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::ADAPTER_RELAY, "This member cannot relay gRPC"))
    }

    fn extension_protocols(&self) -> &[Arc<dyn peer::ExtensionProtocol>] { &self.extension_protocols }

    fn member_routes(&self) -> &[rtdb_identity::network_caps::MemberRoute] { &self.member_routes }

    async fn handle(&self, request: Request, mut channel: CellChannel) {
        let peer = channel.peer().clone();
        let needs_member = match &request {
            Request::SealHandoff { .. } | Request::ProbeKeys(_) | Request::ProbeKeepers | Request::Maintain { .. } | Request::RunScopeJob { .. } => true,
            Request::Act(act) => !peer.scope.is_control() && act.follows_pool_writer(),
            Request::Read(_) => !peer.scope.is_control(),
            _ => false,
        };
        let live_member = if needs_member {
            match self.node.admits_pool_node(&peer).await {
                Ok(live) => live,
                Err(error) => {
                    let _ = peer::write_frame(&mut channel, &Answer::refused(&error)).await;
                    return;
                }
            }
        } else {
            false
        };
        // A node judges the certificate and the roster of Control before it looks at the order itself.
        let asks_as_control = peer.scope.is_control() && matches!(&request,
            Request::Act(_) | Request::Read(_) | Request::FenceRecovery(_) | Request::PartnerRecovery(_) | Request::PoolKek(_)
                | Request::RootsRotated { .. });
        if asks_as_control
            && let Err(error) = self.controls.require(&peer, entry_for(&request)).await
        {
            let _ = peer::write_frame(&mut channel, &Answer::refused(&error)).await;
            return;
        }
        let mut held = None;
        let answer = match request {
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
            Request::SealHandoff { .. } => Answer::refused(&Anomaly::from_code(rtdb_cell_records::errors::TAKEOVER_POOL, "Only a node of this pool seals over a handoff")),
            Request::ProbeKeys(asked) if live_member => match self.node.residency().prove_keys(&asked, peer.key).await {
                Ok(()) => Answer::KeysProved(asked),
                Err(error) => Answer::refused(&error),
            },
            Request::Maintain { db, work } if live_member => {
                let claimant = NodeId::new(peer.node.to_string());
                match self.node.mover().maintain_here(db, &work, &claimant).await {
                    Ok(progress) => Answer::Maintenance { progress },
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
            Request::ProbeKeepers if live_member => match self.probe_keepers().await {
                Ok(age) => Answer::KeepersTook { age_millis: age },
                Err(error) => Answer::refused(&error),
            },
            Request::ProbeKeys(_) | Request::ProbeKeepers | Request::Maintain { .. } | Request::RunScopeJob { .. } => Answer::refused(&peer::unauthenticated()),
            // A live Control dispatches any act or read; a same-pool node forwards only pool-hosted acts and reads.
            Request::Act(act) if asks_as_control || live_member => {
                let acts = self.node.acts();
                let right = self.node.residency().right_until(channel.deadline());
                let result = match acts.dispatch_for_caller(act, Some(&right)).await {
                    Ok(ActDispatch::SealTerminal(seal)) => acts.seal_peer_terminal(HostLifecycleRead::admitted(seal), &right).await,
                    Ok(ActDispatch::Completed(outcome)) => Ok(outcome),
                    Err(error) => Err(error),
                };
                match result {
                    Ok(outcome) => Answer::Acted(outcome),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Read(read) if asks_as_control || live_member => {
                let right = self.node.residency().right_until(channel.deadline());
                match self.node.acts().read_for_caller(read, &right).await {
                    Ok(answer) => Answer::Read(answer),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::FenceRecovery(request) if asks_as_control => {
                let read = HostLifecycleRead::admitted(request);
                match self.node.seats().recover_fences(read, self.wall.as_ref()).await {
                    Ok(answer) => Answer::FenceRecovery(answer),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::FenceRecovery(_) => Answer::refused(&peer::unauthenticated()),
            Request::PartnerRecovery(request) if asks_as_control => match &self.partner {
                Some(partner) => match partner.answer(request, self.node.residency()).await {
                    Ok(answer) => Answer::PartnerRecovery(answer),
                    Err(error) => Answer::refused(&error),
                },
                None => Answer::refused(&Anomaly::from_code(
                    rtdb_keys::errors::KEY_HOME, "This node is not its Cell's designated recovery node",
                )),
            },
            Request::PartnerRecovery(_) => Answer::refused(&peer::unauthenticated()),
            Request::PoolKek(request) if asks_as_control => {
                match self.pool_keks.answer(self.node.pool(), request).await {
                    Ok(answer) => Answer::PoolKek(answer),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::PoolKek(_) => Answer::refused(&peer::unauthenticated()),
            Request::ShipRecoveryImage(shipment) => match &self.images {
                Some(images) => match self.admits_coordinator(images, &peer).await {
                    Ok(true) => match images.ship(&shipment).await {
                        Ok(cut) => Answer::RecoveryImageShipped(cut),
                        Err(error) => Answer::refused(&error),
                    },
                    Ok(false) => Answer::refused(&peer::unauthenticated()),
                    Err(error) => Answer::refused(&error),
                },
                None => Answer::refused(&Anomaly::from_code(
                    rtdb_keys::errors::KEY_HOME, "This node ships no recovery images",
                )),
            },
            Request::RefreshParkRecovery { db, expected_version } => match &self.images {
                Some(images) => match self.admits_coordinator(images, &peer).await {
                    Ok(true) => match self.node.residency().refresh_park_recovery(db, expected_version).await {
                        Ok(()) => Answer::Done,
                        Err(error) => Answer::refused(&error),
                    },
                    Ok(false) => Answer::refused(&peer::unauthenticated()),
                    Err(error) => Answer::refused(&error),
                },
                None => Answer::refused(&peer::unauthenticated()),
            },
            Request::RootsRotated { version } if asks_as_control => {
                (self.roots_rotated)(version);
                Answer::Done
            }
            Request::RootsRotated { .. } => Answer::refused(&peer::unauthenticated()),
            Request::OpenServedClaims => match self.open_served_claims().await {
                Ok(()) => Answer::Done,
                Err(error) => Answer::refused(&error),
            },
            Request::KeepServedClaim { db, segment, position } => {
                match self.keep_served_claim(&peer, db, segment, position).await {
                    Ok(()) => Answer::Done,
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::ArmDues(asked) => match self.arm_asked_dues(&peer, &asked).await {
                Ok(()) => Answer::Done,
                Err(error) => {
                    tracing::warn!(node = %peer.node, pool = peer.scope.pool(), database = %asked.database, asker = %asked.asker,
                        works = asked.works.len(), code = %error.code.name, "This node did not arm the dues that another pool asked for");
                    Answer::refused(&error)
                }
            },
            Request::Act(_) | Request::Read(_) => Answer::refused(&Anomaly::from_code(rtdb_cell_records::errors::CONTROL_ONLY, "Only the control process dispatches lifecycle acts and reads")),
            Request::DisposeRegisters { .. } | Request::RotateGrantRoot(_)
            | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::AppendRoutes { .. }
            | Request::CreateInstallation { .. } | Request::CreatePlaced { .. } | Request::AttachPlaced(_)
            | Request::ReadReceiptBirth { .. } | Request::BindReceiptBirth { .. } | Request::RegisterReceiptPolicy(_) | Request::ReclaimReceiptBirths { .. } => {
                Answer::refused(&Anomaly::from_code(rtdb_cell_records::errors::NOT_CONTROL, "This request goes to a control process"))
            }
        };
        let _ = peer::write_frame(&mut channel, &answer).await;
        drop(held);
    }
}

/// How recent the roster entry behind `request` has to be. A read changes nothing. The word that the grant roots rotated only
/// makes this node read them.
fn entry_for(request: &Request) -> Seen {
    match request {
        Request::Read(_) | Request::RootsRotated { .. } => Seen::Kept,
        _ => Seen::Now,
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
        let admitted = self.0.send_if_modified(|admission| match admission.admitted() {
            Some(next) => {
                *admission = next;
                true
            }
            None => false,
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
        if self.pool_nodes.admits_pool_node(peer).await? && let Some(ingress) = self.grpc.clone() {
            let permit = self.relays.admit().ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_records::errors::FOLLOWER_DRAINING, "This read follower is draining; relay the read to another")
            })?;
            return Ok(AdapterSession { ingress, relay: Some(permit) });
        }
        Err(Anomaly::from_code(rtdb_cell_records::errors::ADAPTER_RELAY, "Only a node of this pool relays a read to its follower"))
    }

    async fn handle(&self, request: Request, mut channel: CellChannel) {
        let answer = match request {
            Request::RootsRotated { version } => match self.controls.require(channel.peer(), Seen::Kept).await {
                Ok(()) => {
                    (self.roots_rotated)(version);
                    Answer::Done
                }
                Err(error) => Answer::refused(&error),
            },
            Request::SealHandoff { .. } | Request::ProbeKeys(_) | Request::ProbeKeepers
            | Request::Act(_) | Request::Read(_) | Request::FenceRecovery(_) | Request::PartnerRecovery(_)
            | Request::ShipRecoveryImage(_) | Request::RefreshParkRecovery { .. } | Request::Maintain { .. } | Request::RunScopeJob { .. }
            | Request::OpenServedClaims | Request::KeepServedClaim { .. } | Request::ArmDues(_) | Request::PoolKek(_) => {
                Answer::refused(&Anomaly::from_code(rtdb_cell_records::errors::FOLLOWER_READS, "A read follower writes, holds and moves no database"))
            }
            Request::DisposeRegisters { .. } | Request::RotateGrantRoot(_)
            | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::AppendRoutes { .. }
            | Request::CreateInstallation { .. } | Request::CreatePlaced { .. } | Request::AttachPlaced(_)
            | Request::ReadReceiptBirth { .. } | Request::BindReceiptBirth { .. } | Request::RegisterReceiptPolicy(_) | Request::ReclaimReceiptBirths { .. } => {
                Answer::refused(&Anomaly::from_code(rtdb_cell_records::errors::NOT_CONTROL, "This request goes to a control process"))
            }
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
        let answer = match request {
            Request::SealHandoff { .. } | Request::ProbeKeys(_) | Request::ProbeKeepers | Request::Act(_) | Request::Read(_) | Request::FenceRecovery(_)
            | Request::PartnerRecovery(_) | Request::ShipRecoveryImage(_) | Request::RefreshParkRecovery { .. }
            | Request::Maintain { .. } | Request::RunScopeJob { .. } | Request::RootsRotated { .. }
            | Request::OpenServedClaims | Request::KeepServedClaim { .. } | Request::ArmDues(_) | Request::PoolKek(_) => {
                Answer::refused(&Anomaly::from_code(
                    rtdb_cell_records::errors::FOLLOWER_READS,
                    "A stateless analytical reader serves only Flight SQL reads at pinned cuts",
                ))
            }
            Request::DisposeRegisters { .. } | Request::RotateGrantRoot(_)
            | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::AppendRoutes { .. }
            | Request::CreateInstallation { .. } | Request::CreatePlaced { .. } | Request::AttachPlaced(_)
            | Request::ReadReceiptBirth { .. } | Request::BindReceiptBirth { .. } | Request::RegisterReceiptPolicy(_) | Request::ReclaimReceiptBirths { .. } => {
                Answer::refused(&Anomaly::from_code(rtdb_cell_records::errors::NOT_CONTROL, "This request goes to a control process"))
            }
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
