//! Requests between the cell's processes, over mutually authenticated TLS carrying each process's node certificate (P6).
//!
//! Every message is a request the receiver may refuse (R3). There is no shared secret and no token: a receiver
//! authorizes by the `{node, cell, pool}` its peer's certificate names and by the registers, never by a field the peer
//! chose. A certificate can name [`rtdb_identity::PoolRole::Follower`], which admits relayed reads, or
//! [`rtdb_identity::PoolRole::AnalyticalReader`]. Neither sends a cell act: each only asks a node of its own pool to keep
//! its served claims ([`served_claims`]).
//! A framed peer connection carries one process request, answered once.
//! Client traffic never comes this way: the edge splices it to the node's client front (`front`).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "The label contracts and loop invariant bound every index.")]
mod peer_step;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
use rtdb_identity::KEEPERS_POOL;
use rtdb_cell_records::pool_name::data_pool;
use rtdb_budget::shares::Shares;
use rtdb_identity::network_caps::{CellAdmission, CellChannel, GOSSIP_ALPN, GossipListener, MemberRoute};
use bijection_effects::WallClock;
#[cfg(test)]
use rtdb_identity::{CONTROL_POOL, INGRESS_POOL};
use rtdb_identity::{Certified, NodeIdentity, NodePool, PoolAddress, Usage, PeerPolicy, PoolRole};
use rtdb_value::{error::{Anomaly, Result}, retry_identity::BoundedIdentity};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use rustls::{ClientConfig, pki_types::ServerName};
use rtdb_net::{Acceptance, BoundListener, Hello, NetAddress, Network, dial_name, timeout};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use tokio_util::sync::CancellationToken;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ask_step;
pub mod control_client;
pub mod control_entries;
pub mod idle_owner;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod heard_step;
pub mod image_holders;
pub mod keeper_probes;
pub(crate) mod mark_codec;
pub mod node;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod open_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order_step;
pub mod pool_dues;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod refusal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relay_admission;
pub mod served_claims;

use crate::lifecycle::key_holder::KeyCaller;
use ask_step::{Asks, PoolOf, may_ask};
use open_step::{Holder, Opens, may_open};

/// How many ranked candidates one act tries when they refuse or are unreachable.
pub(crate) const CANDIDATES: usize = 3;

/// Protocol identifier carried on cell peer frames (`peer_protocol`).
pub(crate) const CELL_PEER_PROTOCOL: &str = "rtdb.peer.cell.v2";
/// How long a peer may take to send its request after the TLS handshake.
pub(crate) const REQUEST_WITHIN: Duration = Duration::from_secs(10);
/// The TLS server name a peer dials. Peers are verified by their certificate's URI SAN, never by DNS name.
const PEER_SERVER_NAME: &str = "rtdb-peer";
pub const MAINTENANCE_ALPN: &str = "rtdb-maintenance/1";
const ADAPTER_ALPN: &str = "rtdb-adapter/1";
const INGRESS_ALPN: &str = "rtdb-pool-http2/1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdapterOpen {
    proof: rtdb_crypto::ConnectionProof,
    client_addr: Option<SocketAddr>,
}

use rtdb_store::register::{Db, Pool};
use rtdb_value::coord::DatabaseId;

/// Parses a catalog name back into a database id.
pub fn parse_db_id(text: &str) -> Result<DatabaseId> {
    uuid::Uuid::try_parse(text).map(DatabaseId::from)
        .map_err(|_| Anomaly::from_code(rtdb_head_look::errors::DATABASE_ID, format!("{text} is not a database id")))
}

/// The pool this process's certificate names, which is the only pool it acts for. No database lives in the control
/// pool or the keepers'. Database-serving processes use this check before advertising membership.
pub fn own_pool(scope: &PoolAddress) -> Result<rtdb_store::register::Pool> {
    if scope.is_control() {
        return Err(Anomaly::from_code(rtdb_cell_records::errors::CONTROL_CERTIFICATE, "This process needs a data pool certificate, not the control pool's"));
    }
    data_pool(scope.pool())
}

/// The cell this process's certificate names, whose grant roots every pool of it admits chains under.
pub fn own_cell(scope: &PoolAddress) -> rtdb_store::register::Cell {
    rtdb_store::register::Cell::new(scope.cell.as_str())
}

fn advertised_host(host: &str, port: u16) -> Option<String> {
    if let Ok(address) = host.parse::<std::net::IpAddr>() {
        return Some(SocketAddr::new(address, port).to_string());
    }
    if peer_step::host_length(host.len()) && host.split('.').all(|part| peer_step::valid_label(part.as_bytes())) {
        return Some(format!("{}:{port}", host.to_ascii_lowercase()));
    }
    None
}

pub fn advertised(bound: &NetAddress, host: Option<&str>) -> Result<String> {
    bound.require_member_family()?;
    let NetAddress::Tcp(bound) = bound else { return Ok(bound.to_string()) };
    let invalid = || Anomaly::from_code(rtdb_cell_records::errors::ADVERTISE, "A wildcard listener needs a routable advertised IP or DNS name");
    let endpoint = match host {
        None if !bound.ip().is_unspecified() => bound.to_string(),
        Some(host) => advertised_host(host, bound.port()).ok_or_else(invalid)?,
        None => return Err(invalid()),
    };
    rtdb_net::check_member_endpoint(&endpoint)?;
    Ok(endpoint)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    /// Ask the successor to seal over the exact Open head the source writer fenced.
    SealHandoff { db_id: DatabaseId, handed: u64, last_writer: [u8; 32] },
    /// A writer whose node cannot read its segment's key asks the ranked successor whether it can use its keys.
    ProbeKeys(ProbeKeys),
    /// The control process's lifecycle desk: one act on this node's pool, which its `LifecycleActs` runs.
    Act(crate::lifecycle::desk::LifecycleAct),
    /// The control process's lifecycle desk: one read of this node's pool, which its `LifecycleActs` answers.
    Read(crate::lifecycle::desk::LifecycleRead),
    /// A data node forwards a root rotation whose own signatures authorize it.
    RotateGrantRoot(rtdb_trust::rotation::Rotation),
    /// A node requests a route claim for its certified pool.
    ClaimRoute { name: Option<String>, db: Db, vacant: bool },
    /// A node completes a declared loss's route succession in its certified pool.
    SucceedRoute { name: String, lost: Db, successor: Db },
    /// The control process wakes a node's trust-root follower after publishing the cell's grant root set `version`.
    RootsRotated { version: u64 },
    DisposeRegisters { key: String },
    /// The pool's due owner reports a superseded upstream lease that it released.
    /// One control process forwards an exact pending route intent or retirement to the pool's appender.
    AppendRoutes { pool: Pool, request: rtdb_cell_records::records::JournalRequest },
    CreateDatabase { order: rtdb_cell_records::standing::ReceiptKey, request: crate::lifecycle::placement::DatabaseCreate },
    CreatePlaced {
        order: rtdb_cell_records::standing::ReceiptKey,
        request: crate::lifecycle::placement::PlacedCreate,
        proof: crate::lifecycle::placed_caller::CallerProof,
    },
    AttachPlaced(crate::lifecycle::placement::PlacedAttach),
    FenceRecovery(crate::fence_recovery_wire::FenceRecoveryRequest),
    /// The control process asks its Cell's designated recovery node to open or bear a declared regional loss.
    PartnerRecovery(crate::lifecycle::region_recovery::partner::PartnerRequest),
    /// The Cell's designated recovery node asks the node holding a barrier database's writer seat to capture, seal and
    /// publish it at its barrier cut under that seat's writer tenure.
    ShipRecoveryImage(crate::lifecycle::region_recovery::shipping::HeldShipment),
    /// The designated recovery node asks the routed pool to briefly seat and re-park this exact Sealed head.
    RefreshParkRecovery { db: Db, expected_version: u64 },
    Maintain { db: Db, work: rtdb_cell_due::due_runner::MaintenanceWork },
    RunScopeJob { db: Db, due: rtdb_cell_due::due::ScopeJobDue },
    /// A pool node asks which database its caller's retry key is bound to.
    ReadReceiptBirth { caller: KeyCaller, key: BoundedIdentity },
    /// A pool node binds its caller's retry key to a database of its pool.
    BindReceiptBirth { caller: KeyCaller, key: BoundedIdentity, birth: rtdb_cell_records::records::ReceiptBirth },
    /// A starting read follower or analytical reader asks whether this node of its pool can keep its served claims.
    OpenServedClaims,
    /// A read follower or analytical reader is about to serve `db` from the unended `segment` through `position`, and asks
    /// this node of its pool to keep the claim in its own served log.
    KeepServedClaim { db: Db, segment: uuid::Uuid, position: u64 },
    /// A node whose served log is broken asks another node of its pool whether the keepers take a new segment.
    ProbeKeepers,
    /// A certified node joins its own pool policy before publishing presence.
    RegisterReceiptPolicy(rtdb_cell_records::timing::ValidatedClockBounds),
    /// Live data-pool node advances Control's monotone keeper-witnessed floor (with exact policy/effective bounds) and sweeps up to `limit` expired bounded births.
    ReclaimReceiptBirths { witness: rtdb_cell_records::timing::ForkTimeWitness, limit: u32 },
    /// A node of another data pool asks this pool to arm work of a database that it holds ([`pool_dues`]).
    ArmDues(rtdb_cell_due::asked_dues::AskedDues),
    /// The control process asks a node for the newest KEK generation of the node's own pool, or to replace it.
    PoolKek(crate::pool_kek::PoolKekRequest),
}

/// What one proof of a successor's keys is for. The answer repeats it whole.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProbeKeys {
    pub db: Db,
    /// The version of the head that names `segment`, whose writer asks.
    pub head: u64,
    pub segment: uuid::Uuid,
    /// The writer key of the node asked.
    pub successor: [u8; 32],
    /// Drawn for this question, so no answer to an earlier one passes for its answer.
    pub asked: [u8; 16],
}

/// A node another process can dial: its id and, when known, its peer address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeRef { pub node: String, pub addr: Option<String> }

/// What an activation here answered (SPEC §4.3): a takeover's and a handoff seal's answer too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Verdict {
    /// This node writes the database at the scope's writer epoch, and holds that tenure's seat.
    Accept { scope: rtdb_cell_records::records::ServingScope },
    /// Try `to`, or, without one, the next candidate.
    Redirect { to: Option<NodeRef> },
    /// Refused before any effect: try the next candidate.
    Overloaded { dim: String },
    /// The log ended, or its name binds another database: re-resolve the name.
    Gone,
    /// The database left this pool: `pool` holds it now, at RTDB's route generation `route_generation`.
    Moved { pool: rtdb_store::register::Pool, route_generation: rtdb_cell_records::records::RouteGeneration },
}

/// The base results of a hold-close visit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(try_from = "ScopeJobLeft", into = "ScopeJobLeft")]
pub enum HoldCloseOutcome {
    Nothing,
    /// The visit needs a later attempt to reach Home.
    Elsewhere,
}

/// The frozen peer reply, including the retired discriminants.
#[derive(serde::Deserialize, serde::Serialize)]
enum ScopeJobLeft {
    Nothing,
    Until(i64),
    Waiting,
    Elsewhere,
}

impl From<HoldCloseOutcome> for ScopeJobLeft {
    fn from(outcome: HoldCloseOutcome) -> Self {
        match outcome {
            HoldCloseOutcome::Nothing => Self::Nothing,
            HoldCloseOutcome::Elsewhere => Self::Elsewhere,
        }
    }
}

impl TryFrom<ScopeJobLeft> for HoldCloseOutcome {
    type Error = &'static str;

    fn try_from(reply: ScopeJobLeft) -> std::result::Result<Self, Self::Error> {
        match reply {
            ScopeJobLeft::Nothing => Ok(Self::Nothing),
            ScopeJobLeft::Elsewhere => Ok(Self::Elsewhere),
            ScopeJobLeft::Until(_) | ScopeJobLeft::Waiting => Err("The peer replied with a retired hold-close result"),
        }
    }
}

/// Progress outcome of one maintenance pass on a seated database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum MaintenanceProgress {
    /// No further maintenance work or pending bounded receipt horizon remains.
    Done,
    /// More maintenance work is owed now, or keeper time straddles an expiring receipt horizon.
    RetrySoon,
    /// No maintenance work is owed right now, but a surviving bounded receipt file remains whose
    /// earliest horizon (`at_micros`) has not yet been covered by a folded keeper witness.
    RetryAt { at_micros: i64 },
    /// The pass goes on at the writer, for this question or an earlier one. Nothing is known of its end, so the due stays and
    /// the asker comes back.
    StillRunning,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Answer {
    Verdict(Verdict),
    /// The node used its keys once for exactly this question.
    KeysProved(ProbeKeys),
    /// A quorum of the pool's keepers created an empty segment for this node. That began `age_millis` before this answer.
    KeepersTook { age_millis: u64 },
    Done,
    Acted(rtdb_cell_records::records::LifecycleOutcome),
    GrantRootRotated(u64),
    Read(crate::lifecycle::desk::LifecycleReadAnswer),
    Refused(Anomaly),
    RoutesAppended(rtdb_cell_records::records::JournalReply),
    FenceRecovery(crate::fence_recovery_wire::FenceRecoveryAnswer),
    PartnerRecovery(crate::lifecycle::region_recovery::partner::PartnerAnswer),
    RecoveryImageShipped(rtdb_keys::family_head::recovery::cell::DatabaseCut),
    Maintenance { progress: MaintenanceProgress },
    ScopeJob(HoldCloseOutcome),
    ReceiptBirth(Option<rtdb_cell_records::records::ReceiptBirth>),
    ReceiptBirthsReclaimed { deleted: u64, swept_through_micros: Option<i64> },
    PoolKek(crate::pool_kek::PoolKekAnswer),
    /// A birth or an attach was refused, and no attempt under its key had taken effect until then. `Refused` leaves that open.
    RefusedUnrecorded(Anomaly),
}

impl Answer {
    pub fn refused(error: &Anomaly) -> Self {
        Self::Refused(error.clone())
    }

    pub fn order_refused(refused: crate::lifecycle::desk::OrderRefused) -> Self {
        let without_effect = refused.is_without_effect();
        let error = refused.into();
        if without_effect { Self::RefusedUnrecorded(error) } else { Self::Refused(error) }
    }
}

/// Which pools may send which requests to a process of scope `own`, both of one cell.
/// A handoff seal comes from the source writer in the receiver's own pool.
/// Only data-pool members and control send cell acts. Read followers and analytical readers write nothing, so they alone ask a node of their
/// own pool to keep their served claims, and ask nothing else.
pub fn admits(own: &PoolAddress, peer: &Certified, request: &Request) -> bool {
    let sender = match peer.role {
        PoolRole::Member | PoolRole::Control => true,
        PoolRole::Follower | PoolRole::AnalyticalReader | PoolRole::Ingress | PoolRole::Keeper => false,
    };
    may_ask(pool_of(own), pool_of(&peer.scope), peer.scope.same_pool(own), sender, asks(request, peer))
}

fn pool_of(address: &PoolAddress) -> PoolOf {
    match &address.pool {
        NodePool::Data(_) => PoolOf::Data,
        NodePool::Control => PoolOf::Control,
        NodePool::Ingress => PoolOf::Ingress,
        NodePool::Keeper => PoolOf::Keepers,
    }
}

/// What `request` asks for, as [`may_ask`] judges it.
fn asks(request: &Request, peer: &Certified) -> Asks {
    match request {
        Request::OpenServedClaims | Request::KeepServedClaim { .. } => Asks::KeepClaims,
        Request::SealHandoff { last_writer, .. } => Asks::Handoff { by_writer: peer.key == *last_writer },
        Request::ProbeKeys(_) | Request::ProbeKeepers | Request::Maintain { .. } | Request::RunScopeJob { .. } => Asks::PoolWork,
        Request::DisposeRegisters { .. } | Request::RotateGrantRoot(_)
        | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::CreateDatabase { .. }
        | Request::CreatePlaced { .. } | Request::AttachPlaced(_)
        | Request::ReadReceiptBirth { .. } | Request::BindReceiptBirth { .. } | Request::RegisterReceiptPolicy(_)
        | Request::ReclaimReceiptBirths { .. } => Asks::Records,
        Request::ArmDues(_) => Asks::Dues,
        Request::AppendRoutes { .. } => Asks::Routes,
        Request::RootsRotated { version } => Asks::Roots { version: *version },
        Request::Act(act) => Asks::Act { named: act.db().is_some(), forwarded: act.follows_pool_writer() },
        Request::Read(_) => Asks::Read,
        Request::FenceRecovery(_) | Request::PartnerRecovery(_) => Asks::Recovery,
        Request::PoolKek(_) => Asks::PoolKey,
        // Any data pool's node may be the designated one. The holder admits only its cell's designated pool.
        Request::ShipRecoveryImage(_) | Request::RefreshParkRecovery { .. } => Asks::Image,
    }
}

/// Whether the certificate of `peer` lets it open a service of the process of scope `own`.
fn opens(own: &PoolAddress, peer: &Certified, opens: Opens) -> bool {
    let holder = match peer.role {
        PoolRole::Member => Holder::Member,
        PoolRole::Follower | PoolRole::AnalyticalReader => Holder::Reader,
        PoolRole::Ingress => Holder::Ingress,
        PoolRole::Control | PoolRole::Keeper => Holder::Other,
    };
    may_open(pool_of(own), pool_of(&peer.scope), own.cell == peer.scope.cell, peer.scope.same_pool(own), holder, opens)
}

fn admits_adapter(own: &PoolAddress, peer: &Certified) -> bool { opens(own, peer, Opens::Relay) }

fn admits_ingress_http2(own: &PoolAddress, peer: &Certified) -> bool { opens(own, peer, Opens::Clients) }

pub async fn write_frame<T: Serialize>(stream: &mut (impl AsyncWrite + Unpin), value: &T) -> Result<()> {
    rtdb_cell_membership::peer_protocol::write_frame(stream, CELL_PEER_PROTOCOL, value).await
}

pub async fn read_frame<T: for<'de> Deserialize<'de>>(stream: &mut (impl AsyncRead + Unpin)) -> Result<T> {
    rtdb_cell_membership::peer_protocol::read_frame(stream, CELL_PEER_PROTOCOL).await
}

/// Dials peers with this process's certificate.
#[derive(Clone)]
pub struct Dialer {
    network: Arc<dyn Network>,
    config: Arc<ClientConfig>,
    admission: CellAdmission,
    timeout: Duration,
}

impl Dialer {
    /// Peers outside this process's cell fail the handshake.
    pub fn new(network: Arc<dyn Network>, identity: NodeIdentity, timeout: Duration, wall: Arc<dyn WallClock>) -> Result<Self> {
        let config = identity.client_config(PeerPolicy::Cell(identity.scope().cell))?;
        Ok(Self { network, config, admission: CellAdmission::new(identity, wall), timeout })
    }

    pub fn identity(&self) -> &NodeIdentity { self.admission.identity() }

    fn wall(&self) -> &dyn WallClock { self.admission.wall().as_ref() }

    pub(crate) fn monotonic(&self) -> &Arc<dyn bijection_effects::Monotonic> { self.network.monotonic() }

    /// An admitted channel to a verified peer of this cell at `addr`.
    async fn dial(&self, addr: &str) -> Result<CellChannel> {
        self.dial_with(addr, self.config.clone()).await
    }

    async fn dial_with(&self, addr: &str, config: Arc<ClientConfig>) -> Result<CellChannel> {
        timeout(self.network.monotonic().as_ref(), self.timeout, async {
            let stream = dial_name(self.network.as_ref(), addr, self.timeout).await?;
            #[allow(clippy::expect_used, reason = "The name is a constant of this program.")]
            let name = ServerName::try_from(PEER_SERVER_NAME).expect("a valid server name");
            let stream = stream.secure_client(name, config, self.timeout).await?;
            self.admission.admit(stream, Usage::Server)
        }).await.ok_or_else(|| unreachable(addr))?
    }

    /// Sends one request and reads its answer.
    pub async fn request(&self, addr: &str, request: &Request) -> Result<(Answer, Certified)> {
        let channel = self.dial(addr).await?;
        let peer = channel.peer().clone();
        Ok((self.exchange(channel, addr, request).await?, peer))
    }

    pub(crate) async fn request_writer_peer(
        &self, member: &rtdb_cell_membership::membership::WriterPeer, request: &Request, budget: &rtdb_cell_membership::dispatch::DispatchBudget,
    ) -> Result<Answer> {
        use crate::lifecycle::dispatch_unavailable;

        let addr = member.addr();
        let channel = budget.run(self.dial(addr)).await.ok_or_else(dispatch_unavailable)??;
        if !member.authenticates(channel.peer(), rtdb_cell_records::timing::wall_millis(self.wall())) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::WRITER_MOVING, "The selected member changed; retry"));
        }
        if budget.expired() { return Err(dispatch_unavailable()); }
        budget.run(self.exchange(channel, addr, request)).await
            .ok_or_else(|| dispatch_unavailable().with_prior_use_unknown())?
            .map_err(Anomaly::with_prior_use_unknown)
    }

    pub(crate) async fn request_control_member(
        &self, records: &rtdb_cell_records::records::ControlRecords, member: &rtdb_cell_membership::membership::ControlMember, request: &Request,
    ) -> Result<Answer> {
        use rtdb_cell_membership::membership::{ControlQuery, Membership};

        let addr = member.addr();
        let channel = self.dial(addr).await?;
        let peer = channel.peer();
        if peer.role != PoolRole::Control || !peer.scope.is_control() || peer.node.to_string() != member.node().as_str() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PEER_IDENTITY, "The control peer does not hold the advertised identity"));
        }
        let current = Membership::resolve_control(records, self.wall(), ControlQuery::Exact(member.node())).await?;
        if !current.first().is_some_and(|current| member.same_registration(current) && current.live_at(rtdb_cell_records::timing::wall_millis(self.wall()))) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The control registration changed during peer admission"));
        }
        self.exchange(channel, addr, request).await
    }

    fn exchange_timeout(&self) -> Duration {
        if peer_step::use_request_floor(self.timeout.as_nanos(), REQUEST_WITHIN.as_nanos()) {
            REQUEST_WITHIN
        } else {
            self.timeout
        }
    }

    async fn exchange(&self, mut channel: CellChannel, addr: &str, request: &Request) -> Result<Answer> {
        timeout(self.network.monotonic().as_ref(), self.exchange_timeout(), async {
            write_frame(&mut channel, request).await?;
            read_frame(&mut channel).await
        }).await.ok_or_else(|| unreachable(addr))?
    }

    pub(crate) async fn open_writer_adapter(
        &self,
        member: &rtdb_cell_membership::membership::WriterPeer,
        proof: rtdb_crypto::ConnectionProof,
        client_addr: Option<SocketAddr>,
        budget: &rtdb_cell_membership::dispatch::DispatchBudget,
    ) -> Result<CellChannel> {
        let addr = member.addr();
        let channel = budget.run(self.dial_alpn(addr, ADAPTER_ALPN)).await.ok_or_else(|| unreachable(addr))??;
        if !channel.peer().scope.same_pool(&self.identity().scope()) || !member.authenticates(channel.peer(), rtdb_cell_records::timing::wall_millis(self.wall())) {
            return Err(unauthenticated());
        }
        budget.run(self.open(channel, addr, ADAPTER_ALPN, &AdapterOpen { proof, client_addr }))
            .await.ok_or_else(|| unreachable(addr))?
    }

    pub(crate) async fn open_follower_adapter(
        &self,
        follower: &rtdb_cell_membership::membership::FollowerPeer,
        proof: rtdb_crypto::ConnectionProof,
        client_addr: Option<SocketAddr>,
    ) -> Result<CellChannel> {
        if !follower.live_at(rtdb_cell_records::timing::wall_millis(self.wall())) {
            return Err(unauthenticated());
        }
        let addr = follower.addr();
        let channel = self.dial_alpn(addr, ADAPTER_ALPN).await?;
        if !follower.authenticates(channel.peer(), rtdb_cell_records::timing::wall_millis(self.wall())) {
            return Err(unauthenticated());
        }
        self.open(channel, addr, ADAPTER_ALPN, &AdapterOpen { proof, client_addr }).await
    }

    /// Dials one registered data member as the cell ingress, before a client request can leave the ingress.
    pub async fn open_ingress_http2(&self, pool: &rtdb_domain::names::PoolName, member: &rtdb_cell_membership::rank::Candidate) -> Result<CellChannel> {
        if !self.identity().scope().is_ingress() {
            return Err(unauthenticated());
        }
        let channel = self.dial_alpn(member.record.addr(), INGRESS_ALPN).await?;
        let peer = channel.peer();
        if peer.scope.pool() != pool.as_str() || !peer.scope.is_data() || peer.role != PoolRole::Member
            || peer.node.to_string() != member.record.node.as_str() || member.record.writer_key() != Some(peer.key)
        {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PEER_IDENTITY, "The peer does not hold the routed member's identity"));
        }
        Ok(channel)
    }

    pub(crate) async fn dial_alpn(&self, addr: &str, alpn: &str) -> Result<CellChannel> {
        let mut config = self.config.clone();
        Arc::make_mut(&mut config).alpn_protocols = vec![alpn.as_bytes().to_vec()];
        let channel = self.dial_with(addr, config).await?;
        if channel.alpn_protocol() != Some(alpn.as_bytes()) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PROTOCOL_MISMATCH, format!("The peer did not negotiate {alpn}")));
        }
        Ok(channel)
    }

    async fn open(
        &self,
        mut channel: CellChannel,
        addr: &str,
        alpn: &str,
        opening: &(impl Serialize + Sync),
    ) -> Result<CellChannel> {
        timeout(self.network.monotonic().as_ref(), self.exchange_timeout(), async {
            rtdb_cell_membership::peer_protocol::write_frame(&mut channel, alpn, opening).await?;
            rtdb_cell_membership::peer_protocol::read_frame::<Result<()>>(&mut channel, alpn).await?
        }).await.ok_or_else(|| unreachable(addr))??;
        Ok(channel)
    }


}

/// A protocol registered on the authenticated peer listener by the process assembly.
#[async_trait::async_trait]
pub trait ExtensionProtocol: Send + Sync {
    fn alpn(&self) -> &'static str;

    async fn serve(
        &self, own: &PoolAddress, channel: CellChannel, monotonic: &dyn bijection_effects::Monotonic,
    ) -> Result<()>;
}

/// What a process does with one verified request on the admitted channel that carried it.
#[async_trait::async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, request: Request, channel: CellChannel);

    fn pool_membership(&self) -> Option<&rtdb_cell_membership::membership::Membership> { None }

    fn ingress_http2(&self) -> Option<&dyn node::AdapterIngress> { None }

    fn serves_adapter(&self) -> bool { false }

    async fn admit_adapter(&self, _peer: &Certified) -> Result<node::AdapterSession> {
        Err(Anomaly::from_code(rtdb_cell_records::errors::ADAPTER_RELAY, "This peer listener does not serve the adapter"))
    }

    fn extension_protocols(&self) -> &[Arc<dyn ExtensionProtocol>] { &[] }

    /// The pool-member protocols (jobs, zone peer cache) this listener serves under the pool's member policy.
    fn member_routes(&self) -> &[MemberRoute] { &[] }

}

/// Accepts peers until cancelled, and counts them in `accepts`. The membership ALPN serves only the node's published view.
pub async fn serve(
    listener: Box<dyn BoundListener>,
    accepts: Arc<AcceptMetrics>,
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    identity: NodeIdentity,
    wall: Arc<dyn WallClock>,
    handler: Arc<dyn Handler>,
    cancellation: CancellationToken,
) -> Result<()> {
    let admission = CellAdmission::new(identity.clone(), Arc::clone(&wall));
    let mut tls = identity.server_config(PeerPolicy::Cell(identity.scope().cell))?;
    if !identity.scope().is_control() {
        let protocols = &mut Arc::make_mut(&mut tls).alpn_protocols;
        if handler.serves_adapter() {
            protocols.push(ADAPTER_ALPN.as_bytes().to_vec());
        }
        protocols.extend(handler.extension_protocols().iter().map(|protocol| protocol.alpn().as_bytes().to_vec()));
        if identity.scope().is_data() && handler.ingress_http2().is_some() {
            protocols.push(INGRESS_ALPN.as_bytes().to_vec());
        }
    }
    let gossip = if handler.pool_membership().is_some() {
        Some(GossipListener::bind(&identity)?)
    } else { None };
    let gossip_tls = gossip.clone();
    let members: Arc<[MemberRoute]> = if identity.scope().is_data() { handler.member_routes().into() } else { Arc::from([]) };
    let member_tls = Arc::clone(&members);
    let choose = move |hello: &Hello<'_>| {
        if let Some(config) = MemberRoute::chosen(&member_tls, hello) {
            return Ok(config);
        }
        let config = match &gossip_tls {
            Some(listener) if hello.alpn.contains(&GOSSIP_ALPN) => listener.config(),
            _ => &tls,
        };
        Ok(config.clone())
    };
    let config = AcceptConfig { handshake_timeout: REQUEST_WITHIN, ..Default::default() };
    // One peer that opens connections and keeps them leaves some for every other node of the cell.
    let peers = Shares::of(config.max_connections);
    let listening = Listening::new(
        listener,
        ListenerMode::Tls { acceptance: Acceptance::ByHello(Arc::new(choose)), alpn_protocols: Vec::new() },
        config,
        accepts,
        monotonic.clone(),
        cancellation,
    );
    let gossip_slots = Arc::new(tokio::sync::Semaphore::new(64));
    let pool = Pool::new(identity.scope().pool());
    listening.run(move |stream| {
        let (identity, admission, wall, handler) = (identity.clone(), admission.clone(), wall.clone(), handler.clone());
        let (pool, gossip_slots, monotonic, gossip) = (pool.clone(), gossip_slots.clone(), monotonic.clone(), gossip.clone());
        let peers = Arc::clone(&peers);
        let member = MemberRoute::negotiated(&members, &stream).cloned();
        async move {
            // A gossip stream presents no certificate and takes one of the gossip places below.
            let stream = match stream.peer_chain().map(|chain| identity.trust().named(chain)) {
                None => stream,
                Some(Ok(Certified { scope, node, .. })) => match peers.take((scope, node)) {
                    Some(share) => stream.with_guard(share),
                    None => {
                        tracing::warn!(%node, "Peer connection refused: the peer's share of the connections is in use");
                        return;
                    }
                },
                Some(Err(error)) => {
                    tracing::debug!(code = %error.code, "Peer connection refused");
                    return;
                }
            };
            if let Some(member) = member {
                member.serve(stream).await;
                return;
            }
            if stream.alpn_protocol() == Some(GOSSIP_ALPN) {
                if let (Some(listener), Some(membership)) = (gossip, handler.pool_membership())
                    && let Ok(_slot) = gossip_slots.try_acquire()
                    && let Ok(channel) = listener.accept(stream)
                {
                    rtdb_cell_membership::membership::serve_gossip(membership, &pool, channel, wall.as_ref(), monotonic.as_ref()).await;
                }
                return;
            }
            let accepted = async {
                let mut channel = admission.admit(stream, Usage::Client)?;
                if channel.alpn_protocol() == Some(INGRESS_ALPN.as_bytes()) {
                    let scope = identity.scope();
                    if !admits_ingress_http2(&scope, channel.peer()) {
                        return Err(open_forbidden());
                    }
                    let pool = rtdb_domain::names::PoolName::try_from(scope.pool().to_owned())?;
                    let ingress = handler.ingress_http2().ok_or_else(open_forbidden)?;
                    return ingress.accept_cell_ingress(channel.into_stream(), pool);
                }
                if channel.peer().scope.is_ingress() || identity.scope().is_ingress() {
                    return Err(open_forbidden());
                }
                let expires = channel.deadline();
                let handling = async {
                    let alpn = channel.alpn_protocol().and_then(|bytes| std::str::from_utf8(bytes).ok()).map(str::to_owned);
                    match alpn.as_deref() {
                        Some(ADAPTER_ALPN) => {
                            let open: AdapterOpen = read_open(&mut channel, ADAPTER_ALPN, monotonic.as_ref()).await?;
                            let admitted = if admits_adapter(&identity.scope(), channel.peer()) {
                                handler.admit_adapter(channel.peer()).await
                            } else {
                                Err(open_forbidden())
                            };
                            let session = answer_open(&mut channel, ADAPTER_ALPN, admitted).await?;
                            return session.serve(channel.into_stream(), open.proof, open.client_addr);
                        }
                        Some(alpn) => {
                            let protocol = handler.extension_protocols().iter().find(|protocol| protocol.alpn() == alpn)
                                .ok_or_else(open_forbidden)?;
                            return protocol.serve(&identity.scope(), channel, monotonic.as_ref()).await;
                        }
                        None => {}
                    }
                    let request: Request = timeout(monotonic.as_ref(), REQUEST_WITHIN, read_frame(&mut channel))
                        .await.ok_or_else(unauthenticated)??;
                    if !admits(&identity.scope(), channel.peer(), &request) {
                        let refusal = Anomaly::from_code(rtdb_cell_records::errors::PEER_SCOPE, "This peer's pool may not send this request");
                        return write_frame(&mut channel, &Answer::refused(&refusal)).await;
                    }
                    handler.handle(request, channel).await;
                    Ok::<_, Anomaly>(())
                };
                tokio::select! {
                    biased;
                    () = monotonic.sleep_until(expires) => Err(unauthenticated()),
                    result = handling => result,
                }
            };
            if let Err(error) = accepted.await {
                tracing::debug!(code = %error.code, "Peer connection refused");
            }
        }
    }, |_| async {}).await
}

pub(crate) async fn read_open<T: serde::de::DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin + Send), alpn: &str, clock: &dyn bijection_effects::Monotonic,
) -> Result<T> {
    timeout(clock, REQUEST_WITHIN, rtdb_cell_membership::peer_protocol::read_frame(stream, alpn))
        .await.ok_or_else(unauthenticated)?
}

async fn answer_open<T: Send>(stream: &mut (impl AsyncWrite + Unpin + Send), alpn: &str, admitted: Result<T>) -> Result<T> {
    let reply: Result<()> = admitted.as_ref().map(|_| ()).map_err(Clone::clone);
    rtdb_cell_membership::peer_protocol::write_frame(stream, alpn, &reply).await?;
    admitted
}

fn open_forbidden() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::PEER_SCOPE, "This certificate is not admitted for this peer service")
}

pub fn unauthenticated() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.cell/peer-identity",
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::AuthenticationFailed),
        ),
        "The peer presented no certificate of this cell",
    )
}

pub fn unreachable(addr: &str) -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Code::new(
            "rtdb.cell/peer-unreachable",
            rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::PeerIo),
        ),
        format!("{addr} is unreachable"),
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn hold_close_scope_job_keeps_its_member_payload() {
        use rtdb_cell_due::due::{HoldFenceClose, ScopeJobDue};

        let db = Db(uuid::Uuid::from_u128(3));
        let due = ScopeJobDue::HoldFenceClose(HoldFenceClose(db.0));
        let request = Request::RunScopeJob { db, due };
        let payload = r#"{"job":"HoldFenceClose","owner":0,"database":"00000000-0000-0000-0000-000000000003","erase":0}"#;
        let wire = format!(r#"{{"RunScopeJob":{{"db":"{}","due":{payload}}}}}"#, db.0);
        assert_eq!(serde_json::from_str::<Request>(&wire).unwrap(), request);
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
    }

    use super::*;
    use rtdb_domain::names::NodeId;

    fn certified(pool: &str) -> Certified {
        let scope = PoolAddress::new("cell-a", pool).unwrap();
        Certified {
            placement: None,
            node: NodeId::new(uuid::Uuid::from_u128(1)).unwrap(),
            role: PoolRole::of_pool(&scope.pool),
            scope,
            not_after: std::time::SystemTime::UNIX_EPOCH,
            key: [0; 32],
        }
    }



    #[test]
    fn receipt_birth_binding_is_only_a_live_pool_to_control_request() {
        use rtdb_cell_records::records::ReceiptBirth;
        use rtdb_domain::{names::CellName, tenant::TenantSelector};
        use rtdb_value::id::Place;

        let account = KeyCaller::Account(TenantSelector::Local {
            realm: CellName::try_from("cell-a".to_owned()).unwrap(), subject: "ada".into(),
            incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]),
        });
        let member = KeyCaller::Member { subject_key: [3; 32], signed_chain: vec![4; 40] };
        let key = BoundedIdentity::new(rtdb_value::timestamp::Timestamp(1), [1; 32]).unwrap();
        let birth = ReceiptBirth::new(Db(uuid::Uuid::from_u128(1)), vec![1], 3, [2; 32], Place::Home).unwrap();
        let request = Request::BindReceiptBirth { caller: member.clone(), key: key.clone(), birth };
        let pool = certified("pool-a");
        let control = certified(CONTROL_POOL);
        assert!(admits(&control.scope, &pool, &request));
        assert!(!admits(&pool.scope, &pool, &request));
        assert!(!admits(&control.scope, &certified(INGRESS_POOL), &request));
        let follower = Certified { role: rtdb_identity::PoolRole::Follower, ..pool };
        assert!(!admits(&control.scope, &follower, &request));
        let reads = [account, member].map(|caller| Request::ReadReceiptBirth { caller, key: key.clone() });
        for request in reads.into_iter().chain([request]) {
            assert_eq!(serde_json::from_slice::<Request>(&serde_json::to_vec(&request).unwrap()).unwrap(), request);
        }
    }

    #[test]
    fn a_cell_ingress_certificate_can_only_open_the_routed_client_listener() {
        let ingress = certified(INGRESS_POOL);
        let pool = certified("pool-a");
        let control = certified(CONTROL_POOL);
        let foreign = Certified { scope: PoolAddress::new("cell-b", INGRESS_POOL).unwrap(), ..ingress.clone() };
        assert!(admits_ingress_http2(&pool.scope, &ingress));
        let other_data_pool = certified("pool-b");
        for impostor in [&pool, &other_data_pool, &control, &foreign] {
            assert!(!admits_ingress_http2(&pool.scope, impostor));
        }
        assert!(!admits_ingress_http2(&control.scope, &ingress));
        assert!(!admits_adapter(&pool.scope, &ingress));
        assert!(!admits(&pool.scope, &ingress, &Request::RootsRotated { version: 1 }));
    }

    #[test]
    fn only_a_reader_of_the_pool_asks_a_node_to_keep_its_served_claims() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let claim = Request::KeepServedClaim { db: Db(uuid::Uuid::from_u128(1)), segment: uuid::Uuid::from_u128(5), position: 3 };
        for request in [&Request::OpenServedClaims, &claim] {
            for role in [PoolRole::Follower, PoolRole::AnalyticalReader] {
                assert!(admits(&own, &Certified { role, ..certified("pool-a") }, request));
                assert!(!admits(&own, &Certified { role, ..certified("pool-b") }, request), "another pool's reader");
                assert!(!admits(&certified(CONTROL_POOL).scope, &Certified { role, ..certified("pool-a") }, request));
            }
            assert!(!admits(&own, &certified("pool-a"), request), "a member keeps its own served log");
            assert_eq!(&serde_json::from_slice::<Request>(&serde_json::to_vec(request).unwrap()).unwrap(), request);
        }
    }

    #[test]
    fn only_a_member_of_the_pool_asks_a_node_to_probe_the_keepers() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        assert!(admits(&own, &certified("pool-a"), &Request::ProbeKeepers));
        assert!(!admits(&own, &certified("pool-b"), &Request::ProbeKeepers));
        assert!(!admits(&own, &certified(CONTROL_POOL), &Request::ProbeKeepers));
        for role in [PoolRole::Follower, PoolRole::AnalyticalReader] {
            assert!(!admits(&own, &Certified { role, ..certified("pool-a") }, &Request::ProbeKeepers));
        }
    }

    #[test]
    fn a_peer_certified_as_a_read_follower_sends_no_cell_act() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let follower = Certified { role: rtdb_identity::PoolRole::Follower, ..certified("pool-a") };
        let seal = Request::SealHandoff { db_id: DatabaseId::from_log_number(7), handed: 3, last_writer: [0; 32] };
        assert!(admits(&own, &certified("pool-a"), &seal));
        assert!(!admits(&own, &follower, &seal));
        assert!(!admits(&own, &follower, &Request::RootsRotated { version: 1 }));
    }


    #[test]
    fn the_shared_listener_admits_only_same_pool_unseated_idle_owner_callers() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let member = certified("pool-a");
        let follower = Certified { role: rtdb_identity::PoolRole::Follower, ..member.clone() };
        let open = |shard| serde_json::from_value::<idle_owner::OwnerOpen>(serde_json::json!({
            "db_id": DatabaseId::from_log_number(7), "shard": shard,
        })).unwrap();
        assert!(idle_owner::admits_idle_owner(&own, &member, &open(None)));
        assert!(idle_owner::admits_idle_owner(&own, &follower, &open(None)));
        assert!(!idle_owner::admits_idle_owner(&own, &follower, &open(Some(0_u32))));
        assert!(!idle_owner::admits_idle_owner(&own, &certified("pool-b"), &open(None)));
        assert!(!idle_owner::admits_idle_owner(&own, &certified(INGRESS_POOL), &open(None)));
        let control = certified(CONTROL_POOL);
        assert!(!idle_owner::admits_idle_owner(&control.scope, &control, &open(None)));
    }

    #[test]
    fn a_handoff_requires_the_source_key_in_the_same_pool() {
        let pool_b = PoolAddress::new("cell-a", "pool-b").unwrap();
        let seal = Request::SealHandoff { db_id: DatabaseId::from_log_number(7), handed: 3, last_writer: [0; 32] };
        let other_writer = Certified { key: [1; 32], ..certified("pool-b") };
        assert!(admits(&pool_b, &certified("pool-b"), &seal));
        assert!(!admits(&pool_b, &other_writer, &seal));
        assert!(!admits(&pool_b, &certified("pool-a"), &seal));
        assert!(!admits(&pool_b, &certified(CONTROL_POOL), &seal), "the control plane writes no database");
    }

    #[test]
    fn only_a_member_of_the_same_pool_asks_a_node_to_prove_its_keys() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let ask = Request::ProbeKeys(ProbeKeys {
            db: Db(uuid::Uuid::from_u128(7)), head: 3, segment: uuid::Uuid::from_u128(9), successor: [2; 32], asked: [4; 16],
        });
        assert!(admits(&own, &certified("pool-a"), &ask));
        assert!(!admits(&own, &certified("pool-b"), &ask));
        assert!(!admits(&own, &certified(CONTROL_POOL), &ask));
        assert!(!admits(&own, &Certified { role: rtdb_identity::PoolRole::Follower, ..certified("pool-a") }, &ask));
        assert_eq!(serde_json::from_slice::<Request>(&serde_json::to_vec(&ask).unwrap()).unwrap(), ask);
    }

    #[test]
    fn only_a_member_of_another_data_pool_asks_for_dues() {
        use rtdb_cell_due::asked_dues::{AskedDues, AskedFollowUp, AskedWork};
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let (database, asker) = (Db(uuid::Uuid::from_u128(7)), Db(uuid::Uuid::from_u128(8)));
        let ask = Request::ArmDues(AskedDues { database, asker, works: vec![
            AskedWork::Erase, AskedWork::CloseHold,
            AskedWork::AfterErase { position: 3, purpose: AskedFollowUp::RewriteCondemned { issuer: asker.0 } },
        ] });
        assert!(admits(&own, &certified("pool-b"), &ask));
        assert!(!admits(&own, &certified("pool-a"), &ask), "a node writes its own pool's queue itself");
        assert!(!admits(&own, &certified(CONTROL_POOL), &ask));
        assert!(!admits(&own, &certified(KEEPERS_POOL), &ask));
        assert!(!admits(&certified(CONTROL_POOL).scope, &certified("pool-b"), &ask));
        for role in [PoolRole::Follower, PoolRole::AnalyticalReader] {
            assert!(!admits(&own, &Certified { role, ..certified("pool-b") }, &ask));
        }
        let mut sent = serde_json::to_value(&ask).unwrap();
        assert_eq!(serde_json::from_value::<Request>(sent.clone()).unwrap(), ask);
        // A time or a payload has no place in the request, so nobody can send one that is taken on trust.
        sent["ArmDues"]["at_micros"] = serde_json::json!(5);
        assert!(serde_json::from_value::<Request>(sent).is_err());
    }

    #[tokio::test]
    async fn a_retired_takeover_frame_is_malformed() {
        let mut frame = Vec::new();
        let retired = serde_json::json!({ "Takeover": { "db_id": DatabaseId::from_log_number(7) } });
        write_frame(&mut frame, &retired).await.unwrap();
        assert_eq!(read_frame::<Request>(&mut frame.as_slice()).await.unwrap_err().code, rtdb_cell_records::errors::PEER_MALFORMED_FRAME);
    }

    #[test]
    fn only_the_control_desk_dispatches_a_lifecycle_act() {
        let own = PoolAddress::new("cell-a", "pool-b").unwrap();
        let db = rtdb_store::register::Db(uuid::Uuid::from_u128(7));
        let request = Request::Act(crate::lifecycle::desk::LifecycleAct::ClearQuarantine {
            name: rtdb_cell_records::name::DatabaseName::parse("orders").unwrap(), db, seal: vec![1],
        });
        assert!(admits(&own, &certified(CONTROL_POOL), &request));
        assert!(!admits(&own, &certified("pool-b"), &request), "a node of the pool forwards no act");
        assert!(!admits(&own, &certified("pool-a"), &request));
        let control = PoolAddress::new("cell-a", CONTROL_POOL).unwrap();
        assert!(!admits(&control, &certified(CONTROL_POOL), &request), "the control plane writes no database");
    }

    #[test]
    fn register_disposal_goes_from_data_pool_to_control() {
        let request = Request::DisposeRegisters { key: "invitation".into() };
        let control = certified(CONTROL_POOL).scope;
        let data = certified("pool-a");
        assert!(admits(&control, &data, &request));
        assert!(!admits(&data.scope, &data, &request));
        assert!(!admits(&control, &certified(CONTROL_POOL), &request));
        assert!(!admits(&control, &certified(KEEPERS_POOL), &request));
    }

    #[test]
    fn fence_recovery_peer_requests_are_control_to_pool_only() {
        use crate::fence_recovery_wire::FenceRecoveryRequest;

        let pool = certified("pool-a");
        let control = certified(CONTROL_POOL);
        let database = DatabaseId::from_log_number(7);
        let namespace = rtdb_typed::fence::FenceNamespace([5; 32]);
        for recovery in [
            FenceRecoveryRequest::SealAbsent { database, epoch: 1 },
            FenceRecoveryRequest::Directory { database, namespace, through: logkeeper_contract::Lsn(10), after: None },
            FenceRecoveryRequest::Ledger { database, namespace, through: logkeeper_contract::Lsn(10), after: None },
        ] {
            let request = Request::FenceRecovery(recovery);
            assert!(admits(&pool.scope, &control, &request));
            assert!(!admits(&pool.scope, &pool, &request));
            assert!(!admits(&control.scope, &control, &request));
        }
    }

    #[test]
    fn only_control_asks_a_pool_for_its_kek() {
        use crate::pool_kek::PoolKekRequest;

        let (pool, other, control) = (certified("pool-a"), certified("pool-b"), certified(CONTROL_POOL));
        for asked in [PoolKekRequest::Newest, PoolKekRequest::Replace { from: 0 }] {
            let request = Request::PoolKek(asked);
            assert!(admits(&pool.scope, &control, &request));
            assert!(!admits(&pool.scope, &pool, &request));
            assert!(!admits(&pool.scope, &other, &request));
            assert!(!admits(&control.scope, &control, &request));
            assert!(!admits(&certified(KEEPERS_POOL).scope, &control, &request));
        }
    }

    #[test]
    fn recovery_image_shipments_go_from_a_data_pool_node_to_a_data_pool_node() {
        let request = Request::ShipRecoveryImage(crate::lifecycle::region_recovery::shipping::HeldShipment {
            cell: "cell-a".into(),
            barrier: std::num::NonZeroU64::MIN,
            database: uuid::Uuid::from_u128(7),
            writer_epoch: std::num::NonZeroU64::MIN,
            position: 4,
            recorded_time: rtdb_value::timestamp::Timestamp(10),
        });
        let (pool, designated, control) = (certified("pool-a"), certified("recovery"), certified(CONTROL_POOL));
        assert!(admits(&pool.scope, &designated, &request));
        assert!(admits(&designated.scope, &designated, &request), "the designated node may hold a seat itself");
        assert!(!admits(&pool.scope, &control, &request));
        assert!(!admits(&control.scope, &designated, &request));
    }

    #[test]
    fn cell_grant_roots_wake_every_data_pool_and_rotate_from_any() {
        let rotated = Request::RootsRotated { version: 2 };
        for pool in ["pool-a", "pool-b"] {
            let node = PoolAddress::new("cell-a", pool).unwrap();
            assert!(admits(&node, &certified(CONTROL_POOL), &rotated), "{pool}");
            assert!(!admits(&node, &certified("pool-a"), &rotated), "{pool}");
        }
        let control = certified(CONTROL_POOL).scope;
        assert!(!admits(&control, &certified(CONTROL_POOL), &rotated));

        let rotation = Request::RotateGrantRoot(rtdb_trust::rotation::Rotation {
            root_id: rtdb_domain::names::RootId::try_from("assignment".to_owned()).unwrap(),
            from_version: 1,
            ceiling: rtdb_trust::capability::RootCeiling {
                pool_ceiling: rtdb_trust::capability::PoolCeiling::CellWide,
                coverage: rtdb_trust::capability::Coverage::Cell,
                rights: rtdb_trust::rights::RightSet::only(rtdb_trust::rights::Right::Read),
            },
            rule: rtdb_trust::capability::PoolSigner::new(1, &[1; 32]).slot().rule(),
            signatures: Vec::new(),
        });
        assert!(!admits(&control, &certified(CONTROL_POOL), &rotation));
        for peer in ["pool-a", "pool-b"] {
            assert!(admits(&control, &certified(peer), &rotation), "{peer}");
        }
        assert!(!admits(&control, &certified(KEEPERS_POOL), &rotation));
        assert!(!admits(&PoolAddress::new("cell-a", "pool-a").unwrap(), &certified(CONTROL_POOL), &rotation));
    }


    #[test]
    fn retired_issuer_rotation_requests_do_not_decode() {
        for tag in ["FenceEscrowIssuer", "BindEscrowIssuerEpoch"] {
            let request = format!(r#"{{"{tag}":{{"database":"00000000-0000-0000-0000-000000000001","writer_epoch":1}}}}"#);
            assert!(serde_json::from_str::<Request>(&request).is_err());
        }
    }

    #[test]
    fn retired_operator_requests_do_not_decode() {
        for tag in ["Admin", "RetirePool", "Move", "Drain"] {
            let frame = format!(r#"{{"{tag}":{{}}}}"#);
            assert!(serde_json::from_str::<Request>(&frame).unwrap_err().to_string().contains("unknown variant"));
        }
        let retired = r#"{"operation":"decide_escrow","name":"orders","order":{}}"#;
        assert!(serde_json::from_str::<crate::admin::Request>(retired).unwrap_err().to_string().contains("unknown variant"));
        let retired = r#"{"DecideEscrow":{}}"#;
        assert!(serde_json::from_str::<Request>(retired).unwrap_err().to_string().contains("unknown variant"));
    }

    #[test]
    fn birth_placement_peers_require_the_canonical_tenant_audience() {
        use rtdb_cell_records::standing::ReceiptKey;
        use crate::lifecycle::placement::{PlacedAttach, PlacedAttachAudience, PlacedCreate};
        use rtdb_cell_records::{name::DatabaseName, pool_class::PoolClass};
        use rtdb_history::lineage::LineagePolicy;
        use rtdb_value::census::CensusRegister;
        use rtdb_domain::tenant::{TenantSelector, TenantSelectors};

        let audience = TenantSelectors::provision(
            TenantSelector::CapabilityKey { cell: "cell-a".to_owned().try_into().unwrap(), key_digest: [8; 32] }, None,
        ).unwrap();
        let order = ReceiptKey { issued_at_millis: 1, principal: "assigned".to_owned(), key: "order".to_owned() };
        let database = Db(uuid::Uuid::from_u128(1));
        let name = DatabaseName::parse("orders").unwrap();
        let proof = crate::lifecycle::placed_caller::CallerProof {
            actor: audience.selectors().next().unwrap().clone(), subject_key: [8; 32], signed_chain: vec![1],
        };
        let create = Request::CreatePlaced { order: order.clone(), proof: proof.clone(), request: PlacedCreate {
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            custody_edep: None, ordering: rtdb_typed::reservation::DatabaseOrdering::Shared,
            stale_work_bound_micros: Some(2_592_000_000_000),
            pool_class: PoolClass::parse("default").unwrap(), name: name.clone(), database, history_window: None,
            custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable, census: CensusRegister::ungrouped(), audience: audience.clone(), feed_key: Vec::new(), ceilings: Default::default(),
        } };
        let attach = Request::AttachPlaced(PlacedAttach {
            child: database, name: Some(name), reservation: order,
            source: rtdb_cell_records::records::ForkSource {
                parent: Db(uuid::Uuid::from_u128(2)), cut: rtdb_value::coord::TerminalCut { position: 1, time_micros: Some(1) },
            },
            feed_key: database.0.as_bytes().to_vec(),
            audience: PlacedAttachAudience::Inherited { audience, proof }, ceilings: Default::default(),
        });
        for (request, path, selector) in [
            (create, "/CreatePlaced/request", "/audience/0/kind"),
            (attach, "/AttachPlaced", "/audience/inherited/audience/0/kind"),
        ] {
            let mut wire = serde_json::to_value(&request).unwrap();
            assert_eq!(serde_json::from_value::<Request>(wire.clone()).unwrap(), request);
            assert_eq!(wire.pointer(&format!("{path}{selector}")).unwrap(), "capability_key");
            // A sender that brings no proof of its caller is refused.
            let mut unproved = wire.clone();
            let holder = if path == "/CreatePlaced/request" { "/CreatePlaced" } else { "/AttachPlaced/audience/inherited" };
            unproved.pointer_mut(holder).unwrap().as_object_mut().unwrap().remove("proof").unwrap();
            assert!(serde_json::from_value::<Request>(unproved).is_err());
            let payload = wire.pointer_mut(path).unwrap().as_object_mut().unwrap();
            if path == "/CreatePlaced/request" {
                assert_eq!(payload["stale_work_bound_micros"], serde_json::json!(2_592_000_000_000u64));
            }
            payload.insert("audience".to_owned(), serde_json::json!([]));
            assert!(serde_json::from_value::<Request>(wire.clone()).is_err());
            let payload = wire.pointer_mut(path).unwrap().as_object_mut().unwrap();
            payload.remove("audience").unwrap();
            payload.insert("principals".to_owned(), serde_json::json!(["assigned"]));
            assert!(serde_json::from_value::<Request>(wire).is_err());
        }
    }

    #[test]
    fn a_control_certificate_advertises_no_member() {
        assert!(own_pool(&PoolAddress::control("cell-a").unwrap()).is_err());
        assert_eq!(own_pool(&PoolAddress::new("cell-a", "pool-a").unwrap()).unwrap(), rtdb_store::register::Pool::new("pool-a"));
    }

    #[test]
    fn the_keepers_pool_is_reserved_as_the_control_pool_is() {
        assert_eq!(own_pool(&PoolAddress::new("cell-a", KEEPERS_POOL).unwrap()).unwrap_err().code.name, "rtdb.multi/reserved-pool");
        for reserved in [CONTROL_POOL, KEEPERS_POOL] {
            assert_eq!(data_pool(reserved).unwrap_err().code.name, "rtdb.multi/reserved-pool", "{reserved}");
        }
        assert_eq!(data_pool("keepers-a").unwrap(), rtdb_store::register::Pool::new("keepers-a"));
    }

    #[test]
    fn wildcard_listeners_advertise_a_reachable_address_and_bound_port() {
        let bound: NetAddress = "[::]:5432".parse().unwrap();
        assert!(advertised(&bound, None).is_err());
        assert!(advertised(&bound, Some("::")).is_err());
        for host in ["10.0.0.7", "::ffff:10.0.0.7"] {
            assert_eq!(advertised(&bound, Some(host)).unwrap_err().code, rtdb_net::errors::MEMBER_IPV4);
        }
        let ipv4 = "10.0.0.7:5432".parse().unwrap();
        assert_eq!(advertised(&ipv4, None).unwrap_err().code, rtdb_net::errors::MEMBER_IPV4);
        assert_eq!(advertised(&bound, Some("keeper.cell.internal")).unwrap(), "keeper.cell.internal:5432");
        assert_eq!(advertised(&bound, Some("fd00::7")).unwrap(), "[fd00::7]:5432");
    }

    #[tokio::test]
    async fn peer_frames_share_protocol_tagged_framing_and_reject_mismatched_protocols() {
        let (mut tx, mut rx) = tokio::io::duplex(4096);
        write_frame(&mut tx, &Request::RootsRotated { version: 1 }).await.unwrap();
        let decoded: Request = read_frame(&mut rx).await.unwrap();
        assert_eq!(decoded, Request::RootsRotated { version: 1 });

        rtdb_cell_membership::peer_protocol::write_frame(&mut tx, "rtdb.test.other-peer-protocol", &Request::RootsRotated { version: 1 }).await.unwrap();
        let err = read_frame::<Request>(&mut rx).await.unwrap_err();
        assert_eq!(err.code.name, "rtdb.peer/protocol-mismatch");
    }
    #[tokio::test]
    async fn hold_close_peer_frames_keep_home_results_and_refuse_retired_results() {

        let (mut tx, mut rx) = tokio::io::duplex(4096);
        for (outcome, json) in [(HoldCloseOutcome::Nothing, "Nothing"), (HoldCloseOutcome::Elsewhere, "Elsewhere")] {
            let answer = Answer::ScopeJob(outcome);
            assert_eq!(serde_json::to_string(&answer).unwrap(), format!(r#"{{"ScopeJob":"{json}"}}"#));
            write_frame(&mut tx, &answer).await.unwrap();
            assert_eq!(read_frame::<Answer>(&mut rx).await.unwrap(), answer);
        }
        for retired in [serde_json::json!("Waiting"), serde_json::json!({ "Until": 500_000 })] {
            write_frame(&mut tx, &serde_json::json!({ "ScopeJob": retired })).await.unwrap();
            let refusal = read_frame::<Answer>(&mut rx).await.unwrap_err();
            assert_eq!(refusal.code, rtdb_cell_records::errors::PEER_MALFORMED_FRAME);
        }
    }

    #[derive(Default)]
    struct GossipOnly(rtdb_cell_membership::membership::Membership);

    #[async_trait::async_trait]
    impl Handler for GossipOnly {
        fn pool_membership(&self) -> Option<&rtdb_cell_membership::membership::Membership> { Some(&self.0) }

        async fn handle(&self, _: Request, _: CellChannel) {
            panic!("The transport must refuse this request before dispatch");
        }
    }

    #[tokio::test]
    async fn only_gossip_negotiates_without_a_client_certificate() {
        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(
            wall.clone(), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::logkeeper(),
        ).unwrap();
        let cell = PoolAddress::new("cell-a", "pool-a").unwrap();
        let identity = NodeIdentity::obtain(
            &authority.caller(rtdb_identity::NodeSubject::member(NodeId::new(uuid::Uuid::from_u128(99)).unwrap(), cell.clone())),
            authority.trust(), wall.now().to_system_time().unwrap(),
        ).await.unwrap();
        let clock = rtdb_effects::system::monotonic();
        let net = rtdb_net::MemoryNetwork::new(clock.clone());
        let bound = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = bound.local_addr();
        let cancel = CancellationToken::new();
        let server = tokio::spawn(serve(bound, Arc::new(AcceptMetrics::default()), clock, identity, wall, Arc::new(GossipOnly::default()), cancel.clone()));
        let mut client = authority.trust().server_client_config(PeerPolicy::Cell(cell.cell)).unwrap();
        client.alpn_protocols = vec![b"h2".to_vec(), GOSSIP_ALPN.to_vec()];
        let name = ServerName::try_from(PEER_SERVER_NAME).unwrap();
        let stream = net.dial(&addr, REQUEST_WITHIN).await.unwrap()
            .secure_client(name.clone(), Arc::new(client.clone()), REQUEST_WITHIN).await.unwrap();
        assert_eq!(stream.alpn_protocol(), Some(GOSSIP_ALPN));

        client.alpn_protocols.clear();
        let attempted = net.dial(&addr, REQUEST_WITHIN).await.unwrap()
            .secure_client(name, Arc::new(client), REQUEST_WITHIN).await;
        if let Ok(mut stream) = attempted {
            let _ = write_frame(&mut stream, &Request::RootsRotated { version: 1 }).await;
            assert!(read_frame::<Answer>(&mut stream).await.is_err());
        }
        cancel.cancel();
        server.await.unwrap().unwrap();
    }






    #[test]
    fn former_peer_upgrade_frames_are_refused() {
        assert!(serde_json::from_value::<Request>(serde_json::json!({
            "Adapter": { "proof": rtdb_crypto::ConnectionProof::Anonymous, "client_addr": null }
        })).is_err());
        assert!(serde_json::from_value::<Request>(serde_json::json!({
            "ShardPort": { "db_id": DatabaseId::from_log_number(7), "shard": null }
        })).is_err());
        assert!(serde_json::from_str::<Answer>(r#""AdapterReady""#).is_err());
        assert!(serde_json::from_str::<Answer>(r#""ShardPortReady""#).is_err());
    }

    #[tokio::test]
    async fn a_wrong_authenticated_member_receives_no_fence_recovery_frame() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use rtdb_cell_membership::{membership::{Membership, PoolView}, dispatch::DispatchBudget};
        use rtdb_cell_records::records::{MemberRecord, MemberRole};
        use rtdb_store::register::Cell;

        #[derive(Default)]
        struct RecoveryFrames {
            framed: AtomicUsize,
            adapter: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl Handler for RecoveryFrames {
            async fn handle(&self, request: Request, mut channel: CellChannel) {
                assert!(matches!(request, Request::FenceRecovery(_)));
                self.framed.fetch_add(1, Ordering::SeqCst);
                write_frame(&mut channel, &Answer::FenceRecovery(
                    crate::fence_recovery_wire::FenceRecoveryAnswer::Resumed,
                )).await.unwrap();
            }

            fn serves_adapter(&self) -> bool { true }

            async fn admit_adapter(&self, _: &Certified) -> Result<node::AdapterSession> {
                self.adapter.fetch_add(1, Ordering::SeqCst);
                Err(Anomaly::from_code(rtdb_cell_records::errors::ADAPTER_RELAY, "The test records the opening"))
            }
        }

        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(
            wall.clone(), Duration::from_secs(180), rtdb_identity::UrnSubjectCodec::logkeeper(),
        ).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let obtain = async |number, pool| {
            let node = NodeId::new(uuid::Uuid::from_u128(number)).unwrap();
            let subject = rtdb_identity::NodeSubject::member(node, PoolAddress::new("cell-a", pool).unwrap());
            NodeIdentity::obtain(&authority.caller(subject), authority.trust(), now).await.unwrap()
        };
        let server = obtain(1, "pool-a").await;
        let alternate = obtain(2, "pool-a").await;
        let control = obtain(3, CONTROL_POOL).await;
        let clock = rtdb_effects::system::monotonic();
        let net = Arc::new(rtdb_net::MemoryNetwork::new(clock.clone()));
        let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let address = listener.local_addr().to_string();
        let cancel = CancellationToken::new();
        let received = Arc::new(RecoveryFrames::default());
        let serving = tokio::spawn(serve(
            listener, Arc::new(AcceptMetrics::default()), clock, server.clone(), wall.clone(), received.clone(), cancel.clone(),
        ));
        let dialer = Dialer::new(net.clone(), control, REQUEST_WITHIN, wall.clone()).unwrap();
        let adapter = Dialer::new(net.clone(), alternate.clone(), REQUEST_WITHIN, wall.clone()).unwrap();
        let pool = Pool::new("pool-a");
        let node = rtdb_store::register::NodeId::new(uuid::Uuid::from_u128(1).to_string());
        let wrong_node = rtdb_store::register::NodeId::new(uuid::Uuid::from_u128(2).to_string());
        let key = server.key().digest();
        let request = Request::FenceRecovery(crate::fence_recovery_wire::FenceRecoveryRequest::SealAbsent {
            database: DatabaseId::from_log_number(7), epoch: 1,
        });
        let budget = &DispatchBudget::within(&rtdb_effects::system::monotonic(), REQUEST_WITHIN);
        let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
        let candidate = |pool: &Pool, node: &rtdb_store::register::NodeId, writer_key| {
            let membership = Membership::default();
            let member = MemberRecord {
                node: node.clone(), instance: Default::default(), revision: None, zone: "a".into(),
                role: MemberRole::Node { writer_key, addr: address.clone(), client: None, serves_cache: false, cache: None,
                    schemas: Default::default(), draining: false },
                expires_at_millis: now + 60_000, utilization: 0.0, writer_append_capacity: None, placement_load: None, evidence: None,
            };
            membership.install_fixture(pool, None, PoolView::published(pool, 1, now, now + 60_000, vec![member]));
            membership.published_writer_peer(&Cell::new("cell-a"), pool, writer_key, now).unwrap()
        };

        for (pool, node, writer_key) in [
            (Pool::new("pool-b"), &node, key),
            (pool.clone(), &wrong_node, key),
            (pool.clone(), &node, alternate.key().digest()),
        ] {
            let wrong = candidate(&pool, node, writer_key);
            let error = dialer.request_writer_peer(&wrong, &request, budget).await.unwrap_err();
            assert_eq!(error.code, rtdb_cell_records::errors::WRITER_MOVING);
            assert!(adapter.open_writer_adapter(&wrong, rtdb_crypto::ConnectionProof::Anonymous, None, budget).await.is_err());
        }
        let selected = candidate(&pool, &node, key);
        let at_refresh = rtdb_effects::manual::FixedWall::at_micros((now + 60_000) * 1_000);
        let expired = Dialer::new(net, alternate, REQUEST_WITHIN, at_refresh).unwrap();
        assert!(expired.open_writer_adapter(&selected, rtdb_crypto::ConnectionProof::Anonymous, None, budget).await.is_err());
        assert_eq!(received.adapter.load(Ordering::SeqCst), 0);
        let Err(refusal) = adapter.open_writer_adapter(&selected, rtdb_crypto::ConnectionProof::Anonymous, None, budget).await
        else { panic!("the recorder always refuses after an opening") };
        assert_eq!(refusal.kind, rtdb_cell_records::errors::ADAPTER_RELAY.kind);
        assert_eq!(refusal.message.as_deref(), Some("The test records the opening"));
        assert_eq!(received.adapter.load(Ordering::SeqCst), 1);

        assert_eq!(received.framed.load(Ordering::SeqCst), 0);
        assert!(matches!(dialer.request_writer_peer(&selected, &request, budget).await.unwrap(),
            Answer::FenceRecovery(crate::fence_recovery_wire::FenceRecoveryAnswer::Resumed)));
        assert_eq!(received.framed.load(Ordering::SeqCst), 1);

        cancel.cancel();
        serving.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn one_peer_leaves_connections_for_another() {
        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(
            wall.clone(), Duration::from_secs(600), rtdb_identity::UrnSubjectCodec::logkeeper(),
        ).unwrap();
        let pool = PoolAddress::new("cell-a", "pool-a").unwrap();
        let now = wall.now().to_system_time().unwrap();
        let obtain = async |number| {
            let subject = rtdb_identity::NodeSubject::member(NodeId::new(uuid::Uuid::from_u128(number)).unwrap(), pool.clone());
            NodeIdentity::obtain(&authority.caller(subject), authority.trust(), now).await.unwrap()
        };
        let (server, greedy, other) = (obtain(1).await, obtain(2).await, obtain(3).await);
        let clock = rtdb_effects::system::monotonic();
        let net = Arc::new(rtdb_net::MemoryNetwork::new(clock.clone()));
        let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(serve(listener, Arc::new(AcceptMetrics::default()), clock, server, wall.clone(), Arc::new(GossipOnly::default()), cancel.clone()));
        let greedy = Dialer::new(net.clone(), greedy, REQUEST_WITHIN, wall.clone()).unwrap();
        let total = AcceptConfig::default().max_connections;
        // One more than the share: one of them is closed at once, where the others wait for their requests.
        let mut held = Vec::new();
        for _ in 0..=total - total / 4 { held.push(greedy.dial(&addr).await.unwrap()); }
        let first_closed = futures::future::select_all(held.iter_mut().map(|channel| Box::pin(read_frame::<Answer>(channel))));
        assert!(timeout(greedy.monotonic().as_ref(), REQUEST_WITHIN / 2, first_closed).await.unwrap().0.is_err());
        let other = Dialer::new(net, other, REQUEST_WITHIN, wall).unwrap();
        let mut admitted = other.dial(&addr).await.unwrap();
        assert!(timeout(other.monotonic().as_ref(), REQUEST_WITHIN / 8, read_frame::<Answer>(&mut admitted)).await.is_none());
        drop(held);
        cancel.cancel();
        serving.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn the_effects_wall_reverifies_authenticated_peer_chains_on_both_ends() {
        let wall = rtdb_effects::system::wall();
        let ttl = Duration::from_secs(60);
        let authority = rtdb_identity::local::LocalAuthority::new(
            wall.clone(), ttl, rtdb_identity::UrnSubjectCodec::logkeeper(),
        ).unwrap();
        let pool = PoolAddress::new("cell-a", "pool-a").unwrap();
        let now = wall.now().to_system_time().unwrap();
        let obtain = async |number| {
            let subject = rtdb_identity::NodeSubject::member(NodeId::new(uuid::Uuid::from_u128(number)).unwrap(), pool.clone());
            NodeIdentity::obtain(&authority.caller(subject), authority.trust(), now).await.unwrap()
        };
        let (server, client) = (obtain(1).await, obtain(2).await);
        let expired = rtdb_effects::manual::FixedWall::at_micros(wall.now().checked_add(ttl * 2).unwrap().as_micros());
        let clock = rtdb_effects::system::monotonic();
        let net = Arc::new(rtdb_net::MemoryNetwork::new(clock.clone()));
        let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(serve(
            listener, Arc::new(AcceptMetrics::default()), clock.clone(), server.clone(), wall.clone(), Arc::new(GossipOnly::default()), cancel.clone(),
        ));
        let good = Dialer::new(net.clone(), client.clone(), REQUEST_WITHIN, wall.clone()).unwrap();
        let channel = good.dial(&addr).await.unwrap();
        assert_eq!(channel.peer().node, server.certified().node);
        drop(channel);
        let expired_client = Dialer::new(net.clone(), client, REQUEST_WITHIN, expired.clone()).unwrap();
        assert!(expired_client.dial(&addr).await.is_err());
        cancel.cancel();
        serving.await.unwrap().unwrap();

        let listener = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = listener.local_addr().to_string();
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(serve(listener, Arc::new(AcceptMetrics::default()), clock, server, expired, Arc::new(GossipOnly::default()), cancel.clone()));
        assert!(good.request(&addr, &Request::RootsRotated { version: 1 }).await.is_err());
        cancel.cancel();
        serving.await.unwrap().unwrap();
    }

}
