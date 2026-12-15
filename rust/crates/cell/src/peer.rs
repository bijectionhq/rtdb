//! Requests between the cell's processes, over mutually authenticated TLS carrying each process's node certificate (P6).
//!
//! Every message is a request the receiver may refuse (R3). There is no shared secret and no token: a receiver
//! authorizes by the `{node, cell, pool}` its peer's certificate names and by the registers, never by a field the peer
//! chose. A certificate can name [`rtdb_identity::PoolRole::Follower`], which admits relayed reads.
//! A node acts only for its own pool, and only the cell's control pool ([`CONTROL_POOL`]) sends
//! operator requests and lifecycle acts.
//!
//! A framed peer connection carries one request, answered once. `Move` and `Drain` are operator requests to a node, `Act` the
//! control process's lifecycle act on a node of a pool, and `Admin` an operator's request to the control process.
//! The control listener also offers HTTP/2 to this cell's operators through TLS ALPN.
//! Client traffic never comes this way: the edge splices it to the node's client front (`front`).

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

#[cfg(test)]
use rtdb_identity::KEEPERS_POOL;
use rtdb_cell_records::pool_name::data_pool;
use rtdb_identity::network_caps::{CellAdmission, CellChannel, GOSSIP_ALPN, GossipListener, MemberRoute};
use rtdb_effects::WallClock;
use rtdb_identity::{CONTROL_POOL, INGRESS_POOL, Certified, NodeIdentity, PoolAddress, Usage, PeerPolicy, PoolRole};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use rustls::{ClientConfig, pki_types::ServerName};
use rtdb_net::{Acceptance, BoundListener, Hello, NetAddress, NetStream, Network, dial_name, timeout};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use tokio_util::sync::CancellationToken;

pub mod control_client;
pub mod idle_owner;
pub mod image_holders;
pub mod node;
pub(crate) mod operator;

/// How many ranked candidates one act tries when they refuse or are unreachable.
pub(crate) const CANDIDATES: usize = 3;

/// Protocol identifier carried on cell peer frames (`peer_protocol`).
pub(crate) const CELL_PEER_PROTOCOL: &str = "rtdb.peer.cell.v1";
/// How long a peer may take to send its request after the TLS handshake.
pub(crate) const REQUEST_WITHIN: Duration = Duration::from_secs(10);
/// The TLS server name a peer dials. Peers are verified by their certificate's URI SAN, never by DNS name.
const PEER_SERVER_NAME: &str = "rtdb-peer";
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
        .map_err(|_| Anomaly::from_code(rtdb_cell_records::errors::DATABASE_ID, format!("{text} is not a database id")))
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

pub fn advertised(bound: &NetAddress, host: Option<&str>) -> Result<String> {
    bound.require_member_family()?;
    let NetAddress::Tcp(bound) = bound else { return Ok(bound.to_string()) };
    let invalid = || Anomaly::from_code(rtdb_cell_records::errors::ADVERTISE, "A wildcard listener needs a routable advertised IP or DNS name");
    let endpoint = match host {
        None if !bound.ip().is_unspecified() => bound.to_string(),
        Some(host) => {
            if let Ok(address) = host.parse::<std::net::IpAddr>() {
                SocketAddr::new(address, bound.port()).to_string()
            } else if !host.is_empty() && host.len() <= 253 && host.split('.').all(|part| {
                !part.is_empty() && part.len() <= 63 && !part.starts_with('-') && !part.ends_with('-')
                    && part.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            }) {
                format!("{}:{}", host.to_ascii_lowercase(), bound.port())
            } else {
                return Err(invalid());
            }
        }
        None => return Err(invalid()),
    };
    rtdb_net::check_member_endpoint(&endpoint)?;
    Ok(endpoint)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// Operator: a planned move of `db_id` to the node `to` (`Hot{me} → Hot{to}`), or without one a park.
    Move { db_id: DatabaseId, to: Option<String> },
    /// Ask the successor to seal over the exact Hot head the source writer fenced.
    SealHandoff { db_id: DatabaseId, handed: u64, last_writer: [u8; 32] },
    /// Operator: drain this node, as `SIGTERM` does.
    Drain,
    /// The control process's lifecycle desk: one act on this node's pool, which its `LifecycleActs` runs.
    Act(crate::lifecycle::desk::LifecycleAct),
    /// The control process's lifecycle desk: one read of this node's pool, which its `LifecycleActs` answers.
    Read(crate::lifecycle::desk::LifecycleRead),
    /// An operator: one admin request to the control process (`control`).
    Admin(crate::admin::Request),
    /// A data node forwards a root rotation whose own signatures authorize it.
    RotateGrantRoot(rtdb_trust::rotation::Rotation),
    /// The client front forwards the chain and the key proved on its TLS connection.
    RetirePool {
        pool: Pool, mode: crate::lifecycle::desk::PoolRetirement, retry_key: Vec<u8>,
        chain: Vec<u8>, proved_key: rtdb_crypto::KeyDigest,
    },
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
    CreateInstallation { order: rtdb_cell_records::standing::ReceiptKey, request: crate::lifecycle::placement::InstallationCreate },
    CreatePlaced { order: rtdb_cell_records::standing::ReceiptKey, request: crate::lifecycle::placement::PlacedCreate },
    AttachPlaced(crate::lifecycle::placement::PlacedAttach),
    FenceRecovery(crate::fence_recovery_wire::FenceRecoveryRequest),
    /// The control process asks its Cell's designated recovery node to open or bear a declared regional loss.
    PartnerRecovery(crate::lifecycle::region_recovery::partner::PartnerRequest),
    /// The Cell's designated recovery node asks the node holding a barrier database's writer seat to capture, seal and
    /// publish it at its barrier cut under that seat's writer tenure.
    ShipRecoveryImage(crate::lifecycle::region_recovery::shipping::HeldShipment),
    Maintain { db: Db, work: rtdb_cell_due::due_runner::MaintenanceWork },
    RunScopeJob { db: Db, due: rtdb_cell_due::due::ScopeJobDue },
    ReadReceiptBirth(rtdb_cell_records::records::ReceiptBirthOwner),
    BindReceiptBirth { owner: rtdb_cell_records::records::ReceiptBirthOwner, birth: rtdb_cell_records::records::ReceiptBirth },
}

/// A node another process can dial: its id and, when known, its peer address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRef { pub node: String, pub addr: Option<String> }

/// What an activation here answered (SPEC §4.3): a takeover's and a handoff seal's answer too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verdict {
    /// This node writes the database at the scope's head version.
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    Verdict(Verdict),
    Done,
    Acted(rtdb_cell_records::records::LifecycleOutcome),
    GrantRootRotated(u64),
    Read(crate::lifecycle::desk::LifecycleReadAnswer),
    Admin(crate::admin::Reply),
    Refused(Anomaly),
    RoutesAppended(rtdb_cell_records::records::JournalReply),
    FenceRecovery(crate::fence_recovery_wire::FenceRecoveryAnswer),
    PartnerRecovery(crate::lifecycle::region_recovery::partner::PartnerAnswer),
    RecoveryImageShipped(rtdb_keys::family_head::recovery::cell::DatabaseCut),
    Maintenance { owed: bool },
    ScopeJob(HoldCloseOutcome),
    ReceiptBirth(Option<rtdb_cell_records::records::ReceiptBirth>),
}

impl Answer {
    pub fn refused(error: &Anomaly) -> Self {
        Self::Refused(error.clone())
    }
}

/// Which pools may send which requests to a process of scope `own`, both of one cell. Operator tooling runs under a
/// certificate of the cell's control pool, as the control process does.
/// A handoff seal comes from the source writer in the receiver's own pool.
/// Read followers send no cell acts.
pub fn admits(own: &PoolAddress, peer: &Certified, request: &Request) -> bool {
    if peer.role == rtdb_identity::PoolRole::Follower {
        return false;
    }
    if peer.scope.is_ingress() || own.is_ingress() {
        return false;
    }
    match request {
        Request::SealHandoff { last_writer, .. } =>
            !own.is_control() && peer.scope.same_pool(own) && peer.key == *last_writer,
        Request::Maintain { .. } | Request::RunScopeJob { .. } =>
            !own.is_control() && peer.scope.same_pool(own),
        Request::DisposeRegisters { .. } | Request::RetirePool { .. } | Request::RotateGrantRoot(_)
        | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::CreateInstallation { .. }
        | Request::CreatePlaced { .. } | Request::AttachPlaced(_)
        | Request::ReadReceiptBirth(_) | Request::BindReceiptBirth { .. } =>
            own.is_control() && data_pool(peer.scope.pool()).is_ok(),
        Request::AppendRoutes { .. } => own.is_control() && peer.scope.is_control(),
        Request::RootsRotated { version } => !own.is_control() && peer.scope.is_control() && *version > 0,
        // Control dispatches any lifecycle act or read; a pool node forwards only pool-hosted acts
        // (never control-only operator repairs) and reads to the holding writer of its own pool.
        Request::Act(act) => !own.is_control() && act.db().is_some()
            && (peer.scope.is_control() || (peer.scope.same_pool(own) && act.follows_pool_writer())),
        Request::Read(_) => !own.is_control() && (peer.scope.is_control() || peer.scope.same_pool(own)),
        Request::FenceRecovery(_) | Request::PartnerRecovery(_) => !own.is_control() && peer.scope.is_control(),
        // Any data pool's node may be the designated one; the holder admits only its Cell's designated pool.
        Request::ShipRecoveryImage(_) => !own.is_control() && data_pool(peer.scope.pool()).is_ok(),
        Request::Move { .. } | Request::Drain | Request::Admin(_) => peer.scope.is_control(),
    }
}

fn admits_adapter(own: &PoolAddress, peer: &Certified) -> bool {
    peer.role == PoolRole::Member && !own.is_control() && peer.scope.same_pool(own)
}


fn admits_ingress_http2(own: &PoolAddress, peer: &Certified) -> bool {
    own.is_data() && own.cell == peer.scope.cell && peer.scope.is_ingress() && peer.role == PoolRole::Member
}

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

    pub(crate) fn monotonic(&self) -> &Arc<dyn rtdb_effects::Monotonic> { self.network.monotonic() }

    /// An admitted channel to a verified peer of this cell at `addr`.
    async fn dial(&self, addr: &str) -> Result<CellChannel> {
        self.dial_with(addr, self.config.clone()).await
    }

    async fn dial_with(&self, addr: &str, config: Arc<ClientConfig>) -> Result<CellChannel> {
        timeout(self.network.monotonic().as_ref(), self.timeout, async {
            let stream = dial_name(self.network.as_ref(), addr, self.timeout).await?;
            let name = ServerName::try_from(PEER_SERVER_NAME).expect("a valid server name");
            let stream = stream.secure_client(name, config, self.timeout).await?;
            self.admission.admit(stream, Usage::Server)
        }).await.ok_or_else(|| unreachable(addr))?
    }

    /// An HTTP/2 channel to the control process at `addr`, for the operator's `rtdb.admin.v1` grant-root
    /// administration: offered ALPN `h2`, which the control listener accepts only from a certificate of its own cell's
    /// control pool. Refused unless this dialer holds a control-pool identity and the peer is the cell's control
    /// process and agreed to `h2`.
    pub async fn dial_operator_http2(&self, addr: &str) -> Result<NetStream> {
        if !self.identity().scope().is_control() {
            return Err(unauthenticated());
        }
        let channel = self.dial_alpn(addr, "h2").await?;
        if !admits_operator_http2(&channel.peer().scope, &self.identity().scope()) {
            return Err(unauthenticated());
        }
        Ok(channel.into_stream())
    }

    /// Sends one request and reads its answer.
    pub async fn request(&self, addr: &str, request: &Request) -> Result<(Answer, Certified)> {
        let channel = self.dial(addr).await?;
        let peer = channel.peer().clone();
        Ok((self.exchange(channel, addr, request).await?, peer))
    }

    pub(crate) async fn request_writer_peer(
        &self, member: &rtdb_cell_membership::membership::WriterPeer, request: &Request, budget: rtdb_cell_membership::dispatch::DispatchBudget,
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
        if peer.role != PoolRole::Member || !peer.scope.is_control() || peer.node.to_string() != member.node().as_str() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::PEER_IDENTITY, "The control peer does not hold the advertised identity"));
        }
        let current = Membership::resolve_control(records, self.wall(), ControlQuery::Exact(member.node())).await?;
        if !current.first().is_some_and(|current| member.same_registration(current) && current.live_at(rtdb_cell_records::timing::wall_millis(self.wall()))) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, "The control registration changed during peer admission"));
        }
        self.exchange(channel, addr, request).await
    }

    async fn exchange(&self, mut channel: CellChannel, addr: &str, request: &Request) -> Result<Answer> {
        timeout(self.network.monotonic().as_ref(), REQUEST_WITHIN.max(self.timeout), async {
            write_frame(&mut channel, request).await?;
            read_frame(&mut channel).await
        }).await.ok_or_else(|| unreachable(addr))?
    }

    pub(crate) async fn open_writer_adapter(
        &self,
        member: &rtdb_cell_membership::membership::WriterPeer,
        proof: rtdb_crypto::ConnectionProof,
        client_addr: Option<SocketAddr>,
        budget: rtdb_cell_membership::dispatch::DispatchBudget,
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

    async fn dial_alpn(&self, addr: &str, alpn: &str) -> Result<CellChannel> {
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
        timeout(self.network.monotonic().as_ref(), REQUEST_WITHIN.max(self.timeout), async {
            rtdb_cell_membership::peer_protocol::write_frame(&mut channel, alpn, opening).await?;
            rtdb_cell_membership::peer_protocol::read_frame::<Result<()>>(&mut channel, alpn).await?
        }).await.ok_or_else(|| unreachable(addr))??;
        Ok(channel)
    }

    /// Sends one typed admin request and returns its typed [`crate::admin::Reply`].
    pub async fn request_admin(&self, addr: &str, request: crate::admin::Request) -> Result<crate::admin::Reply> {
        match self.request(addr, &Request::Admin(request)).await?.0 {
            Answer::Admin(reply) => Ok(reply),
            Answer::Refused(refusal) => Err(refusal),
            other => Err(Anomaly::from_code(rtdb_cell_records::errors::UNEXPECTED_ANSWER, format!("Unexpected answer to admin request: {other:?}"))),
        }
    }

    /// Sends one typed node-control request (`Move` or `Drain`) expecting `Answer::Done`.
    pub async fn request_node_control(&self, addr: &str, request: Request) -> Result<()> {
        match self.request(addr, &request).await?.0 {
            Answer::Done => Ok(()),
            Answer::Refused(refusal) => Err(refusal),
            other => Err(Anomaly::from_code(rtdb_cell_records::errors::UNEXPECTED_ANSWER, format!("Unexpected answer to node-control request: {other:?}"))),
        }
    }
}

/// A protocol registered on the authenticated peer listener by the process assembly.
#[async_trait::async_trait]
pub trait ExtensionProtocol: Send + Sync {
    fn alpn(&self) -> &'static str;

    async fn serve(
        &self, own: &PoolAddress, channel: CellChannel, monotonic: &dyn rtdb_effects::Monotonic,
    ) -> Result<()>;
}

/// What a process does with one verified request on the admitted channel that carried it.
#[async_trait::async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, request: Request, channel: CellChannel);

    fn operator_http2(&self) -> Option<&tokio::sync::mpsc::Sender<AdmittedOperatorStream>> { None }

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

/// One HTTP/2 operator connection with the certified control-pool member its admitted mTLS handshake proved.
/// Only the control listener's accept loop builds it, so every operator RPC authorizes against that same actor.
pub struct AdmittedOperatorStream {
    pub operator: rtdb_trust::operator::FramedOperator,
    pub stream: NetStream,
}

#[cfg(feature = "test-support")]
impl AdmittedOperatorStream {
    /// A stream standing in for one admitted control member of `cell`, for operator transport tests.
    pub fn fixture(cell: rtdb_domain::names::CellName, stream: NetStream) -> Self {
        let operator = crate::peer::operator::fixture_actor(cell, 1, 2, rtdb_effects::WallTime::from_micros(i64::MAX));
        Self { operator, stream }
    }
}

fn admits_operator_http2(own: &PoolAddress, peer: &PoolAddress) -> bool {
    own.is_control() && peer.is_control() && own.cell == peer.cell
}

/// Accepts peers until cancelled. The membership ALPN serves only the node's published view.
pub async fn serve(
    listener: Box<dyn BoundListener>,
    monotonic: Arc<dyn rtdb_effects::Monotonic>,
    identity: NodeIdentity,
    wall: Arc<dyn WallClock>,
    handler: Arc<dyn Handler>,
    cancellation: CancellationToken,
) -> Result<()> {
    let admission = CellAdmission::new(identity.clone(), Arc::clone(&wall));
    let mut tls = identity.server_config(PeerPolicy::Cell(identity.scope().cell))?;
    if identity.scope().is_control() && handler.operator_http2().is_some() {
        Arc::make_mut(&mut tls).alpn_protocols.push(b"h2".to_vec());
    }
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
    let listening = Listening::new(
        listener,
        ListenerMode::Tls { acceptance: Acceptance::ByHello(Arc::new(choose)), alpn_protocols: Vec::new() },
        AcceptConfig { handshake_timeout: REQUEST_WITHIN, ..Default::default() },
        Arc::new(AcceptMetrics::default()),
        monotonic.clone(),
        cancellation,
    );
    let gossip_slots = Arc::new(tokio::sync::Semaphore::new(64));
    let pool = Pool::new(identity.scope().pool());
    listening.run(move |stream| {
        let (identity, admission, wall, handler) = (identity.clone(), admission.clone(), wall.clone(), handler.clone());
        let (pool, gossip_slots, monotonic, gossip) = (pool.clone(), gossip_slots.clone(), monotonic.clone(), gossip.clone());
        let member = MemberRoute::negotiated(&members, &stream).cloned();
        async move {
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
                if channel.alpn_protocol() == Some(b"h2") {
                    if admits_operator_http2(&identity.scope(), &channel.peer().scope)
                        && let Some(incoming) = handler.operator_http2()
                    {
                        let operator = crate::peer::operator::actor(&channel.control_operator()?);
                        let _ = incoming.try_send(AdmittedOperatorStream { operator, stream: channel.into_stream() });
                    }
                    return Ok(());
                }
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
    stream: &mut (impl AsyncRead + Unpin + Send), alpn: &str, clock: &dyn rtdb_effects::Monotonic,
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
        Certified {
            placement: None,
            node: NodeId::new(uuid::Uuid::from_u128(1)).unwrap(),
            scope: PoolAddress::new("cell-a", pool).unwrap(),
            role: rtdb_identity::PoolRole::Member,
            not_after: std::time::SystemTime::UNIX_EPOCH,
            key: [0; 32],
        }
    }


    #[test]
    fn only_a_control_certificate_of_this_cell_reaches_operator_flight() {
        let control = certified(CONTROL_POOL).scope;
        let node = certified("pool-a").scope;
        let foreign = PoolAddress::new("other", CONTROL_POOL).unwrap();
        assert!(admits_operator_http2(&control, &control));
        assert!(!admits_operator_http2(&control, &node));
        assert!(!admits_operator_http2(&control, &foreign));
        assert!(!admits_operator_http2(&node, &control));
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
        assert!(!admits_operator_http2(&control.scope, &ingress.scope));
        assert!(!admits(&pool.scope, &ingress, &Request::Drain));
    }

    #[test]
    fn a_peer_certified_as_a_read_follower_sends_no_request() {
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
            FenceRecoveryRequest::Directory { database, namespace, after: None },
            FenceRecoveryRequest::Ledger { database, namespace, through: logkeeper_contract::Lsn(10), after: None },
        ] {
            let request = Request::FenceRecovery(recovery);
            assert!(admits(&pool.scope, &control, &request));
            assert!(!admits(&pool.scope, &pool, &request));
            assert!(!admits(&control.scope, &control, &request));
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
    fn only_the_control_pool_sends_operator_requests() {
        let pool_b = PoolAddress::new("cell-a", "pool-b").unwrap();
        for request in [Request::Drain, Request::Move { db_id: DatabaseId::from_log_number(7), to: None }] {
            assert!(!admits(&pool_b, &certified("pool-b"), &request), "{request:?}");
            assert!(!admits(&pool_b, &certified("pool-a"), &request), "{request:?}");
            assert!(admits(&pool_b, &certified(CONTROL_POOL), &request), "{request:?}");
        }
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
        let retired = r#"{"operation":"decide_escrow","name":"orders","order":{}}"#;
        assert!(serde_json::from_str::<crate::admin::Request>(retired).unwrap_err().to_string().contains("unknown variant"));
        let retired = r#"{"DecideEscrow":{}}"#;
        assert!(serde_json::from_str::<Request>(retired).unwrap_err().to_string().contains("unknown variant"));
    }

    #[test]
    fn birth_placement_peers_require_the_canonical_tenant_audience() {
        use rtdb_cell_records::standing::ReceiptKey;
        use crate::lifecycle::placement::{PlacedAttach, PlacedAttachAudience, PlacedCreate};
        use rtdb_cell_records::{name::DatabaseName, pool_class::PoolClass, records::DatabaseClass};
        use rtdb_format::census::CensusRegister;
        use rtdb_domain::tenant::{TenantSelector, TenantSelectors};

        let audience = TenantSelectors::provision(
            TenantSelector::CapabilityKey { cell: "cell-a".to_owned().try_into().unwrap(), key_digest: [8; 32] }, None,
        ).unwrap();
        let order = ReceiptKey { issued_at_millis: 1, principal: "assigned".to_owned(), key: "order".to_owned() };
        let database = Db(uuid::Uuid::from_u128(1));
        let name = DatabaseName::parse("orders").unwrap();
        let create = Request::CreatePlaced { order: order.clone(), request: PlacedCreate {
            custody_edep: None, ordering: rtdb_typed::reservation::DatabaseOrdering::Shared,
            stale_work_bound_micros: Some(2_592_000_000_000),
            pool_class: PoolClass::parse("default").unwrap(), name: name.clone(), database, history_window: None,
            class: DatabaseClass::Data, census: CensusRegister::ungrouped(), audience: audience.clone(), feed_key: Vec::new(), ceilings: Default::default(),
        } };
        let attach = Request::AttachPlaced(PlacedAttach { child: database, name: Some(name), reservation: order, audience: PlacedAttachAudience::Inherited(audience), ceilings: Default::default() });
        for (request, path, selector) in [
            (create, "/CreatePlaced/request", "/audience/0/kind"),
            (attach, "/AttachPlaced", "/audience/inherited/0/kind"),
        ] {
            let mut wire = serde_json::to_value(&request).unwrap();
            assert_eq!(serde_json::from_value::<Request>(wire.clone()).unwrap(), request);
            assert_eq!(wire.pointer(&format!("{path}{selector}")).unwrap(), "capability_key");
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
        write_frame(&mut tx, &Request::Drain).await.unwrap();
        let decoded: Request = read_frame(&mut rx).await.unwrap();
        assert_eq!(decoded, Request::Drain);

        rtdb_cell_membership::peer_protocol::write_frame(&mut tx, "rtdb.test.other-peer-protocol", &Request::Drain).await.unwrap();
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
            wall.clone(), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb(),
        ).unwrap();
        let cell = PoolAddress::new("cell-a", "pool-a").unwrap();
        let identity = NodeIdentity::obtain(
            &authority.caller(rtdb_identity::NodeSubject::member(NodeId::new(uuid::Uuid::new_v4()).unwrap(), cell.clone())),
            authority.trust(), wall.now().to_system_time().unwrap(),
        ).await.unwrap();
        let clock = rtdb_effects::system::monotonic();
        let net = rtdb_net::MemoryNetwork::new(clock.clone());
        let bound = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = bound.local_addr();
        let cancel = CancellationToken::new();
        let server = tokio::spawn(serve(bound, clock, identity, wall, Arc::new(GossipOnly::default()), cancel.clone()));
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
            let _ = write_frame(&mut stream, &Request::Drain).await;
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
            wall.clone(), Duration::from_secs(180), rtdb_identity::UrnSubjectCodec::rtdb(),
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
            listener, clock, server.clone(), wall.clone(), received.clone(), cancel.clone(),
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
        let budget = DispatchBudget::until(tokio::time::Instant::now() + REQUEST_WITHIN);
        let now = rtdb_cell_records::timing::wall_millis(wall.as_ref());
        let candidate = |pool: &Pool, node: &rtdb_store::register::NodeId, writer_key| {
            let membership = Membership::default();
            let member = MemberRecord {
                node: node.clone(), instance: Default::default(), zone: "a".into(),
                role: MemberRole::Node { writer_key, addr: address.clone(), client: None, serves_cache: false, cache: None,
                    schemas: Default::default(), draining: false },
                expires_at_millis: now + 60_000, utilization: 0.0, writer_append_capacity: None, placement_load: None,
            };
            membership.install_fixture(pool, None, PoolView::published(1, now, now + 60_000, vec![member]));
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
    async fn the_effects_wall_reverifies_authenticated_peer_chains_on_both_ends() {
        let wall = rtdb_effects::system::wall();
        let ttl = Duration::from_secs(60);
        let authority = rtdb_identity::local::LocalAuthority::new(
            wall.clone(), ttl, rtdb_identity::UrnSubjectCodec::rtdb(),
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
            listener, clock.clone(), server.clone(), wall.clone(), Arc::new(GossipOnly::default()), cancel.clone(),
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
        let serving = tokio::spawn(serve(listener, clock, server, expired, Arc::new(GossipOnly::default()), cancel.clone()));
        assert!(good.request(&addr, &Request::Drain).await.is_err());
        cancel.cancel();
        serving.await.unwrap().unwrap();
    }

}
