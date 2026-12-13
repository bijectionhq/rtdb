//! Requests between the cell's processes, over mutually authenticated TLS carrying each process's node certificate (P6).
//!
//! Every message is a request the receiver may refuse (R3). There is no shared secret and no token: a receiver
//! authorizes by the `{node, cell, pool}` its peer's certificate names and by the registers, never by a field the peer
//! chose. A certificate names no role: a node acts only for its own pool, and only the cell's control pool
//! ([`CONTROL_POOL`]) sends operator requests and lifecycle acts.
//!
//! A framed peer connection carries one request, answered once. `Move` and `Drain` are operator requests to a node, `Act` the
//! control process's lifecycle act on a node of a pool, and `Admin` an operator's request to the control process.
//! The control listener also offers HTTP/2 to this cell's operators through TLS ALPN.
//! Client traffic never comes this way: the edge splices it to the node's client front (`front`).

use std::{net::SocketAddr, num::NonZeroU64};
use std::sync::Arc;
use std::time::Duration;

use rtdb_identity::subject::logkeeper::KEEPERS_POOL;
use rtdb_effects::{WallClock, WallTime};
use rtdb_identity::{CONTROL_POOL, INGRESS_POOL, Certified, NodeIdentity, PoolAddress, Trust, Usage, PeerPolicy, PoolRole};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use rustls::{ClientConfig, pki_types::ServerName};
use rtdb_net::{Acceptance, BoundListener, Hello, NetAddress, NetStream, Network, dial_name, timeout};
use rtdb_net::listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening};
use tokio_util::sync::CancellationToken;

pub mod node;
pub mod seat;

/// Protocol identifier carried on cell peer frames (`peer_protocol`).
const CELL_PEER_PROTOCOL: &str = "rtdb.peer.cell.v1";
/// How long a peer may take to send its request after the TLS handshake.
pub(crate) const REQUEST_WITHIN: Duration = Duration::from_secs(10);
/// The TLS server name a peer dials. Peers are verified by their certificate's URI SAN, never by DNS name.
const PEER_SERVER_NAME: &str = "rtdb-peer";
const ADAPTER_ALPN: &str = "rtdb-adapter/1";
const INGRESS_ALPN: &str = "rtdb-pool-http2/1";
const SHARD_ALPN: &str = "rtdb-shard/1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdapterOpen {
    proof: rtdb_crypto::ConnectionProof,
    client_addr: Option<SocketAddr>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ShardOpen {
    db_id: DatabaseId,
    shard: Option<u32>,
}

use rtdb_store::register::{Db, Pool};
use rtdb_value::coord::DatabaseId;

/// The name the node's catalog attaches a database id under, and the key `rank` orders candidates by: its simple hex.
pub fn catalog_name(db_id: DatabaseId) -> String { db_id.to_string() }

/// Parses a catalog name back into a database id.
pub fn parse_db_id(text: &str) -> Result<DatabaseId> {
    uuid::Uuid::try_parse(text).map(DatabaseId::from)
        .map_err(|_| Anomaly::from_code(crate::errors::DATABASE_ID, format!("{text} is not a database id")))
}

/// Refuses `pool` as a data pool when it is reserved: the control pool ([`CONTROL_POOL`]) or the keepers'
/// ([`KEEPERS_POOL`]). No database lives in either.
pub fn data_pool(pool: &str) -> Result<rtdb_store::register::Pool> {
    if matches!(pool, CONTROL_POOL | INGRESS_POOL | KEEPERS_POOL) {
        return Err(Anomaly::from_code(crate::errors::RESERVED_POOL, format!("{pool} is a reserved pool name, not a data pool")));
    }
    Ok(rtdb_store::register::Pool::new(pool))
}

/// The pool this process's certificate names, which is the only pool it acts for. No database lives in the control
/// pool or the keepers'. Database-serving processes use this check before advertising membership.
pub fn own_pool(scope: &PoolAddress) -> Result<rtdb_store::register::Pool> {
    if scope.is_control() {
        return Err(Anomaly::from_code(crate::errors::CONTROL_CERTIFICATE, "This process needs a data pool certificate, not the control pool's"));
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
    let invalid = || Anomaly::from_code(crate::errors::ADVERTISE, "A wildcard listener needs a routable advertised IP or DNS name");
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
    /// A planned move's second half, from the old writer of the same pool once it stopped and fenced its segment:
    /// seal the head to this node and serve. A seal installs only the sealer's own key, so the new writer seals.
    Takeover { db_id: DatabaseId },
    /// An adapter handoff's successor seal, from a node of the same pool: the old writer of `db_id` withdrew at head
    /// version `handed` and replied `last_writer` and epoch `handed + 1`; seal the head to this node expecting `handed`
    /// (`LifecycleActs::handoff`), and answer as an activation does.
    SealHandoff { db_id: DatabaseId, handed: u64, last_writer: [u8; 32] },
    DecideEscrow(crate::admin::EscrowOrder),
    /// Control reserved a rotation on this departing logical epoch.
    FenceEscrowIssuer { database: Db, writer_epoch: NonZeroU64 },
    /// The node observed its own logical Hot seal and asks Control to open the founder term there.
    BindEscrowIssuerEpoch { database: Db, writer_epoch: NonZeroU64 },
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
    AppendRoutes { pool: Pool, request: crate::records::JournalRequest },
    CreatePlaced { order: crate::records::ReceiptKey, request: crate::control::PlacedCreate },
    AttachPlaced(crate::control::PlacedAttach),
    FenceRecovery(crate::fences::rebuild::peer::FenceRecoveryRequest),
    Maintain { db: Db, work: crate::due_runner::MaintenanceWork },
    RunScopeJob { db: Db, due: crate::due::ScopeJobDue },
    /// Deliver the issuer pool's claimed erasure follow-up to the currently seated writer.
    RunOwnerAfterErase { db: Db, seat: crate::routing::seats::ForwardedSeat, after: crate::due::AfterErase },
    RunOwnerScopeJob { db: Db, seat: crate::routing::seats::ForwardedSeat, due: crate::due::ScopeJobDue },
    RetireIndexStage { db: Db, seat: crate::routing::seats::ForwardedSeat, through: rtdb_value::coord::Version, table: rtdb_value::id::TableRef },
}

/// A node another process can dial: its id and, when known, its peer address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRef { pub node: String, pub addr: Option<String> }

/// What an activation here answered (SPEC §4.3): a takeover's and a handoff seal's answer too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verdict {
    /// This node writes the database at the scope's head version.
    Accept { scope: crate::records::ServingScope },
    /// Try `to`, or, without one, the next candidate.
    Redirect { to: Option<NodeRef> },
    /// Refused before any effect: try the next candidate.
    Overloaded { dim: String },
    /// The log ended, or its name binds another database: re-resolve the name.
    Gone,
    /// The database left this pool: `pool` holds it now, at RTDB's route generation `route_generation`.
    Moved { pool: rtdb_store::register::Pool, route_generation: crate::records::RouteGeneration },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    Verdict(Verdict),
    Done,
    Acted(crate::records::LifecycleOutcome),
    GrantRootRotated(u64),
    EscrowDecided(crate::admin::EscrowDecision),
    Read(crate::lifecycle::desk::LifecycleReadAnswer),
    Admin(crate::admin::Reply),
    Refused(Anomaly),
    RoutesAppended(crate::records::JournalReply),
    FenceRecovery(crate::fences::rebuild::peer::FenceRecoveryAnswer),
    Maintenance { owed: bool },
    ScopeJob(crate::due_runner::node_executor::ScopeJobLeft),
}

impl Answer {
    pub fn refused(error: &Anomaly) -> Self {
        Self::Refused(error.clone())
    }
}

/// Which pools may send which requests to a process of scope `own`, both of one cell. Operator tooling runs under a
/// certificate of the cell's control pool, as the control process does. A takeover or handoff seal needs a peer of
/// the receiver's own pool, which the receiver also finds in its pool's member registers.
/// Read followers send no cell acts.
pub fn admits(own: &PoolAddress, peer: &Certified, request: &Request) -> bool {
    if peer.role == rtdb_identity::PoolRole::Follower {
        return false;
    }
    if peer.scope.is_ingress() || own.is_ingress() {
        return false;
    }
    match request {
        Request::Takeover { .. } | Request::SealHandoff { .. } | Request::Maintain { .. } | Request::RunScopeJob { .. } =>
            !own.is_control() && peer.scope.same_pool(own),
        Request::RetireIndexStage { .. } | Request::RunOwnerScopeJob { .. } | Request::RunOwnerAfterErase { .. } => !own.is_control() && data_pool(peer.scope.pool()).is_ok(),
        Request::DisposeRegisters { .. } | Request::RetirePool { .. } | Request::RotateGrantRoot(_)
        | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } | Request::CreatePlaced { .. } | Request::AttachPlaced(_) =>
            own.is_control() && data_pool(peer.scope.pool()).is_ok(),
        Request::AppendRoutes { .. } => own.is_control() && peer.scope.is_control(),
        Request::RootsRotated { version } => !own.is_control() && peer.scope.is_control() && *version > 0,
        // Control dispatches any lifecycle act or read; a pool node forwards only pool-hosted acts
        // (never control-only operator repairs) and reads to the holding writer of its own pool.
        Request::Act(act) => !own.is_control() && act.db().is_some()
            && (peer.scope.is_control() || (peer.scope.same_pool(own) && act.follows_pool_writer())),
        Request::Read(_) => !own.is_control() && (peer.scope.is_control() || peer.scope.same_pool(own)),
        Request::FenceRecovery(_) => !own.is_control() && peer.scope.is_control(),
        Request::FenceEscrowIssuer { .. } | Request::DecideEscrow(_) => own.is_data() && peer.scope.is_control() && peer.scope.cell == own.cell,
        Request::BindEscrowIssuerEpoch { .. } => own.is_control() && peer.scope.is_data() && peer.scope.cell == own.cell,
        Request::Move { .. } | Request::Drain | Request::Admin(_) => peer.scope.is_control(),
    }
}

fn admits_adapter(own: &PoolAddress, peer: &Certified) -> bool {
    peer.role == PoolRole::Member && !own.is_control() && peer.scope.same_pool(own)
}

fn admits_shard(own: &PoolAddress, peer: &Certified, shard: Option<u32>) -> bool {
    !own.is_control() && !peer.scope.is_control() && peer.scope.cell == own.cell
        && (peer.role == PoolRole::Member || (peer.scope.same_pool(own) && shard.is_none()))
}

fn admits_ingress_http2(own: &PoolAddress, peer: &Certified) -> bool {
    own.is_data() && own.cell == peer.scope.cell && peer.scope.is_ingress() && peer.role == PoolRole::Member
}

pub async fn write_frame<T: Serialize>(stream: &mut (impl AsyncWrite + Unpin), value: &T) -> Result<()> {
    crate::peer_protocol::write_frame(stream, CELL_PEER_PROTOCOL, value).await
}

pub async fn read_frame<T: for<'de> Deserialize<'de>>(stream: &mut (impl AsyncRead + Unpin)) -> Result<T> {
    crate::peer_protocol::read_frame(stream, CELL_PEER_PROTOCOL).await
}

/// Admits the verified identity for the same lifetime as the TLS channel that proved it.
pub fn admit_tls_peer(
    stream: NetStream, trust: &Trust, wall: Arc<dyn WallClock>, usage: Usage,
) -> Result<(NetStream, Certified)> {
    stream.peer_addr().require_member_family()?;
    let chain = stream.peer_chain().ok_or_else(unauthenticated)?;
    let now = wall.now().to_system_time().ok_or_else(unauthenticated)?;
    let peer = trust.verify(chain, now, usage)?;
    let stream = stream.with_peer_expiry(WallTime::from_system_time(peer.not_after), wall)?;
    Ok((stream, peer))
}

/// Dials peers with this process's certificate.
#[derive(Clone)]
pub struct Dialer {
    network: Arc<dyn Network>,
    config: Arc<ClientConfig>,
    identity: NodeIdentity,
    timeout: Duration,
    wall: Arc<dyn WallClock>,
}

impl Dialer {
    /// Peers outside this process's cell fail the handshake.
    pub fn new(network: Arc<dyn Network>, identity: NodeIdentity, timeout: Duration, wall: Arc<dyn WallClock>) -> Result<Self> {
        let config = identity.client_config(PeerPolicy::Cell(identity.scope().cell))?;
        Ok(Self { network, config, identity, timeout, wall })
    }

    pub fn identity(&self) -> &NodeIdentity { &self.identity }

    pub(crate) fn monotonic(&self) -> &Arc<dyn rtdb_effects::Monotonic> { self.network.monotonic() }

    /// A verified channel to `addr`, and the identity its certificate names.
    async fn dial(&self, addr: &str) -> Result<(NetStream, Certified)> {
        self.dial_with(addr, self.config.clone()).await
    }

    async fn dial_with(&self, addr: &str, config: Arc<ClientConfig>) -> Result<(NetStream, Certified)> {
        timeout(self.network.monotonic().as_ref(), self.timeout, async {
            let stream = dial_name(self.network.as_ref(), addr, self.timeout).await?;
            let name = ServerName::try_from(PEER_SERVER_NAME).expect("a valid server name");
            let stream = stream.secure_client(name, config, self.timeout).await?;
            let (stream, peer) = admit_tls_peer(stream, self.identity.trust(), Arc::clone(&self.wall), Usage::Server)?;
            if peer.scope.cell != self.identity.scope().cell { return Err(unauthenticated()); }
            Ok((stream, peer))
        }).await.ok_or_else(|| unreachable(addr))?
    }

    /// An HTTP/2 channel to the control process at `addr`, for the operator's `rtdb.admin.v1` grant-root
    /// administration: offered ALPN `h2`, which the control listener accepts only from a certificate of its own cell's
    /// control pool. Refused unless this dialer holds a control-pool identity and the peer is the cell's control
    /// process and agreed to `h2`.
    pub async fn dial_operator_http2(&self, addr: &str) -> Result<NetStream> {
        if !self.identity.scope().is_control() {
            return Err(unauthenticated());
        }
        let (stream, peer) = self.dial_alpn(addr, "h2").await?;
        if !admits_operator_http2(&peer.scope, &self.identity.scope()) {
            return Err(unauthenticated());
        }
        Ok(stream)
    }

    /// Sends one request and reads its answer.
    pub async fn request(&self, addr: &str, request: &Request) -> Result<(Answer, Certified)> {
        let (stream, peer) = self.dial(addr).await?;
        Ok((self.exchange(stream, addr, request).await?, peer))
    }

    pub(crate) async fn request_member(
        &self, addr: &str, pool: &rtdb_store::register::Pool, node: &rtdb_store::register::NodeId,
        key: rtdb_crypto::KeyDigest, request: &Request,
    ) -> Result<Answer> {
        let (stream, peer) = self.dial(addr).await?;
        if peer.role != PoolRole::Member || peer.scope.pool() != pool.as_str()
            || peer.node.to_string() != node.as_str() || peer.key != key {
            return Err(Anomaly::from_code(crate::errors::WRITER_MOVING, "The writer address changed; retry"));
        }
        self.exchange(stream, addr, request).await
    }

    pub(crate) async fn request_control_member(
        &self, member: &crate::records::MemberRecord, request: &Request,
    ) -> Result<Answer> {
        let addr = member.addr();
        let (stream, peer) = self.dial(addr).await?;
        if peer.role != PoolRole::Member || !peer.scope.is_control() || peer.node.to_string() != member.node.as_str() {
            return Err(Anomaly::from_code(crate::errors::PEER_IDENTITY, "The control peer does not hold the advertised identity"));
        }
        self.exchange(stream, addr, request).await
    }

    async fn exchange(&self, mut stream: NetStream, addr: &str, request: &Request) -> Result<Answer> {
        timeout(self.network.monotonic().as_ref(), REQUEST_WITHIN.max(self.timeout), async {
            write_frame(&mut stream, request).await?;
            read_frame(&mut stream).await
        }).await.ok_or_else(|| unreachable(addr))?
    }

    pub async fn open_adapter(
        &self,
        addr: &str,
        node: &str,
        role: PoolRole,
        proof: rtdb_crypto::ConnectionProof,
        client_addr: Option<SocketAddr>,
    ) -> Result<NetStream> {
        let (stream, peer) = self.dial_alpn(addr, ADAPTER_ALPN).await?;
        if !peer.scope.same_pool(&self.identity.scope()) || peer.role != role || peer.node.to_string() != node {
            return Err(unauthenticated());
        }
        self.open(stream, addr, ADAPTER_ALPN, &AdapterOpen { proof, client_addr }).await
    }

    /// Dials one registered data member as the cell ingress, before a client request can leave the ingress.
    pub async fn open_ingress_http2(&self, pool: &rtdb_value::names::PoolName, member: &crate::rank::Candidate) -> Result<NetStream> {
        if !self.identity.scope().is_ingress() {
            return Err(unauthenticated());
        }
        let (stream, peer) = self.dial_alpn(member.record.addr(), INGRESS_ALPN).await?;
        if peer.scope.pool() != pool.as_str() || !peer.scope.is_data() || peer.role != PoolRole::Member
            || peer.node.to_string() != member.record.node.as_str() || member.record.writer_key() != Some(peer.key)
        {
            return Err(Anomaly::from_code(crate::errors::PEER_IDENTITY, "The peer does not hold the routed member's identity"));
        }
        Ok(stream)
    }

    pub async fn open_shard(&self, addr: &str, pool: &Pool, db_id: DatabaseId, shard: Option<u32>) -> Result<NetStream> {
        let (stream, peer) = self.dial_alpn(addr, SHARD_ALPN).await?;
        if peer.role != PoolRole::Member || peer.scope.pool() != pool.as_str() {
            return Err(unauthenticated());
        }
        self.open(stream, addr, SHARD_ALPN, &ShardOpen { db_id, shard }).await
    }

    async fn dial_alpn(&self, addr: &str, alpn: &str) -> Result<(NetStream, Certified)> {
        let mut config = self.config.clone();
        Arc::make_mut(&mut config).alpn_protocols = vec![alpn.as_bytes().to_vec()];
        let (stream, peer) = self.dial_with(addr, config).await?;
        if stream.alpn_protocol() != Some(alpn.as_bytes()) {
            return Err(Anomaly::from_code(crate::errors::PROTOCOL_MISMATCH, format!("The peer did not negotiate {alpn}")));
        }
        Ok((stream, peer))
    }

    async fn open(
        &self,
        mut stream: NetStream,
        addr: &str,
        alpn: &str,
        opening: &(impl Serialize + Sync),
    ) -> Result<NetStream> {
        timeout(self.network.monotonic().as_ref(), REQUEST_WITHIN.max(self.timeout), async {
            crate::peer_protocol::write_frame(&mut stream, alpn, opening).await?;
            crate::peer_protocol::read_frame::<Result<()>>(&mut stream, alpn).await?
        }).await.ok_or_else(|| unreachable(addr))??;
        Ok(stream)
    }

    /// Sends one typed admin request and returns its typed [`crate::admin::Reply`].
    pub async fn request_admin(&self, addr: &str, request: crate::admin::Request) -> Result<crate::admin::Reply> {
        match self.request(addr, &Request::Admin(request)).await?.0 {
            Answer::Admin(reply) => Ok(reply),
            Answer::Refused(refusal) => Err(refusal),
            other => Err(Anomaly::from_code(crate::errors::UNEXPECTED_ANSWER, format!("Unexpected answer to admin request: {other:?}"))),
        }
    }

    /// Sends one typed node-control request (`Move` or `Drain`) expecting `Answer::Done`.
    pub async fn request_node_control(&self, addr: &str, request: Request) -> Result<()> {
        match self.request(addr, &request).await?.0 {
            Answer::Done => Ok(()),
            Answer::Refused(refusal) => Err(refusal),
            other => Err(Anomaly::from_code(crate::errors::UNEXPECTED_ANSWER, format!("Unexpected answer to node-control request: {other:?}"))),
        }
    }
}

/// A protocol registered on the authenticated peer listener by the process assembly.
#[async_trait::async_trait]
pub trait ExtensionProtocol: Send + Sync {
    fn alpn(&self) -> &'static str;

    async fn serve(
        &self, own: &PoolAddress, peer: &Certified, stream: NetStream, monotonic: &dyn rtdb_effects::Monotonic,
    ) -> Result<()>;
}

/// What a process does with one verified request.
#[async_trait::async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, peer: Certified, request: Request, stream: NetStream);

    fn operator_http2(&self) -> Option<&tokio::sync::mpsc::Sender<NetStream>> { None }

    fn pool_membership(&self) -> Option<&crate::membership::Membership> { None }

    fn ingress_http2(&self) -> Option<&dyn node::AdapterIngress> { None }

    fn serves_adapter(&self) -> bool { false }

    async fn admit_adapter(&self, _peer: &Certified) -> Result<node::AdapterSession> {
        Err(Anomaly::from_code(crate::errors::ADAPTER_RELAY, "This peer listener does not serve the adapter"))
    }

    fn extension_protocols(&self) -> &[Arc<dyn ExtensionProtocol>] { &[] }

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
    let gossip_tls = if handler.pool_membership().is_some() {
        let mut config = identity.server_only_config()?;
        config.alpn_protocols.push(crate::membership::gossip::ALPN.to_vec());
        Some(Arc::new(config))
    } else { None };
    let choose = move |hello: &Hello<'_>| {
        let config = match &gossip_tls {
            Some(config) if hello.alpn.contains(&crate::membership::gossip::ALPN) => config,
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
        let (identity, wall, handler) = (identity.clone(), wall.clone(), handler.clone());
        let (pool, gossip_slots, monotonic) = (pool.clone(), gossip_slots.clone(), monotonic.clone());
        async move {
            if stream.alpn_protocol() == Some(crate::membership::gossip::ALPN) {
                if let Some(membership) = handler.pool_membership()
                    && let Ok(_slot) = gossip_slots.try_acquire()
                {
                    crate::membership::gossip::serve(membership, &pool, stream, wall.as_ref(), monotonic.as_ref()).await;
                }
                return;
            }
            let accepted = async {
                let (mut stream, peer) = admit_tls_peer(stream, identity.trust(), wall, Usage::Client)?;
                if peer.scope.cell != identity.scope().cell { return Err(unauthenticated()); }
                if stream.alpn_protocol() == Some(b"h2") {
                    if admits_operator_http2(&identity.scope(), &peer.scope)
                        && let Some(incoming) = handler.operator_http2()
                    {
                        let _ = incoming.try_send(stream);
                    }
                    return Ok(());
                }
                if stream.alpn_protocol() == Some(INGRESS_ALPN.as_bytes()) {
                    let scope = identity.scope();
                    if !admits_ingress_http2(&scope, &peer) {
                        return Err(open_forbidden());
                    }
                    let pool = rtdb_value::names::PoolName::try_from(scope.pool().to_owned())?;
                    let ingress = handler.ingress_http2().ok_or_else(open_forbidden)?;
                    return ingress.accept_cell_ingress(stream, pool);
                }
                if peer.scope.is_ingress() || identity.scope().is_ingress() {
                    return Err(open_forbidden());
                }
                let expires = stream.peer_deadline().expect("peer admission supplies an expiry");
                let handling = async {
                    let alpn = stream.alpn_protocol().and_then(|bytes| std::str::from_utf8(bytes).ok());
                    match alpn {
                        Some(ADAPTER_ALPN) => {
                            let open: AdapterOpen = read_open(&mut stream, ADAPTER_ALPN, monotonic.as_ref()).await?;
                            let admitted = if admits_adapter(&identity.scope(), &peer) {
                                handler.admit_adapter(&peer).await
                            } else {
                                Err(open_forbidden())
                            };
                            let session = answer_open(&mut stream, ADAPTER_ALPN, admitted).await?;
                            return session.serve(stream, open.proof, open.client_addr);
                        }
                        Some(alpn) => {
                            let protocol = handler.extension_protocols().iter().find(|protocol| protocol.alpn() == alpn)
                                .ok_or_else(open_forbidden)?;
                            return protocol.serve(&identity.scope(), &peer, stream, monotonic.as_ref()).await;
                        }
                        None => {}
                    }
                    let request: Request = timeout(monotonic.as_ref(), REQUEST_WITHIN, read_frame(&mut stream))
                        .await.ok_or_else(unauthenticated)??;
                    if !admits(&identity.scope(), &peer, &request) {
                        let refusal = Anomaly::from_code(crate::errors::PEER_SCOPE, "This peer's pool may not send this request");
                        return write_frame(&mut stream, &Answer::refused(&refusal)).await;
                    }
                    handler.handle(peer, request, stream).await;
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
    stream: &mut NetStream, alpn: &str, clock: &dyn rtdb_effects::Monotonic,
) -> Result<T> {
    timeout(clock, REQUEST_WITHIN, crate::peer_protocol::read_frame(stream, alpn))
        .await.ok_or_else(unauthenticated)?
}

async fn answer_open<T: Send>(stream: &mut NetStream, alpn: &str, admitted: Result<T>) -> Result<T> {
    let reply: Result<()> = admitted.as_ref().map(|_| ()).map_err(Clone::clone);
    crate::peer_protocol::write_frame(stream, alpn, &reply).await?;
    admitted
}

fn open_forbidden() -> Anomaly {
    Anomaly::from_code(crate::errors::PEER_SCOPE, "This certificate is not admitted for this peer service")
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
    use super::*;
    use rtdb_value::names::NodeId;

    fn certified(pool: &str) -> Certified {
        Certified {
            node: NodeId::new(uuid::Uuid::from_u128(1)).unwrap(),
            scope: PoolAddress::new("cell-a", pool).unwrap(),
            role: rtdb_identity::PoolRole::Member,
            not_after: std::time::SystemTime::UNIX_EPOCH,
            key: [0; 32],
        }
    }

    #[test]
    fn only_a_member_of_the_owning_pool_can_forward_a_seat_request() {
        let member = certified("pool-a");
        assert!(seat::admits(&member.scope, &member));
        assert!(!seat::admits(&member.scope, &certified("pool-b")));
        assert!(!seat::admits(&member.scope, &certified(CONTROL_POOL)));
        assert!(!seat::admits(&member.scope, &Certified { role: PoolRole::Follower, ..member.clone() }));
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
        assert!(!admits_shard(&pool.scope, &ingress, None));
        assert!(!seat::admits(&pool.scope, &ingress));
        assert!(!admits_operator_http2(&control.scope, &ingress.scope));
        assert!(!admits(&pool.scope, &ingress, &Request::Drain));
    }

    #[test]
    fn a_peer_certified_as_a_read_follower_sends_no_request() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let follower = Certified { role: rtdb_identity::PoolRole::Follower, ..certified("pool-a") };
        let takeover = Request::Takeover { db_id: DatabaseId::from_log_number(7) };
        assert!(admits(&own, &certified("pool-a"), &takeover));
        assert!(!admits(&own, &follower, &takeover));
        let seal = Request::SealHandoff { db_id: DatabaseId::from_log_number(7), handed: 3, last_writer: [0; 32] };
        assert!(!admits(&own, &follower, &seal));
        assert!(!admits(&own, &follower, &Request::RootsRotated { version: 1 }));
    }

    #[test]
    fn a_shard_port_connection_is_admitted_from_the_pool_s_members_and_followers_only() {
        let own = PoolAddress::new("cell-a", "pool-a").unwrap();
        let follower = Certified { role: rtdb_identity::PoolRole::Follower, ..certified("pool-a") };
        assert!(admits_shard(&own, &certified("pool-a"), Some(1)));
        assert!(admits_shard(&own, &follower, None));
        assert!(!admits_shard(&own, &follower, Some(1)));
        assert!(admits_shard(&own, &certified("pool-b"), Some(1)));
        // an unseated member names no shard and is a follower at home; one of another pool is refused all the same
        assert!(admits_shard(&own, &certified("pool-a"), None));
        assert!(admits_shard(&own, &certified("pool-b"), None));
        assert!(!admits_shard(&PoolAddress::new("cell-a", CONTROL_POOL).unwrap(), &certified(CONTROL_POOL), None));
    }

    #[test]
    fn a_node_of_pool_a_is_refused_a_pool_b_takeover() {
        let pool_b = PoolAddress::new("cell-a", "pool-b").unwrap();
        let takeover = Request::Takeover { db_id: DatabaseId::from_log_number(7) };
        assert!(!admits(&pool_b, &certified("pool-a"), &takeover));
        assert!(admits(&pool_b, &certified("pool-b"), &takeover));
        let seal = Request::SealHandoff { db_id: DatabaseId::from_log_number(7), handed: 3, last_writer: [0; 32] };
        assert!(!admits(&pool_b, &certified("pool-a"), &seal));
        assert!(!admits(&pool_b, &certified(CONTROL_POOL), &seal), "the control plane writes no database");
    }

    #[test]
    fn only_the_control_desk_dispatches_a_lifecycle_act() {
        let own = PoolAddress::new("cell-a", "pool-b").unwrap();
        let db = rtdb_store::register::Db(uuid::Uuid::from_u128(7));
        let request = Request::Act(crate::lifecycle::desk::LifecycleAct::ClearQuarantine {
            name: crate::name::DatabaseName::parse("orders").unwrap(), db, seal: vec![1],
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
        let pool = certified("pool-a");
        let control = certified(CONTROL_POOL);
        let request = Request::FenceRecovery(crate::fences::rebuild::peer::FenceRecoveryRequest::SealAbsent {
            database: DatabaseId::from_log_number(7), epoch: 1,
        });
        assert!(admits(&pool.scope, &control, &request));
        assert!(!admits(&pool.scope, &pool, &request));
        assert!(!admits(&control.scope, &control, &request));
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
            root_id: rtdb_value::names::RootId::try_from("assignment".to_owned()).unwrap(),
            from_version: 1,
            ceiling: rtdb_trust::capability::RootCeiling {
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
    fn escrow_operator_orders_require_a_same_cell_control_member() {
        let pool = PoolAddress::new("cell-a", "pool-b").unwrap();
        let control = certified(CONTROL_POOL);
        let database = DatabaseId::from_log_number(7);
        let order = Request::DecideEscrow(crate::admin::EscrowOrder {
            database: Db(uuid::Uuid::from_bytes(database.0)),
            writer_epoch: NonZeroU64::MIN,
            incarnation: rtdb_typed::fence::FenceIncarnation { database, marker: rtdb_value::coord::Version(1) },
            retry_key: vec![1; 16],
            action: rtdb_typed::escrow::OperatorAction::Seal(rtdb_typed::fence::FenceNamespace([2; 32])),
        });
        assert!(admits(&pool, &control, &order));
        assert!(!admits(&control.scope, &control, &order));
        assert!(!admits(&pool, &certified("pool-b"), &order));
        assert!(!admits(&pool, &Certified { role: PoolRole::Follower, ..control.clone() }, &order));
        let foreign = Certified { scope: PoolAddress::control("another-cell").unwrap(), ..control };
        assert!(!admits(&pool, &foreign, &order));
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

        crate::peer_protocol::write_frame(&mut tx, "rtdb.test.other-peer-protocol", &Request::Drain).await.unwrap();
        let err = read_frame::<Request>(&mut rx).await.unwrap_err();
        assert_eq!(err.code.name, "rtdb.peer/protocol-mismatch");
    }
    #[derive(Default)]
    struct GossipOnly(crate::membership::Membership);

    #[async_trait::async_trait]
    impl Handler for GossipOnly {
        fn pool_membership(&self) -> Option<&crate::membership::Membership> { Some(&self.0) }

        async fn handle(&self, _: Certified, _: Request, _: NetStream) {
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
        client.alpn_protocols = vec![b"h2".to_vec(), crate::membership::gossip::ALPN.to_vec()];
        let name = ServerName::try_from(PEER_SERVER_NAME).unwrap();
        let stream = net.dial(&addr, REQUEST_WITHIN).await.unwrap()
            .secure_client(name.clone(), Arc::new(client.clone()), REQUEST_WITHIN).await.unwrap();
        assert_eq!(stream.alpn_protocol(), Some(crate::membership::gossip::ALPN));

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

    struct ServiceRefusals(Vec<Arc<dyn ExtensionProtocol>>);

    struct RefusedShardPort;

    #[async_trait::async_trait]
    impl Handler for ServiceRefusals {
        fn serves_adapter(&self) -> bool { true }

        fn extension_protocols(&self) -> &[Arc<dyn ExtensionProtocol>] { &self.0 }

        async fn admit_adapter(&self, _: &Certified) -> Result<node::AdapterSession> {
            panic!("A different pool must be refused before consulting adapter admission");
        }

        async fn handle(&self, _: Certified, _: Request, _: NetStream) {
            panic!("A follower must be refused before dispatch");
        }
    }

    #[async_trait::async_trait]
    impl node::ShardPorts for RefusedShardPort {
        async fn admit(&self, peer: &Certified, _: DatabaseId, shard: Option<u32>) -> Result<Box<dyn node::ShardSession>> {
            assert_eq!(peer.role, PoolRole::Follower);
            assert_eq!(shard, None);
            Err(Anomaly::overloaded(rtdb_value::error::Overload::Connections, "Home is busy"))
        }
    }

    #[tokio::test]
    async fn adapter_and_shard_alpn_apply_certificate_admission_on_one_listener() {
        let wall = rtdb_effects::system::wall();
        let authority = rtdb_identity::local::LocalAuthority::new(
            wall.clone(), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb(),
        ).unwrap();
        let pool = PoolAddress::new("cell-a", "pool-a").unwrap();
        let other_pool = PoolAddress::new("cell-a", "pool-b").unwrap();
        let node = |number| NodeId::new(uuid::Uuid::from_u128(number)).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let server = NodeIdentity::obtain(&authority.caller(rtdb_identity::NodeSubject::member(node(1), pool.clone())), authority.trust(), now).await.unwrap();
        let foreign = NodeIdentity::obtain(&authority.caller(rtdb_identity::NodeSubject::member(node(2), other_pool)), authority.trust(), now).await.unwrap();
        let follower = NodeIdentity::obtain(&authority.caller(rtdb_identity::NodeSubject::follower(node(3), pool).unwrap()), authority.trust(), now).await.unwrap();
        let clock = rtdb_effects::system::monotonic();
        let net = Arc::new(rtdb_net::MemoryNetwork::new(clock.clone()));
        let bound = net.bind(NetAddress::ephemeral_memory()).await.unwrap();
        let addr = bound.local_addr().to_string();
        let cancel = CancellationToken::new();
        let task = tokio::spawn(serve(bound, clock, server, wall.clone(), Arc::new(ServiceRefusals(vec![Arc::new(node::ShardProtocol::new(Arc::new(RefusedShardPort)))])), cancel.clone()));

        let other_pool = Dialer::new(net.clone(), foreign, REQUEST_WITHIN, wall.clone()).unwrap();
        let (stream, _) = other_pool.dial_alpn(&addr, ADAPTER_ALPN).await.unwrap();
        let opening = AdapterOpen { proof: rtdb_crypto::ConnectionProof::Anonymous, client_addr: None };
        let Err(refusal) = other_pool.open(stream, &addr, ADAPTER_ALPN, &opening).await else { panic!("Cross-pool adapter open was accepted") };
        assert_eq!(refusal.kind, open_forbidden().kind);

        let follower = Dialer::new(net, follower, REQUEST_WITHIN, wall).unwrap();
        let db_id = DatabaseId::from_log_number(7);
        let Err(refusal) = follower.open_shard(&addr, &Pool::new(follower.identity().scope().pool()), db_id, Some(1)).await else { panic!("Follower opened a writer shard") };
        assert_eq!(refusal.kind, open_forbidden().kind);
        let Err(refusal) = follower.open_shard(&addr, &Pool::new(follower.identity().scope().pool()), db_id, None).await else { panic!("The simulated home is busy") };
        assert_eq!(refusal.kind, Anomaly::overloaded(rtdb_value::error::Overload::Connections, "busy").kind);
        assert!(matches!(follower.request(&addr, &Request::Drain).await.unwrap().0, Answer::Refused(_)));
        cancel.cancel();
        task.await.unwrap().unwrap();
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
        let (stream, _) = good.dial(&addr).await.unwrap();
        assert!(!stream.peer_chain().unwrap().is_empty());
        drop(stream);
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
