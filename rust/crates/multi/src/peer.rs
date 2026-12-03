//! Requests between the cell's processes, over mutually authenticated TLS carrying each process's node certificate (P6).
//!
//! Every message is a request the receiver may refuse (R3). There is no shared secret and no token: a receiver
//! authorizes by the `{node, cell, pool, role}` its peer's certificate names, never by a field the peer chose.
//!
//! One connection carries one request. `Connect` and `Activate` are the ingress preamble (SPEC §5.1, A3 and A4): after
//! an `Accept` the same connection carries the spliced client bytes. `Release` and `Drain` are operator requests to a
//! node, `Act` the control process's lifecycle act on a node of a pool, and `Admin` an operator's request to the
//! control process; each is answered once.

use std::sync::Arc;
use std::time::Duration;

use std::time::SystemTime;

use rtdb_identity::{Certified, NodeIdentity, Role, Scope, Usage, admit_cell};
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::session::Vouched;

/// Any byte stream a splice can run over.
pub trait Transport: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Transport for T {}

/// The largest request or answer frame. Spliced bytes are not framed.
const MAXIMUM_FRAME_BYTES: usize = 64 << 10;
/// How long a peer may take to send its request after the TLS handshake.
const REQUEST_WITHIN: Duration = Duration::from_secs(10);
/// The TLS server name a peer dials. Peers are verified by their certificate's URI SAN, never by DNS name.
const PEER_SERVER_NAME: &str = "rtdb-peer";

pub use rtdb_lineage::Inc;

/// The name the node's catalog attaches an incarnation under, and the key `rank` orders candidates by: its simple hex.
pub fn catalog_name(inc: Inc) -> String { inc.to_string() }

/// Parses a catalog name back into an incarnation.
pub fn parse_inc(text: &str) -> Result<Inc> {
    uuid::Uuid::try_parse(text).map(Inc)
        .map_err(|_| Anomaly::incorrect("rtdb.multi/incarnation", format!("{text} is not an incarnation")))
}

/// The database's journal stream id, as storage's scratch residences and disposal name it.
pub fn stream(inc: Inc) -> rtdb_journal_logkeeper::StreamId { rtdb_journal_logkeeper::StreamId(inc.stream()) }

/// The pool a pool role's certificate names. A cell-wide certificate (`ingress`, `control`) names no pool, so a
/// process that advertises a member record refuses to run under one.
pub fn own_pool(scope: &Scope) -> Result<rtdb_directory::Pool> {
    scope.pool().map(rtdb_directory::Pool::new).ok_or_else(|| {
        Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/cell-wide-certificate", "This process needs a pool certificate, not a cell-wide one")
    })
}

/// The protocol a splice carries after `Accept`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Protocol { Pgwire, FlightSql }

/// What a spliced connection carries, and whom ingress vouches for on it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Splice { pub protocol: Protocol, pub vouched: Option<VouchedWire> }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VouchedWire { pub principal: String, pub read_only: bool }

impl From<&Vouched> for VouchedWire {
    fn from(vouched: &Vouched) -> Self { Self { principal: vouched.principal.clone(), read_only: vouched.read_only } }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    /// A3: serve `inc` if this node holds it. Never activates.
    Connect { inc: Inc, splice: Splice },
    /// A4 to A9: activate `inc` here, then serve it. Without a splice (a due obligation), the answer ends the connection.
    Activate { inc: Inc, splice: Option<Splice> },
    /// Operator: a planned move of `inc` to the node `to` (`Hot{me} → Hot{to}`), or without one a park.
    Release { inc: Inc, to: Option<String> },
    /// A planned move's second half, from the old writer of the same pool once it stopped and fenced its segment:
    /// seal the head to this node and serve. A seal installs only the sealer's own key, so the new writer seals.
    Takeover { inc: Inc },
    /// An adapter handoff's successor claim, from a node of the same pool: the old writer of `inc` withdrew at head
    /// version `handed` and replied `last_writer` and epoch `handed + 1`; seal the head to this node expecting `handed`
    /// (`CellLifecycle::claim_handoff`), and answer as an activation does.
    ClaimHandoff { inc: Inc, handed: u64, last_writer: [u8; 32] },
    /// Operator: drain this node, as `SIGTERM` does.
    Drain,
    /// The control process: one lifecycle act on this node's pool (`cell::wire`).
    Act(crate::cell::wire::Act),
    /// An operator: one admin request to the control process (`control`).
    Admin(crate::control::Request),
    /// A node (vouching for the principal its Flight server authenticated) or an operator: one adapter lifecycle
    /// request to the control process (`lifecycle_api`).
    Lifecycle(crate::lifecycle_api::LifecycleCall),
}

/// A node another process can dial: its id and, when known, its peer address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRef { pub node: String, pub addr: Option<String> }

/// The preamble verdicts: one per ingress action (SPEC §4.3, OD-SP16).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verdict {
    /// Splice. The bytes that follow on this connection are the client's.
    Accept { epoch: u64 },
    /// Try `to`, or, without one, the next candidate.
    Redirect { to: Option<NodeRef> },
    /// Refused before any effect: try the next candidate.
    Overloaded { dim: String },
    /// The log ended, or no longer admits this pool: re-resolve the name, in the pool `rescope` names if given.
    Gone { rescope: Option<String> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Answer {
    Verdict(Verdict),
    Done,
    Acted(crate::cell::wire::Acted),
    Admin(crate::control::Reply),
    /// The lifecycle request's reply (`CreateReply`, ...), its protobuf in hex.
    Lifecycle(String),
    Refused { code: String, message: String },
}

impl Answer {
    pub fn refused(error: &Anomaly) -> Self {
        Self::Refused { code: error.code.to_string(), message: error.message.clone().unwrap_or_default() }
    }
}

/// Which roles may send which requests. Operator tooling runs under a `Control` certificate of the cell, as the
/// control process does.
pub fn admits(peer: &Certified, request: &Request) -> bool {
    match request {
        Request::Connect { .. } => matches!(peer.role, Role::Ingress | Role::Node),
        Request::Activate { .. } => matches!(peer.role, Role::Ingress | Role::Node | Role::Control),
        Request::Takeover { .. } | Request::ClaimHandoff { .. } => matches!(peer.role, Role::Node),
        Request::Release { .. } | Request::Drain | Request::Act(_) | Request::Admin(_) => matches!(peer.role, Role::Control),
        Request::Lifecycle(_) => matches!(peer.role, Role::Node | Role::Control),
    }
}

pub async fn write_frame<T: Serialize>(stream: &mut (impl AsyncWrite + Unpin), value: &T) -> Result<()> {
    let body = serde_json::to_vec(value).map_err(|error| Anomaly::fault("rtdb.multi/peer-encode", error.to_string()))?;
    if body.len() > MAXIMUM_FRAME_BYTES { return Err(Anomaly::fault("rtdb.multi/peer-frame", "A peer frame is too large")); }
    stream.write_all(&(body.len() as u32).to_be_bytes()).await.map_err(io)?;
    stream.write_all(&body).await.map_err(io)?;
    stream.flush().await.map_err(io)
}

pub async fn read_frame<T: for<'de> Deserialize<'de>>(stream: &mut (impl AsyncRead + Unpin)) -> Result<T> {
    let length = stream.read_u32().await.map_err(io)? as usize;
    if length > MAXIMUM_FRAME_BYTES { return Err(Anomaly::incorrect("rtdb.multi/peer-frame", "A peer frame is too large")); }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.map_err(io)?;
    serde_json::from_slice(&body).map_err(|error| Anomaly::incorrect("rtdb.multi/peer-decode", error.to_string()))
}

/// Dials peers with this process's certificate.
#[derive(Clone)]
pub struct Dialer {
    connector: TlsConnector,
    identity: NodeIdentity,
    timeout: Duration,
}

pub type PeerStream = tokio_rustls::client::TlsStream<TcpStream>;

impl Dialer {
    /// Peers outside this process's cell fail the handshake.
    pub fn new(identity: NodeIdentity, timeout: Duration) -> Result<Self> {
        let config = identity.client_config(admit_cell(identity.scope().cell))?;
        Ok(Self { connector: TlsConnector::from(config), identity, timeout })
    }

    pub fn identity(&self) -> &NodeIdentity { &self.identity }

    /// A verified channel to `addr`, and the identity its certificate names.
    pub async fn dial(&self, addr: &str) -> Result<(PeerStream, Certified)> {
        tokio::time::timeout(self.timeout, async {
            let tcp = TcpStream::connect(addr).await.map_err(io)?;
            let _ = tcp.set_nodelay(true);
            let name = ServerName::try_from(PEER_SERVER_NAME).expect("a valid server name");
            let stream = self.connector.connect(name, tcp).await.map_err(io)?;
            let chain = stream.get_ref().1.peer_certificates().ok_or_else(unauthenticated)?.to_vec();
            let peer = self.identity.peer(&chain, SystemTime::now(), Usage::Server)?;
            if peer.scope.cell != self.identity.scope().cell { return Err(unauthenticated()); }
            Ok((stream, peer))
        }).await.map_err(|_| unreachable(addr))?
    }

    /// Sends one request and reads its answer, leaving the connection open for a splice.
    pub async fn request(&self, addr: &str, request: &Request) -> Result<(Answer, PeerStream, Certified)> {
        let (mut stream, peer) = self.dial(addr).await?;
        write_frame(&mut stream, request).await?;
        let answer = tokio::time::timeout(REQUEST_WITHIN.max(self.timeout), read_frame(&mut stream)).await
            .map_err(|_| unreachable(addr))??;
        Ok((answer, stream, peer))
    }
}

/// What a process does with one verified request. A handler that answers `Accept` owns the stream afterwards.
#[async_trait::async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, peer: Certified, request: Request, stream: Box<dyn Transport>);
}

/// Accepts peers until cancelled. Every connection is mutually authenticated and checked against the cell.
pub async fn serve(listener: TcpListener, identity: NodeIdentity, handler: Arc<dyn Handler>, cancellation: CancellationToken) -> Result<()> {
    let acceptor = TlsAcceptor::from(identity.server_config(admit_cell(identity.scope().cell))?);
    let tasks = TaskTracker::new();
    loop {
        let (tcp, _) = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            accepted = listener.accept() => match accepted { Ok(accepted) => accepted, Err(_) => continue },
        };
        let _ = tcp.set_nodelay(true);
        let acceptor = acceptor.clone();
        let identity = identity.clone();
        let handler = Arc::clone(&handler);
        let cancellation = cancellation.child_token();
        tasks.spawn(async move {
            let accepted = async {
                let mut stream = tokio::time::timeout(REQUEST_WITHIN, acceptor.accept(tcp)).await.map_err(|_| unauthenticated())?.map_err(io)?;
                let chain = stream.get_ref().1.peer_certificates().ok_or_else(unauthenticated)?.to_vec();
                let peer = identity.peer(&chain, SystemTime::now(), Usage::Client)?;
                if peer.scope.cell != identity.scope().cell { return Err(unauthenticated()); }
                let request: Request = tokio::time::timeout(REQUEST_WITHIN, read_frame(&mut stream)).await.map_err(|_| unauthenticated())??;
                if !admits(&peer, &request) {
                    let refusal = Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/peer-role", "This peer's role may not send this request");
                    write_frame(&mut stream, &Answer::refused(&refusal)).await?;
                    return Ok(None);
                }
                Ok::<_, Anomaly>(Some((peer, request, stream)))
            };
            if let Ok(Some((peer, request, stream))) = accepted.await {
                let boxed: Box<dyn Transport> = Box::new(stream);
                cancellation.run_until_cancelled(handler.handle(peer, request, boxed)).await;
            }
        });
    }
    tasks.close();
    tasks.wait().await;
    Ok(())
}

pub fn unauthenticated() -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/peer-identity", "The peer presented no certificate of this cell")
}

pub fn unreachable(addr: &str) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/peer-unreachable", format!("{addr} is unreachable"))
}

pub(crate) fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/peer-io", error.to_string()) }
