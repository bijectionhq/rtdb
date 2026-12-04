//! The node's end of the peer protocol: operator requests, the control process's lifecycle acts, and a planned
//! move's or an adapter handoff's seal from another node of the pool. Clients never come this way: they reach the
//! node's client front (`front`) through the edge.

use std::sync::Arc;

use rtdb_store::directory::{Pool, Registers};
use rtdb_identity::Clock as _;
use rtdb_store::directory::registers::member::MemberRole;
use rtdb_identity::Certified;
use logkeeper_contract::{HeadVersion, KeyDigest};
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use rtdb_cell::edge::writer_digest;
use rtdb_cell::lifecycle::CellLifecycle;
use rtdb_cell::peer::{self, Answer, Handler, Request, Transport, Verdict};
use rtdb_types::lineage::LineageDbId;

/// What the node's end of the peer protocol asks of the node: its pool's handovers, its drain and the cell's acts.
#[async_trait::async_trait]
pub trait NodeActs: Send + Sync {
    /// The pool whose nodes may hand this node a database.
    fn pool(&self) -> &Pool;
    /// The cell lifecycle the control process's acts run on.
    fn cell(&self) -> &Arc<CellLifecycle>;
    /// A planned move of `db_id` to the node `to`, or without one a park.
    async fn hand_off(&self, db_id: LineageDbId, to: Option<String>) -> Result<()>;
    /// A planned move's second half: seal the head to this node and serve.
    async fn take_over(&self, db_id: LineageDbId) -> Result<Verdict>;
    /// An adapter handoff's successor seal, expecting head version `handed`.
    async fn seal_handoff(&self, db_id: LineageDbId, handed: HeadVersion, last_writer: KeyDigest) -> Result<Verdict>;
    /// Moves every database away, as `SIGTERM` does.
    async fn drain(&self) -> Result<()>;
}

pub struct NodeHandler {
    pub clock: &'static dyn rtdb_types::HostClock,
    pub node: Arc<dyn NodeActs>,
    /// The pool's member registers, where a peer handing a database over must be an unexpired node member.
    pub registers: Registers,
}

impl NodeHandler {
    /// Whether `peer` is a node of this pool: its certificate names the pool (`peer::admits`), and an unexpired node
    /// member record of the pool advertises its key.
    async fn pool_node(&self, peer: &Certified) -> bool {
        if peer.scope.pool() != self.node.pool().as_str() { return false; }
        let digest = writer_digest(peer.key);
        let now = self.clock.unix_millis();
        self.registers.members().members(self.node.pool()).await.is_ok_and(|members| members.iter().any(|(_, record)| {
            record.role == MemberRole::Node && record.key_digest == digest && record.expires_at > now
        }))
    }
}

#[async_trait::async_trait]
impl Handler for NodeHandler {
    async fn handle(&self, peer: Certified, request: Request, mut stream: Box<dyn Transport>) {
        let answer = match request {
            Request::Move { db_id, to } => done(self.node.hand_off(db_id, to).await),
            // Only a node of this pool hands a database over; the activation itself re-reads the head.
            Request::Takeover { db_id } if self.pool_node(&peer).await => {
                match self.node.take_over(db_id).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Takeover { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a node of this pool hands a database over",
            )),
            // As a takeover: only a node of this pool seals over a handoff here; the seal itself re-reads the head.
            Request::SealHandoff { db_id, handed, last_writer } if self.pool_node(&peer).await => {
                let (handed, last_writer) = (HeadVersion(handed), last_writer);
                match self.node.seal_handoff(db_id, handed, last_writer).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::SealHandoff { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a node of this pool seals over a handoff",
            )),
            Request::Drain => {
                let node = Arc::clone(&self.node);
                tokio::spawn(async move { let _ = node.drain().await; });
                Answer::Done
            }
            // The act runs on this node's own pool; a request for another pool's database answers `Elsewhere`.
            Request::Act(act) => match rtdb_cell::wire::run(self.node.cell(), act).await {
                Ok(acted) => Answer::Acted(acted),
                Err(error) => Answer::refused(&error),
            },
            Request::Admin(_) | Request::Lifecycle(_) => Answer::refused(&Anomaly::new(
                AnomalyCategory::Unsupported, "rtdb.multi/not-control", "Admin and lifecycle requests go to the control process, not a node",
            )),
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
