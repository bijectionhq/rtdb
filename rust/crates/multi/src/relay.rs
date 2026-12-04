//! The node's end of the peer protocol: operator requests, the control process's lifecycle acts, and a planned
//! move's or an adapter handoff's seal from another node of the pool. Clients never come this way: they reach the
//! node's client front (`front`) through the edge.

use std::sync::Arc;

use rtdb_directory::{MemberRole, Registers, now_ms};
use rtdb_identity::Certified;
use rtdb_logkeeper::log::WriterKey;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::agent::Agent;
use crate::cell::edge::writer_digest;
use crate::peer::{self, Answer, Handler, Request, Transport};

pub struct NodeHandler {
    pub agent: Arc<Agent>,
    /// The pool's member registers, where a peer handing a database over must be an unexpired node member.
    pub registers: Registers,
}

impl NodeHandler {
    /// Whether `peer` is a node of this pool: its certificate names the pool (`peer::admits`), and an unexpired node
    /// member record of the pool advertises its key.
    async fn pool_node(&self, peer: &Certified) -> bool {
        if peer.scope.pool() != self.agent.pool().as_str() { return false; }
        let digest = writer_digest(WriterKey(peer.key));
        let now = now_ms();
        self.registers.members(self.agent.pool()).await.is_ok_and(|members| members.iter().any(|(_, record)| {
            record.role == MemberRole::Node && record.key_digest == digest && record.expires_at > now
        }))
    }
}

#[async_trait::async_trait]
impl Handler for NodeHandler {
    async fn handle(&self, peer: Certified, request: Request, mut stream: Box<dyn Transport>) {
        let answer = match request {
            Request::Release { db_id, to } => done(self.agent.release(db_id, to).await),
            // Only a node of this pool hands a database over; the activation itself re-reads the head.
            Request::Takeover { db_id } if self.pool_node(&peer).await => {
                match self.agent.take_over(db_id).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Takeover { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a node of this pool hands a database over",
            )),
            // As a takeover: only a node of this pool seals over a handoff here; the seal itself re-reads the head.
            Request::SealHandoff { db_id, handed, last_writer } if self.pool_node(&peer).await => {
                let (handed, last_writer) = (rtdb_logkeeper::log::HeadVersion(handed), rtdb_logkeeper::log::WriterKey(last_writer));
                match self.agent.seal_handoff(db_id, handed, last_writer).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::SealHandoff { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a node of this pool seals over a handoff",
            )),
            Request::Drain => {
                let agent = Arc::clone(&self.agent);
                tokio::spawn(async move { let _ = agent.drain().await; });
                Answer::Done
            }
            // The act runs on this node's own pool; a request for another pool's database answers `Elsewhere`.
            Request::Act(act) => match crate::cell::wire::run(self.agent.cell(), act).await {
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
