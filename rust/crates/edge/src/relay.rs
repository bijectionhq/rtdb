//! The node's end of the peer protocol: operator requests, the control process's lifecycle acts, and a planned
//! move's or an adapter handoff's seal from another node of the pool. Clients never come this way: they reach the
//! node's client front (`front`) through the edge.

use std::sync::Arc;

use crate::front::FlightIngress;

use rtdb_identity::Certified;
use logkeeper_contract::{HeadVersion, KeyDigest};
use rtdb_value::error::{Anomaly, Result};

use rtdb_cell::lifecycle::acts::LifecycleActs;
use rtdb_cell::peer::{self, Answer, Handler, Request, Transport, Verdict};
use rtdb_value::coord::DatabaseId;

/// What the node's end of the peer protocol asks of the node: its pool's handovers, its drain and the cell's acts.
#[async_trait::async_trait]
pub trait NodeActs: Send + Sync {
    /// The lifecycle acts the control process's desk dispatches to this node.
    fn acts(&self) -> &Arc<LifecycleActs>;
    /// Whether `peer` is a current node of this pool.
    async fn admits_pool_node(&self, peer: &Certified) -> bool;
    async fn move_to(&self, db_id: DatabaseId, to: &str) -> Result<()>;
    async fn park(&self, db_id: DatabaseId) -> Result<()>;
    /// A planned move's second half: seal the head to this node and serve.
    async fn take_over(&self, db_id: DatabaseId) -> Result<Verdict>;
    /// An adapter handoff's successor seal, expecting head version `handed`.
    async fn seal_handoff(&self, db_id: DatabaseId, handed: HeadVersion, last_writer: KeyDigest) -> Result<Verdict>;
    /// Moves every database away, as `SIGTERM` does.
    async fn drain(&self);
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
    async fn serve(self: Box<Self>, stream: Box<dyn Transport>);
}

pub struct NodeHandler {
    pub node: Arc<dyn NodeActs>,
    /// The shard peer front; `None` where the node serves no database of more than one shard (N = 1 holds none).
    pub shard_ports: Option<Arc<dyn ShardPorts>>,
    pub flight: Option<Arc<dyn FlightIngress>>,
    pub roots_rotated: Arc<dyn Fn(u64) + Send + Sync>,
    pub membership: Arc<rtdb_cell::membership::Membership>,
}

#[async_trait::async_trait]
impl Handler for NodeHandler {
    fn pool_membership(&self) -> Option<&rtdb_cell::membership::Membership> { Some(&self.membership) }

    async fn handle(&self, peer: Certified, request: Request, mut stream: Box<dyn Transport>) {
        let answer = match request {
            Request::Move { db_id, to: Some(to) } => done(self.node.move_to(db_id, &to).await),
            Request::Move { db_id, to: None } => done(self.node.park(db_id).await),
            // Only a node of this pool hands a database over; the activation itself re-reads the head.
            Request::Takeover { db_id } if self.node.admits_pool_node(&peer).await => {
                match self.node.take_over(db_id).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Takeover { .. } => Answer::refused(&Anomaly::from_code(crate::errors::TAKEOVER_POOL, "Only a node of this pool hands a database over")),
            // As a takeover: only a node of this pool seals over a handoff here; the seal itself re-reads the head.
            Request::SealHandoff { db_id, handed, last_writer } if self.node.admits_pool_node(&peer).await => {
                let (handed, last_writer) = (HeadVersion(handed), last_writer);
                match self.node.seal_handoff(db_id, handed, last_writer).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::SealHandoff { .. } => Answer::refused(&Anomaly::from_code(crate::errors::TAKEOVER_POOL, "Only a node of this pool seals over a handoff")),
            Request::Drain => {
                let node = Arc::clone(&self.node);
                tokio::spawn(async move { node.drain().await; });
                Answer::Done
            }
            // Control dispatches any act or read; a same-pool node forwards only pool-hosted acts and reads.
            Request::Act(act) if peer.scope.is_control() || (self.node.admits_pool_node(&peer).await && act.follows_pool_writer()) => {
                match self.node.acts().act(act).await {
                    Ok(outcome) => Answer::Acted(outcome),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Read(read) if peer.scope.is_control() || self.node.admits_pool_node(&peer).await => {
                match self.node.acts().read(read).await {
                    Ok(answer) => Answer::Read(answer),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Adapter { proof, client_addr } => {
                if self.node.admits_pool_node(&peer).await && let Some(flight) = &self.flight {
                    if peer::write_frame(&mut stream, &Answer::AdapterReady).await.is_ok() {
                        let _ = flight.peer(stream, proof, client_addr);
                    }
                    return;
                }
                Answer::refused(&Anomaly::from_code(crate::errors::ADAPTER_RELAY, "This member cannot relay Flight"))
            }
            Request::ShardPort { db_id, shard } => {
                let Some(ports) = &self.shard_ports else {
                    let refusal = Answer::refused(&Anomaly::from_code(crate::errors::SHARD_PORT, "This node holds no home of a sharded database"));
                    let _ = peer::write_frame(&mut stream, &refusal).await;
                    return;
                };
                match ports.admit(&peer, db_id, shard).await {
                    Ok(session) => {
                        if peer::write_frame(&mut stream, &Answer::ShardPortReady).await.is_ok() {
                            session.serve(stream).await;
                        }
                        return;
                    }
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::RootsRotated { version, .. } => {
                (self.roots_rotated)(version);
                Answer::Done
            }
            Request::Act(_) | Request::Read(_) => Answer::refused(&Anomaly::from_code(crate::errors::CONTROL_ONLY, "Only the control process dispatches lifecycle acts and reads")),
            Request::Admin(_) | Request::DisposeRegisters { .. } => Answer::refused(&Anomaly::from_code(crate::errors::NOT_CONTROL, "This request goes to a control process")),
        };
        let _ = peer::write_frame(&mut stream, &answer).await;
    }
}

/// A read follower's end of the peer protocol: its pool's nodes relay reads to it over the adapter exchange, and the
/// control process announces grant-root rotations. It writes, holds and moves no database, so it refuses every
/// request only a writing node or the control process answers.
pub struct FollowerHandler {
    /// Admits the follower's pool's current nodes.
    pub pool_nodes: Arc<dyn PoolNodes>,
    pub flight: Option<Arc<dyn FlightIngress>>,
    pub roots_rotated: Arc<dyn Fn(u64) + Send + Sync>,
}

/// Whether a peer is a current node of the follower's pool, by its member record.
#[async_trait::async_trait]
pub trait PoolNodes: Send + Sync {
    async fn admits_pool_node(&self, peer: &Certified) -> bool;
}

#[async_trait::async_trait]
impl Handler for FollowerHandler {
    async fn handle(&self, peer: Certified, request: Request, mut stream: Box<dyn Transport>) {
        let answer = match request {
            // Only a current node of this pool relays a read here, under its client's own credentials.
            Request::Adapter { proof, client_addr } => {
                if self.pool_nodes.admits_pool_node(&peer).await && let Some(flight) = &self.flight {
                    if peer::write_frame(&mut stream, &Answer::AdapterReady).await.is_ok() {
                        let _ = flight.peer(stream, proof, client_addr);
                    }
                    return;
                }
                Answer::refused(&Anomaly::from_code(crate::errors::ADAPTER_RELAY, "Only a node of this pool relays a read to its follower"))
            }
            Request::RootsRotated { version, .. } => {
                (self.roots_rotated)(version);
                Answer::Done
            }
            Request::Move { .. } | Request::Takeover { .. } | Request::SealHandoff { .. } | Request::Drain
            | Request::Act(_) | Request::Read(_) | Request::ShardPort { .. } => {
                Answer::refused(&Anomaly::from_code(crate::errors::FOLLOWER_READS, "A read follower writes, holds and moves no database"))
            }
            Request::Admin(_) | Request::DisposeRegisters { .. } => {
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

#[async_trait::async_trait]
impl NodeActs for rtdb_cell::agent::Agent {
    fn acts(&self) -> &Arc<LifecycleActs> { rtdb_cell::agent::Agent::acts(self) }
    async fn admits_pool_node(&self, peer: &Certified) -> bool { rtdb_cell::agent::Agent::admits_pool_node(self, peer).await }
    async fn move_to(&self, db_id: DatabaseId, to: &str) -> Result<()> { self.mover().move_to(db_id, to).await }
    async fn park(&self, db_id: DatabaseId) -> Result<()> { self.residency().park(db_id).await }
    async fn take_over(&self, db_id: DatabaseId) -> Result<Verdict> { self.residency().wake(db_id, rtdb_cell::agent::residency::WakeKind::Takeover).await }

    async fn seal_handoff(&self, db_id: DatabaseId, handed: HeadVersion, last_writer: KeyDigest) -> Result<Verdict> {
        self.residency().seal_handoff(db_id, handed, last_writer).await
    }

    async fn drain(&self) { self.mover().drain().await; }
}
