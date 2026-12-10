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
use tokio::io::{AsyncRead, AsyncWrite};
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
    async fn resolve_family_member(
        &self, member: DatabaseId, issuer: DatabaseId, position: u64,
    ) -> Result<()>;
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
            Request::ResolveFamily { member, issuer, position } => done(self.node.resolve_family_member(member, issuer, position).await),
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
            Request::Admin(_) | Request::DisposeRegisters { .. } | Request::RetirePool { .. }
            | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } => {
                Answer::refused(&Anomaly::from_code(crate::errors::NOT_CONTROL, "This request goes to a control process"))
            }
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

/// A relayed read's stream, holding its [`RelayPermit`] for as long as the Flight server serves it.
struct Permitted {
    stream: Box<dyn Transport>,
    _permit: RelayPermit,
}

impl AsyncRead for Permitted {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Permitted {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool { self.stream.is_write_vectored() }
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
            // Only a current node of this pool relays a read here, under its client's own credentials, and only while
            // the follower admits: a draining one refuses, and the node relays to the next follower or reads itself.
            Request::Adapter { proof, client_addr } => {
                if self.pool_nodes.admits_pool_node(&peer).await && let Some(flight) = &self.flight {
                    let Some(permit) = self.relays.admit() else {
                        let refusal = Anomaly::from_code(crate::errors::FOLLOWER_DRAINING, "This read follower is draining; relay the read to another");
                        let _ = peer::write_frame(&mut stream, &Answer::refused(&refusal)).await;
                        return;
                    };
                    if peer::write_frame(&mut stream, &Answer::AdapterReady).await.is_ok() {
                        let _ = flight.peer(Box::new(Permitted { stream, _permit: permit }), proof, client_addr);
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
            | Request::Act(_) | Request::Read(_) | Request::ShardPort { .. } | Request::ResolveFamily { .. } => {
                Answer::refused(&Anomaly::from_code(crate::errors::FOLLOWER_READS, "A read follower writes, holds and moves no database"))
            }
            Request::Admin(_) | Request::DisposeRegisters { .. } | Request::RetirePool { .. }
            | Request::ClaimRoute { .. } | Request::SucceedRoute { .. } => {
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

    async fn resolve_family_member(
        &self, member: DatabaseId, issuer: DatabaseId, position: u64,
    ) -> Result<()> {
        rtdb_cell::agent::Agent::resolve_family_member(self, member, issuer, position).await
    }

    async fn drain(&self) { self.mover().drain().await; }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pending<F: Future>(future: &mut std::pin::Pin<Box<F>>) -> bool {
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
        let permitted = Permitted { stream: Box::new(near), _permit: relays.admit().unwrap() };
        relays.close();
        assert_eq!(relays.admission(), RelayAdmission::Draining { in_flight: 1 });
        drop(permitted);
        assert_eq!(relays.admission(), RelayAdmission::Draining { in_flight: 0 });
    }
}
