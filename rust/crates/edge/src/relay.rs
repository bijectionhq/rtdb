//! The node's end of the peer protocol: operator requests, the control process's lifecycle acts, and a planned
//! move's or an adapter handoff's seal from another node of the pool. Clients never come this way: they reach the
//! node's client front (`front`) through the edge.

use std::sync::Arc;

use crate::front::FlightIngress;

use rtdb_identity::Certified;
use logkeeper_contract::{HeadVersion, KeyDigest};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use rtdb_cell::lifecycle::CellLifecycle;
use rtdb_cell::peer::{self, Answer, Handler, Request, Transport, Verdict};
use rtdb_value::lineage::LineageDbId;

/// What the node's end of the peer protocol asks of the node: its pool's handovers, its drain and the cell's acts.
#[async_trait::async_trait]
pub trait NodeActs: Send + Sync {
    /// The cell lifecycle the control process's acts run on.
    fn cell(&self) -> &Arc<CellLifecycle>;
    async fn move_to(&self, db_id: LineageDbId, to: &str) -> Result<()>;
    async fn park(&self, db_id: LineageDbId) -> Result<()>;
    /// A planned move's second half: seal the head to this node and serve.
    async fn take_over(&self, db_id: LineageDbId) -> Result<Verdict>;
    /// An adapter handoff's successor seal, expecting head version `handed`.
    async fn seal_handoff(&self, db_id: LineageDbId, handed: HeadVersion, last_writer: KeyDigest) -> Result<Verdict>;
    /// Moves every database away, as `SIGTERM` does.
    async fn drain(&self);
}

pub struct NodeHandler {
    pub node: Arc<dyn NodeActs>,
    pub flight: Option<Arc<dyn FlightIngress>>,
    pub feed_notices: Option<Arc<rtdb_cell::feed_notices::PeerNotices>>,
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
            Request::Takeover { db_id } if self.node.cell().admits_pool_node(&peer).await => {
                match self.node.take_over(db_id).await {
                    Ok(verdict) => Answer::Verdict(verdict),
                    Err(error) => Answer::refused(&error),
                }
            }
            Request::Takeover { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a node of this pool hands a database over",
            )),
            // As a takeover: only a node of this pool seals over a handoff here; the seal itself re-reads the head.
            Request::SealHandoff { db_id, handed, last_writer } if self.node.cell().admits_pool_node(&peer).await => {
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
                tokio::spawn(async move { node.drain().await; });
                Answer::Done
            }
            // The act runs on this node's own pool; a request for another pool's database answers `Elsewhere`.
            Request::Act(act) if peer.scope.is_control() || self.node.cell().admits_pool_node(&peer).await => match rtdb_cell::wire::run(self.node.cell(), act).await {
                Ok(acted) => Answer::Acted(acted),
                Err(error) => Answer::refused(&error),
            },
            Request::Adapter { client_certificate, client_addr } => {
                if self.node.cell().admits_pool_node(&peer).await && let Some(flight) = &self.flight {
                    if peer::write_frame(&mut stream, &Answer::AdapterReady).await.is_ok() {
                        let _ = flight.peer(stream, client_certificate, client_addr);
                    }
                    return;
                }
                Answer::refused(&Anomaly::new(
                    AnomalyCategory::Unavailable, "rtdb.multi/adapter-relay", "This member cannot relay Flight",
                ))
            }
            Request::WatchFeedInterval { interval, parent } => {
                if let Some(notices) = &self.feed_notices {
                    notices.watch_interval(&peer, interval, parent, stream).await;
                    return;
                }
                no_feed_notifier()
            }
            Request::WakeFeedInterval { interval, notice, confirmed } => self.feed_notices.as_ref()
                .map_or_else(no_feed_notifier, |notices| notices.wake_interval(&peer, interval, notice, confirmed)),
            Request::RenewFeedSplit { parent, split, hot } => self.feed_notices.as_ref()
                .map_or_else(no_feed_notifier, |notices| notices.renew_split(&peer, parent, split, hot)),
            Request::TimerChanged { key, armed } => {
                let cell = self.node.cell();
                done(cell.registers().receive_timer_notice(cell.pool(), &key, armed))
            }
            Request::RootsRotated { version, .. } => {
                (self.roots_rotated)(version);
                Answer::Done
            }
            Request::Act(_) => Answer::refused(&Anomaly::new(
                AnomalyCategory::Forbidden, "rtdb.multi/takeover-pool", "Only a current node of this pool can follow a lifecycle redirect",
            )),
            Request::Admin(_) | Request::DisposeRegisters { .. } | Request::ReadFootprintRoot { .. } => Answer::refused(&Anomaly::new(
                AnomalyCategory::Unsupported, "rtdb.multi/not-control", "This request goes to a control process",
            )),
        };
        let _ = peer::write_frame(&mut stream, &answer).await;
    }
}

fn no_feed_notifier() -> Answer {
    Answer::refused(&Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/feed-notifier", "This member has no feed notifier"))
}

fn done(result: Result<()>) -> Answer {
    match result {
        Ok(()) => Answer::Done,
        Err(error) => Answer::refused(&error),
    }
}

#[async_trait::async_trait]
impl NodeActs for rtdb_cell::agent::Agent {
    fn cell(&self) -> &Arc<CellLifecycle> { rtdb_cell::agent::Agent::cell(self) }
    async fn move_to(&self, db_id: LineageDbId, to: &str) -> Result<()> { self.mover().move_to(db_id, to).await }
    async fn park(&self, db_id: LineageDbId) -> Result<()> { self.residency().park(db_id).await }
    async fn take_over(&self, db_id: LineageDbId) -> Result<Verdict> { self.residency().wake(db_id, rtdb_cell::agent::residency::WakeKind::Takeover).await }

    async fn seal_handoff(&self, db_id: LineageDbId, handed: HeadVersion, last_writer: KeyDigest) -> Result<Verdict> {
        self.residency().seal_handoff(db_id, handed, last_writer).await
    }

    async fn drain(&self) { self.mover().drain().await; }
}
