use std::{cmp::Reverse, net::SocketAddr, sync::Arc, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_store::register::Db;
use {rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}}, rtdb_effects::WallClock};
use tokio_util::sync::CancellationToken;

use crate::{decide::{Outcome, Place}, peer::{self, Answer, Dialer, NodeRef, Request, Verdict}};

use super::{NodePresence, residency::{InUse, Residency, WakeKind, not_held}};

const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);
/// How long a read waits for a follower to accept its relay before it tries the next one.
const FOLLOWER_DIAL_WITHIN: Duration = Duration::from_secs(2);
/// How many of a database's placed followers a read tries before this node serves it itself.
const FOLLOWER_TRIES: usize = 2;

pub enum AdapterOrigin {
    Client { proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr> },
    Relay,
}

pub enum AdapterWriter {
    Local { catalog: String, hold: InUse },
    Peer(rtdb_net::NetStream),
}

pub struct Mover {
    wall: Arc<dyn WallClock>,
    residency: Arc<Residency>,
    presence: Arc<NodePresence>,
    dialer: Dialer,
    /// Dials the followers reads are relayed to.
    followers: Dialer,
    pace: Duration,
    exit: CancellationToken,
}

impl Mover {
    pub(super) fn new(
        network: Arc<dyn rtdb_net::Network>, identity: NodeIdentity, wall: Arc<dyn WallClock>, residency: Arc<Residency>,
        presence: Arc<NodePresence>, drain_per_second: u32, exit: CancellationToken,
    ) -> Result<Self> {
        Ok(Self {
            residency, presence, exit,
            followers: Dialer::new(network.clone(), identity.clone(), FOLLOWER_DIAL_WITHIN, Arc::clone(&wall))?,
            dialer: Dialer::new(network, identity, TAKEOVER_WITHIN, Arc::clone(&wall))?,
            wall,
            pace: Duration::from_secs(1) / drain_per_second.max(1),
        })
    }

    /// The node that writes `db_id` now, if another node does and it advertises an address: where a shard writer of its
    /// database dials home (SHARD-v2 R4). `None` where no node holds it; the dial is asked again, never routed to wake it.
    pub async fn home_route(&self, db_id: DatabaseId) -> Result<Option<NodeRef>> {
        let Some(writer) = self.residency.remote_writer(Db(db_id.uuid())).await? else { return Ok(None) };
        Ok(self.presence.node_of(writer).await)
    }

    pub async fn adapter_writer(
        &self, db_id: DatabaseId, origin: AdapterOrigin, wake: Option<WakeKind>,
    ) -> Result<AdapterWriter> {
        let unavailable = || match wake {
            Some(_) => not_held(),
            None => rtdb_writer::adapter_submit::not_seat(),
        };
        let local = || Ok::<_, Anomaly>(self.residency.use_holding_for(db_id, wake.unwrap_or(WakeKind::Demand))?.map(|hold| AdapterWriter::Local {
            catalog: peer::catalog_name(db_id),
            hold,
        }));
        if let Some(target) = local()? { return Ok(target); }
        let AdapterOrigin::Client { proof, remote } = origin else { return Err(unavailable()); };
        let (verdict, hold) = if let Some(writer) = self.residency.remote_writer(Db(db_id.uuid())).await?
            && let Some(to) = self.presence.node_of(writer).await
        {
            (Verdict::Redirect { to: Some(to) }, None)
        } else if let Some(wake) = wake {
            self.residency.wake(db_id, wake).await?
        } else {
            return Err(unavailable());
        };
        match verdict {
            Verdict::Accept { .. } => Ok(AdapterWriter::Local {
                catalog: peer::catalog_name(db_id),
                hold: hold.ok_or_else(unavailable)?,
            }),
            Verdict::Redirect { to: Some(NodeRef { node, addr: Some(addr) }) } => {
                let stream = self.dialer.open_adapter(&addr, &node, rtdb_identity::PoolRole::Member, proof, remote).await?;
                Ok(AdapterWriter::Peer(stream))
            }
            Verdict::Gone => Err(Anomaly::gone("The database no longer serves in this pool")),
            Verdict::Moved { pool, route_generation } => Err(Anomaly::moved(pool.as_str(), route_generation.0)),
            _ => Err(unavailable()),
        }
    }

    /// The peer relay to a follower the pool places `db_id`'s reads on, best placed first: a live, undrained follower
    /// of this pool, certified as a follower, that accepts the relay. `None` when the pool's view names no follower or none accepts; this node
    /// then serves the read from its own followed handle.
    pub async fn read_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
    ) -> Option<rtdb_net::NetStream> {
        self.dial_read_follower(db_id, proof, remote, FOLLOWER_TRIES, 0).await
    }

    /// Rotates traffic within the demand-sized rendezvous prefix for a certified read.
    pub async fn certified_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
        width: std::num::NonZeroU32, ticket: u64,
    ) -> Result<rtdb_net::NetStream> {
        self.dial_read_follower(db_id, proof, remote, width.get() as usize, ticket).await
            .ok_or_else(|| Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "No placed follower accepted the certified read"))
    }

    async fn dial_read_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
        width: usize, ticket: u64,
    ) -> Option<rtdb_net::NetStream> {
        let view = self.presence.membership().pool(self.residency.seats().pool())?;
        let now = crate::wall_millis(self.wall.as_ref());
        let mut placed = view.followers(&Db(db_id.uuid()).to_string(), now, None);
        placed.truncate(width);
        if !placed.is_empty() {
            let first = (ticket % placed.len() as u64) as usize;
            placed.rotate_left(first);
        }
        for candidate in placed {
            let follower = candidate.key.node.as_str();
            match self.followers.open_adapter(candidate.record.addr(), follower, rtdb_identity::PoolRole::Follower, proof, remote).await {
                Ok(stream) => return Some(stream),
                Err(error) => tracing::warn!(%db_id, follower, code = %error.code.name, "A follower did not accept a relayed read"),
            }
        }
        None
    }

    pub async fn move_to(&self, db_id: DatabaseId, node: &str) -> Result<()> {
        let (key, addr) = self.presence.member_named(node).await.ok_or_else(|| {
            Anomaly::from_code(crate::errors::MOVE_TO, format!("{node} advertises no member record"))
        })?;
        self.hand_over(db_id, key, &addr).await
    }

    pub(crate) async fn prune_history_here(&self, db: Db, parked: bool) -> Result<()> {
        self.residency.prune_history(db, parked).await
    }

    pub(crate) async fn maintain(&self, db: Db, work: &crate::due_runner::MaintenanceWork) -> Result<crate::due_runner::FireOutcome> {
        use crate::due_runner::{FireOutcome, MaintenanceWork};

        let database = DatabaseId::from(db.0);
        let (verdict, hold) = self.residency.maintenance_seat(database).await?;
        let owed = match (verdict, hold) {
            (Verdict::Accept { .. }, Some(hold)) => self.residency.maintain_held(hold, work, self).await?,
            (Verdict::Redirect { to: Some(NodeRef { addr: Some(addr), .. }) }, None) => {
                match self.dialer.request(&addr, &Request::Maintain { db, work: work.clone() }).await?.0 {
                    Answer::Maintenance { owed } => owed,
                    Answer::Refused(error) => return Err(error),
                    _ => return Err(not_held()),
                }
            }
            _ => return Ok(FireOutcome::Rerouted),
        };
        if !owed { return Ok(FireOutcome::Done); }
        if matches!(work, MaintenanceWork::ExpireIndex(_)) { return Ok(FireOutcome::NotYet); }
        let now = crate::wall_millis(self.wall.as_ref());
        let delay = i64::try_from(self.residency.maintenance_retry().as_millis()).unwrap_or(i64::MAX);
        Ok(FireOutcome::Later { at: now.saturating_add(delay) })
    }

    pub(crate) async fn scope_job_at_home(
        &self, db: Db, due: &crate::due::ScopeJobDue,
    ) -> Result<crate::due_runner::node_executor::ScopeJobLeft> {
        use crate::due_runner::node_executor::ScopeJobLeft;
        let Some(writer) = self.residency.remote_writer(db).await? else { return Ok(ScopeJobLeft::Elsewhere) };
        let Some(NodeRef { node, addr: Some(addr) }) = self.presence.node_of(writer).await else { return Ok(ScopeJobLeft::Elsewhere) };
        let member = rtdb_store::register::NodeId::new(node);
        let pool = self.residency.seats().pool();
        match self.dialer.request_member(&addr, pool, &member, writer, &Request::RunScopeJob { db, due: *due }).await? {
            Answer::ScopeJob(left) => Ok(left),
            Answer::Refused(error) => Err(error),
            _ => Err(not_held()),
        }
    }

    /// The Home writer runs the exact job claimed by the sending due runner.
    pub(crate) async fn scope_job_here(
        &self, db: Db, due: &crate::due::ScopeJobDue, claimant: &rtdb_store::register::NodeId,
    ) -> Result<crate::due_runner::node_executor::ScopeJobLeft> {
        let seats = self.residency.seats();
        let now = crate::wall_millis(self.wall.as_ref());
        let marker = crate::due_queue::DueMarker::scope_job(seats.pool().clone(), 0, db, due);
        if marker.db() != Some(db) || !seats.registers().timers().holds_job_claim(&marker, claimant, now).await? {
            return Err(Anomaly::from_code(crate::errors::DUE_EXECUTOR, "The peer holds no claim for this scope job"));
        }
        let hold = self.residency.use_holding_for(DatabaseId::from(db.0), WakeKind::Demand)?.ok_or_else(not_held)?;
        self.residency.run_scope_job(hold, due).await
    }

    pub(crate) async fn scope_job_at_seat(
        &self, db: Db, owner: rtdb_maintenance::jobs::CatalogSeat, due: crate::due::PlacedScopeJobDue,
    ) -> Result<crate::due_runner::node_executor::ScopeJobLeft> {
        let due = crate::due::ScopeJobDue::Placed(due);
        match self.request_at_seat(db, owner, |seat| Request::RunOwnerScopeJob { db, seat, due }).await? {
            Answer::ScopeJob(left) => Ok(left),
            Answer::Refused(error) => Err(error),
            _ => Err(not_held()),
        }
    }

    pub(crate) fn node_name(&self) -> &str { self.presence.node().as_str() }

    pub(crate) async fn after_erase_at_seat(
        &self, db: Db, owner: rtdb_maintenance::jobs::CatalogSeat, after: crate::due::AfterErase,
    ) -> Result<()> {
        match self.request_at_seat(db, owner, |seat| Request::RunOwnerAfterErase { db, seat, after }).await? {
            Answer::Done => Ok(()),
            Answer::Refused(error) => Err(error),
            _ => Err(not_held()),
        }
    }

    pub(super) async fn retire_at_seat(
        &self, db: Db, owner: rtdb_maintenance::jobs::CatalogSeat, through: rtdb_value::coord::Version,
        table: rtdb_value::id::TableRef,
    ) -> Result<bool> {
        match self.request_at_seat(db, owner, |seat| Request::RetireIndexStage { db, seat, through, table }).await? {
            Answer::Maintenance { owed } => Ok(owed),
            Answer::Refused(error) => Err(error),
            _ => Err(not_held()),
        }
    }

    async fn request_at_seat(
        &self, db: Db, owner: rtdb_maintenance::jobs::CatalogSeat,
        request: impl FnOnce(crate::routing::seats::ForwardedSeat) -> Request,
    ) -> Result<Answer> {
        use crate::membership::{MemberStatus, Membership};
        use rtdb_store::register::NodeId;

        let seats = self.residency.seats();
        let home = seats.pool();
        let records = seats.registers().control_records();
        let pool = records.seat_routes().seat_destination(home, db, owner.shard, owner.epoch, &owner.node).await?
            .unwrap_or_else(|| home.clone());
        if !records.same_shard_scope(home, &pool).await? {
            return Err(not_held());
        }
        let membership = Membership::published(&records, &pool).await?.ok_or_else(not_held)?;
        let MemberStatus::Live(member) = membership.by_node(&NodeId::new(owner.node), crate::wall_millis(self.wall.as_ref())) else {
            return Err(not_held());
        };
        let key = member.writer_key().ok_or_else(not_held)?;
        let seat = crate::routing::seats::ForwardedSeat { shard: owner.shard, seat_epoch: owner.epoch };
        self.dialer.request_member(member.addr(), &pool, &member.node, key, &request(seat)).await
    }

    /// The current local writer serves the pool's already-claimed obligation.
    pub(crate) async fn maintain_here(
        &self, db: Db, work: &crate::due_runner::MaintenanceWork, claimant: &rtdb_store::register::NodeId,
    ) -> Result<bool> {
        let seats = self.residency.seats();
        let now = crate::wall_millis(self.wall.as_ref());
        if !seats.registers().timers().holds_maintenance_claim(seats.pool(), db, work, claimant, now).await? {
            return Err(Anomaly::from_code(crate::errors::DUE_EXECUTOR, "The peer holds no maintenance claim"));
        }
        let hold = self.residency.use_holding_for(DatabaseId::from(db.0), WakeKind::Demand)?.ok_or_else(not_held)?;
        self.residency.maintain_held(hold, work, self).await
    }

    /// A planned move to the member `to` at `addr`: this node stops, drains and fences its segment, then asks `to` to
    /// seal the head to itself. If `to` does not, the database waits for the `awake` timer's failover.
    async fn hand_over(&self, db_id: DatabaseId, to: KeyDigest, addr: &str) -> Result<()> {
        self.residency.plan_jobs(db_id).await?;
        if self.residency.acts().move_writer(Db(db_id.uuid()), to).await? != (Outcome::Redirect { writer: to }) { return Ok(()); }
        match self.dialer.request(addr, &Request::Takeover { db_id }).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            Answer::Refused(refusal) => Err(refusal),
            other => Err(Anomaly::from_code(crate::errors::TAKEOVER, format!("{addr} did not take {db_id} over ({other:?}); it fails over after q"))),
        }
    }

    /// Drain: member `draining`, then each database moves to its `rank` successor at the drain rate; then the member
    /// record goes. Databases left at the stop timeout fail over after `q`.
    pub async fn drain(&self) {
        self.presence.begin_drain(self.residency.utilization()).await;
        self.move_all().await;
        self.presence.agent.withdraw().await;
        self.exit.cancel();
    }

    fn successor(&self, db_id: DatabaseId) -> Option<(KeyDigest, String)> {
        self.presence.membership().pool(self.residency.seats().pool())?
            .rank(&Db(db_id.uuid()).to_string(), crate::wall_millis(self.wall.as_ref()), None)
            .into_iter()
            .filter(|candidate| &candidate.key.node != self.presence.node())
            .find_map(|candidate| Some((candidate.record.writer_key()?, candidate.record.addr().to_owned())))
    }

    async fn move_all(&self) {
        const PAGE: usize = 32;
        let mut cursor = None;
        loop {
            let mut page = self.residency.held_page(cursor, PAGE);
            let Some(last) = prioritize_move_page(&mut page) else { return };
            cursor = Some(last);
            for (db_id, _) in page {
                let moved = match self.successor(db_id) {
                    Some((to, addr)) => self.hand_over(db_id, to, &addr).await,
                    None => self.residency.park(db_id).await,
                };
                if let Err(error) = moved {
                    tracing::warn!(%db_id, code = %error.code.name, "A drain move failed; the database fails over after q");
                }
                tokio::time::sleep(self.pace).await;
            }
        }
    }
}

/// The cursor advances by database ID even when the last ID moves first in the page.
fn prioritize_move_page(page: &mut [(DatabaseId, u64)]) -> Option<DatabaseId> {
    let &(last, _) = page.last()?;
    page.sort_unstable_by_key(|&(id, bytes)| (Reverse(bytes), id));
    Some(last)
}

/// Follows the certificate standing that gates residency admission.
pub(super) async fn watch_standing(mover: &Mover, cancellation: CancellationToken) {
    let mut standing = mover.residency.standing();
    loop {
        let current = *standing.borrow_and_update();
        match current {
            Standing::Serving { .. } | Standing::Overdue { .. } => {}
            Standing::Expiring { .. } => {
                tracing::error!("The node certificate is due to expire unrenewed; handing off every holding");
                mover.move_all().await;
            }
            Standing::Expired => {
                tracing::error!("The node certificate expired; the node exits");
                mover.exit.cancel();
                return;
            }
        }
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = mover.exit.cancelled() => return,
            changed = standing.changed() => if changed.is_err() { return },
        }
    }
}

#[cfg(test)]
#[test]
fn prioritizing_a_drain_page_advances_past_its_last_id() {
    let [first, second, third] = [1, 2, 3].map(DatabaseId::from_log_number);
    let mut page = [(first, 1), (second, 1), (third, 5)];
    assert_eq!(prioritize_move_page(&mut page), Some(third));
    assert_eq!(page, [(third, 5), (first, 1), (second, 1)]);
    assert_eq!(prioritize_move_page(&mut []), None);
}
