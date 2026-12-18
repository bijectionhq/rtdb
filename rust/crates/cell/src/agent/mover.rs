use std::{cmp::Reverse, net::SocketAddr, sync::Arc, time::Duration};

use rtdb_identity::{NodeIdentity, Standing};
use rtdb_store::register::{Db, NodeId};
use {rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}}, rtdb_effects::WallClock};
use tokio_util::sync::CancellationToken;

use rtdb_cell_membership::{dispatch::DispatchBudget, membership::WriterPeer};
use crate::databases::catalog_name;
use crate::handoff::{PreWarmAbort, PreWarmConfig, PreWarmPort, PreWarmReady};
use crate::lifecycle::dispatch_unavailable;
use crate::peer::{Answer, Dialer, NodeRef, Request, Verdict};

use super::{NodePresence, residency::{InUse, NodeServing, WakeKind, not_held}};

const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);
/// How long a read waits for a follower to accept its relay before it tries the next one.
const FOLLOWER_DIAL_WITHIN: Duration = Duration::from_secs(2);
/// How many of a database's placed followers a read tries before this node serves it itself.
const FOLLOWER_TRIES: usize = 2;

fn follower_candidates(width: usize, ticket: u64) -> (usize, u64) {
    if width == 1 { (FOLLOWER_TRIES, 0) } else { (width, ticket) }
}

#[test]
fn a_single_placement_keeps_its_primary_and_has_one_dial_backup() {
    assert_eq!(follower_candidates(1, 7), (2, 0));
    assert_eq!(follower_candidates(4, 7), (4, 7));
}

pub enum AdapterOrigin {
    Client { proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr> },
    Relay,
}

pub enum AdapterWriter {
    Local { catalog: String, hold: InUse },
    Peer(rtdb_identity::network_caps::CellChannel),
}

pub struct Mover {
    wall: Arc<dyn WallClock>,
    residency: Arc<NodeServing>,
    presence: Arc<NodePresence>,
    dialer: Dialer,
    /// Dials the followers reads are relayed to.
    followers: Dialer,
    pace: Duration,
    exit: CancellationToken,
}

impl Mover {
    pub(super) fn new(
        network: Arc<dyn rtdb_net::Network>, identity: NodeIdentity, wall: Arc<dyn WallClock>, residency: Arc<NodeServing>,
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

    pub async fn adapter_writer(
        &self, db_id: DatabaseId, origin: AdapterOrigin, wake: Option<WakeKind>,
    ) -> Result<AdapterWriter> {
        let unavailable = || match wake {
            Some(_) => not_held(),
            None => rtdb_writer::adapter_submit::not_seat(),
        };
        let local = || Ok::<_, Anomaly>(self.residency.use_holding_for(db_id, wake.unwrap_or(WakeKind::Demand))?.map(|hold| AdapterWriter::Local {
            catalog: catalog_name(db_id),
            hold,
        }));
        if let Some(target) = local()? { return Ok(target); }
        let AdapterOrigin::Client { proof, remote } = origin else { return Err(unavailable()); };
        let budget = DispatchBudget::until(tokio::time::Instant::now() + TAKEOVER_WITHIN);
        let db = Db(db_id.uuid());
        if let Some(candidate) = self.remote_peer(db, budget).await? {
            let stream = self.dialer.open_writer_adapter(&candidate, proof, remote, budget).await?;
            return Ok(AdapterWriter::Peer(stream));
        }
        let Some(wake) = wake else { return Err(unavailable()); };
        let (verdict, hold) = self.residency.wake_until(db_id, wake, budget).await?;
        match verdict {
            Verdict::Accept { .. } => Ok(AdapterWriter::Local {
                catalog: catalog_name(db_id),
                hold: hold.ok_or_else(unavailable)?,
            }),
            Verdict::Redirect { to: Some(NodeRef { node, .. }) } => {
                let candidate = self.remote_peer(db, budget).await?
                    .filter(|candidate| candidate.node().as_str() == node.as_str()).ok_or_else(unavailable)?;
                let stream = self.dialer.open_writer_adapter(&candidate, proof, remote, budget).await?;
                Ok(AdapterWriter::Peer(stream))
            }
            Verdict::Gone => Err(Anomaly::gone("The database no longer serves in this pool")),
            Verdict::Moved { pool, route_generation } => Err(Anomaly::moved(pool.as_str(), route_generation.0)),
            _ => Err(unavailable()),
        }
    }

    async fn remote_peer(&self, db: Db, budget: DispatchBudget) -> Result<Option<WriterPeer>> {
        let Some(writer) = budget.run(self.residency.remote_writer(db)).await.ok_or_else(dispatch_unavailable)??
        else { return Ok(None) };
        let member = self.presence.writer_peer(self.residency.seats().cell(), writer, budget.deadline()).await;
        if budget.expired() { return Err(dispatch_unavailable()); }
        Ok(member)
    }

    /// The peer relay to a follower the pool places `db_id`'s reads on, best placed first: a live, undrained follower
    /// of this pool, certified as a follower, that accepts the relay. `None` when the pool's view names no follower or none accepts; this node
    /// then serves the read from its own followed handle.
    pub async fn read_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
    ) -> Option<rtdb_identity::network_caps::CellChannel> {
        self.dial_read_follower(db_id, proof, remote, FOLLOWER_TRIES, 0).await
    }

    /// Whether this pool currently has at least one live, undrained read follower.
    pub fn has_read_followers(&self) -> bool {
        let scope = self.followers.identity().scope();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        !self.presence.membership().resolve_followers(&scope, "", now, 1, 0).is_empty()
    }

    /// Rotates traffic within the demand-sized rendezvous prefix for a certified read.
    pub async fn certified_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
        width: std::num::NonZeroU32, ticket: u64,
    ) -> Result<rtdb_identity::network_caps::CellChannel> {
        self.dial_read_follower(db_id, proof, remote, width.get() as usize, ticket).await
            .ok_or_else(|| Anomaly::from_code(rtdb_value::errors::FOLLOWER_UNAVAILABLE, "No placed follower accepted the certified read"))
    }

    async fn dial_read_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
        width: usize, ticket: u64,
    ) -> Option<rtdb_identity::network_caps::CellChannel> {
        let scope = self.followers.identity().scope();
        let key = Db(db_id.uuid()).to_string();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        // Keep the demand-selected primary. For a single placement only,
        // reserve the next ranked peer for a failed connection. Never issue
        // a second read once a peer has accepted the relay.
        let (prefix, rotation) = follower_candidates(width, ticket);
        let peers = self.presence.membership().resolve_followers(&scope, &key, now, prefix, rotation);
        tracing::debug!(width, eligible_prefix = peers.len(), "Resolved read follower candidates");
        for follower in peers.into_iter().take(FOLLOWER_TRIES) {
            match self.followers.open_follower_adapter(&follower, proof, remote).await {
                Ok(stream) => return Some(stream),
                Err(error) => tracing::warn!(%db_id, follower = %follower.node(), code = %error.code.name, "A follower did not accept a relayed read"),
            }
        }
        None
    }

    pub async fn move_to(&self, db_id: DatabaseId, node: &str) -> Result<()> {
        let budget = DispatchBudget::until(tokio::time::Instant::now() + TAKEOVER_WITHIN);
        let candidate = self.presence.member_named(self.residency.seats().cell(), &NodeId::new(node), budget.deadline()).await.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::MOVE_TO, format!("{node} advertises no member record"))
        })?;
        self.hand_over(db_id, &candidate, budget).await
    }

    /// Two-phase planned move to `node`: runs Phase 1 pre-warm on `pre_warm` while this node continues serving
    /// writes with zero interruption, then performs Phase 2 atomic fence and `SealHandoff` once `PreWarmReady`
    /// arrives. If Phase 1 fails or cancels, this node never fences and continues serving undisturbed.
    pub async fn move_to_prewarmed(
        &self,
        db_id: DatabaseId,
        node: &str,
        pre_warm: &dyn PreWarmPort,
        config: PreWarmConfig,
        cancel: CancellationToken,
    ) -> Result<PreWarmReady> {
        let budget = DispatchBudget::until(tokio::time::Instant::now() + TAKEOVER_WITHIN);
        let candidate = self.presence.member_named(self.residency.seats().cell(), &NodeId::new(node), budget.deadline()).await.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_records::errors::MOVE_TO, format!("{node} advertises no member record"))
        })?;
        self.hand_over_prewarmed(db_id, &candidate, pre_warm, config, cancel).await
    }

    /// Two-phase planned handoff to `candidate`: Phase 1 warms the target's read-only tail follower to `head - ε`
    /// while this node still serves writes; only after [`PreWarmReady`] (and if uncancelled) does Phase 2 fence
    /// this writer and ask `candidate` to seal the successor epoch.
    pub async fn hand_over_prewarmed(
        &self,
        db_id: DatabaseId,
        candidate: &WriterPeer,
        pre_warm: &dyn PreWarmPort,
        config: PreWarmConfig,
        cancel: CancellationToken,
    ) -> Result<PreWarmReady> {
        let ready = pre_warm
            .pre_warm(db_id, config, cancel.clone())
            .await
            .map_err(|abort| abort.into_anomaly(db_id))?;
        if cancel.is_cancelled() {
            return Err(PreWarmAbort::Cancelled.into_anomaly(db_id));
        }
        let budget = DispatchBudget::until(tokio::time::Instant::now() + TAKEOVER_WITHIN);
        self.hand_over(db_id, candidate, budget).await?;
        Ok(ready)
    }

    pub(crate) async fn prune_history_here(&self, db: Db, parked: bool) -> Result<()> {
        self.residency.prune_history(db, parked).await
    }

    pub(crate) async fn maintain(&self, db: Db, work: &rtdb_cell_due::due_runner::MaintenanceWork) -> Result<rtdb_cell_due::due_runner::FireOutcome> {
        use rtdb_cell_due::due_runner::{FireOutcome, MaintenanceWork};

        let budget = DispatchBudget::until(tokio::time::Instant::now() + TAKEOVER_WITHIN);
        let database = DatabaseId::from(db.0);
        let (verdict, hold) = self.residency.maintenance_seat(database, budget).await?;
        let owed = match (verdict, hold) {
            (Verdict::Accept { .. }, Some(hold)) => self.residency.maintain_held(hold, work, self).await?,
            (Verdict::Redirect { to: Some(NodeRef { node, .. }) }, None) => {
                let Some(candidate) = self.remote_peer(db, budget).await?
                    .filter(|candidate| candidate.node().as_str() == node.as_str())
                else { return Ok(FireOutcome::Rerouted) };
                let request = Request::Maintain { db, work: work.clone() };
                match self.dialer.request_writer_peer(&candidate, &request, budget).await? {
                    Answer::Maintenance { owed } => owed,
                    Answer::Refused(error) => return Err(error),
                    _ => return Err(not_held()),
                }
            }
            _ => return Ok(FireOutcome::Rerouted),
        };
        if !owed { return Ok(FireOutcome::Done); }
        if matches!(work, MaintenanceWork::ExpireIndex(_)) { return Ok(FireOutcome::NotYet); }
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let delay = i64::try_from(self.residency.maintenance_retry().as_millis()).unwrap_or(i64::MAX);
        Ok(FireOutcome::Later { at: now.saturating_add(delay) })
    }

    pub(crate) async fn scope_job_at_home(
        &self, db: Db, due: &rtdb_cell_due::due::ScopeJobDue,
    ) -> Result<crate::peer::HoldCloseOutcome> {
        use crate::peer::HoldCloseOutcome;
        let budget = DispatchBudget::until(tokio::time::Instant::now() + TAKEOVER_WITHIN);
        let Some(member) = self.remote_peer(db, budget).await? else { return Ok(HoldCloseOutcome::Elsewhere) };
        match self.dialer.request_writer_peer(&member, &Request::RunScopeJob { db, due: *due }, budget).await? {
            Answer::ScopeJob(left) => Ok(left),
            Answer::Refused(error) => Err(error),
            _ => Err(not_held()),
        }
    }

    /// The Home writer runs the exact job claimed by the sending due runner.
    pub(crate) async fn scope_job_here(
        &self, db: Db, due: &rtdb_cell_due::due::ScopeJobDue, claimant: &rtdb_store::register::NodeId,
    ) -> Result<crate::peer::HoldCloseOutcome> {
        let seats = self.residency.seats();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let marker = rtdb_cell_due::due_queue::DueMarker::scope_job(seats.pool().clone(), 0, due);
        if marker.db() != Some(db) || !seats.registers().timers().holds_job_claim(&marker, claimant, now).await? {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "The peer holds no claim for this scope job"));
        }
        let hold = self.residency.use_holding_for(DatabaseId::from(db.0), WakeKind::Demand)?.ok_or_else(not_held)?;
        if let Err(error) = self.residency.require_in_tenure(db, &hold).await {
            drop(hold);
            if error.is_not_here() {
                let _ = self.residency.acts().release_stale(db, DispatchBudget::standard()).await;
            }
            return Err(error);
        }
        self.residency.run_hold_close(hold).await
    }





    /// The current local writer serves the pool's already-claimed obligation.
    pub(crate) async fn maintain_here(
        &self, db: Db, work: &rtdb_cell_due::due_runner::MaintenanceWork, claimant: &rtdb_store::register::NodeId,
    ) -> Result<bool> {
        let seats = self.residency.seats();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        if !seats.registers().timers().holds_maintenance_claim(seats.pool(), db, work, claimant, now).await? {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::DUE_EXECUTOR, "The peer holds no maintenance claim"));
        }
        let hold = self.residency.use_holding_for(DatabaseId::from(db.0), WakeKind::Demand)?.ok_or_else(not_held)?;
        if let Err(error) = self.residency.require_in_tenure(db, &hold).await {
            drop(hold);
            if error.is_not_here() {
                let _ = self.residency.acts().release_stale(db, DispatchBudget::standard()).await;
            }
            return Err(error);
        }
        self.residency.maintain_held(hold, work, self).await
    }

    /// A planned move to the selected member: this node stops, drains and fences its segment, then asks the peer to
    /// seal the head to itself. If `to` does not, the database waits for the `awake` timer's failover.
    async fn hand_over(&self, db_id: DatabaseId, candidate: &WriterPeer, budget: DispatchBudget) -> Result<()> {
        if budget.expired() { return Err(dispatch_unavailable()); }
        self.residency.plan_jobs(db_id).await?;
        let Some(fenced) = self.residency.acts().move_writer(Db(db_id.uuid()), budget).await? else { return Ok(()) };
        let request = Request::SealHandoff { db_id, handed: fenced.version, last_writer: fenced.last_writer };
        match self.dialer.request_writer_peer(candidate, &request, budget).await? {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            Answer::Refused(refusal) => Err(refusal),
            other => Err(Anomaly::from_code(rtdb_cell_records::errors::TAKEOVER, format!("{} did not take {db_id} over ({other:?}); it fails over after q", candidate.addr()))),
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

    fn successor(&self, db_id: DatabaseId) -> Option<WriterPeer> {
        let seats = self.residency.seats();
        let key = Db(db_id.uuid()).to_string();
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        self.presence.membership().handoff_successor(seats.cell(), seats.pool(), &key, self.presence.node(), now)
    }

    async fn move_all(&self) {
        const PAGE: usize = 32;
        let mut cursor = None;
        loop {
            let mut page = self.residency.held_page(cursor, PAGE);
            let Some(last) = prioritize_move_page(&mut page) else { return };
            cursor = Some(last);
            for (db_id, _) in page {
                let budget = DispatchBudget::until(tokio::time::Instant::now() + TAKEOVER_WITHIN);
                let moved = match self.successor(db_id) {
                    Some(candidate) => self.hand_over(db_id, &candidate, budget).await,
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
