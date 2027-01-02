use rtdb_value::error::public;
use std::{collections::{BTreeMap, BTreeSet}, net::SocketAddr, sync::Arc, time::Duration};

use futures::{StreamExt, channel::mpsc, stream::FuturesUnordered};
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_store::register::{Db, NodeId};
use {rtdb_storage_encoding::coord::DatabaseId, rtdb_value::error::{Anomaly, MayStand, Result}, bijection_effects::{Monotonic, WallClock}};
use tokio_util::sync::CancellationToken;

use crate::maintenance::due_runner::limits::within_limits;
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::WriterPeer};
use crate::databases::catalog_name;
use crate::handoff::{PreWarmAbort, PreWarmConfig, PreWarmPort, PreWarmReady};
use crate::lifecycle::{acts::WakeBasis, dispatch_unavailable};
use crate::peer::{Answer, Dialer, MaintenanceProgress, NodeRef, Request, Verdict};
use crate::seat::SeatKind;

use super::{NodePresence, asked_passes::{AskedPasses, Begun, PASS_ANSWERED_WITHIN, due_kind}, pass_step::{Fires, Left, fires, left_when}, residency::{InUse, NodeServing, WakeKind, not_held}, seat_watch_types::{QUESTIONS_AT_ONCE, TAKEOVER_WITHIN}};

#[path = "mover_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mover_step;
use mover_step as step;

/// How long a move waits for one target while another can still be asked.
const TARGET_WITHIN: Duration = Duration::from_secs(10);
/// How many databases a drain moves to one node at once. That node admits each by its own memory and open slots.
const MOVES_PER_NODE: usize = 4;
/// How long a drain waits for the acts that this node started and for the dues that it claimed.
const ACTS_END_WITHIN: Duration = Duration::from_secs(15);
/// How long it then waits until the dues whose acts still run are given back.
const CLAIMS_BACK_WITHIN: Duration = Duration::from_secs(5);
/// How long a read waits for a follower to accept its relay before it tries the next one.
const FOLLOWER_DIAL_WITHIN: Duration = Duration::from_secs(2);
/// How many of a database's placed followers a read tries before this node serves it itself.
const FOLLOWER_TRIES: usize = 2;

fn follower_candidates(width: usize, ticket: u64) -> (usize, u64) {
    step::follower_window(width, ticket, FOLLOWER_TRIES)
}

#[test]
fn writer_lookup_distinguishes_explicit_demand_from_a_seat_probe() {
    let lookup = |wake| step::writer_wake_step(wake, WakeKind::Demand, "not held", "not seat");
    assert!(matches!(lookup(None), (WakeKind::Demand, "not seat")));
    assert!(matches!(lookup(Some(WakeKind::Demand)), (WakeKind::Demand, "not held")));
    assert!(matches!(lookup(Some(WakeKind::Erasure)), (WakeKind::Erasure, "not held")));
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

/// The connection of a client that another node's writer is opened for.
struct ClientStream {
    proof: rtdb_crypto::ConnectionProof,
    remote: Option<SocketAddr>,
}

impl AdapterOrigin {
    fn client(self) -> Option<ClientStream> {
        match self {
            Self::Client { proof, remote } => Some(ClientStream { proof, remote }),
            Self::Relay => None,
        }
    }
}

pub enum AdapterWriter {
    Local { catalog: String, hold: InUse },
    Peer(rtdb_identity::network_caps::CellChannel),
}

/// What a move does where the jobs that the database owes cannot be planned before its writer stops.
#[derive(Clone, Copy)]
pub(super) enum OwedJobs {
    /// It ends, and the database stays.
    Planned,
    /// It goes on. The successor plans them after it has replayed the log, as after a node's death.
    Left,
}

/// What became of a handover that did not fail.
#[must_use]
enum HandedOver {
    /// A candidate took the database.
    Taken,
    /// This node held no writer of it. Nothing moved.
    NotHeld,
}

fn local_writer(db_id: DatabaseId, hold: InUse) -> AdapterWriter {
    AdapterWriter::Local { catalog: catalog_name(db_id), hold }
}

/// The time that one candidate gets: a part of it while another can still be asked, and all that is left for the last one.
fn turn_of(budget: &DispatchBudget, last: bool) -> DispatchBudget {
    if last { budget.clone() } else { budget.capped(TARGET_WITHIN) }
}

/// Why `candidate` did not take `db_id`, from an answer that accepts nothing.
fn not_taken(db_id: DatabaseId, candidate: &WriterPeer, answer: Result<Answer>) -> Anomaly {
    match answer {
        Ok(Answer::Refused(refusal)) => refusal,
        Ok(other) => Anomaly::from_code(rtdb_cell_registers::errors::TAKEOVER, format!("{} did not take {db_id} over ({other:?})", candidate.addr())),
        Err(error) => error,
    }
}

pub struct Mover {
    wall: Arc<dyn WallClock>,
    pub(super) residency: Arc<NodeServing>,
    pub(super) presence: Arc<NodePresence>,
    pub(super) dialer: Dialer,
    /// Dials the followers reads are relayed to.
    followers: Dialer,
    pace: Duration,
    pub(super) exit: CancellationToken,
    /// The maintenance that this node runs for dues, its own and those of other nodes.
    asked_passes: Arc<AskedPasses>,
}

#[async_trait::async_trait]
impl crate::maintenance::executor::FamilyPeerMover for Mover {
    /// Wakes the parked `db` here for the prune that it owes, and parks it again. [`Self::maintain`] asks the writer of
    /// an awake one, on whichever node it sits.
    async fn prune_parked_history(&self, db: Db) -> Result<()> {
        self.residency.prune_parked_history(db).await
    }

    /// Wakes the parked `db` here to finish its erases, and parks it again. False while one is left.
    async fn finish_parked_erases(&self, db: Db) -> Result<bool> {
        self.residency.finish_parked_erases(db).await
    }

    async fn maintain(&self, db: Db, work: &crate::maintenance::due_runner::MaintenanceWork) -> Result<crate::maintenance::due_runner::FireOutcome> {
        use crate::maintenance::due_runner::FireOutcome;

        let budget = &DispatchBudget::within(self.dialer.monotonic(), TAKEOVER_WITHIN);
        let database = DatabaseId::from(db.0);
        let (verdict, hold) = self.residency.maintenance_seat(database, budget).await?;
        let progress = match (verdict, hold) {
            (Verdict::Accept { .. }, Some(hold)) => match self.asked_passes.begin(db, work, self.dialer.monotonic().now()) {
                Begun::Running => crate::peer::MaintenanceProgress::StillRunning,
                Begun::Failed(error) => return Err(error),
                Begun::Pass(_pass) => self.residency.maintain_held(hold, work).await?,
            },
            (Verdict::Redirect { to: Some(writer) }, None) => {
                let Some(progress) = self.maintain_at(db, &writer, work, budget).await? else { return Ok(FireOutcome::Rerouted) };
                progress
            }
            _ => return Ok(FireOutcome::Rerouted),
        };
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let delay = step::retry_millis(self.residency.maintenance_retry().as_millis());
        Ok(maintenance_fire_outcome(work, progress, now, delay))
    }

    async fn scope_job_at_home(
        &self, db: Db, due: &rtdb_history::attachment::due::ScopeJobDue,
    ) -> Result<crate::peer::HoldCloseOutcome> {
        use crate::peer::HoldCloseOutcome;
        let budget = &DispatchBudget::within(self.dialer.monotonic(), TAKEOVER_WITHIN);
        let Some(member) = self.remote_peer(db, budget).await? else { return Ok(HoldCloseOutcome::Elsewhere) };
        match self.dialer.request_writer_peer(&member, &Request::RunScopeJob { db, due: *due }, budget).await? {
            Answer::ScopeJob(left) => Ok(left),
            Answer::Refused(error) => Err(error),
            _ => Err(not_held()),
        }
    }

    async fn serve_woken(&self, db: Db) { self.residency.serve_woken(db).await }
}

impl Mover {
    pub(super) fn new(
        network: Arc<dyn rtdb_net::Network>, identity: NodeIdentity, wall: Arc<dyn WallClock>, residency: Arc<NodeServing>,
        presence: Arc<NodePresence>, asked_passes: Arc<AskedPasses>, drain_per_second: u32, exit: CancellationToken,
    ) -> Result<Self> {
        Ok(Self {
            residency, presence, exit,
            asked_passes,
            followers: Dialer::new(network.clone(), identity.clone(), FOLLOWER_DIAL_WITHIN, Arc::clone(&wall))?,
            dialer: Dialer::new(network, identity, TAKEOVER_WITHIN, Arc::clone(&wall))?,
            wall,
            pace: Duration::from_secs(1) / step::drain_rate(drain_per_second),
        })
    }

    pub async fn adapter_writer(
        &self, db_id: DatabaseId, origin: AdapterOrigin, wake: Option<WakeKind>,
    ) -> Result<AdapterWriter> {
        let (kind, unavailable) = step::writer_wake_step::<_, fn() -> Anomaly>(
            wake, WakeKind::Demand, not_held, rtdb_writer::adapter_submit::not_seat,
        );
        if let Some(hold) = self.residency.use_holding_for(db_id, kind)? { return Ok(local_writer(db_id, hold)); }
        let client = origin.client().ok_or_else(unavailable)?;
        let budget = &DispatchBudget::within(self.dialer.monotonic(), TAKEOVER_WITHIN);
        let db = Db(db_id.uuid());
        if let Some(candidate) = self.remote_peer(db, budget).await? { return self.open_peer(&candidate, client, budget).await; }
        let Some(wake) = wake else { return Err(unavailable()); };
        let (verdict, hold) = self.residency.wake_until(db_id, wake, budget).await?;
        match verdict {
            Verdict::Accept { .. } => Ok(local_writer(db_id, hold.ok_or_else(unavailable)?)),
            elsewhere => self.lead_on(db, elsewhere, client, budget).await,
        }
    }

    /// [`Self::adapter_writer`] for a name that opened the writer here before, without a read of the registers.
    pub fn named_writer(
        &self, name: &str, user: Option<rtdb_domain::tenant::TenantMember<'_>>,
        capability: Option<&rtdb_trust::session::DatabaseSession>,
    ) -> Option<(DatabaseId, AdapterWriter)> {
        let (db_id, hold) = self.residency.writer_named(name, user, capability)?;
        Some((db_id, local_writer(db_id, hold)))
    }

    /// Keeps what the registers said of `name` for [`Self::named_writer`], once `hold` has the writer that it opened.
    pub async fn keep_name(
        &self, name: &str, access: rtdb_history::attachment::access::AttachmentAccess, by_capability: bool, hold: &InUse,
    ) {
        self.residency.keep_name(name, access, by_capability, hold).await;
    }

    async fn open_peer(&self, candidate: &WriterPeer, client: ClientStream, budget: &DispatchBudget) -> Result<AdapterWriter> {
        let stream = self.dialer.open_writer_adapter(candidate, client.proof, client.remote, budget).await?;
        Ok(AdapterWriter::Peer(stream))
    }

    /// Where a wake that did not seat the writer here leads `client`: to the writer that it names, or to a refusal.
    async fn lead_on(&self, db: Db, verdict: Verdict, client: ClientStream, budget: &DispatchBudget) -> Result<AdapterWriter> {
        match verdict {
            Verdict::Redirect { to: Some(NodeRef { node, .. }) } => {
                let candidate = self.remote_peer(db, budget).await?
                    .filter(|candidate| candidate.node().as_str() == node.as_str()).ok_or_else(not_held)?;
                self.open_peer(&candidate, client, budget).await
            }
            Verdict::Gone => Err(Anomaly::gone("The database no longer serves in this pool")),
            Verdict::Moved { pool, route_generation } => Err(Anomaly::moved(pool.as_str(), route_generation.0)),
            Verdict::Accept { .. } | Verdict::Redirect { to: None } | Verdict::Overloaded { .. } => Err(not_held()),
        }
    }

    async fn remote_peer(&self, db: Db, budget: &DispatchBudget) -> Result<Option<WriterPeer>> {
        let Some(writer) = budget.run(self.residency.remote_writer(db)).await.ok_or_else(dispatch_unavailable)??
        else { return Ok(None) };
        let member = self.presence.writer_peer(self.residency.seats().cell(), writer, budget).await;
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
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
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
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        // Keep the demand-selected primary. For a single placement only,
        // reserve the next ranked peer for a failed connection. Never issue
        // a second read once a peer has accepted the relay.
        let (prefix, rotation) = follower_candidates(width, ticket);
        let peers = self.presence.membership().resolve_followers(&scope, &key, now, prefix, rotation);
        tracing::debug!(width, eligible_prefix = peers.len(), "Resolved read follower candidates");
        for follower in peers.into_iter().take(FOLLOWER_TRIES) {
            match self.followers.open_follower_adapter(&follower, proof, remote).await {
                Ok(stream) => return Some(stream),
                Err(error) => tracing::warn!(%db_id, follower = %follower.node(), code = error.code.name, "A follower did not accept a relayed read"),
            }
        }
        None
    }

    pub async fn move_to(&self, db_id: DatabaseId, node: &str) -> Result<()> {
        let budget = &DispatchBudget::within(self.dialer.monotonic(), TAKEOVER_WITHIN);
        let candidate = self.presence.member_named(self.residency.seats().cell(), &NodeId::new(node), budget).await.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::MOVE_TO, format!("{node} advertises no member record"))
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
        let budget = &DispatchBudget::within(self.dialer.monotonic(), TAKEOVER_WITHIN);
        let candidate = self.presence.member_named(self.residency.seats().cell(), &NodeId::new(node), budget).await.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::MOVE_TO, format!("{node} advertises no member record"))
        })?;
        self.hand_over_prewarmed(db_id, &candidate, pre_warm, config, cancel).await
    }

    /// Two-phase planned handoff to `candidate`: Phase 1 warms the target's read-only tail follower to `head - ε`
    /// while this node still serves writes; only after [`PreWarmReady`] (and if uncancelled) does Phase 2 fence
    /// this writer — strictly verifying that this node still holds the tenure `ready` names
    /// under the database turn — and ask `candidate` to open the log over it.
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
        let budget = &DispatchBudget::within(self.dialer.monotonic(), TAKEOVER_WITHIN);
        self.hand_over_for(
            db_id,
            candidate,
            budget,
            crate::lifecycle::acts::MoveFenceTarget::ExpectedTenure { writer_epoch: ready.predecessor_epoch }, OwedJobs::Planned,
        ).await?;
        Ok(ready)
    }

    /// Asks the redirected writer for the maintenance. `None` where the registers name another writer by now.
    async fn maintain_at(
        &self, db: Db, NodeRef { node, .. }: &NodeRef, work: &crate::maintenance::due_runner::MaintenanceWork, budget: &DispatchBudget,
    ) -> Result<Option<MaintenanceProgress>> {
        let Some(candidate) = self.remote_peer(db, budget).await?
            .filter(|candidate| candidate.node().as_str() == node.as_str())
        else { return Ok(None) };
        let request = Request::Maintain { db, work: work.clone() };
        match self.dialer.request_writer_peer(&candidate, &request, budget).await? {
            Answer::Maintenance { progress } => Ok(Some(progress)),
            Answer::Refused(error) => Err(error),
            _ => Err(not_held()),
        }
    }

    /// The writer that a claimed due asks for here. The standing can name this node while nothing here writes the database, after
    /// its seat was released or its handoff failed. No other node seals over a live one, so every due would come back to a
    /// node that refuses it. This node opens the log over its own tenure for the due.
    async fn hold_for_due(residency: &Arc<NodeServing>, clock: &Arc<dyn Monotonic>, db: Db) -> Result<InUse> {
        let id = DatabaseId::from(db.0);
        let hold = match residency.use_holding_for(id, WakeKind::Demand)? {
            Some(hold) => hold,
            None => {
                let (acts, serving) = (Arc::clone(residency.acts()), Arc::clone(residency));
                residency.acts().started().once_it_has_the_turn(Arc::clone(clock), async move {
                    let _kept = acts.residency().tenancy(db);
                    acts.wake(db, WakeBasis::Reevaluate, SeatKind::Serving).await?;
                    serving.serve_woken(db).await;
                    Ok(())
                }).await?;
                residency.use_holding_for(id, WakeKind::Demand)?.ok_or_else(not_held)?
            }
        };
        if let Err(error) = residency.require_in_tenure(db, &hold).await {
            drop(hold);
            if error.is_not_here() {
                let _ = residency.acts().release_stale(db, &DispatchBudget::standard(clock)).await;
            }
            return Err(error);
        }
        Ok(hold)
    }

    /// The Home writer runs the exact job claimed by the sending due runner.
    pub(crate) async fn scope_job_here(
        &self, db: Db, due: &rtdb_history::attachment::due::ScopeJobDue, claimant: &rtdb_store::register::NodeId,
    ) -> Result<crate::peer::HoldCloseOutcome> {
        let seats = self.residency.seats();
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let marker = crate::maintenance::due_queue::DueMarker::scope_job(seats.pool().clone(), 0, due);
        if marker.db() != Some(db) || !seats.registers().timers().holds_job_claim(&marker, claimant, now).await? {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::DUE_EXECUTOR, "The peer holds no claim for this scope job"));
        }
        let hold = Self::hold_for_due(&self.residency, self.dialer.monotonic(), db).await?;
        self.residency.run_hold_close(hold).await
    }

    /// The current local writer serves the pool's already-claimed obligation, under the limits of the act of a due.
    ///
    /// The pass runs to its end though the asker left, and one pass of a kind runs for a database at a time: a second one
    /// would cancel the jobs of the first. An asker that comes meanwhile, or that waits for longer than its question lasts,
    /// gets `StillRunning`. If the pass then fails, the next asker gets that failure, so that its due counts it.
    pub(crate) async fn maintain_here(
        &self, db: Db, work: &crate::maintenance::due_runner::MaintenanceWork, claimant: &rtdb_store::register::NodeId,
    ) -> Result<crate::peer::MaintenanceProgress> {
        self.require_maintenance_claim(db, work, claimant).await?;
        let clock = Arc::clone(self.dialer.monotonic());
        let pass = match self.asked_passes.begin(db, work, clock.now()) {
            Begun::Running => return Ok(MaintenanceProgress::StillRunning),
            Begun::Failed(error) => return Err(error),
            Begun::Pass(pass) => pass,
        };
        let timer = Arc::clone(&clock);
        let running = self.residency.acts().started().to_its_end(Self::run_asked_pass(
            Arc::clone(&self.residency), clock, db, work.clone(), pass,
        ));
        tokio::select! {
            biased;
            answer = running => {
                self.asked_passes.told(db, work);
                answer
            }
            () = timer.sleep(PASS_ANSWERED_WITHIN) => Ok(MaintenanceProgress::StillRunning),
        }
    }

    async fn require_maintenance_claim(
        &self, db: Db, work: &crate::maintenance::due_runner::MaintenanceWork, claimant: &rtdb_store::register::NodeId,
    ) -> Result<()> {
        let seats = self.residency.seats();
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        if !seats.registers().timers().holds_maintenance_claim(seats.pool(), db, work, claimant, now).await? {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::DUE_EXECUTOR, "The peer holds no maintenance claim"));
        }
        Ok(())
    }

    async fn run_asked_pass(
        residency: Arc<NodeServing>, clock: Arc<dyn Monotonic>, db: Db,
        asked: crate::maintenance::due_runner::MaintenanceWork, pass: super::asked_passes::RunningPass,
    ) -> Result<MaintenanceProgress> {
        let ended = within_limits(clock.as_ref(), due_kind(&asked), &format!("asked/{db}"), async {
            let hold = Self::hold_for_due(&residency, &clock, db).await?;
            residency.maintain_held(hold, &asked).await
        }).await;
        let result = match ended.result {
            Ok(progress) => Ok(left_when(progress.into(), ended.stopped_short).into()),
            Err(error) => {
                let kept = error.code == rtdb_cell_registers::errors::TURN_KEPT;
                super::pass_step::failed_pass(error, kept).map(MaintenanceProgress::from)
            }
        };
        match &result {
            Err(error) => pass.failed(asked, error.clone(), clock.now()),
            Ok(_) => drop(pass),
        }
        result
    }

    /// A planned move to the selected member: this node settles and fences its writer, stops serving, then asks the
    /// peer to take the seat. A move that fails before its fence leaves the database served here. If the peer does
    /// not take it after the fence, nobody serves the database until a request or a due wakes it: this node while it may
    /// hold databases, another one once this node's member record is gone.
    async fn hand_over(&self, db_id: DatabaseId, candidate: &WriterPeer, budget: &DispatchBudget) -> Result<()> {
        self.hand_over_for(db_id, candidate, budget, crate::lifecycle::acts::MoveFenceTarget::AnyHeld, OwedJobs::Planned).await
    }

    pub(super) async fn hand_over_for(
        &self,
        db_id: DatabaseId,
        candidate: &WriterPeer,
        budget: &DispatchBudget,
        target: crate::lifecycle::acts::MoveFenceTarget,
        owed: OwedJobs,
    ) -> Result<()> {
        match self.hand_over_to(db_id, std::slice::from_ref(candidate), budget, target, owed).await? {
            HandedOver::Taken => Ok(()),
            HandedOver::NotHeld => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::MOVE_TO, format!("This node holds no writer of {db_id}, so it moved nothing"),
            )),
        }
    }

    /// As [`Self::hand_over_for`], to the first of `candidates` that takes the database. The fence comes before the first
    /// question, so a refusal by a node that is full, that drains itself or that has died must not end the move, and one that
    /// does not answer gets a part of the time only. Two of them never both take it, not even when the first one seals late:
    /// each takes the seat over the one revision of the standing that was handed.
    async fn hand_over_to(
        &self,
        db_id: DatabaseId,
        candidates: &[WriterPeer],
        budget: &DispatchBudget,
        target: crate::lifecycle::acts::MoveFenceTarget,
        owed: OwedJobs,
    ) -> Result<HandedOver> {
        if budget.expired() { return Err(dispatch_unavailable()); }
        self.plan_owed_jobs(db_id, budget, target, owed).await?;
        let Some(fenced) = self.residency.acts().move_writer_for(Db(db_id.uuid()), target, budget).await? else { return Ok(HandedOver::NotHeld) };
        let request = Request::SealHandoff { db_id, handed: fenced.version, last_writer: fenced.last_writer };
        let mut refused = None;
        for (at, candidate) in candidates.iter().enumerate() {
            if budget.expired() { break; }
            let turn = turn_of(budget, step::last_candidate(at, candidates.len()));
            let error = match self.dialer.request_writer_peer(candidate, &request, &turn).await {
                Ok(Answer::Verdict(Verdict::Accept { .. })) => return Ok(HandedOver::Taken),
                answer => not_taken(db_id, candidate, answer),
            };
            tracing::warn!(%db_id, node = candidate.addr(), code = error.code.name, "A node did not take a database that was handed to it");
            refused = Some(error);
        }
        // The writer is fenced here, and a node that did not answer can have taken the database.
        Err(MayStand::behind(refused.unwrap_or_else(dispatch_unavailable)).into_anomaly())
    }

    /// Plans what the database still owes before its writer is fenced, as far as this node can read its records.
    async fn plan_owed_jobs(
        &self, db_id: DatabaseId, budget: &DispatchBudget, target: crate::lifecycle::acts::MoveFenceTarget, owed: OwedJobs,
    ) -> Result<()> {
        let planned = budget.run(self.residency.plan_jobs_for_epoch(db_id, target.expected())).await.ok_or_else(dispatch_unavailable)?;
        match owed {
            OwedJobs::Planned => planned?,
            OwedJobs::Left => if let Err(error) = planned {
                tracing::warn!(%db_id, code = error.code.name, "A writer that cannot use its log keys left its jobs to the successor");
            },
        }
        Ok(())
    }

    /// Drain: member `draining`. From then on the node claims no due and starts no act. Each database moves to its `rank`
    /// successor at the drain rate, while the acts that run here end, and the member record goes. A database left at the stop
    /// timeout goes to the next node that is asked for it, once the member record is gone and `q` has passed.
    pub async fn drain(&self) {
        self.presence.begin_drain(self.residency.utilization()).await;
        let mut stuck = BTreeSet::new();
        tokio::join!(self.end_acts(), self.move_all(&mut stuck));
        // What such an act seated meanwhile moves as well.
        self.move_all(&mut stuck).await;
        self.presence.agent.withdraw().await;
        self.exit.cancel();
    }

    /// Waits for the acts and the claimed dues of this node. A due whose act does not end is given back, so that another node
    /// finds it at once and not when its claim runs out.
    async fn end_acts(&self) {
        let (started, dues) = (self.residency.acts().started(), self.presence.due_claims());
        if bijection_effects::within(self.dialer.monotonic().as_ref(), ACTS_END_WITHIN, async { tokio::join!(started.finish(), dues.ended()) }).await.is_some() { return; }
        tracing::warn!("Acts that this node started still run; the drain goes on beside them");
        if bijection_effects::within(self.dialer.monotonic().as_ref(), CLAIMS_BACK_WITHIN, dues.give_back()).await.is_none() {
            tracing::warn!("Dues that this node claimed are not given back; another node takes them once their claims run out");
        }
    }

    pub(super) fn successor(&self, db_id: DatabaseId) -> Option<WriterPeer> {
        let seats = self.residency.seats();
        let key = Db(db_id.uuid()).to_string();
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let admitted = seats.held(Db(db_id.uuid())).and_then(|seat| seat.writer().admitted_schemas());
        self.presence.membership().handoff_successor(seats.cell(), seats.pool(), &key, self.presence.node(), now, admitted.as_ref())
    }

    fn successors(&self, db_id: DatabaseId) -> Vec<WriterPeer> {
        let seats = self.residency.seats();
        let key = Db(db_id.uuid()).to_string();
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let admitted = seats.held(Db(db_id.uuid())).and_then(|seat| seat.writer().admitted_schemas());
        self.presence.membership().handoff_successors(seats.cell(), seats.pool(), &key, self.presence.node(), now, admitted.as_ref())
    }

    /// Moves every database that is not in `stuck`, and adds those whose move fails. One that stays because this node cannot
    /// use its keys is tried once more beside the others, so it holds none of them up.
    async fn move_all(&self, stuck: &mut BTreeSet<DatabaseId>) {
        let (stayed, mut again) = mpsc::unbounded();
        let retry = async {
            let mut running = FuturesUnordered::new();
            loop {
                tokio::select! {
                    Some(()) = running.next(), if !running.is_empty() => {}
                    next = again.next(), if step::has_room(running.len(), QUESTIONS_AT_ONCE) => match next {
                        Some((db_id, refused)) => running.push(self.move_stayed(db_id, refused)),
                        None => break,
                    },
                }
            }
            while running.next().await.is_some() {}
        };
        tokio::join!(self.move_held(stayed, stuck), retry);
    }

    /// `refused` is why the ordinary move of `db_id` failed.
    async fn move_stayed(&self, db_id: DatabaseId, refused: Anomaly) {
        let error = match self.leave_without_key(db_id).await {
            Ok(true) => {
                tracing::warn!(%db_id, "This node could not use its log keys and handed the database to a node that can before it stops");
                return;
            }
            Ok(false) => refused,
            Err(error) => error,
        };
        self.left_behind(db_id, &error);
    }

    fn left_behind(&self, db_id: DatabaseId, error: &Anomaly) {
        let quarantined = error.has_detail(public::QUARANTINED);
        match step::left_why(quarantined, self.residency.seats().held(Db(db_id.uuid())).is_some()) {
            0 => tracing::error!(%db_id, "A drain found this database quarantined; no node serves it until its quarantine is cleared"),
            1 => tracing::error!(%db_id, code = error.code.name,
                "A drain could not move this database; this node serves it until it stops, and then the next request moves it"),
            _ => tracing::warn!(%db_id, code = error.code.name, "No node confirmed before the drain ended that it took a database which this node fenced to move it; if none did, the first request after this node has left wakes it"),
        }
    }

    /// Starts to move the held databases at the drain rate, up to [`MOVES_PER_NODE`] at once to each node, so a node that
    /// hangs holds up only the databases that go to it. Sends on each whose move failed before its fence.
    async fn move_held(&self, stayed: mpsc::UnboundedSender<(DatabaseId, Anomaly)>, stuck: &mut BTreeSet<DatabaseId>) {
        let mut held = self.residency.held_page(None, usize::MAX);
        held.retain(|(db_id, _)| !stuck.contains(db_id));
        largest_first(&mut held);
        let mut by_node = BTreeMap::<Option<String>, Vec<DatabaseId>>::new();
        for (db_id, _) in held {
            let node = self.successor(db_id).map(|peer| peer.node().as_str().to_owned());
            by_node.entry(node).or_default().push(db_id);
        }
        let (turn, stayed) = (&tokio::sync::Mutex::new(()), &stayed);
        let failed = in_groups(by_node.into_values(), MOVES_PER_NODE, |db_id| async move {
            {
                let _turn = turn.lock().await;
                self.dialer.monotonic().sleep(self.pace).await;
            }
            self.move_one(db_id, stayed).await.then_some(db_id)
        }).await;
        stuck.extend(failed);
    }

    /// Whether the move of `db_id` failed. Its successors are chosen now, because the membership can have changed since the
    /// drain began.
    async fn move_one(&self, db_id: DatabaseId, stayed: &mpsc::UnboundedSender<(DatabaseId, Anomaly)>) -> bool {
        let budget = &DispatchBudget::within(self.dialer.monotonic(), TAKEOVER_WITHIN);
        let successors = self.successors(db_id);
        let moved = if successors.is_empty() {
            self.residency.park(db_id).await
        } else {
            // A database that this node does not hold is what a drain wants.
            self.hand_over_to(db_id, &successors, budget, crate::lifecycle::acts::MoveFenceTarget::AnyHeld, OwedJobs::Planned).await.map(|handed| match handed { HandedOver::Taken | HandedOver::NotHeld => () })
        };
        let Err(error) = moved else { return false };
        if self.residency.key_seat(db_id).is_none() {
            self.left_behind(db_id, &error);
        } else if let Err(unsent) = stayed.unbounded_send((db_id, error)) {
            let (db_id, error) = unsent.into_inner();
            self.left_behind(db_id, &error);
        }
        true
    }
}

/// Runs `act` on every item, up to `at_once` of one group together. No group waits for another. Collects what `act` gives.
async fn in_groups<T, R, F: Future<Output = Option<R>>>(
    groups: impl IntoIterator<Item = Vec<T>>, at_once: usize, act: impl Fn(T) -> F,
) -> Vec<R> {
    let act = &act;
    let mut running = FuturesUnordered::new();
    for group in groups {
        running.push(async move {
            let (mut waiting, mut started, mut given) = (group.into_iter(), FuturesUnordered::new(), Vec::new());
            loop {
                while step::has_room(started.len(), at_once) && let Some(item) = waiting.next() { started.push(act(item)); }
                match started.next().await {
                    Some(one) => given.extend(one),
                    None => return given,
                }
            }
        });
    }
    let mut all = Vec::new();
    while let Some(given) = running.next().await { all.extend(given); }
    all
}

/// Maps a seated maintenance pass outcome to a durable `DueRunner` [`FireOutcome`].
///
/// Quiet databases with surviving bounded receipt horizons return `RetryAt { at_micros }` instead
/// of `Done`, so early coalesced fires, fast host wall clocks, and multi-horizon files re-arm the
/// maintenance timer rather than deleting it permanently.
fn maintenance_fire_outcome(
    work: &crate::maintenance::due_runner::MaintenanceWork,
    progress: crate::peer::MaintenanceProgress,
    now_millis: i64,
    retry_delay_millis: u32,
) -> crate::maintenance::due_runner::FireOutcome {
    use crate::maintenance::due_runner::{FireOutcome, MaintenanceWork};

    let left = match Left::from(progress) {
        Left::Until(at_micros) => Left::Until(crate::maintenance::pacing::pacing_millis(at_micros)),
        left => left,
    };
    match fires(left, matches!(work, MaintenanceWork::ActivateIndex(_)), now_millis, retry_delay_millis) {
        Fires::Done => FireOutcome::Done,
        Fires::NotYet => FireOutcome::NotYet,
        Fires::Later(at) => FireOutcome::Later { at },
    }
}

impl From<MaintenanceProgress> for Left {
    fn from(progress: MaintenanceProgress) -> Self {
        match progress {
            MaintenanceProgress::Done => Self::Nothing,
            MaintenanceProgress::RetrySoon => Self::More,
            MaintenanceProgress::RetryAt { at_micros } => Self::Until(at_micros),
            MaintenanceProgress::StillRunning => Self::GoesOn,
        }
    }
}

impl From<Left> for MaintenanceProgress {
    fn from(left: Left) -> Self {
        match left {
            Left::Nothing => Self::Done,
            Left::More => Self::RetrySoon,
            Left::Until(at_micros) => Self::RetryAt { at_micros },
            Left::GoesOn => Self::StillRunning,
        }
    }
}

/// The databases with the most bytes to flush move first.
fn largest_first(held: &mut [(DatabaseId, u64)]) {
    let before = |left: &(DatabaseId, u64), right: &(DatabaseId, u64)| {
        step::moves_before(left.1, u128::from_be_bytes(left.0.0), right.1, u128::from_be_bytes(right.0.0))
    };
    held.sort_unstable_by(|left, right| before(right, left).cmp(&before(left, right)));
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
                mover.move_all(&mut BTreeSet::new()).await;
            }
            Standing::Expired => {
                tracing::error!("The node certificate expired; the node exits");
                mover.exit.cancel();
                return;
            }
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => return,
            _ = mover.exit.cancelled() => return,
            changed = standing.changed() => if changed.is_err() { return },
        }
    }
}

/// Drains the node once the cell no longer admits its build to write, so admitted nodes take its databases.
pub(super) async fn watch_store_admission(
    mover: &Mover, mut admitted: tokio::sync::watch::Receiver<bool>, cancellation: CancellationToken,
) {
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => return,
        _ = mover.exit.cancelled() => return,
        excluded = admitted.wait_for(|admitted| !admitted) => if excluded.is_err() { return },
    }
    tracing::error!("The cell no longer admits this node's build; handing off every holding, then the node exits");
    mover.drain().await;
}

#[cfg(test)]
#[test]
fn a_drain_moves_the_largest_first() {
    let [first, second, third] = [1, 2, 3].map(DatabaseId::from_log_number);
    let mut held = [(first, 1), (second, 1), (third, 5)];
    largest_first(&mut held);
    assert_eq!(held, [(third, 5), (first, 1), (second, 1)]);
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn a_node_that_hangs_holds_up_only_its_own_moves() {
    let started = tokio::time::Instant::now();
    let (running, most) = (std::cell::Cell::new(0), std::cell::Cell::new(0));
    let (running, most) = (&running, &most);
    let hung: Vec<_> = (0..8).map(|_| 30).collect();
    let mut ended = in_groups([hung, vec![1; 8]], 4, |seconds| async move {
        running.set(running.get() + 1);
        most.set(most.get().max(running.get()));
        tokio::time::sleep(Duration::from_secs(seconds)).await;
        running.set(running.get() - 1);
        Some((seconds, started.elapsed().as_secs()))
    }).await;
    ended.sort_unstable();
    assert_eq!(ended.iter().filter(|(seconds, _)| *seconds == 1).map(|(_, at)| *at).collect::<Vec<_>>(), [1, 1, 1, 1, 2, 2, 2, 2]);
    assert_eq!(ended.last(), Some(&(30, 60)));
    assert_eq!(most.get(), 8);
}

#[cfg(test)]
#[test]
fn quiet_maintenance_progress_rearms_for_early_fast_clock_and_multi_horizon_receipts() {
    use crate::maintenance::due_runner::{FireOutcome, MaintenanceWork};
    use rtdb_domain::typed_tables::{IndexActivation, TableName};

    let pass = MaintenanceWork::Pass;
    let expiry = MaintenanceWork::ActivateIndex(IndexActivation {
        table: TableName { schema: "public".into(), name: "items".into() },
        name: "idx".into(),
        declared_at_micros: 10_000_000,
        stamp: [7; 32],
    });

    // Early coalesced fire at t = 5s with a surviving bounded receipt horizon at H = 60.000_001s
    // re-arms at ceiling millis (60_001 ms) instead of settling as Done.
    assert_eq!(
        maintenance_fire_outcome(&pass, MaintenanceProgress::RetryAt { at_micros: 60_000_001 }, 5_000, 1_000),
        FireOutcome::Later { at: 60_001 }
    );

    // Fast host wall clock (now = 60.005s >= H = 60.0s while keeper witness is still behind)
    // re-arms at now + retry_delay (61_005 ms) instead of spinning at 60_000 ms or settling Done.
    assert_eq!(
        maintenance_fire_outcome(&pass, MaintenanceProgress::RetryAt { at_micros: 60_000_000 }, 60_005, 1_000),
        FireOutcome::Later { at: 61_005 }
    );

    // Multi-horizon database after H1 = 10s reclaimed still carries H2 = 120s and re-arms at H2.
    assert_eq!(
        maintenance_fire_outcome(&pass, MaintenanceProgress::RetryAt { at_micros: 120_000_000 }, 11_000, 1_000),
        FireOutcome::Later { at: 120_000 }
    );

    // Keeper uncertainty straddling a horizon or remaining jobs retries after retry_delay.
    assert_eq!(
        maintenance_fire_outcome(&pass, MaintenanceProgress::RetrySoon, 11_000, 1_000),
        FireOutcome::Later { at: 12_000 }
    );

    // Only when no maintenance work and no bounded receipt horizons remain does the timer settle.
    assert_eq!(
        maintenance_fire_outcome(&pass, MaintenanceProgress::Done, 121_000, 1_000),
        FireOutcome::Done
    );

    // Of a pass that goes on nothing is known, so no due ends on it and none counts it as failed.
    for work in [&pass, &expiry] {
        assert_eq!(maintenance_fire_outcome(work, MaintenanceProgress::StillRunning, 11_000, 1_000), FireOutcome::NotYet);
    }

    // Index stage expiry preserves NotYet for early retries and Done once settled.
    assert_eq!(
        maintenance_fire_outcome(&expiry, MaintenanceProgress::RetrySoon, 5_000, 1_000),
        FireOutcome::NotYet
    );
    assert_eq!(
        maintenance_fire_outcome(&expiry, MaintenanceProgress::Done, 10_000, 1_000),
        FireOutcome::Done
    );
}
