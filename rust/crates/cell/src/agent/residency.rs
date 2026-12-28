#[path = "residency_w34_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod residency_w34_step;

use rtdb_value::error::public;
use std::{sync::{Arc, Weak, atomic::{AtomicU64, Ordering}}, time::Duration};

use {logkeeper_proto::Head, logkeeper_contract::{HeadVersion, KeyDigest, SegmentId}};
use futures::future::BoxFuture;
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_identity::Standing;
use rtdb_log::{PoolLog, log_error};
use rtdb_store::register::{Db, Pool};
use {rtdb_storage_encoding::coord::DatabaseId, rtdb_value::error::{Anomaly, Kind, Result, UnsupportedKind}, bijection_effects::Monotonic};
use crate::residency::{Holdings, JobInputs, JobPlan, Residency, ResidencyOverload, ServingAttachment, Usage, needs_reseal};
use crate::residency::occupancy;
use crate::residency::held_step::{Asking, AskingAct, AskingNews};
use crate::residency::visit_step::{Owed, Pauses, SeatUse, crowded_pause, next_visit, park_at};
use rtdb_database::attached::{LocalAttachments, AttachmentOpenPermit};
use rtdb_history::attachment::placement::AttachmentGeneration;
use rtdb_maintenance::jobs::{JobDispatcher, ReceiptWork};
use tokio::{sync::watch::Receiver, time::Instant};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use rtdb_value::timestamp::Timestamp;

use crate::{databases::{WriterDatabases, catalog_name}, decide::Place, peer::Verdict, seat::{Seat, SeatKind}};
use crate::lifecycle::{dispatch_unavailable, tenure::Serving, acts::{Handed, LifecycleActs, WakeBasis}, seats::{Reopening, Rolled, Seats, erase_only_refusal}};
use rtdb_cell_records::outcome::Outcome;
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::{HotWriter, NamedWriter}};
use crate::maintenance::{due_queue::{DueKind, DueMarker}, due_runner::MIN_TICK};

use super::{
    AgentOptions,
    admission::{Activation, Admission, Admitted, Load, store_prefix},
    key_watch::KeySeat,
    pass_step::{NextEnd, left_after},
    residency_step,
    NodePresence,
};

pub(super) const JOB_RETRY_INTERVALS: u32 = 20;

/// What the serving region of a writer just seated here starts from.
struct ServingRegion {
    /// The tenure the writer serves in.
    placement: AttachmentGeneration,
    /// The node's open slot the attachment holds.
    permit: AttachmentOpenPermit,
    feed_key: Vec<u8>,
    /// Fenced segments lie below the writer's (a roll, a failover or a move): its flush covers them at once.
    rolled: bool,
    /// A transient erase-only seat while suspended, with the refusal every other use answers.
    erase_only: Option<Anomaly>,
}

struct Parking { residency: Weak<NodeServing>, db_id: DatabaseId, attachment: Weak<Seat> }

impl Drop for Parking {
    fn drop(&mut self) {
        let Some(residency) = self.residency.upgrade() else { return };
        if let Some((seated, tenancy)) = residency.residency.holdings.lock().get_mut(&self.db_id)
            && self.attachment.ptr_eq(&Arc::downgrade(&seated.seat)) && tenancy.usage == Usage::Parking
        {
            tenancy.usage = Usage::Serving(0);
        }
        residency.residency.parking_finished.notify_waiters();
    }
}

/// Keeps a database in use until an admitted operation releases it.
pub struct InUse { residency: Weak<NodeServing>, db_id: DatabaseId, attachment: Weak<Seat> }

impl InUse {
    /// A birth singleton survives handoff. Confirm the writer which answered this wake
    /// against the very observation from which the singleton was opened.
    pub(crate) async fn require_active_writer(
        &self, scope: &rtdb_cell_registers::records::ServingScope, observed: &rtdb_log::scoped_head::HeadObservation,
    ) -> Result<()> {
        let node = self.residency.upgrade().ok_or_else(not_held)?;
        let seat = self.attachment.upgrade().ok_or_else(not_held)?;
        let epoch = scope.r#ref.writer_epoch;
        seat.writer().require_scope_in_pool(epoch, Some(scope.pool.as_str())).await?;
        let scope_ok = node.active_scope_matches(self.db_id, scope, observed, &seat, epoch);
        let holding_ok = node.active_holding_matches(self.db_id, &seat, epoch);
        if !scope_ok || !holding_ok {
            return Err(not_held());
        }
        Ok(())
    }
}

impl Drop for InUse {
    fn drop(&mut self) {
        let Some(residency) = self.residency.upgrade() else { return };
        if residency.residency.holdings.lock().leave(self.db_id, &self.attachment, tokio::time::Instant::from_std(residency.monotonic.now().into_std())) {
            residency.residency.rescheduled.notify_one();
        }
    }
}

/// The held seat that a request entered, at the epoch it had then.
struct EnteredSeat { hold: InUse, seat: Arc<Seat>, writer_epoch: u64 }

/// One request for a database this node may hold ([`NodeServing::held_verdict`]). [`Asking`] decides.
struct HeldDesk<'a> {
    node: &'a NodeServing,
    db_id: DatabaseId,
    kind: WakeKind,
    budget: &'a DispatchBudget,
    /// `Some` from an entry until the seat proves stale.
    entered: Option<EnteredSeat>,
    /// What answers in place of the held seat. `None` lets the request go on from the head.
    answer: Option<Result<(Verdict, Option<InUse>)>>,
}

impl Sources<Asking, AskingNews> for HeldDesk<'_> {
    fn sources(&mut self, _: &Asking) -> Vec<((), BoxFuture<'_, AskingNews>)> { Vec::new() }
}

impl Desk<Asking, AskingNews> for HeldDesk<'_> {
    fn hear(&mut self, news: AskingNews) -> AskingNews { news }

    async fn carry_out(&mut self, act: AskingAct) -> AskingNews {
        let done = match act {
            AskingAct::Enter => self.enter(),
            AskingAct::Check => self.check().await,
            AskingAct::Release => {
                self.entered = None;
                self.node.acts.release_stale(Db(self.db_id.uuid()), self.budget).await.map(|()| AskingNews::LookAgain)
            }
            AskingAct::AwaitPark => self.await_park().await,
            AskingAct::Follow => self.follow().await,
        };
        done.unwrap_or_else(|error| {
            self.answer = Some(Err(error));
            AskingNews::Settled
        })
    }
}

impl HeldDesk<'_> {
    fn enter(&mut self) -> Result<AskingNews> {
        let (entered, usage, withdrawn, writer_epoch, seat) = {
            let mut holdings = self.node.residency.holdings.lock();
            let entered = holdings.enter(self.db_id, matches!(self.kind, WakeKind::Erasure));
            let Some((seated, current)) = holdings.get(&self.db_id) else { return Ok(AskingNews::Settled) };
            (entered, current.usage, occupancy(&seated.seat) == rtdb_writer::SeatOccupancy::HandedOff, seated.writer_epoch(), Arc::clone(&seated.seat))
        };
        match entered {
            Some(attachment) => {
                let hold = InUse { residency: self.node.me.clone(), db_id: self.db_id, attachment: attachment? };
                self.entered = Some(EnteredSeat { hold, seat, writer_epoch });
                Ok(AskingNews::Entered)
            }
            None => AskingNews::unentered(usage == Usage::Parking, withdrawn).ok_or_else(not_held),
        }
    }

    async fn check(&self) -> Result<AskingNews> {
        let (node, db) = (self.node, Db(self.db_id.uuid()));
        let Some(EnteredSeat { seat, writer_epoch, .. }) = &self.entered else { return Err(not_held()) };
        let Some(observed) = node.seats.observe(db).await? else { return Ok(AskingNews::checked_head(None)) };
        let seats_serves = node.seats.serves(db, &observed, seat, *writer_epoch).await?.is_some();
        let (same_seat, epoch_matches) = node.holding_seat_match(self.db_id, seat, *writer_epoch);
        let serves = residency_step::held_seat_serves(seats_serves, occupancy(seat).holds(*writer_epoch), same_seat, epoch_matches);
        Ok(AskingNews::checked_head(Some(serves)))
    }

    /// Waits while the seat parks. A concurrent wake can seat the Sealed successor after the idle park.
    async fn await_park(&self) -> Result<AskingNews> {
        let residency = &self.node.residency;
        let finished = residency.parking_finished.notified();
        tokio::pin!(finished);
        // A park that ends after this look wakes the wait.
        finished.as_mut().enable();
        let parking = residency.holdings.lock().get(&self.db_id).is_some_and(|(_, current)| current.usage == Usage::Parking);
        if parking { self.budget.run(finished).await.ok_or_else(dispatch_unavailable)?; }
        Ok(AskingNews::LookAgain)
    }

    async fn follow(&mut self) -> Result<AskingNews> {
        let node = self.node;
        let writer = handed_off_writer(node.log(), Db(self.db_id.uuid()), node.seats.me()).await?.ok_or_else(not_held)?;
        let to = node.presence.node_of(node.seats.cell(), writer, self.budget).await;
        self.answer = Some(Ok((Verdict::Redirect { to }, None)));
        Ok(AskingNews::Settled)
    }
}

/// The reason a client or peer asks this node to serve a database.
#[derive(Clone, Copy)]
pub enum WakeKind {
    Demand,
    Erasure,
}

pub struct NodeServing {
    me: Weak<NodeServing>,
    monotonic: Arc<dyn Monotonic>,
    acts: Arc<LifecycleActs>,
    seats: Arc<Seats>,
    presence: Arc<NodePresence>,
    standing: Receiver<Standing>,
    databases: Arc<dyn WriterDatabases>,
    jobs: Arc<JobDispatcher>,
    asked_passes: Arc<super::asked_passes::AskedPasses>,
    attachments: Arc<dyn LocalAttachments>,
    control: Arc<crate::peer::control_client::ControlLifecycleClient>,
    residency: Arc<Residency>,
    /// This node's pool reads: the databases it follows to serve reads of databases it does not write.
    reads: Arc<crate::pool_reads::PoolReads>,
    admission: Admission,
    cover_failures: AtomicU64,
    job_delay: Duration,
    tick: Duration,
    idle_park: Duration,
}

impl NodeServing {
    pub(super) fn new(
        me: Weak<Self>, monotonic: Arc<dyn Monotonic>, acts: Arc<LifecycleActs>, seats: Arc<Seats>,
        presence: Arc<NodePresence>, standing: Receiver<Standing>, databases: Arc<dyn WriterDatabases>,
        jobs: Arc<JobDispatcher>, asked_passes: Arc<super::asked_passes::AskedPasses>, attachments: Arc<dyn LocalAttachments>,
        control: Arc<crate::peer::control_client::ControlLifecycleClient>,
        options: &AgentOptions, views: crate::cut_views::CutViews,
    ) -> Self {
        let admission = Admission::new(options.admission, Arc::clone(&monotonic));
        let reads = Arc::new(crate::pool_reads::PoolReads::new(crate::pool_reads::PoolReadsParts {
            cell: seats.cell().clone(), registers: seats.registers().clone(), views,
            max_followed: options.admission.max_followed,
        }));
        Self {
            residency: Arc::clone(acts.residency()),
            me, monotonic, acts, seats, presence, standing, databases, jobs, asked_passes, attachments, control, reads,
            admission,
            cover_failures: AtomicU64::new(0),
            job_delay: options.job_every,
            tick: options.reseal_every.max(MIN_TICK),
            idle_park: options.idle_park,
        }
    }

    fn may_hold_now(&self) -> bool {
        residency_step::node_may_hold(self.presence.is_draining(), self.standing.borrow().may_hold())
    }

    fn active_scope_matches(
        &self,
        db_id: DatabaseId,
        scope: &rtdb_cell_registers::records::ServingScope,
        observed: &rtdb_log::scoped_head::HeadObservation,
        seat: &Arc<Seat>,
        epoch: u64,
    ) -> bool {
        let serving_active = Serving::read(occupancy(seat).epoch(), self.seats.names_active(observed, seat, epoch)).is_some();
        residency_step::active_writer_scope_matches(
            scope.r#ref.database_id == Db(db_id.uuid()),
            &scope.pool == self.seats.pool(),
            &scope.cell == self.seats.cell(),
            self.may_hold_now(),
            serving_active,
        )
    }

    fn active_holding_matches(&self, db_id: DatabaseId, seat: &Arc<Seat>, epoch: u64) -> bool {
        let holdings = self.residency.holdings.lock();
        let Some((current, attachment)) = holdings.get(&db_id) else { return false };
        let serving_count = match attachment.usage { Usage::Serving(n) => n, Usage::Parking => 0 };
        residency_step::active_writer_holding_matches(
            Arc::ptr_eq(&current.seat, seat),
            current.writer_epoch() == epoch,
            attachment.erase_only.is_some(),
            serving_count,
        )
    }

    fn holding_seat_match(&self, db_id: DatabaseId, seat: &Arc<Seat>, epoch: u64) -> (bool, bool) {
        self.residency.holdings.lock().get(&db_id).map_or((false, false), |(current, _)| {
            (Arc::ptr_eq(&current.seat, seat), current.writer_epoch() == epoch)
        })
    }

    pub fn acts(&self) -> &Arc<LifecycleActs> { &self.acts }
    pub fn seats(&self) -> &Arc<Seats> { &self.seats }
    /// The table of this node's held databases, which a writer tenure signer reads its seat from.
    pub fn table(&self) -> &Arc<Residency> { &self.residency }
    fn log(&self) -> &PoolLog { self.seats.pool_log() }
    pub(super) fn standing(&self) -> Receiver<Standing> { self.standing.clone() }
    pub(super) fn utilization(&self) -> f64 {
        self.admission.utilization(self.load(), self.attachments.memory().limit_bytes() as u64)
            .max(self.attachments.open_utilization())
    }

    pub(super) fn held_page(&self, cursor: Option<DatabaseId>, limit: usize) -> Vec<(DatabaseId, u64)> {
        self.residency.holdings.lock().after(cursor).take(limit)
            .map(|(id, seated)| (id, seated.seat.writer().status().unflushed_bytes))
            .collect()
    }

    pub(super) fn seats_in_key_doubt(&self) -> Vec<(DatabaseId, KeySeat)> {
        self.residency.holdings.lock().in_key_doubt().into_iter()
            .map(|(db_id, writer_epoch, segment)| (db_id, KeySeat { writer_epoch, segment }))
            .collect()
    }

    /// The writer that this node still holds for `db_id`, and its segment.
    pub(super) fn key_seat(&self, db_id: DatabaseId) -> Option<KeySeat> {
        let seated = self.residency.get(Db(db_id.uuid()))?.held().filter(|seated| !seated.transient_erase())?;
        let segment = seated.seat.writer().status().segment()?;
        Some(KeySeat { writer_epoch: seated.writer_epoch(), segment })
    }

    /// This node used its keys for `seat`, so a send that was refused for want of one says nothing any more.
    pub(super) fn keys_work(&self, db_id: DatabaseId, seat: KeySeat) {
        if let Some((seated, _)) = self.residency.holdings.lock().get(&db_id).filter(|(seated, _)| seated.writer_epoch() == seat.writer_epoch) {
            seated.seat.writer().status().keys_work(seat.segment);
        }
    }

    pub(super) fn incidents(&self) -> &Arc<dyn rtdb_observe::IncidentSink> { self.databases.collection().incidents() }
    pub(super) fn entropy(&self) -> &dyn bijection_effects::Entropy {
        self.databases.opener().store().keys().entropy().as_ref()
    }

    pub(super) fn monotonic(&self) -> &dyn bijection_effects::Monotonic { self.monotonic.as_ref() }
    pub(super) fn next_deadline(&self) -> Option<Instant> { self.residency.holdings.lock().next_due() }
    pub(super) async fn rescheduled(&self) { self.residency.rescheduled.notified().await; }

    pub fn admission(&self) -> &Admission { &self.admission }
    pub(super) fn control(&self) -> &Arc<crate::peer::control_client::ControlLifecycleClient> { &self.control }
    pub fn cover_failures(&self) -> u64 { self.cover_failures.load(Ordering::Relaxed) }
    #[cfg(any(test, feature = "test-support"))]
    pub fn held_databases(&self) -> Vec<DatabaseId> { self.residency.holdings.lock().after(None).map(|(id, _)| id).collect() }

    pub(super) fn use_holding_for(&self, db_id: DatabaseId, kind: WakeKind) -> Result<Option<InUse>> {
        let Some(entered) = self.residency.holdings.lock().enter(db_id, matches!(kind, WakeKind::Erasure)) else { return Ok(None) };
        Ok(Some(InUse { residency: self.me.clone(), db_id, attachment: entered? }))
    }

    /// This node's pool reads of databases it may not write.
    pub fn reads(&self) -> &Arc<crate::pool_reads::PoolReads> { &self.reads }

    /// Wakes `db_id` here for `kind`: node admission, then the seat (`LifecycleActs::wake`, whose seat report lands
    /// before it answers), then the serving region over the seated writer. The `Standing` the seat commits decides
    /// what it admits: a quarantined or ended database seats no writer, a suspended one only a transient erase-only
    /// seat.
    pub async fn wake(&self, db_id: DatabaseId, kind: WakeKind) -> Result<(Verdict, Option<InUse>)> {
        self.wake_until(db_id, kind, &DispatchBudget::standard(&self.monotonic)).await
    }

    pub(super) async fn wake_until(&self, db_id: DatabaseId, kind: WakeKind, budget: &DispatchBudget) -> Result<(Verdict, Option<InUse>)> {
        let db = Db(db_id.uuid());
        if budget.run(self.reads.attachment_access(db)).await.ok_or_else(dispatch_unavailable)??.is_hidden() {
            return Ok((self.departed_wake(db).await?, None));
        }
        self.wake_admitted(db_id, kind, budget).await
    }

    /// A departed database has no local attachment. Its published binding can still answer a wake with a redirect.
    async fn departed_wake(&self, db: Db) -> Result<Verdict> {
        use crate::head_evidence;
        use rtdb_cell_registers::records::Departure;

        let registers = self.seats.registers();
        let records = registers.control_records();
        let (cell, source) = (self.seats.cell(), self.seats.pool());
        if !records.has_move_from(cell, source, db).await? {
            return self.unplaced(db).await;
        }
        let Ok(binding) = head_evidence::binding_for(registers.directory(), cell, db, |_| true, |_| Ok(true), |_, _| Ok(true)).await? else {
            return self.unplaced(db).await;
        };
        let Some(observed) = self.seats.observe(db).await? else { return self.unplaced(db).await };
        self.log().database(db.0).require_not_moving(&observed.head).await.map_err(log_error)?;
        Ok(match records.departure(cell, source, db, || crate::head_evidence::route_holder(&observed.head)).await? {
            Departure::Moved(route) => match residency_step::departed_move_verdict(route.pool == binding.pool, route.generation == binding.route_generation) {
                residency_step::DepartedMoveVerdict::Moved => Verdict::Moved { pool: route.pool, route_generation: route.generation },
                residency_step::DepartedMoveVerdict::InFlight => return Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_IN_FLIGHT, "The wake observed a change to the database's route")),
            },
            Departure::Gone => Verdict::Gone,
        })
    }

    /// Only an end, or no birth record, answers `Gone`. A birth or a disposal that is under way is asked again.
    async fn unplaced(&self, db: Db) -> Result<Verdict> {
        let told = self.reads.unplaced(db).await?;
        if told.is_gone() { Ok(Verdict::Gone) } else { Err(told) }
    }

    /// The wake of a database whose use the caller already admitted.
    async fn wake_admitted(&self, db_id: DatabaseId, kind: WakeKind, budget: &DispatchBudget) -> Result<(Verdict, Option<InUse>)> {
        let db = Db(db_id.uuid());
        if budget.expired() { return Err(dispatch_unavailable()); }
        if !self.may_hold_now() { return Ok((Verdict::Redirect { to: None }, None)); }
        if let Some(verdict) = self.held_verdict(db_id, kind, budget).await { return verdict; }
        let node = self.me.upgrade().ok_or_else(not_held)?;
        let budget = budget.clone();
        self.acts.started().to_its_end(async move { node.seat_and_serve(db, kind, &budget).await }).await
    }

    /// The seat of an admitted wake and the serving region over it.
    async fn seat_and_serve(&self, db: Db, kind: WakeKind, budget: &DispatchBudget) -> Result<(Verdict, Option<InUse>)> {
        let basis = self.wake_basis(db, budget).await;
        let activation = match residency_step::wake_activation_kind(matches!(basis, WakeBasis::Absent(_))) {
            residency_step::WakeActivation::Failover => Activation::Failover,
            residency_step::WakeActivation::Wake => Activation::Wake,
        };
        let admitted = match budget.run(self.admit(activation, db)).await.ok_or_else(dispatch_unavailable)? {
            Ok(admitted) => admitted,
            Err(cause) => return Ok((Verdict::Overloaded { dim: cause.dimension().into() }, None)),
        };
        let seat = match kind {
            WakeKind::Erasure => SeatKind::Erasure,
            WakeKind::Demand => SeatKind::Serving,
        };
        if budget.expired() { return Err(dispatch_unavailable()); }
        // The tick parks a writer that nothing serves and nobody uses. This one is about to be served.
        let kept = self.residency.tenancy(db);
        let outcome = self.acts.wake(db, basis, seat).await;
        let answer = self.serving(db, kind, outcome, budget).await;
        drop((admitted, kept));
        answer
    }

    /// Seats the successor at the predecessor pinned by the source writer.
    /// A database held here for a transient erase answers `rtdb/suspended`.
    pub async fn seal_handoff(&self, db_id: DatabaseId, handed: HeadVersion, last_writer: KeyDigest) -> Result<(Verdict, Option<InUse>)> {
        let budget = &DispatchBudget::standard(&self.monotonic);
        if !self.may_hold_now() { return Ok((Verdict::Redirect { to: None }, None)); }
        let db = Db(db_id.uuid());
        if let Some(verdict) = self.held_verdict(db_id, WakeKind::Demand, budget).await {
            return verdict;
        }
        let node = self.me.upgrade().ok_or_else(not_held)?;
        let handed = Handed { version: handed.0, last_writer };
        let budget = budget.clone();
        self.acts.started().to_its_end(async move { node.take_handoff(db, handed, &budget).await }).await
    }

    /// Uses this node's segment keys once for `asker`, the writer of the head that `asked` names, as a takeover would:
    /// it reads that segment's key, then creates and deletes one of its own (`logkeeper::Log::probe_keys`). `Ok` is about
    /// this moment. A node that would refuse the handoff proves nothing.
    pub async fn prove_keys(&self, asked: &crate::peer::ProbeKeys, asker: KeyDigest) -> Result<()> {
        let successor_matches = !(asked.successor != self.seats.me());
        if !residency_step::prove_keys_admitted(self.may_hold_now(), successor_matches) {
            return Err(not_held());
        }
        let segment = SegmentId(asked.segment.as_u128());
        DispatchBudget::standard(&self.monotonic)
            .run(self.prove_keys_observed(asked, asker, segment))
            .await
            .ok_or_else(dispatch_unavailable)?
    }

    async fn prove_keys_observed(&self, asked: &crate::peer::ProbeKeys, asker: KeyDigest, segment: SegmentId) -> Result<()> {
        let head = self.seats.observe(asked.db).await?.ok_or_else(not_held)?.into_head();
        let named = head.version.0 == asked.head && head.value.segment().is_some_and(|current| current.id == segment)
            && matches!(&head.value, Head::Open { writer, .. } if *writer == asker);
        if !named {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::WRITER_MOVING, "The head is not the one the question names"));
        }
        self.log().database(asked.db.0).probe_keys(segment).await
    }

    async fn take_handoff(&self, db: Db, handed: Handed, budget: &DispatchBudget) -> Result<(Verdict, Option<InUse>)> {
        let admitted = match budget.run(self.admit(Activation::Failover, db)).await.ok_or_else(dispatch_unavailable)? {
            Ok(admitted) => admitted,
            Err(cause) => return Ok((Verdict::Overloaded { dim: cause.dimension().into() }, None)),
        };
        let kept = self.residency.tenancy(db);
        let outcome = self.acts.handoff(db, handed).await;
        let answer = self.serving(db, WakeKind::Demand, outcome, budget).await;
        drop((admitted, kept));
        answer
    }

    /// Starts the serving region of a wake or handoff that answered `Writing`, unless it already serves.
    async fn serving(&self, db: Db, kind: WakeKind, outcome: Result<Outcome<Db, Pool>>, budget: &DispatchBudget) -> Result<(Verdict, Option<InUse>)> {
        if matches!(&outcome, Ok(Outcome::Writing { .. })) {
            let (hold, writer_epoch) = self.serve_seated(db, kind).await?;
            return Ok((self.accept(db, writer_epoch), Some(hold)));
        }
        Ok((self.verdict(db, outcome, budget).await?, None))
    }

    /// The verdict over the writer held here, accepted only while the head names that writer's own tenure: a head this
    /// node won again since the hold began, or that left it, is not the one the held writer may answer for. Such a
    /// writer is released, and `None` lets the caller wake from the head as it is.
    /// Once the adapter handoff withdraws a writer, redirects follow the successor's checked head.
    async fn held_verdict(&self, db_id: DatabaseId, kind: WakeKind, budget: &DispatchBudget) -> Option<Result<(Verdict, Option<InUse>)>> {
        let mut desk = HeldDesk { node: self, db_id, kind, budget, entered: None, answer: None };
        match drive_exclusive(Asking::Entering, &mut desk, &mut ()).await {
            Asking::Accepted => desk.entered.map(|entered| {
                Ok((self.accept(Db(db_id.uuid()), entered.writer_epoch), Some(entered.hold)))
            }),
            _ => desk.answer,
        }
    }

    /// `Accept` at the serving scope of the held writer's tenure.
    fn accept(&self, db: Db, writer_epoch: u64) -> Verdict {
        Verdict::Accept {
            scope: rtdb_cell_registers::records::ServingScope {
                r#ref: rtdb_cell_registers::records::ScopeRef { database_id: db, writer_epoch },
                pool: self.seats.pool().clone(),
                cell: self.seats.cell().clone(),
            },
        }
    }

    /// The verdict of a wake, takeover or handoff seal of `db` that seated no writer here ([`Self::serving`]).
    async fn verdict(&self, db: Db, outcome: Result<Outcome<Db, Pool>>, budget: &DispatchBudget) -> Result<Verdict> {
        match outcome {
            Ok(Outcome::Redirect { writer }) => Ok(Verdict::Redirect { to: self.presence.node_of(self.seats.cell(), writer, budget).await }),
            // The source's head names only the next pool of a chain of moves; the route names where it lives now.
            Ok(Outcome::Elsewhere { .. }) => {
                let records = self.seats.registers().control_records();
                let observed = self.seats.observe(db).await?.ok_or_else(not_held)?;
                Ok(match records.departure(self.seats.cell(), self.seats.pool(), db, || crate::head_evidence::route_holder(&observed.head)).await? {
                    rtdb_cell_registers::records::Departure::Moved(route) => {
                        Verdict::Moved { pool: route.pool, route_generation: route.generation }
                    }
                    rtdb_cell_registers::records::Departure::Gone => Verdict::Gone,
                })
            }
            Ok(Outcome::Gone) => Ok(Verdict::Gone),
            Ok(_) => Ok(Verdict::Redirect { to: None }),
            Err(error) if error.is(&Kind::Unsupported(UnsupportedKind::BehindSchema)) => Ok(Verdict::Redirect { to: None }),
            Err(error) => Err(error),
        }
    }

    /// The writer key of `db`'s head when another node writes it.
    pub async fn remote_writer(&self, db: Db) -> Result<Option<KeyDigest>> {
        Ok(match self.acts.locate(db).await? {
            Some((_, Place::Writer(writer))) => Some(writer),
            _ => None,
        })
    }

    /// The wake's basis. When `db`'s checked head is `Open` for another node's writer, Membership resolves that exact
    /// writer, bound to its node by the genesis's verified writer binding, and only its settled absence lets the wake
    /// fence it. The keepers then compare the same head version. A live or unresolved writer gets a redirect.
    async fn wake_basis(&self, db: Db, budget: &DispatchBudget) -> WakeBasis {
        let log = self.log().database(db.0);
        let head = match budget.run(log.head()).await {
            Some(Ok(head)) if matches!(&head.value, Head::Open { writer, .. } if *writer != self.seats.me()) => head,
            _ => return WakeBasis::Ordinary,
        };
        let Some(subject) = HotWriter::bound(&log, &head) else { return WakeBasis::Ordinary };
        match self.presence.writer_standing(self.seats.cell(), subject, budget).await {
            NamedWriter::Absent(absence) => {
                absence.trace_nomination();
                WakeBasis::Absent(absence)
            }
            NamedWriter::Live | NamedWriter::Unknown => WakeBasis::Ordinary,
        }
    }

    /// Node admission over the node's budgets (`admission::decide`): a recovery queues where a wake refuses.
    /// Under awake-state pressure (`open >= max_open` or `memory_available <= memory_per_open`), parks
    /// oldest-idle serving seats first before refusing `ResidencyOverload::AwakeState`.
    async fn admit(&self, activation: Activation, db: Db) -> std::result::Result<Admitted<'_>, ResidencyOverload> {
        if self.admission.is_awake_pressured(self.load()) {
            self.evict_idle_for_pressure(db).await;
        }
        match self.admission.admit(activation, db.0, store_prefix(db.0), || self.load()).await {
            Ok(admitted) => Ok(admitted),
            Err(ResidencyOverload::AwakeState) => {
                if self.evict_idle_for_pressure(db).await > 0 {
                    self.admission.admit(activation, db.0, store_prefix(db.0), || self.load()).await
                } else {
                    Err(ResidencyOverload::AwakeState)
                }
            }
            Err(cause) => Err(cause),
        }
    }

    /// Parks oldest-idle serving databases (`Usage::Serving(0)`) to relieve open-slot or memory pressure
    /// before refusing `ResidencyOverload::AwakeState`.
    pub(crate) async fn evict_idle_for_pressure(&self, exclude: Db) -> usize {
        let exclude_id = DatabaseId::from(exclude.0);
        let victims = self.residency.holdings.lock().lru_idle_victims();
        let mut evicted = 0usize;
        for victim in victims {
            if victim == exclude_id { continue; }
            let force_early = rtdb_buggify::buggify!("cell.residency.early_pressure_evict", 150_000);
            if residency_step::pressure_evict_should_stop(evicted, self.admission.is_awake_pressured(self.load()), force_early) {
                break;
            }
            if self.evict_one_idle_victim(victim).await {
                evicted += 1;
                if !self.admission.is_awake_pressured(self.load()) { break; }
            }
        }
        evicted
    }

    async fn evict_one_idle_victim(&self, victim: DatabaseId) -> bool {
        let Some((serving, transient_erase)) = self.residency.holdings.lock().get(&victim)
            .map(|(seated, att)| (Arc::clone(&seated.seat), att.erase_only.is_some()))
        else {
            return false;
        };
        if residency_step::pressure_evict_needs_plan(transient_erase)
            && let Err(error) = self.plan_jobs_for(victim, Some(&serving)).await
        {
            tracing::warn!(db_id = %victim, code = %error.code.name, "Skipping pressure eviction: maintenance demand publish failed");
            return false;
        }
        match self.park_idle_seat(victim, &serving, transient_erase).await {
            Ok(parked) => parked,
            Err(error) => {
                tracing::warn!(db_id = %victim, code = %error.code.name, "Pressure eviction of an idle seat failed");
                false
            }
        }
    }

    /// Effective `idle_park` duration, tightened adaptively as node open-slot utilization rises above 75%.
    pub(crate) fn effective_idle_park(&self) -> Duration {
        let open = self.residency.holdings.lock().len();
        let base = adaptive_idle_park(self.idle_park, open, self.admission.options().max_open);
        if rtdb_buggify::buggify!("cell.residency.aggressive_idle_park", 80_000) {
            base.min(Duration::from_secs(1))
        } else {
            base
        }
    }

    /// The node's own load, as admission reads it.
    fn load(&self) -> Load {
        let holdings = self.residency.holdings.lock();
        Load {
            memory_available: self.attachments.memory().available_bytes() as u64,
            open: holdings.len(),
            writes_in_flight: holdings.requests,
        }
    }

    /// Rolls `db` if `expected` is still held and must roll (`LifecycleActs::roll_seat`), in place unless its segment
    /// may be fenced, logging a failure: the writer tick's and an append error's check. A roll covers the segment it
    /// left at once, as an open does.
    async fn reseal_for(&self, db: Db, expected: &Arc<Seat>) {
        if rtdb_buggify::buggify!("cell.residency.yield_before_reseal", 150_000) {
            rtdb_effects::yield_now().await;
        }
        // A roll is not a move: a session on the database reads on across the reopen of its serving attachment.
        let db_id = DatabaseId::from(db.0);
        let name = catalog_name(db_id);
        let attachments = Arc::clone(&self.attachments);
        let reopening: Reopening = Box::new(move || attachments.reopen(&name));
        let _kept = self.residency.tenancy(db);
        match self.acts.roll_seat(db, expected, reopening).await {
            Ok(Rolled::InPlace) => self.after_in_place_roll(db, db_id, expected).await,
            Ok(Rolled::Reseated(_reopen)) => self.after_reseated_roll(db).await,
            Ok(Rolled::Kept | Rolled::Released) => {}
            Err(error) => tracing::warn!(%db, code = %error.code.name, "A self-seal failed; the next request or the awake timer seals onward"),
        }
    }

    async fn after_in_place_roll(&self, db: Db, db_id: DatabaseId, expected: &Arc<Seat>) {
        tracing::info!(%db, "The writer rolled onto a fresh segment");
        let serving = self.residency.holdings.lock().get(&db_id)
            .filter(|(seated, _)| Arc::ptr_eq(&seated.seat, expected))
            .map(|(seated, _)| Arc::clone(&seated.seat));
        if let Some(serving) = serving {
            self.cover_rolled(db, serving).await;
        }
    }

    /// Holding the reopen until the fresh writer serves keeps a session of this tenure waiting for it. A takeover
    /// in between serves another epoch, which the session refuses.
    async fn after_reseated_roll(&self, db: Db) {
        tracing::info!(%db, "The writer resealed onto a fresh segment");
        // The fresh writer's serving region covers the fenced segment below it.
        if let Err(error) = self.serve_seated(db, WakeKind::Erasure).await {
            tracing::warn!(%db, code = %error.code.name, "The resealed writer did not start serving; the next request seals onward");
        }
    }

    /// After a writer rolls in place, or opens above a fenced segment (a self-seal, directly or through a wake, or a
    /// failover or a move above another writer's), runs its flush at once (IDEAL §0.1): it cuts a root over that
    /// segment if none covers it yet, and drops it, so an idle awake database keeps no rolled segment's `K_S` until its
    /// next write or its park. The writer is installed and serving by then: a failure is logged and counted, never withdraws it, and
    /// leaves the drop to the next flush, park or roll.
    async fn cover_rolled(&self, db: Db, serving: Arc<Seat>) {
        // Under the turn, so a park never fences the segment under this flush; a writer parked or resealed meanwhile
        // is no longer the one this open or roll left, and its successor covers on its own.
        let Some(tenancy) = self.acts.residency().get(db) else { return };
        let _turn = tenancy.lock_turn().await;
        let current = self.residency.holdings.lock().get(&DatabaseId::from(db.0)).is_some_and(|(seated, _)| Arc::ptr_eq(&seated.seat, &serving));
        if !current { return }
        let flushed = serving.writer().flush().await;
        if let Err(error) = flushed {
            self.cover_failures.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(%db, code = %error.code.name, "The fenced segment below the new writer was not covered and dropped; the next flush drops it");
        }
    }

    /// Starts the serving region over the writer of `db` seated here (`Tenancy::held`), unless it already serves:
    /// the node's open slot is reserved after the seat, and a refused slot or attach releases the seat, leaving the
    /// head `Open{me}` with no writer for the next wake to seal onward.
    async fn serve_seated(&self, db: Db, kind: WakeKind) -> Result<(InUse, u64)> {
        let db_id = DatabaseId::from(db.0);
        let tenancy = self.acts.residency().get(db).ok_or_else(not_held)?;
        let turn = tenancy.lock_turn().await;
        let seated = tenancy.held().ok_or_else(not_held)?;
        let writer_epoch = seated.writer_epoch();
        if self.residency.holdings.lock().get(&db_id).is_some_and(|(current, _)| Arc::ptr_eq(&current.seat, &seated.seat)) {
            return Ok((self.use_holding_for(db_id, kind)?.ok_or_else(not_held)?, writer_epoch));
        }
        let started = async {
            let permit = self.attachments.reserve_open()?.ok_or_else(|| {
                ResidencyOverload::AwakeState.into_anomaly_with("The node has no free database open slot")
            })?;
            let placement = AttachmentGeneration { database: db_id, writer_epoch };
            let erase_only = if seated.transient_erase() {
                erase_only_refusal(seated.grant, &self.log().database(db.0).db)
            } else {
                None
            };
            self.serve(db, Arc::clone(&seated.seat), ServingRegion {
                placement, permit, feed_key: seated.opened.feed_key.clone(), rolled: seated.opened.rolled, erase_only,
            }).await
        }.await;
        if started.is_err() {
            self.seats.release(db).await;
        }
        drop(turn);
        started.map(|hold| (hold, writer_epoch))
    }

    /// Starts the serving region over `serving`, a writer of `db` just seated here: its progress reaches the writer
    /// tick and it is attached to the serving node and held. A serving roll covers its fenced segments.
    async fn serve(&self, db: Db, serving: Arc<Seat>, region: ServingRegion) -> Result<InUse> {
        let ServingRegion { placement, permit, feed_key, rolled, erase_only } = region;
        let db_id = DatabaseId::from(db.0);
        let hold_attachment = Arc::downgrade(&serving);
        self.register_progress_hook(db_id, &serving, hold_attachment.clone());
        let access = self.reads.attachment_access(db).await?;
        self.attachments.attach(catalog_name(db_id), Arc::clone(serving.handle()), placement, permit, access, self.seats.pool().to_string(), feed_key).await?;
        let transient_erase = erase_only.is_some();
        if !self.attach_holding(db_id, &serving, erase_only, rolled) { return Err(not_held()); }
        let hold = InUse { residency: self.me.clone(), db_id, attachment: hold_attachment };
        self.residency.rescheduled.notify_one();
        if residency_step::should_spawn_cover_rolled(rolled, transient_erase) && let Some(residency) = self.me.upgrade() {
            rtdb_effects::task::spawn(async move { residency.cover_rolled(db, serving).await });
        }
        Ok(hold)
    }

    fn register_progress_hook(&self, db_id: DatabaseId, serving: &Arc<Seat>, attachment: Weak<Seat>) {
        let residency = self.me.clone();
        serving.writer().on_local_progress(move || {
            if let Some(residency) = residency.upgrade() {
                residency.appended(db_id, &attachment);
            }
        });
    }

    fn attach_holding(&self, db_id: DatabaseId, serving: &Arc<Seat>, erase_only: Option<Anomaly>, rolled: bool) -> bool {
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        let mut holdings = self.residency.holdings.lock();
        let attached = holdings.attach(db_id, serving, ServingAttachment {
            erase_only, usage: Usage::Serving(1), due: None, appended: None, idle_since: None,
            standing_due: now + STANDING_READ_EVERY, standing_read: now,
            jobs: JobPlan::Deferred { recovering: rolled },
        }, now);
        let effective = adaptive_idle_park(self.idle_park, holdings.len(), self.admission.options().max_open);
        if residency_step::should_tighten_idle_deadlines(attached, effective.as_nanos(), self.idle_park.as_nanos()) {
            holdings.tighten_idle_deadlines(effective, now);
        }
        attached
    }

    pub(super) async fn maintenance_seat(&self, database: DatabaseId, budget: &DispatchBudget) -> Result<(Verdict, Option<InUse>)> {
        self.wake_admitted(database, WakeKind::Demand, budget).await
    }

    pub(super) async fn maintain_held(
        &self,
        hold: InUse,
        work: &crate::maintenance::due_runner::MaintenanceWork,
    ) -> Result<crate::peer::MaintenanceProgress> {
        use crate::peer::MaintenanceProgress;
        use crate::maintenance::due_runner::MaintenanceWork;
        let db = Db(hold.db_id.uuid());
        let seat = hold.attachment.upgrade().ok_or_else(not_held)?;
        if matches!(work, MaintenanceWork::FinishErase) {
            // It waits its turn behind an erase that is under way here. One whose record can still land keeps the due.
            let finished = seat.writer().finish_erases().await?;
            self.require_in_tenure(db, &hold).await?;
            return Ok(if finished { MaintenanceProgress::Done } else { MaintenanceProgress::RetrySoon });
        }
        if matches!(work, MaintenanceWork::PruneHistory) {
            // It leaves a maintenance pass that is running here alone.
            self.prune_seated(db, &seat).await?;
            self.require_in_tenure(db, &hold).await?;
            return Ok(MaintenanceProgress::Done);
        }
        if let Some(done) = self.maintain_special_work(db, &hold, &seat, work).await? {
            return Ok(done);
        }
        self.maintain_held_pass(db, hold, &seat).await
    }

    async fn maintain_activate_index(
        &self,
        db: Db,
        hold: &InUse,
        seat: &Arc<Seat>,
        expiry: &rtdb_domain::typed_tables::IndexActivation,
    ) -> Result<crate::peer::MaintenanceProgress> {
        use crate::peer::MaintenanceProgress;
        use rtdb_typed_model::submit::{Evidence, Refusal, WindowSide};
        let receipt = seat.writer().activate_index_stage(expiry.clone()).await?;
        let applied_or_validated = matches!(receipt.adapter, Some(Evidence::Applied { .. } | Evidence::Validated { .. }));
        let early_window = matches!(receipt.adapter, Some(Evidence::Unrecorded(Refusal::OutsideWindow(WindowSide::Early))));
        match residency_step::activate_stage_outcome(applied_or_validated, early_window) {
            residency_step::ActivateStageOutcome::Retire => self.retire_expired_index_stage(db, hold, seat, expiry).await,
            residency_step::ActivateStageOutcome::RetrySoon => Ok(MaintenanceProgress::RetrySoon),
            residency_step::ActivateStageOutcome::Refused => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::DUE_EXECUTOR,
                format!("Index stage expiry answered {:?}", receipt.adapter),
            )),
        }
    }

    async fn retire_expired_index_stage(
        &self,
        db: Db,
        hold: &InUse,
        seat: &Arc<Seat>,
        expiry: &rtdb_domain::typed_tables::IndexActivation,
    ) -> Result<crate::peer::MaintenanceProgress> {
        use crate::peer::MaintenanceProgress;
        let cancellation = seat.bind_maintenance()?;
        seat.writer().flush().await?;
        let owed = self.jobs.retire_index_stage(db.0, seat.writer(), &expiry.table.table_ref(), &cancellation).await?;
        match residency_step::expire_retire_action(cancellation.is_cancelled(), owed) {
            residency_step::ExpireRetireAction::NotHeld => Err(not_held()),
            residency_step::ExpireRetireAction::RetrySoon => Ok(MaintenanceProgress::RetrySoon),
            residency_step::ExpireRetireAction::Done => {
                self.require_in_tenure(db, hold).await?;
                Ok(MaintenanceProgress::Done)
            }
        }
    }

    async fn maintain_special_work(
        &self,
        db: Db,
        hold: &InUse,
        seat: &Arc<Seat>,
        work: &crate::maintenance::due_runner::MaintenanceWork,
    ) -> Result<Option<crate::peer::MaintenanceProgress>> {
        use crate::peer::MaintenanceProgress;
        use crate::maintenance::due_runner::MaintenanceWork;
        match work {
            MaintenanceWork::ActivateIndex(expiry) => Ok(Some(self.maintain_activate_index(db, hold, seat, expiry).await?)),
            MaintenanceWork::ReplaceDamagedRoot { root } => {
                seat.writer().flush().await?;
                seat.writer().replace_damaged_root(*root).await?;
                self.require_in_tenure(db, hold).await?;
                Ok(Some(MaintenanceProgress::Done))
            }
            MaintenanceWork::SettleHoldLease => {
                let settled = seat.writer().settle_hold_lease().await?;
                self.require_in_tenure(db, hold).await?;
                Ok(Some(if settled { MaintenanceProgress::Done } else { MaintenanceProgress::RetrySoon }))
            }
            MaintenanceWork::RowExpiry => {
                self.require_in_tenure(db, hold).await?;
                let status = seat.writer().status();
                let again = status.expiry_invitation.fired(status.row_expiry_due, self.presence.wall.now().as_micros());
                Ok(Some(again.map_or(MaintenanceProgress::Done, |at_micros| MaintenanceProgress::RetryAt { at_micros })))
            }
            _ => Ok(None),
        }
    }

    async fn maintain_held_pass(
        &self,
        db: Db,
        hold: InUse,
        seat: &Arc<Seat>,
    ) -> Result<crate::peer::MaintenanceProgress> {
        use crate::peer::MaintenanceProgress;
        let cancellation = seat.bind_maintenance()?;
        // Nothing else records an ancestor's erase in a fork that stays awake. Its feeds name the erase from this record on.
        seat.writer().apply_lineage_masks().await?;
        seat.writer().flush().await?;
        // A new witness may be unavailable even while a prior folded floor
        // permits compaction. Run that pass before asking for more time.
        // A pass that failed keeps back no receipt work. Its failure ends the fire, once that work is done.
        let passed = self.jobs.pass(db.0, seat.writer(), &seat.planning, &cancellation).await;
        let owed = !matches!(passed, Ok(false));
        if cancellation.is_cancelled() { return Err(not_held()); }
        self.require_in_tenure(db, &hold).await?;
        let work = self.home_receipt_work(db, seat).await?;
        self.finish_held_pass(db, hold, seat, &cancellation, (passed, owed), work).await
    }

    /// The receipt work of the newest root of `db`, or `None` where its catalog cannot be read now.
    async fn home_receipt_work(&self, db: Db, seat: &Seat) -> Result<Option<ReceiptWork>> {
        Ok(match seat.writer().job_root().await? {
            Some(root) => self.jobs.domain_jobs().receipt_work(db.0, root).await?,
            // No published Home catalog yet. Its first publication arms its own work.
            None => Some(ReceiptWork::default()),
        })
    }

    /// Advances the receipt witness that `work` names, and answers what the pass leaves for its due. `owed` says that a job is
    /// still owed after the jobs `passed`.
    async fn finish_held_pass(
        &self, db: Db, hold: InUse, seat: &Seat, cancellation: &CancellationToken, (passed, owed): (Result<bool>, bool),
        work: Option<ReceiptWork>,
    ) -> Result<crate::peer::MaintenanceProgress> {
        use crate::peer::MaintenanceProgress;
        let progress = match work {
            None => MaintenanceProgress::RetrySoon,
            Some(work) => {
                let more = owed || work.rewrite_pending;
                let next = match work.next_witness {
                    Some(next) => match seat.advance_receipt_witness(next).await? {
                        rtdb_writer::writer::ReceiptWitness::NotDue => NextEnd::Ahead(next.0),
                        rtdb_writer::writer::ReceiptWitness::Advanced(_)
                        | rtdb_writer::writer::ReceiptWitness::RetrySoon => NextEnd::Reached,
                    },
                    None => NextEnd::Never,
                };
                left_after(more, next).into()
            }
        };
        self.reclaim_birth_floor(db).await;
        if cancellation.is_cancelled() { return Err(not_held()); }
        self.require_in_tenure(db, &hold).await?;
        if cancellation.is_cancelled() { return Err(not_held()); }
        passed.map(|_| progress)
    }

    async fn reclaim_birth_floor(&self, db: Db) {
        let Ok(witnessed) = rtdb_log::KeeperTime::new(&self.seats.pool_log().database(db.0)).witness_scope().await else { return };
        let Ok(witness) = rtdb_cell_registers::timing::ForkTimeWitness::from_witnessed(witnessed) else { return };
        if let Err(error) = self.control.reclaim_expired_receipt_births(witness, 64).await {
            tracing::debug!(%db, code = %error.code, "Could not advance Control receipt-birth floor");
        }
    }

    pub(super) async fn run_hold_close(&self, hold: InUse) -> Result<crate::peer::HoldCloseOutcome> {
        let seat = hold.attachment.upgrade().ok_or_else(not_held)?;
        seat.writer().settle_left_family_hold().await?;
        Ok(crate::peer::HoldCloseOutcome::Nothing)
    }

    /// Verifies that the seat `hold` binds still owns `db`'s committed head tenure before a forwarded peer act settles.
    pub(super) async fn require_in_tenure(&self, db: Db, hold: &InUse) -> Result<()> {
        let (serving, writer_epoch) = self.residency.get(db).and_then(|tenancy| tenancy.held())
            .filter(|seated| hold.attachment.ptr_eq(&Arc::downgrade(&seated.seat)))
            .map(|seated| (Arc::clone(&seated.seat), seated.writer_epoch()))
            .ok_or_else(not_held)?;
        let observed = self.seats.observe(db).await?.ok_or_else(not_held)?;
        let serves = self.seats.serves(db, &observed, &serving, writer_epoch).await?;
        let still_held = self.residency.get(db).and_then(|tenancy| tenancy.held())
            .is_some_and(|seated| {
                Arc::ptr_eq(&seated.seat, &serving)
                    && seated.writer_epoch() == writer_epoch
                    && serves.is_some() && occupancy(&serving).holds(writer_epoch)
            });
        if !still_held {
            return Err(not_held());
        }
        Ok(())
    }

    pub(crate) fn domain_jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> {
        self.jobs.domain_jobs()
    }

    pub(super) fn maintenance_retry(&self) -> Duration {
        self.job_delay * JOB_RETRY_INTERVALS
    }

    /// Drives what a raised history floor owes on the writer of `seat`.
    async fn prune_seated(&self, db: Db, seat: &Seat) -> Result<()> {
        seat.writer().flush().await?;
        self.jobs.prune_history(db.0, seat.writer(), &tokio_util::sync::CancellationToken::new()).await?;
        seat.writer().reclaim_keys().await
    }

    pub(super) async fn prune_parked_history(&self, db: Db) -> Result<()> { self.visit_parked(db, false).await.map(drop) }

    /// [`Self::prune_parked_history`] for the due of an unfinished erase. Answers whether that due may go.
    pub(super) async fn finish_parked_erases(&self, db: Db) -> Result<bool> { self.visit_parked(db, true).await }

    /// Opens the parked `db`, does what it owes and parks it again. With `finishes` it answers as `finish_erases` does, whether
    /// or not the park runs.
    async fn visit_parked(&self, db: Db, finishes: bool) -> Result<bool> {
        let database = DatabaseId::from(db.0);
        let kind = WakeKind::Erasure;
        let (_, hold) = self.wake_admitted(database, kind, &DispatchBudget::standard(&self.monotonic)).await?;
        let hold = hold.ok_or_else(not_held)?;
        let handle = hold.attachment.upgrade().ok_or_else(not_held)?;
        let result = async {
            self.prune_seated(db, &handle).await?;
            if finishes { handle.writer().finish_erases().await } else { Ok(true) }
        }.await;
        drop(hold);
        let erase_only = self.residency.holdings.lock().get(&database)
            .filter(|(seated, _)| Arc::ptr_eq(&seated.seat, &handle))
            .map(|(_, holding)| holding.erase_only.is_some());
        if let Some(erase_only) = erase_only {
            self.park_idle_seat(database, &handle, erase_only).await?;
        }
        result
    }

    /// Refreshes the park under the same admission bounds as an ordinary wake.
    pub(crate) async fn refresh_park_recovery(&self, db: Db, expected_version: u64) -> Result<()> {
        if !self.may_hold_now() {
            return Err(not_held());
        }
        let route = self.seats.registers().control_records().read_route(self.seats.cell(), db).await?;
        if route.is_none_or(|route| &route.value.pool != self.seats.pool()) {
            return Err(Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, "The parked database moved to another pool"));
        }
        let node = self.me.upgrade().ok_or_else(not_held)?;
        self.acts.started().to_its_end(async move { node.refresh_parked(db, expected_version).await }).await
    }

    async fn refresh_parked(&self, db: Db, expected_version: u64) -> Result<()> {
        let _admitted = self.admit(Activation::Wake, db).await.map_err(|cause| {
            Anomaly::from_code(public::UNCERTIFIED_COVERAGE.code(),
                format!("No admission for recovery wake of {db}: {}", cause.dimension()))
        })?;
        let _kept = self.residency.tenancy(db);
        let result = self.acts.refresh_park_recovery(db, expected_version).await;
        if result.is_err() {
            self.settle_unparked(db).await;
        }
        result
    }

    /// Reconciles any writer a refused park or refresh left seated without a serving region: a live node serves it
    /// again so its idle tick supervises and parks it; a draining or ineligible node releases it cleanly.
    async fn settle_unparked(&self, db: Db) {
        match residency_step::unserved_seat_action(self.residency.has_unserved_seat(db), self.may_hold_now()) {
            residency_step::UnservedSeatAction::Nothing => {}
            residency_step::UnservedSeatAction::Release => self.acts.release_unserved(db).await,
            residency_step::UnservedSeatAction::Serve => self.serve_unparked(db).await,
        }
    }

    /// Gives a writer that a due seated its serving region, whose tick does the work it came for and parks it when idle.
    /// A node that may serve nothing parks it at once.
    pub(super) async fn serve_woken(&self, db: Db) {
        match residency_step::serve_woken_action(self.may_hold_now()) {
            residency_step::ServeWokenAction::Serve => self.serve_unparked(db).await,
            residency_step::ServeWokenAction::Park => {
                if let Err(error) = self.acts.park_unserved(db).await {
                    tracing::warn!(%db, code = %error.code.name, "A writer that a due seated on a node that stops could not be parked");
                }
            }
        }
    }

    /// Serves the writer a refused park or refresh left seated without a serving region, so its idle tick parks it
    /// again: the act seats one itself, or a fenced roll inside the park replaced the one that served.
    async fn serve_unparked(&self, db: Db) {
        if self.residency.holdings.lock().get(&DatabaseId::from(db.0)).is_some() { return }
        let Some(seated) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else { return };
        let kind = if seated.transient_erase() { WakeKind::Erasure } else { WakeKind::Demand };
        match self.serve_seated(db, kind).await {
            Ok((hold, _)) => drop(hold),
            Err(error) => tracing::warn!(%db, code = %error.code.name, "A writer its park left seated could not start serving again"),
        }
    }

    /// Park of a held database (a drain, a displaced node, or maintenance): `LifecycleActs::park`, whose plan reports
    /// what the parked database owes before and after its seal. Any writer left seated without a serving region on
    /// refusal is served again on an eligible node or released on a draining/displaced one.
    pub async fn park(&self, db_id: DatabaseId) -> Result<()> {
        let db = Db(db_id.uuid());
        self.plan_jobs(db_id).await?;
        let _kept = self.residency.tenancy(db);
        let parked = self.acts.park(db).await.map(drop);
        if parked.is_err() {
            self.settle_unparked(db).await;
        }
        parked
    }

    /// Park when idle (`Open{me} → Sealed{root, through: E}`), once no request uses `expected`: the [`Parking`] guard
    /// keeps requests out until the park's seal lands or fails. A seat replaced by a newer owner before this guard is
    /// taken is left undisturbed.
    /// Returns whether the park ran. A serving writer due for reseal is left to the tick's chores.
    async fn park_idle_seat(&self, db_id: DatabaseId, expected: &Arc<Seat>, transient_erase: bool) -> Result<bool> {
        let parking = {
            let mut holdings = self.residency.holdings.lock();
            let Some((seated, tenancy)) = holdings.get_mut(&db_id) else { return Ok(false) };
            if !Arc::ptr_eq(&seated.seat, expected)
                || tenancy.usage != Usage::Serving(0)
                || tenancy.erase_only.is_some() != transient_erase
                || needs_reseal(seated, tenancy)
            {
                return Ok(false);
            }
            tenancy.usage = Usage::Parking;
            Parking { residency: self.me.clone(), db_id, attachment: Arc::downgrade(&seated.seat) }
        };
        let _kept = self.residency.tenancy(Db(db_id.uuid()));
        let parked = self.acts.park_seat(Db(db_id.uuid()), expected).await;
        drop(parking);
        self.finish_park_seat(Db(db_id.uuid()), parked).await
    }

    async fn finish_park_seat<T>(&self, db: Db, parked: Result<Option<T>>) -> Result<bool> {
        match parked {
            Ok(Some(_)) => Ok(true),
            Ok(None) => Ok(false),
            Err(error) => {
                self.settle_unparked(db).await;
                Err(error)
            }
        }
    }

    /// `due`, most unflushed bytes first (§9 Q7).
    pub(super) fn take_due(&self) -> Vec<DatabaseId> {
        let mut holdings = self.residency.holdings.lock();
        let mut due = holdings.take_due(tokio::time::Instant::from_std(self.monotonic.now().into_std()));
        due.sort_by_cached_key(|db_id| {
            let unflushed = holdings.get(db_id).map_or(0, |(seated, _)| seated.seat.writer().status().unflushed_bytes);
            (std::cmp::Reverse(unflushed), *db_id)
        });
        due
    }

    /// Retries an unsettled park within a tick only while `expected` still owns the holding.
    fn visit_soon_for(&self, db_id: DatabaseId, expected: &Arc<Seat>) {
        let at = tokio::time::Instant::from_std(self.monotonic.now().into_std()) + self.tick;
        let mut holdings = self.residency.holdings.lock();
        if holdings.get(&db_id).is_some_and(|(seated, _)| Arc::ptr_eq(&seated.seat, expected))
            && holdings.schedule(db_id, at)
        {
            self.residency.rescheduled.notify_one();
        }
    }

    fn appended(&self, db_id: DatabaseId, attachment: &Weak<Seat>) {
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        if self.residency.holdings.lock().record_progress(db_id, attachment, now, self.tick) {
            self.residency.rescheduled.notify_one();
        }
    }

    /// When the seat of `tenancy` is due to park, in nanoseconds from `now` ([`park_at`]).
    fn park_due(&self, holdings: &Holdings, tenancy: &ServingAttachment, now: Instant) -> Option<i64> {
        let idle_for = adaptive_idle_park(self.idle_park, holdings.len(), self.admission.options().max_open);
        let used = match tenancy.usage {
            Usage::Serving(0) => SeatUse::Idle { since: tenancy.idle_since.map(|since| nanos_from(now, since)) },
            Usage::Serving(_) | Usage::Parking => SeatUse::Busy,
        };
        park_at(used, tenancy.erase_only.is_some(), nanos(idle_for))
    }

    /// Settle the idle seat or advance a concrete obligation on a serving seat, bound strictly to the `Arc<Seat>`
    /// observed when the visit began so delayed ticks never park, reschedule, or chore a newer owner's seat.
    pub(super) async fn visit(&self, db_id: DatabaseId) {
        let db = Db(db_id.uuid());
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        let (serving, usage, transient_erase, park_due) = {
            let holdings = self.residency.holdings.lock();
            let Some((seated, tenancy)) = holdings.get(&db_id) else { return; };
            (Arc::clone(&seated.seat), tenancy.usage, tenancy.erase_only.is_some(), self.park_due(&holdings, tenancy, now))
        };
        if !self.visit_before_park(db_id, db, &serving, usage, transient_erase, now).await { return; }
        if residency_step::parking_due(park_due) && self.finish_idle_visit(db_id, &serving, transient_erase).await { return; }
        if !residency_step::visit_runs_maintenance(transient_erase, usage == Usage::Parking) { return; }
        let again = self.chores_for(db, &serving).await;
        self.schedule_next_visit(db_id, &serving, again);
    }

    async fn finish_idle_visit(&self, db_id: DatabaseId, serving: &Arc<Seat>, transient_erase: bool) -> bool {
        match self.park_idle_seat(db_id, serving, transient_erase).await {
            Ok(parked) => parked,
            Err(error) => {
                tracing::warn!(%db_id, code = %error.code.name, "Parking an idle seat failed");
                self.visit_soon_for(db_id, serving);
                true
            }
        }
    }

    fn schedule_next_visit(&self, db_id: DatabaseId, serving: &Arc<Seat>, again: bool) {
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        let notify = {
            let mut holdings = self.residency.holdings.lock();
            let Some((seated, tenancy)) = holdings.get(&db_id).filter(|(seated, _)| Arc::ptr_eq(&seated.seat, serving)) else { return };
            let owed = Owed {
                roll: seated.seat.writer().status().roll_due.map(|at| nanos_from(now, at)),
                again,
                park: self.park_due(&holdings, tenancy, now),
                standing_due: nanos_from(now, tenancy.standing_due),
                standing_read: nanos_from(now, tenancy.standing_read),
            };
            // A seat that neither appends nor idles still finds out within a minute that its head left it.
            let pauses = Pauses { again: nanos(self.tick), least: nanos(MIN_TICK), unread: nanos(STANDING_QUIET_EVERY) };
            holdings.schedule(db_id, now + Duration::from_nanos(next_visit(owed, pauses).unsigned_abs()))
        };
        if notify {
            self.residency.rescheduled.notify_one();
        }
    }

    async fn visit_before_park(
        &self,
        db_id: DatabaseId,
        db: Db,
        serving: &Arc<Seat>,
        usage: Usage,
        transient_erase: bool,
        now: Instant,
    ) -> bool {
        if let Err(error) = self.read_standing_for(db, serving, now).await {
            tracing::warn!(%db, code = %error.code.name, "Could not read whether a held database is quarantined");
            self.visit_soon_for(db_id, serving);
            return false;
        }
        if !residency_step::visit_runs_maintenance(transient_erase, usage == Usage::Parking) {
            return true;
        }
        if let Err(error) = self.plan_jobs_for(db_id, Some(serving)).await {
            tracing::warn!(%db, code = %error.code.name, "Could not publish writer maintenance demand");
            self.visit_soon_for(db_id, serving);
            return false;
        }
        if serving.writer().status().compaction_backlog {
            self.start_backlog_compaction(db_id, db, serving);
        }
        if let Err(error) = self.invite_row_expiry(db, serving).await {
            tracing::warn!(%db, code = %error.code.name, "Could not arm the row expiry of a held database");
            self.visit_soon_for(db_id, serving);
            return false;
        }
        true
    }

    /// Releases every seat whose head no read has found here for [`SEAT_UNREAD_FOR`]: another node may have sealed over
    /// it, and an erase that node applies never reaches the live rows held here. The time that passed proves nothing about
    /// the head or about what the keepers still take from this writer. The release only drops memory of this process, and it
    /// is safe either way: the next wake opens through a seal, which fences the segment and keeps what a quorum has. This runs beside the visits, which wait for the keepers one
    /// database at a time, and each release runs on its own, so none waits for another.
    pub(super) fn release_unread(self: &Arc<Self>) {
        let now = Instant::from_std(self.monotonic.now().into_std());
        let Some(before) = now.checked_sub(SEAT_UNREAD_FOR) else { return };
        let unread = self.residency.holdings.lock().unread_since(before);
        for (db_id, seat) in unread {
            let serving = Arc::clone(self);
            rtdb_effects::task::spawn(async move {
                let budget = DispatchBudget::standard(&serving.monotonic);
                match serving.acts.release_seat(Db(db_id.uuid()), &seat, &budget).await {
                    Ok(true) => tracing::warn!(%db_id, "Released a writer whose head could not be read for ten minutes"),
                    Ok(false) => {}
                    Err(error) => tracing::warn!(%db_id, code = %error.code.name, "A writer whose head cannot be read is not released yet"),
                }
            });
        }
    }

    /// The right of a caller whose certificate ends at `deadline`.
    pub(crate) fn right_until(&self, deadline: bijection_effects::Tick) -> DispatchBudget {
        DispatchBudget::until(&self.monotonic, deadline)
    }

    /// Parks every writer here that an act left ([`Residency::left`]). The visits find only a writer with a serving region, so
    /// without this one such a writer would keep its place until the process ends. A drain starts no park of its own here.
    pub(super) fn park_left(&self) {
        if self.presence.is_draining() { return }
        for db in self.residency.left() {
            let acts = Arc::clone(&self.acts);
            rtdb_effects::task::spawn(async move {
                let parking = Arc::clone(&acts);
                if let Err(error) = acts.started().to_its_end(async move { parking.park_left(db).await }).await {
                    tracing::warn!(%db, code = %error.code.name, "A writer that an act left could not be parked");
                }
            });
        }
    }

    /// Every [`STANDING_READ_EVERY`], before the visit parks or rolls: releases the held writer if another node
    /// quarantined its head over an incident of the writer it replaced. Appends schedule visits, so a writer that keeps
    /// acknowledging finds the mark within that period and one tick. A seat that its writer vacated, by a panic too, is
    /// released at once ([`Holdings::reads_standing`]).
    async fn read_standing_for(&self, db: Db, expected: &Arc<Seat>, now: tokio::time::Instant) -> Result<()> {
        let due = self.residency.holdings.lock().reads_standing(DatabaseId::from(db.0), expected, now);
        if !due { return Ok(()); }
        self.acts.release_stale(db, &DispatchBudget::standard(&self.monotonic)).await?;
        if let Some((seated, attachment)) = self.residency.holdings.lock().get_mut(&DatabaseId::from(db.0))
            && Arc::ptr_eq(&seated.seat, expected)
        {
            attachment.standing_due = now + STANDING_READ_EVERY;
            attachment.standing_read = now;
        }
        Ok(())
    }

    /// Keeps a row expiry due armed behind the next expiry of a held database. The writer arms it before its first expiring
    /// row. This covers a seat that opened with such rows, an earlier row and an arm of the writer that failed. A database
    /// without an expiring row arms nothing.
    async fn invite_row_expiry(&self, db: Db, serving: &Arc<Seat>) -> Result<()> {
        let status = serving.writer().status();
        let Some(next) = status.row_expiry_due else { return Ok(()) };
        let Some(at) = status.expiry_invitation.owed(next, self.presence.wall.now().as_micros()) else { return Ok(()) };
        let marker = DueMarker::of_db(self.seats.pool().clone(), crate::maintenance::pacing::pacing_millis(at), DueKind::RowExpiry, db);
        let due = [crate::maintenance::database_dues::DatabaseDue::new(marker, self.presence.node().as_str())];
        self.seats.registers().arm_database_dues(self.seats.cell(), db, Some(self.seats.pool()), &due).await.map(|_| ())?;
        status.expiry_invitation.armed(at);
        Ok(())
    }

    /// Publishes an obligation on real writer progress or a recovering seat before that seat can park.
    pub(super) async fn plan_jobs(&self, db_id: DatabaseId) -> Result<()> {
        self.plan_jobs_for(db_id, None).await
    }

    /// Publishes an obligation only if `expected_epoch` (when `Some`) still owns the local holding.
    pub(super) async fn plan_jobs_for_epoch(&self, db_id: DatabaseId, expected_epoch: Option<u64>) -> Result<()> {
        let expected = match expected_epoch {
            None => None,
            Some(epoch) => {
                let held = self.residency.holdings.lock().get(&db_id)
                    .filter(|(seated, _)| seated.writer_epoch() == epoch)
                    .map(|(seated, _)| Arc::clone(&seated.seat));
                let Some(seat) = held else { return Ok(()) };
                Some(seat)
            }
        };
        self.plan_jobs_for(db_id, expected.as_ref()).await
    }

    fn start_backlog_compaction(&self, db_id: DatabaseId, db: Db, serving: &Arc<Seat>) {
        if self.presence.is_draining() {
            return;
        }
        let Some(pass) = self.asked_passes.try_begin_local(db) else { return };
        let Ok(Some(hold)) = self.use_holding_for(db_id, WakeKind::Demand) else { return };
        if !hold.attachment.ptr_eq(&Arc::downgrade(serving)) {
            return;
        }
        let Some(residency) = self.me.upgrade() else { return };
        let seat = Arc::clone(serving);
        rtdb_effects::task::spawn(async move {
            let _pass = pass;
            let running = Arc::clone(&residency);
            let running_seat = Arc::clone(&seat);
            let result = residency.acts.started().to_its_end(async move {
                running.maintain_held_pass(db, hold, &running_seat).await
            }).await;
            if let Err(error) = result {
                tracing::warn!(%db, code = %error.code.name, "Backlog compaction pass did not finish; maintenance due retries");
                residency.visit_soon_for(db_id, &seat);
            }
        });
    }

    async fn plan_jobs_for(&self, db_id: DatabaseId, expected: Option<&Arc<Seat>>) -> Result<()> {
        let Some((serving, seated_epoch, appended)) = self.plan_jobs_candidate(db_id, expected) else { return Ok(()); };
        let db = Db(db_id.uuid());
        let Some(tenancy) = self.acts.residency().get(db) else { return Ok(()); };
        let _turn = tenancy.lock_turn().await;
        if !self.holding_still_seated(db_id, &serving, seated_epoch) { return Ok(()); }
        let home = serving.writer().job_root().await?;
        let inputs = JobInputs { home, owners: Vec::new(), appended };
        let immediate = serving.writer().status().compaction_backlog;
        if !self.needs_job_report(db_id, &serving, seated_epoch, &inputs, immediate) { return Ok(()); }
        self.arm_maintenance_due(db, immediate).await?;
        self.record_job_report(db_id, &serving, seated_epoch, inputs);
        Ok(())
    }

    fn plan_jobs_candidate(&self, db_id: DatabaseId, expected: Option<&Arc<Seat>>) -> Option<(Arc<Seat>, u64, Option<Instant>)> {
        let holdings = self.residency.holdings.lock();
        let (seated, tenancy) = holdings.get(&db_id)?;
        let expected_matches = expected.is_none_or(|expected| Arc::ptr_eq(&seated.seat, expected));
        let backlogged = seated.seat.writer().status().compaction_backlog;
        if !residency_step::plan_jobs_candidate_eligible(expected_matches, tenancy.erase_only.is_some(), tenancy.jobs.wants_root(tenancy.appended.is_some() || backlogged)) {
            return None;
        }
        Some((Arc::clone(&seated.seat), seated.writer_epoch(), tenancy.appended))
    }

    fn holding_still_seated(&self, db_id: DatabaseId, serving: &Arc<Seat>, seated_epoch: u64) -> bool {
        let (same_seat, epoch_matches) = self.holding_seat_match(db_id, serving, seated_epoch);
        same_seat && epoch_matches
    }

    fn needs_job_report(&self, db_id: DatabaseId, serving: &Arc<Seat>, seated_epoch: u64, inputs: &JobInputs, immediate: bool) -> bool {
        let writer_epoch = match serving.writer().status().role {
            rtdb_writer::Role::Writer(rtdb_storage_encoding::coord::WriterEpoch(epoch)) => Some(epoch),
            _ => None,
        };
        let holdings = self.residency.holdings.lock();
        let Some((seated, current)) = holdings.get(&db_id) else { return false };
        if !residency_step::plan_jobs_epoch_still_active(Arc::ptr_eq(&seated.seat, serving), seated_epoch, seated.writer_epoch(), writer_epoch) {
            return false;
        }
        immediate || !matches!(&current.jobs, JobPlan::Reported(previous) if *previous == *inputs)
    }

    async fn arm_maintenance_due(&self, db: Db, immediate: bool) -> Result<()> {
        let now = rtdb_cell_registers::timing::wall_millis(self.presence.wall.as_ref());
        let delay = if immediate { 0 } else { residency_step::clamp_nonnegative_i64(self.job_delay.as_millis()) };
        let due = [crate::maintenance::database_dues::DatabaseDue::after(
            self.seats.pool(), db, DueKind::Maintenance, now, delay, self.presence.node().as_str(),
        )];
        self.seats.registers().arm_database_dues(self.seats.cell(), db, Some(self.seats.pool()), &due).await.map(|_| ())
    }

    fn record_job_report(&self, db_id: DatabaseId, serving: &Arc<Seat>, seated_epoch: u64, inputs: JobInputs) {
        let mut holdings = self.residency.holdings.lock();
        if let Some((seated, current)) = holdings.get_mut(&db_id)
            && Arc::ptr_eq(&seated.seat, serving) && seated.writer_epoch() == seated_epoch
        {
            current.jobs = JobPlan::Reported(inputs);
        }
    }

    /// Whether the writer `expected` serving `db` here still needs its roll (`SeatStatus::needs_reseal`).
    fn needs_reseal_for(&self, db: Db, expected: &Arc<Seat>) -> bool {
        self.residency.holdings.lock().get(&DatabaseId::from(db.0))
            .is_some_and(|(seated, attachment)| Arc::ptr_eq(&seated.seat, expected) && needs_reseal(seated, attachment))
    }

    /// Observes the seated head and retries a writer roll only while `expected` is still held and owed.
    async fn chores_for(&self, db: Db, expected: &Arc<Seat>) -> bool {
        let serving = self.residency.holdings.lock().get(&DatabaseId::from(db.0))
            .filter(|(seated, _)| Arc::ptr_eq(&seated.seat, expected))
            .map(|(seated, _)| Arc::clone(&seated.seat));
        let Some(serving) = serving else { return false };
        if let Err(error) = serving.writer().observe_head().await {
            tracing::debug!(%db, code = %error.code.name, "A writer tick could not read the head");
        }
        if self.needs_reseal_for(db, &serving) {
            self.reseal_for(db, &serving).await;
        }
        self.needs_reseal_for(db, &serving)
    }

}

/// How often a visited seat reads its head for a quarantine another node wrote. One register read per period and
/// written database.
const STANDING_READ_EVERY: Duration = Duration::from_secs(5);

/// How often a held seat that nothing else visits reads its head.
const STANDING_QUIET_EVERY: Duration = Duration::from_secs(60);

/// How long a writer keeps its database in memory with no read that finds its head still here. A followed replica keeps
/// what it holds as long (`rtdb_database::replica`).
const SEAT_UNREAD_FOR: Duration = Duration::from_secs(600);

/// How often the node looks for such a writer.
pub(super) const UNREAD_SEATS_EVERY: Duration = Duration::from_secs(5);
// Between two looks, and behind one act that has the seat's turn.
const _: () = assert!(rtdb_domain::plaintext_hold::fits(
    SEAT_UNREAD_FOR.saturating_add(UNREAD_SEATS_EVERY).saturating_add(rtdb_cell_registers::timing::ACT_TIMEOUT),
    rtdb_domain::plaintext_hold::PlaintextPlace::WriterRows,
));

fn nanos(duration: Duration) -> i64 { residency_step::clamp_nonnegative_i64(duration.as_nanos()) }

/// `at` in nanoseconds from `now`, negative where it passed.
fn nanos_from(now: Instant, at: Instant) -> i64 {
    residency_w34_step::signed_nanos(at.checked_duration_since(now).map(nanos), nanos(now.saturating_duration_since(at)))
}

/// How long an idle seat stays on a node where `open` of `max_open` places are taken ([`crowded_pause`]).
pub(crate) fn adaptive_idle_park(base: Duration, open: usize, max_open: usize) -> Duration {
    let nanos = |pause: Duration| residency_w34_step::pause_nanos(pause.as_nanos());
    let (open, max_open) = (residency_w34_step::place_count(open), residency_w34_step::place_count(max_open));
    crowded_pause(nanos(base), nanos(MIN_TICK), open, max_open).map_or(base, Duration::from_nanos)
}

/// The writer a request for a handed-off database goes to: the one `db`'s checked head names, if not `me`. `None`
/// while the head still names `me` (the successor has not sealed yet).
async fn handed_off_writer(log: &PoolLog, db: Db, me: KeyDigest) -> Result<Option<KeyDigest>> {
    let log = log.database(db.0);
    let current = log.head().await.map_err(log_error)?;
    rtdb_log::checked_head(&log, &current.value)?;
    Ok(match current.value {
        Head::Open { writer, .. } if writer != me => Some(writer),
        _ => None,
    })
}

pub(super) fn not_held() -> Anomaly {
    Anomaly::route(rtdb_value::error::RouteRefusal::NotHere { redirect: None }, "This node does not write the database")
}

#[cfg(test)]
#[tokio::test]
async fn a_cold_read_only_wake_leaves_job_planning_dormant() {
    let plan = JobPlan::Deferred { recovering: false };
    assert!(!plan.wants_root(false));
    assert!(JobPlan::Deferred { recovering: true }.wants_root(false));
    assert!(plan.wants_root(true));
}

#[cfg(test)]
fn attach_for_test(
    residency: &Residency, db: DatabaseId, seat: Arc<Seat>, erase_only: Option<Anomaly>, at: Instant,
) {
    use crate::residency::{Opened, Seated, TenancyState};

    residency.tenancy(Db(db.uuid())).swap_state(TenancyState::Held(Seated {
        tenure: crate::lifecycle::tenure::Tenure::fixture(occupancy(&seat).epoch().unwrap_or(1)),
        grant: Default::default(),
        seat: seat.clone(),
        kind: if erase_only.is_some() { SeatKind::Erasure } else { SeatKind::Serving },
        opened: Opened { feed_key: Vec::new(), rolled: false },
    }));
    assert!(residency.holdings.lock().attach(db, &seat, ServingAttachment {
        erase_only, usage: Usage::Serving(0), due: None, appended: None, idle_since: Some(at), standing_due: at, standing_read: at,
        jobs: JobPlan::Deferred { recovering: false },
    }, at));
}

#[cfg(test)]
#[tokio::test]
async fn tenancy_cursor_advances_after_a_database_leaves() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let ids = [1, 2, 3].map(DatabaseId::from_log_number);
    let residency = Residency::new(10, 10);
    for id in ids {
        cell.create(id.uuid()).await;
        attach_for_test(&residency, id, Arc::new(Seat::new(cell.reader(id.uuid()).await)), None, Instant::now());
    }

    let page: Vec<_> = residency.holdings.lock().after(None).take(2).map(|(id, _)| id).collect();
    assert_eq!(page, ids[..2]);
    residency.tenancy(Db(ids[1].uuid())).swap_state(crate::residency::TenancyState::Released);
    assert_eq!(residency.holdings.lock().after(Some(ids[1])).map(|(id, _)| id).collect::<Vec<_>>(), [ids[2]]);
}

#[cfg(test)]
#[tokio::test]
async fn requests_and_progress_follow_the_owning_attachment() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(1);
    cell.create(db.uuid()).await;
    let now = Instant::now();
    let residency = Residency::new(10, 10);
    attach_for_test(&residency, db, Arc::new(Seat::new(cell.reader(db.uuid()).await)), None, now);
    let old = residency.holdings.lock().enter(db, false).unwrap().unwrap();
    assert_eq!(residency.holdings.lock().requests, 1);

    attach_for_test(&residency, db, Arc::new(Seat::new(cell.reader(db.uuid()).await)), None, now);
    let mut holdings = residency.holdings.lock();
    let replacement = holdings.enter(db, false).unwrap().unwrap();
    holdings.record_progress(db, &old, now, Duration::from_secs(1));
    assert_eq!(holdings.get(&db).unwrap().1.appended, None);
    holdings.record_progress(db, &replacement, now, Duration::from_secs(1));
    assert_eq!(holdings.get(&db).unwrap().1.appended, Some(now));
    assert!(!holdings.leave(db, &old, now));
    assert_eq!(holdings.requests, 1);
    holdings.take_due(now);
    assert!(holdings.leave(db, &replacement, now));
    assert_eq!(holdings.requests, 0);
    assert_eq!(holdings.take_due(now), vec![db]);
}

#[cfg(test)]
#[tokio::test]
async fn unserved_held_seat_is_distinguished_from_serving_and_released() {
    use crate::residency::{Opened, Seated, TenancyState};

    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db_id = DatabaseId::from_log_number(7);
    let db = Db(db_id.uuid());
    cell.create(db.0).await;
    let residency = Residency::new(10, 10);
    assert!(!residency.has_unserved_seat(db));

    let first = Arc::new(Seat::new(cell.reader(db.0).await));
    let tenancy = residency.tenancy(db);
    tenancy.swap_state(TenancyState::Held(Seated {
        tenure: crate::lifecycle::tenure::Tenure::fixture(1),
        grant: Default::default(),
        seat: Arc::clone(&first),
        kind: SeatKind::Serving,
        opened: Opened { feed_key: Vec::new(), rolled: false },
    }));
    assert!(residency.has_unserved_seat(db), "a Held seat without a serving attachment is unserved");

    let now = Instant::now();
    assert!(residency.holdings.lock().attach(db_id, &first, ServingAttachment {
        erase_only: None, usage: Usage::Serving(0), due: None, appended: None, idle_since: Some(now), standing_due: now,
        standing_read: now, jobs: JobPlan::Deferred { recovering: false },
    }, now));
    assert!(!residency.has_unserved_seat(db), "attaching the serving region clears unserved state");

    // Replacing the seat (as a fenced roll inside park_for does) detaches the serving attachment and leaves the new seat unserved.
    let second = Arc::new(Seat::new(cell.reader(db.0).await));
    tenancy.swap_state(TenancyState::Held(Seated {
        tenure: crate::lifecycle::tenure::Tenure::fixture(1),
        grant: Default::default(),
        seat: second,
        kind: SeatKind::Serving,
        opened: Opened { feed_key: Vec::new(), rolled: true },
    }));
    assert!(residency.has_unserved_seat(db), "a replacement seat without a serving attachment must be reconciled");

    assert!(residency.left().is_empty(), "whoever seated the writer still works on it");
    drop(tenancy);
    assert_eq!(residency.left(), [db], "nobody serves the writer and nobody works on it");
    let tenancy = residency.tenancy(db);
    assert!(tenancy.is_left(), "the pass that parks it is its only user");
    let waiting = residency.tenancy(db);
    assert!(!tenancy.is_left(), "another act has taken it up");
    drop(waiting);

    tenancy.swap_state(TenancyState::Released);
    assert!(!residency.has_unserved_seat(db), "a released tenancy has no unserved seat");
    assert!(residency.left().is_empty());
}

#[cfg(test)]
#[tokio::test]
async fn only_erases_can_hold_a_transient_seat_and_the_last_release_makes_it_due() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(1);
    cell.create(db.uuid()).await;
    let now = Instant::now();
    let deadline = now + Duration::from_secs(60);
    let residency = Residency::new(10, 10);
    let refusal = Anomaly::suspended(&rtdb_value::error::HeldScope {
        database: [1; 16], writer_epoch: 1, pool: "pool".into(), cell: "cell".into(),
    }, None);
    attach_for_test(&residency, db, Arc::new(Seat::new(cell.reader(db.uuid()).await)), Some(refusal), deadline);
    let mut holdings = residency.holdings.lock();
    let refused = holdings.enter(db, false).unwrap().unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
    let first = holdings.enter(db, true).unwrap().unwrap();
    let second = holdings.enter(db, true).unwrap().unwrap();
    assert!(!holdings.leave(db, &first, now));
    assert_eq!(holdings.next_due(), Some(deadline));
    assert!(holdings.leave(db, &second, now));
    assert_eq!(holdings.take_due(now), vec![db]);
}

#[cfg(test)]
#[tokio::test]
async fn a_visit_releases_the_seat_of_a_writer_that_panicked_without_waiting_for_the_next_head_read() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(1);
    cell.create(db.uuid()).await;
    let now = Instant::now();
    let residency = Residency::new(10, 10);
    let seat = Arc::new(Seat::new(cell.writer(db.uuid(), 1).await));
    attach_for_test(&residency, db, Arc::clone(&seat), None, now + Duration::from_secs(60));
    assert!(!residency.holdings.lock().reads_standing(db, &seat, now));

    seat.writer().end_by_panic().await;

    assert!(residency.holdings.lock().reads_standing(db, &seat, now));
    residency.holdings.lock().get_mut(&db).unwrap().1.usage = Usage::Parking;
    assert!(!residency.holdings.lock().reads_standing(db, &seat, now), "a park settles its own seat");
}

#[cfg(test)]
#[test]
fn adaptive_idle_park_tightens_above_high_water_mark() {
    let base = Duration::from_secs(60);
    assert_eq!(adaptive_idle_park(base, 0, 100), base);
    assert_eq!(adaptive_idle_park(base, 75, 100), base);
    let at_80 = adaptive_idle_park(base, 80, 100);
    let at_90 = adaptive_idle_park(base, 90, 100);
    let at_100 = adaptive_idle_park(base, 100, 100);
    assert!(at_80 < base);
    assert!(at_90 < at_80);
    assert!(at_100 < at_90);
    assert!(at_100 >= MIN_TICK);
    let short = Duration::from_millis(2);
    assert!(adaptive_idle_park(short, 100, 100) <= short);
}

#[cfg(test)]
#[tokio::test]
async fn lru_idle_victims_orders_oldest_idle_first_and_skips_active_and_parking_seats() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let ids = [1, 2, 3, 4].map(DatabaseId::from_log_number);
    let residency = Residency::new(10, 10);
    let base = Instant::now();
    for (idx, id) in ids.iter().enumerate() {
        cell.create(id.uuid()).await;
        let idle_at = match idx {
            0 => base + Duration::from_secs(30),
            1 => base + Duration::from_secs(10),
            2 => base + Duration::from_secs(20),
            _ => base + Duration::from_secs(5),
        };
        attach_for_test(&residency, *id, Arc::new(Seat::new(cell.reader(id.uuid()).await)), None, idle_at);
    }
    // Mark ids[3] (oldest idle at +5s) as actively serving a request so it must NOT be evicted.
    let _active = residency.holdings.lock().enter(ids[3], false).unwrap().unwrap();
    assert_eq!(residency.holdings.lock().lru_idle_victims(), vec![ids[1], ids[2], ids[0]]);

    // Mark ids[1] as Parking so it is excluded too.
    residency.holdings.lock().get_mut(&ids[1]).unwrap().1.usage = Usage::Parking;
    assert_eq!(residency.holdings.lock().lru_idle_victims(), vec![ids[2], ids[0]]);
}

/// Paired history (same-node A -> B -> A reincarnation vs same-tenure roll, and stale seat callback isolation):
/// - Without scoped head registers, `WriterHandle::{owns_observed_head, matches_observed_head}` accepts the seat's
///   active segment and in-place rolled segment, yet rejects a new tenure won again on the exact same node and pool.
/// - Replacing a seat detaches the old `Arc<Seat>` so stale callbacks bound to the old seat cannot reschedule,
///   mark progress on, or mutate the replacement owner's holding.
#[cfg(test)]
#[tokio::test]
async fn owned_segment_tenure_rejects_same_node_reincarnation_and_isolates_replacement_callbacks() {
    use logkeeper_proto::{Next, SealEnvelope, Sealed};
    use rtdb_storage_encoding::coord::WriterEpoch;

    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let db = DatabaseId::from_log_number(19);
    cell.create(db.uuid()).await;

    let writer_a = cell.writer(db.uuid(), 1).await;
    let epoch_a = match writer_a.status().role {
        rtdb_writer::Role::Writer(WriterEpoch(epoch)) => epoch,
        other => panic!("expected writer role, got {other:?}"),
    };
    let obs_initial = cell.logs().observer(db.uuid()).observe_head().await.unwrap();
    assert!(writer_a.matches_observed_head(&obs_initial, epoch_a).is_some());
    assert!(writer_a.owns_observed_head(&obs_initial, epoch_a).is_some());

    // A -> B -> A: node 2 takes over, then node 1 wins a brand-new tenure on the exact same node and pool.
    let log_b = cell.logs().database_log(Arc::new(cell.logs().handle(2)), db.uuid());
    let Sealed::Hot { head: hot_b, .. } = log_b
        .heads()
        .seal(SealEnvelope::new(&log_b.log_ref(), obs_initial.head.version, Next::Open { checkpoint: None, last_allowed: None }))
        .await
        .unwrap()
    else {
        panic!("expected Hot B");
    };
    let log_a2 = cell.logs().database_log(Arc::new(cell.logs().handle(1)), db.uuid());
    let Sealed::Hot { .. } = log_a2
        .heads()
        .seal(SealEnvelope::new(&log_a2.log_ref(), hot_b.version, Next::Open { checkpoint: None, last_allowed: None }))
        .await
        .unwrap()
    else {
        panic!("expected Hot A2");
    };
    let obs_a2 = cell.logs().observer(db.uuid()).observe_head().await.unwrap();
    assert!(writer_a.owns_observed_head(&obs_a2, epoch_a).is_none(), "A -> B -> A same-node reincarnation must be rejected");
    assert!(writer_a.matches_observed_head(&obs_a2, epoch_a).is_none());

    // Stale callback isolation: replacing seat_1 with seat_2 prevents old seat_1 handles from mutating seat_2.
    let residency = Residency::new(10, 10);
    let now = Instant::now();
    let seat_1 = Arc::new(Seat::new(writer_a));
    let seat_2 = Arc::new(Seat::new(cell.reader(db.uuid()).await));
    attach_for_test(&residency, db, Arc::clone(&seat_1), None, now);
    let old_weak = Arc::downgrade(&seat_1);
    attach_for_test(&residency, db, Arc::clone(&seat_2), None, now + Duration::from_secs(60));
    assert!(!residency.holdings.lock().record_progress(db, &old_weak, now, Duration::from_millis(50)));
    assert!(residency.holdings.lock().get(&db).is_some_and(|(seated, _)| Arc::ptr_eq(&seated.seat, &seat_2)));
}

#[cfg(test)]
mod handoff_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use {logkeeper_proto::{Heads, Maintenance, Next}, logkeeper_contract::KeyDigest};
    use rtdb_store::register::Db;
    use rtdb_log::{PoolLog, memory::KeeperCell};

    use super::handed_off_writer;

    /// Right after an adapter handoff the old node answers no `Accept`: while the head still names it (the successor
    /// has not sealed), it answers not-held, and once the successor's seal moved the head, a redirect to it.
    #[tokio::test]
    async fn a_handed_off_database_sends_requests_to_the_head_not_to_the_old_writer() {
        let (old_key, new_key): (KeyDigest, KeyDigest) = ([1; 32], [2; 32]);
        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let node = |key: KeyDigest| {
            let handle = keepers.handle(key[0]);
            PoolLog::new(Arc::new(handle), keepers.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, keepers.scope())
        };
        let (old, successor) = (node(old_key), node(new_key));
        let db = Db(uuid::Uuid::from_u128(99));
        let (old_db, successor_db) = (old.database(db.0), successor.database(db.0));
        let created = old_db.create(Bytes::from_static(b"empty")).await.expect("create");
        let woken = old.heads().seal(logkeeper_proto::SealEnvelope::new(&old_db.log_ref(), created.version, Next::Open { checkpoint: None, last_allowed: None })).await.expect("wake");
        let segment = woken.head().value.segment().expect("hot");
        // The old node keeps its capability until its handoff withdrew it; dropping it here fences nothing.
        let (woken, _old_writer) = woken.into_parts();
        // The handoff fenced the old writer's segment and withdrew it; the successor's seal has not landed.
        old_db.fence(&segment).await.expect("fence");
        assert_eq!(handed_off_writer(&old, db, old_key).await.expect("head"), None, "not held: retry");
        // The successor seals over the handed-off version.
        successor.heads().seal(logkeeper_proto::SealEnvelope::new(&successor_db.log_ref(), woken.version, Next::Open { checkpoint: None, last_allowed: None })).await.expect("seal");
        assert_eq!(handed_off_writer(&old, db, old_key).await.expect("head"), Some(new_key), "redirected to the successor");
    }
}
