//! Resolve stage of the writer's `Resolve -> Log -> Apply` pipeline.
//!
//! Owns write admission, read-set resolution, conflict-window judgment, and staging at the
//! speculative predecessor. Emits [`Planned`] / [`GroupDecision`] for the Log stage
//! (`submission.rs`) without owning WAL framing, claims, or quorum durability.

use super::*;
use rtdb_lineage::{lineage::fork_fence::FencePhase, lineage::fork_fence::ForkFence};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decisions_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decisions_w30_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decisions_w31_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decisions_w32_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resolution_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_step;
pub(in crate::pipeline) use member_step::fewer_rows;
use member_step::{
    WindowCheck, append_ceiling, append_may_witness, brings_forward, ceiling_before, evidence_charge, holds_to_horizon, smaller_part,
    window_check,
};

/// The bound that the keepers judge for a record whose objects a collector may take from `end` on.
pub(super) fn claim_ceiling(end: Timestamp, bounds: rtdb_domain::lapse::ClockBounds) -> i64 {
    ceiling_before(end.0, decisions_w32_step::signed_bound(bounds.max_behind_us))
}

/// A record names this much of any row or copy, so a part that is refused below it is refused for another reason.
const LEAST_PART_BYTES: u64 = FamilyResolution::LEAST_BUDGET;

/// How long an erase waits for the memory that another erase of the node holds beyond the budget, and how often it asks.
/// The writer decides nothing else meanwhile.
const RESERVE_WAIT: std::time::Duration = std::time::Duration::from_secs(1);
const RESERVE_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// `PinFenceSettlement`: a fresh attempt under a key a history pin is armed on is ordered only if its window ends by the
/// earliest fence armed on it, so no grant orders it once the folded keeper-witnessed lower bound reaches that fence
/// (`TimeWindowFilledAtGrant`) and the register's settlement of the key there is final. An unbounded window is refused.
fn require_within_arm_fence(
    armed: Option<rtdb_history::history_pin::PinSettling>, before: Option<Timestamp>,
) -> Result<()> {
    match armed {
        Some(armed) if !rtdb_history::history_pin::within_arm_fence(before, armed) => Err(Anomaly::from_code(
            crate::errors::PIN_REQUEST_OUTSIDE_FENCE,
            "A submission a history pin is armed on must end its window by the pin's fence",
        ).with_context("fence", armed.fence.0.into())),
        _ => Ok(()),
    }
}

/// Whether a decision failed because an erase of an ancestor outran the successors or the ledgers this writer holds. It
/// follows them anew and decides again.
fn lags_an_erase(error: &Anomaly) -> bool {
    decision_step::lags_an_erase_error(
        error.code == rtdb_fold_core::errors::ERASED_SINCE_BASIS,
        error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost)),
    )
}

fn needs_erasure_admit(request: &GuardedWrite) -> bool {
    let has_bound_or_binding = request.adapter_submit().is_some_and(|(_, submit)| {
        submit.all_ops().any(|op| matches!(op, rtdb_typed::submit::Mutation::PutBound { .. }) || !op.binding_refs().is_empty())
    });
    decision_step::needs_erasure_admit_flags(request.uses_erasure(), has_bound_or_binding)
}

/// Residual read work handed back from Resolve when a non-pinned member misses its snapshot.
/// Each missed request owns its own read round. No verdict or grant crosses the yield.
pub(super) struct Repair {
    pub(super) mark: SnapshotMark,
    pub(super) reads: ReadSet,
    pub(super) missing: BTreeSet<ReadKey>,
    pub(super) admission: Admission,
}

/// Output boundary of the Resolve stage for one member of a group pass, handed to the Log stage (`submission.rs`):
/// - `Decided(Ok(Planned::Append(_)))`: resolved and staged on `SpeculativeHead`, ready to frame and append.
/// - `Decided(Ok(Planned::Answer(_)))` / `Decided(Err(_))`: settled or refused without taking a log position.
/// - `Missed(Option<Repair>)`: deferred for side-refresh of missing or stale reads without taking a grant or position.
pub(super) enum GroupDecision {
    Decided(Result<Planned>),
    Missed(Option<Repair>),
}

enum Resolution {
    Complete(SpeculationDecision, Admission),
    Incomplete(ReadRound, Admission),
}

impl Resolution {
    fn pinned(self) -> Result<(SpeculationDecision, Admission)> {
        match self {
            Self::Complete(decision, admission) => Ok((decision, admission)),
            Self::Incomplete(..) => Err(order_error("A pinned read yielded an incomplete decision")),
        }
    }
}

/// Narrow input boundary for resolving one queued write inside a closed group pass.
pub(super) struct DecisionInput<'a> {
    pub append_witness: bool,
    pub request: &'a GuardedWrite,
    pub prefetched: &'a mut Option<Prefetched>,
    pub order: TransactionOrder<'a>,
    pub premises: rtdb_tx_contract::premises::FreshPremises<'a>,
    pub preparation: Preparation,
    pub claims: &'a VerifiedClaims,
}

impl DecisionInput<'_> {
    /// Whether a non-pinned member lacks fresh durable receipt evidence at the writer's
    /// current speculative generation and acknowledged cut, requiring side-refresh before Resolve.
    fn needs_receipt_refresh(
        &self,
        generation: SpeculativeGeneration,
        durable: &TransactState,
    ) -> bool {
        if self.request.key.expired(durable.head().meta.effective_retry_floor()) {
            return false;
        }
        self.prefetched.as_ref().is_none_or(|prepared| {
            let namespace = self.order.authority().map(|scope| scope.receipt_namespace);
            let key = TransactState::anchored_receipt_read_key(
                &self.request.key,
                namespace,
                self.request.anchor,
            );
            !decisions_w30_step::shares_basis(
                prepared.mark.generation == generation, prepared.durable.cut() == durable.cut(),
            ) || !prepared.durable.contains(&key)
        })
    }
}

/// Only an ordered challenge issued after intake closed may cover later members.
/// A prepared challenge belongs exclusively to the request that joined it.
struct GroupTime {
    stand: Arc<rtdb_log::seat::Stand>,
    epoch: WriterEpoch,
    ordered: Option<rtdb_log::Witnessed>,
    census_moment: Timestamp,
}

impl GroupTime {
    fn cached_sample(
        sample: Option<&Self>, epoch: WriterEpoch, stand: &rtdb_log::seat::Stand, seat: &rtdb_log::segment_log::SeatedLog,
    ) -> Result<Option<(rtdb_log::Witnessed, Timestamp)>> {
        if !member_step::reusable_epoch(sample.map(|time| time.epoch.0), epoch.0) {
            return Err(no_writer());
        }
        let cached = sample.and_then(|time| time.ordered.map(|witness| (time, witness)));
        if let Some((time, witnessed)) = cached {
            let coverage = stand.same_opening(&time.stand).then(|| witnessed.policy_floor().covers(seat.log.policy_floor()));
            if member_step::current_witness(coverage) {
                return Ok(Some((witnessed, time.census_moment)));
            }
        }
        Ok(None)
    }

    async fn challenge(
        database: &WriterCore, request: &GuardedWrite,
        reservation: Option<(SpeculativeGeneration, rtdb_log::time::PreparedWitness)>,
    ) -> Result<member_step::Challenge<rtdb_log::Witnessed>> {
        let writer = database.seat.phase.serving().ok_or_else(no_writer)?;
        let evidence = reservation.filter(|(generation, _)| {
            member_step::may_consume(
                *generation == writer.pipeline.generation(),
                request.window.not_before.is_some(),
                rtdb_tx::time_window::TimeWindow::of(request).not_before.is_some(),
            )
        }).and_then(|(_, stamp)| writer.keeper_time.consume(stamp));
        let challenge = match evidence {
            Some(witnessed) => {
                tracing::debug!(target: "rtdb::writer::commit", consumed_witnesses = 1u64);
                member_step::Challenge::Prepared(witnessed)
            }
            None => {
                let clock = database.monotonic();
                let start = clock.now();
                let witnessed = database.write_view().write_witness(request).await?.ok_or_else(no_writer)?;
                tracing::debug!(target: "rtdb::writer::commit", group_witness_us = (clock.now() - start).as_micros() as u64);
                member_step::Challenge::Ordered(witnessed)
            }
        };
        Ok(challenge)
    }

    async fn acquire(
        sample: &mut Option<Self>, database: &WriterCore, request: &GuardedWrite, epoch: WriterEpoch,
        prepared: Option<&mut Prefetched>,
    ) -> Result<(rtdb_log::Witnessed, Timestamp)> {
        // A reservation is spent on this attempt, including a cache hit,
        // a refusal of the versions or a cancellation during the ordered challenge.
        let reservation = prepared.and_then(|reads| {
            reads.witness.take().map(|stamp| (reads.mark.generation, stamp))
        });
        let seat = database.db_log.seat().ok_or_else(no_writer)?;
        database.require_live_seat()?;
        let stand = seat.stand();
        if let Some(current) = Self::cached_sample(sample.as_ref(), epoch, &stand, seat)? {
            return Ok(current);
        }
        let challenge = Self::challenge(database, request, reservation).await?;
        let (witnessed, ordered) = member_step::distribute(challenge);
        let census_moment = match sample.as_ref() {
            Some(time) => time.census_moment.max(witnessed.upper()),
            None => database.census_moment_at(witnessed.upper())?,
        };
        if database.authority()?.epoch != epoch { return Err(no_writer()); }
        database.require_live_seat()?;
        if !member_step::current_witness(
            seat.stand().same_opening(&stand).then(|| witnessed.policy_floor().covers(seat.log.policy_floor())),
        ) {
            return Err(no_writer());
        }
        *sample = Some(Self { stand, epoch, ordered, census_moment });
        Ok((witnessed, census_moment))
    }
}

/// Witness discipline selected for one group member before Resolve runs.
#[derive(Clone, Copy)]
enum MemberWitness {
    /// 1-RTT open or `Before`-bounded path: keepers validate `max_wall_us` on append.
    AppendBound { max_behind_us: i64, decided_wall_us: i64 },
    /// Prior Stamp witness round already verified before Resolve.
    Stamped,
}

/// Ordered clock premises handed from witness acquisition into Resolve.
#[derive(Clone, Copy)]
struct MemberClock {
    now: Timestamp,
    /// The keeper-witnessed upper bound the member is granted under: an erase's stamp. `None` on the append-bound path,
    /// which no request that may erase takes.
    ceiling: Option<Timestamp>,
    census_moment: Timestamp,
    witness: MemberWitness,
}

impl MemberClock {
    /// Derives the Log append ceiling and wall observation carried on a decided [`Planned`] append.
    fn append_ceiling(&self, grant: &crate::pipeline::sequencer::Grant) -> Result<(Option<i64>, Option<i64>)> {
        match self.witness {
            MemberWitness::AppendBound { max_behind_us, decided_wall_us } => {
                // Keepers evaluate `max_wall_us` in raw keeper time. Subtract
                // `max_behind_us` so every honest accepting keeper satisfies
                // `t_decision <= raw_at + max_behind_us <= assigned`.
                let assigned = grant.time.assigned().map_err(rtdb_tx::system_time::time_refusal)?;
                Ok((Some(append_ceiling(assigned.0, max_behind_us)), Some(decided_wall_us)))
            }
            MemberWitness::Stamped => Ok((None, None)),
        }
    }
}

/// Shared witness scoped to one closed `decide_group` pass.
#[derive(Default)]
struct GroupClock {
    time: Option<GroupTime>,
}

impl GroupClock {
    fn grant_fits(
        writer: &crate::pipeline::Speculation, request: &GuardedWrite, stream: FrameCoordinates,
        census_moment: Timestamp, lower: Timestamp,
    ) -> Result<bool> {
        let window = rtdb_tx::time_window::TimeWindow::of(request);
        let fits_before = match window_check(window.not_before.is_some(), window.before.is_some()) {
            WindowCheck::Open => true,
            WindowCheck::Judge => {
                let provisional = writer.grant_at_floor(stream, census_moment.max(lower), window)?;
                member_step::provisional_fits(provisional.time.assigned().is_ok(), provisional.fit == rtdb_tx::time_window::WindowFit::Inside)
            }
            WindowCheck::Stamped => false,
        };
        let fits_horizon = fits_before && match request.retry_horizon() {
            None => true,
            Some(horizon) => {
                let provisional = writer.grant_at_floor(stream, census_moment.max(lower), window)?;
                let assigned = provisional.time.assigned().map_err(rtdb_tx::system_time::time_refusal)?;
                holds_to_horizon(lower.0, assigned.0, horizon.0)
                    && request.admit_key(lower, writer.pipeline.meta()).is_ok()
            }
        };
        Ok(fits_horizon)
    }

    fn append_clock(
        database: &WriterCore, request: &GuardedWrite, stream: FrameCoordinates, proposed: Timestamp,
        max_behind_us: u64, local: i64,
    ) -> Result<Option<MemberClock>> {
        let append_max_behind = decisions_w32_step::signed_bound(max_behind_us);
        let lower = database.seat.phase.serving().ok_or_else(no_writer)?.keeper_time.lower();
        let writer = database.seat.phase.writer().ok_or_else(no_writer)?;
        let census_moment = Timestamp(member_step::append_floor(proposed.0, lower.0, writer.census_floor().0));
        if Self::grant_fits(writer, request, stream, census_moment, lower)? {
            return Ok(Some(MemberClock {
                now: lower,
                ceiling: None,
                census_moment,
                witness: MemberWitness::AppendBound {
                    max_behind_us: append_max_behind,
                    decided_wall_us: local,
                },
            }));
        }
        Ok(None)
    }

    /// Invalidates provisional group clock evidence so a missed member cannot mask a later member's witness.
    fn invalidate(&mut self) {
        self.time = None;
    }

    async fn acquire_for_member(
        &mut self,
        database: &WriterCore,
        request: &GuardedWrite,
        epoch: WriterEpoch,
        stream: FrameCoordinates,
        append_witness: bool,
        prepared: Option<&mut Prefetched>,
    ) -> Result<MemberClock> {
        let authenticated_bounds = database.db_log.seat()
            .and_then(|seat| seat.log.authenticated_clock_bounds());
        // Require authenticated keeper-signed `ClockBounds` before permitting the
        // `before`-only append-witness path; before the first authenticated round,
        // fall back to a fresh witness round so unauthenticated defaults are never trusted.
        // A request that may erase takes a witness round: its time is stamped at that round's ceiling (R17), and the
        // append-bound path has no ceiling at decision. While an erase waits for its stamp, every member does: the
        // wall-clock path would keep the predecessor above the erase's next ceiling (`erase_hold`, history 2).
        let erase_waits = database.write_state.erase_hold
            .closes_append_bound(database.seat.phase.serving().map(|writer| writer.keeper_time.witnessed_lower()));
        let local = database.options.wall.now().as_micros();
        if append_may_witness(append_witness, erase_waits, request.uses_erasure()) && let Some(bounds) = authenticated_bounds
            && let Some(proposed) = database.db_log.seat().ok_or_else(no_writer)?.append_time(local, bounds.max_behind_us)
        {
            if let Some(clock) = Self::append_clock(database, request, stream, proposed, bounds.max_behind_us, local)? {
                return Ok(clock);
            }
        }
        let (witnessed, census) =
            GroupTime::acquire(&mut self.time, database, request, epoch, prepared).await?;
        Ok(MemberClock {
            now: witnessed.lower(),
            ceiling: Some(witnessed.upper()),
            census_moment: census.max(witnessed.upper()),
            witness: MemberWitness::Stamped,
        })
    }
}

/// The version a database starts from when no certified cut holds it: its commits above that are its own.
pub(super) fn inherited(meta: &rtdb_fold_persisted::history::DbHead) -> u64 {
    meta.inherited_birth_version().map_or(0, |version| version.0)
}

impl WriteView<'_> {
    /// Reserves unpublished room after receipt lookup and before assigning time.
    /// The reservation stays live until the batch applies.
    pub(in crate::pipeline) fn admit(&self, request: &GuardedWrite) -> Result<Admission> {
        self.database.require_admitted(transact_kind(request))?;
        self.require_available_for_admission()?;
        self.require_covered(request, 0)?;
        self.reserve_unpublished(request.tables().iter(), request.admission_bytes()?, Throttle::unless_erasing(request))
    }

    /// `ahead` counts the members of the same wave admitted before this one, which the pipeline does not hold yet.
    pub(super) fn admit_prepared(
        &self, request: &GuardedWrite, prepared: Option<&Prefetched>, ahead: usize,
    ) -> Result<(Admission, bool)> {
        self.database.require_admitted(transact_kind(request))?;
        self.require_available_for_admission()?;
        self.require_covered(request, ahead)?;
        if let Some(resolved) = prepared.and_then(|prepared| prepared.resolved.as_ref())
            && let Some(bytes) = resolved.admission_bytes(request)
        {
            return Ok((self.reserve_unpublished(resolved.tables().iter(), bytes, Throttle::unless_erasing(request))?, true));
        }
        Ok((self.reserve_unpublished(request.tables().iter(), request.admission_bytes()?, Throttle::unless_erasing(request))?, false))
    }

    /// Refuses a write that would take the database further above its newest certified cut than the cell lets the loss of
    /// its region cost ([`rtdb_log::uncovered`]). It counts versions, so the records that RTDB writes for itself count too.
    /// An erasure passes: a legal duty does not wait for a recovery image.
    fn require_covered(&self, request: &GuardedWrite, ahead: usize) -> Result<()> {
        let coverage = self.database.db_log.seat().and_then(|seat| seat.log.region_coverage());
        let Some((coverage, limit)) = coverage.and_then(|coverage| Some((coverage, coverage.limit?.get()))) else { return Ok(()) };
        if matches!(transact_kind(request), RequestKind::Erasure) { return Ok(()); }
        let writer = self.database.seat.phase.serving().ok_or_else(no_writer)?;
        let head = writer.pipeline.predecessor().basis.version().0;
        let covered = coverage.covered.unwrap_or_else(|| inherited(writer.pipeline.meta()));
        if rtdb_log::uncovered::admits_uncovered(head, ahead as u64, covered, limit) { return Ok(()); }
        Err(Anomaly::from_code(rtdb_log::errors::REGION_UNCOVERED, format!(
            "The newest recovery image covers version {covered} and the head is at {head}: the loss of the region would cost more than the {limit} commits this cell allows",
        )))
    }

    /// A family erase resolution is an erasure: a suspended database admits it, and an ordered park can resolve
    /// before it publishes its files.
    ///
    /// It is counted in the node's memory, may go beyond it as `MemoryBudget::overdraft` says, and never waits for room under
    /// the unpublished limit. A flush resolves before it publishes, and only a flush makes that room, so a resolution that
    /// needed some could leave a full database unable to do either. The rows it stages count as unpublished once they apply, and every later write waits for them.
    pub(super) fn admit_resolution(&self) -> Result<Admission> {
        self.database.require_admitted(RequestKind::Erasure)?;
        if self.database.seat.phase.prefix().is_none() {
            return Err(no_writer());
        }
        Admission::read(&self.database.options.memory.overdraft())
    }

    pub(super) fn reserve_unpublished<'a>(&self, tables: impl Iterator<Item = &'a TableRef>, bytes: u64, throttle: Throttle) -> Result<Admission> {
        let head = self.database.durable_transactions()?.head();
        match throttle {
            Throttle::Always => {
                let tables: Vec<&TableRef> = tables.collect();
                let max_l0 = tables.iter().map(|table| head.catalog().l0_count(table)).max().unwrap_or(0);
                self.database.write_state.unpublished.admit_into(&tables, bytes, max_l0)
            }
            Throttle::Never => self.database.write_state.unpublished.admit_erasing(bytes, &self.database.options.memory),
        }
    }

    pub(super) fn require_available_for_admission(&self) -> Result<()> {
        if self.database.seat.phase.parking() {
            return Err(Anomaly::from_code(crate::errors::PARKING,
                "The database is parking and admits no new batch"));
        }
        if self.database.seat.phase.prefix().is_none() {
            return Err(no_writer());
        }
        Ok(())
    }
}

impl Writes<'_> {
    async fn handle_resolution_refusal(
        &mut self,
        part: &mut FamilyResolution,
        refused: Anomaly,
        started: logkeeper_effects::Tick,
    ) -> Result<()> {
        let reserve_lent = refused.code == rtdb_budget::errors::ERASE_RESERVE_LENT;
        let waited = if reserve_lent { self.database.waits_for_reserve(started).await } else { false };
        match decision_step::resolution_retry_action(
            refused.code == rtdb_log::errors::RECORD_TOO_LARGE,
            reserve_lent,
            waited,
            refused.code == rtdb_budget::errors::ERASE_READS_TOO_LONG,
            part.budget,
            LEAST_PART_BYTES,
        ) {
            decision_step::ResolutionRetryAction::WaitAndRetry => Ok(()),
            decision_step::ResolutionRetryAction::ClampToLeast => { part.budget = LEAST_PART_BYTES; Ok(()) }
            decision_step::ResolutionRetryAction::ShrinkBudget => match smaller_part(part.budget, LEAST_PART_BYTES) {
                Some(budget) => { part.budget = budget; Ok(()) }
                None => Err(refused),
            },
            decision_step::ResolutionRetryAction::Stop => Err(refused),
        }
    }

    async fn apply_resolution_loop(&mut self, part: &mut FamilyResolution, started: logkeeper_effects::Tick) -> Result<Receipt> {
        loop {
            match Box::pin(self.apply_resolution_once(part)).await {
                Ok(receipt) => return Ok(receipt),
                Err(refused) => self.handle_resolution_refusal(part, refused, started).await?,
            }
        }
    }

    /// Decides and commits this database's resolution of a family erase (`spec/erasure.allium`
    /// `MemberResolvesFamilyEraseInOrder`), answering the receipt of the one it committed before where it did. It holds
    /// no family closure first: holding the closure is what resolves.
    pub(in crate::pipeline) async fn apply_resolution(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        let read = self.database.missed_prefix();
        let mut part = resolution.clone();
        let started = self.database.monotonic().now();
        let applied = self.apply_resolution_loop(&mut part, started).await;
        let result = match applied {
            Err(refused) => Err(self.database.refused_after_miss(read, refused).await),
            applied => applied,
        };
        if result.is_err() {
            Box::pin(self.recover_after_failure()).await;
        }
        result
    }

    async fn apply_resolution_once(&mut self, resolution: &FamilyResolution) -> Result<Receipt> {
        Box::pin(self.apply_own_order(Request::Resolve(resolution.clone()), resolution.retry().0)).await
    }

    fn shrink_held_copies_work(work: &mut HeldCopiesWork, left: &mut Vec<rtdb_typed::model::Row>) -> bool {
        match work {
            HeldCopiesWork::Write { copies, .. } => {
                let Some(kept) = fewer_rows(copies.len()) else { return false };
                let mut rest = copies.split_off(kept);
                rest.append(left);
                *left = rest;
                true
            }
            HeldCopiesWork::Remove { budget } => match smaller_part(*budget, LEAST_PART_BYTES) {
                Some(smaller) => { *budget = smaller; true }
                None => false,
            },
        }
    }

    async fn handle_held_copies_refusal(
        &mut self,
        record: &mut HeldCopies,
        left: &mut Vec<rtdb_typed::model::Row>,
        refused: Anomaly,
        started: logkeeper_effects::Tick,
    ) -> Result<()> {
        let too_large = resolution_step::oversized_copies(
            refused.code == rtdb_log::errors::RECORD_TOO_LARGE, refused.code == rtdb_budget::errors::ERASE_READS_TOO_LONG,
        );
        let reserve_lent = refused.code == rtdb_budget::errors::ERASE_RESERVE_LENT;
        let waited = if resolution_step::wait_for_copies(too_large, reserve_lent) { self.database.waits_for_reserve(started).await } else { false };
        match decision_step::held_copies_retry_action(too_large, reserve_lent, waited) {
            decision_step::HeldCopiesRetryAction::WaitAndRetry => Ok(()),
            decision_step::HeldCopiesRetryAction::ShrinkBatch => {
                if Self::shrink_held_copies_work(&mut record.work, left) { Ok(()) } else { Err(refused) }
            }
            decision_step::HeldCopiesRetryAction::Stop => Err(refused),
        }
    }

    async fn apply_held_copies_loop(
        &mut self,
        record: &mut HeldCopies,
        left: &mut Vec<rtdb_typed::model::Row>,
        started: logkeeper_effects::Tick,
    ) -> Result<Receipt> {
        loop {
            match Box::pin(self.apply_own_order(Request::HeldCopies(record.clone()), record.retry().0)).await {
                Ok(receipt) => return Ok(receipt),
                Err(refused) => self.handle_held_copies_refusal(record, left, refused, started).await?,
            }
        }
    }

    /// Decides and commits one record of held copies ahead of their erase, or of their removal. A record that would be too large
    /// takes fewer: a write answers the copies it left, and the caller goes on with those. Like a resolution it holds no
    /// family closure first, because holding the closure is what removes unfinished copies.
    pub(in crate::pipeline) async fn apply_held_copies(&mut self, mut record: HeldCopies) -> Result<(Receipt, Vec<rtdb_typed::model::Row>)> {
        let read = self.database.missed_prefix();
        let mut left = Vec::new();
        let started = self.database.monotonic().now();
        let applied = self.apply_held_copies_loop(&mut record, &mut left, started).await;
        let result = match applied {
            Err(refused) => Err(self.database.refused_after_miss(read, refused).await),
            applied => applied,
        };
        if result.is_err() {
            Box::pin(self.recover_after_failure()).await;
        }
        result.map(|receipt| (receipt, left))
    }

    /// Decides and commits one order of the writer's own, `kernel`, whose receipt lies at `key`.
    async fn apply_own_order(&mut self, kernel: Request, key: TxKey) -> Result<Receipt> {
        let admission = self.database.write_view().admit_resolution()?;
        // A group closing over the family can meet the erase while earlier writes are in flight. Their positions come
        // first, so the resolution waits for them, and the refused group is decided after it.
        let authority = self.database.settled_prefix()?.authority;
        self.database.erasure().require_predecessor_told().await?;
        let writer = self.database.seat.phase.writer().ok_or_else(no_writer)?;
        let witnessed = writer.keeper_time.witness().await?;
        let census_moment = self.database.census_moment_at(witnessed.upper())?;
        let stream = self.database.require_prefix()?.stream;
        let family_mask_read = self.database.family_hold_mask_read()?;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::OPEN)?;
        let (head, reads) = writer.pipeline.read_keys_for(&kernel, None)?;
        // An order that takes rows away finds them behind the masks that hide them. One that puts copies is judged by those masks.
        let head = if matches!(&kernel, Request::HeldCopies(record) if !record.removes()) { head } else {
            let masks = head.snapshot().lineage_erasures().for_family_resolution_reads(rtdb_domain::typed_tables::is_units);
            head.with_lineage_erasures(Arc::new(masks))
        };
        let frame = grant.frame().with_census_moment(census_moment.max(writer.pipeline.meta().census_fold().moment_time()))
            .with_witnessed_upper(witnessed.upper());
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(frame, witnessed.lower(), Timestamp::MIN, &claims);
        let (decision, admission) = resolve_prefetched(
            &writer.pipeline,
            head,
            &self.database.buffers,
            reads,
            admission,
            &kernel,
            context,
            None,
        ).await?;
        match stage_ordered(writer, decision, grant, authority, stream, family_mask_read)?.holding(admission) {
            Planned::Answer(unsent) => unsent.answer(self.database).await.map(Answer::into_receipt),
            Planned::Append(write) => {
                let position = write.at;
                let receipts = self.commit_one(authority, write).await?;
                submission::applied_receipt(&key.key, position, receipts).map(Answer::into_receipt)
            }
            Planned::Rehearsed(_) => Err(order_error("The writer's own order was only rehearsed")),
        }
    }

    /// Decides `request` alone on the speculative head, from the reads its caller `prefetched` at a snapshot when it
    /// has them ([`first_reads`]).
    pub(in crate::pipeline) async fn decide_one(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        claims: &dyn ClaimVerifier,
        prefetched: Option<Prefetched>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<Planned> {
        if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {
            return Ok(Planned::Answer(Unsent::Current(receipt)));
        }
        Box::pin(self.decide_fresh(request, order, claims, prefetched, premises)).await
    }

    /// Decides a fresh order.
    pub(super) async fn decide_fresh(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        claims: &dyn ClaimVerifier,
        prefetched: Option<Prefetched>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<Planned> {
        let scope = order.authority();
        self.database.require_fresh_premises(premises)?;
        if let Some(turn) = request.turn() {
            self.database.require_keyed_turn(turn)?;
        }
        if request.uses_erasure() {
            self.database.erasure_work().mask_own_erase().await?;
            Box::pin(self.database.erasure_work().finish_owed_erasure()).await?;
        }
        // The copies this request keeps are not final yet, and it is the one decision that may find them.
        let closure = self.database.erasure_work().hold_family_closure_keeping(request.held_copies()).await;
        self.database.require_fresh_premises(premises)?;
        closure?;
        let mut admission = self.database.write_view().admit(request)?;
        let interest_edits = request.adapter_submit().is_some_and(|(_, submit)| submit.edits_interests());
        if interest_edits {
            self.database.require_interest_custody()?;
            rtdb_typed::submit::interest::require_read_scope(request.read_scope())?;
        }

        let buffers = Arc::clone(&self.database.buffers);
        let opening = self.database.db_log.seat().map(|seat| seat.stand());
        let witnessed = self.database.write_view().write_witness(request).await?;
        let features = self.database.write_view().write_features();
        let mut write = if needs_erasure_admit(request) {
            Box::new(Box::pin(self.database.erasure().admit_erase_ancestry(request)).await?)
        } else {
            Box::new(request.clone())
        };
        let head = match self.database.seat.phase.writer() {
            Some(writer) => writer.pipeline.meta(),
            None => self.database.durable_transactions()?.head().meta.as_ref(),
        };
        if write.adapter_submit().is_some_and(|(_, submit)| submit.has_issued_fence_writes()) {
            write = Box::new(Box::pin(self.database.authorize_fence_writes(*write, head)).await?);
        }
        if write.fence_premises().is_some_and(|premises| !premises.claims.is_empty()) {
            let head = match self.database.seat.phase.writer() {
                Some(writer) => writer.pipeline.meta(),
                None => self.database.durable_transactions()?.head().meta.as_ref(),
            };
            write = Box::new(self.database.with_local_fence_gate(*write, head)?);
        }
        if let Some((namespace, read_count)) = write.fence_read_count() {
            self.database.require_fence_drain_count(namespace, read_count)?;
        }
        let kernel = Request::Write(write);
        let write_features = if scope.and_then(|authority| authority.labels).is_some() { SCOPED_FEATURES } else { features };
        if request.validates_only() {
            let answer_replays = Arc::new(rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory));
            let write_ctx = rtdb_tx::decide::WriteContext::new(write_features, claims, scope).with_visibility(order.visibility())
                .with_answer_replays(&answer_replays);
            return Box::pin(self.decide_validates_only(
                request, scope, witnessed, &buffers, admission, &answer_replays, &kernel, write_ctx,
            )).await;
        }
        let witnessed = witnessed.ok_or_else(no_writer)?;
        let now = witnessed.lower();
        let writer_epoch = self.database.authority()?;
        let census_moment = if let Some(cutoff) = request.publication_live_until() {
            Box::pin(async {
                let at = self.database.publication_decision_time(witnessed.upper())?;
                self.database.require_live_publication_time(at, cutoff).await?;
                Ok::<_, Anomaly>(at)
            }).await?
        } else if request.has_generation_lease() {
            self.database.publication_decision_time(witnessed.upper())?
        } else {
            self.database.census_moment_at(witnessed.upper())?
        };
        let answer_replays = Arc::new(rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory));
        let write_ctx = rtdb_tx::decide::WriteContext::new(write_features, claims, scope).with_visibility(order.visibility())
            .with_answer_replays(&answer_replays);
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        self.database.require_live_seat()?;
        if !decisions_w30_step::opening_stands(
            opening.map(|stand| seat.stand().same_opening(&stand)), witnessed.policy_floor().covers(seat.log.policy_floor()),
        ) {
            return Err(no_writer());
        }
        let checked = self.database.check_local_turn(request, self.database.reservation_now().max(now))?;
        let stream = self.database.require_prefix()?.stream;
        let family_mask_read = self.database.family_hold_mask_read()?;
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let grant = writer.grant_witnessed(stream, &witnessed, census_moment, rtdb_tx::time_window::TimeWindow::of(request))?;
        let (head, keys) = writer.pipeline.read_keys_for(&kernel, scope)?;
        let reads = first_reads(&writer.pipeline, &head, &kernel, keys, prefetched, &mut admission)?;
        let context = rtdb_tx::decide::DecisionContext::for_write(
            grant.frame().with_witnessed_lower(witnessed.lower()).with_witnessed_upper(witnessed.upper())
                .with_census_moment(census_moment), now,
            write_ctx.with_counter_epoch(writer_epoch.epoch));
        let (decision, admission) = resolve_reads(
            &writer.pipeline,
            head,
            &buffers,
            reads,
            admission,
            Some(&answer_replays),
            checked.as_ref(),
            &kernel,
            context,
            None,
            Preparation::Pinned,
        ).await?.pinned()?;
        // The copies that this judgement counts are not written, so its record must never reach the log. The candidate is dropped
        // and leaves the speculative head as it was.
        if request.plans_held_copies() && let SpeculationDecision::Append(candidate) = &decision {
            let tx = candidate.transaction();
            let closes = matches!(tx.receipt().outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then);
            return Ok(Planned::Rehearsed(closes.then(|| tx.ledger_subjects())));
        }
        let mut planned = stage_ordered(writer, decision, grant, writer_epoch, stream, family_mask_read)?.holding(admission);
        if let Planned::Append(write) = &mut planned {
            write.interest_edits = interest_edits;
        }
        if let Planned::Append(write) = &mut planned
            && let Some(ticket) = request.ticket()
            && !self.database.is_suspended()
        {
            write.admit_before = Some(ticket.lapse());
            write.entry.record = Record::Reservation(ReservationRecord {
                sequence: ticket.sequence(), event: ReservationEvent::Ended,
            });
        }
        Ok(planned)
    }

    #[cold]
    #[allow(clippy::too_many_arguments)]
    async fn decide_validates_only(
        &mut self,
        request: &GuardedWrite,
        scope: Option<WriteAuthority<'_>>,
        witnessed: Option<rtdb_log::Witnessed>,
        buffers: &Arc<BufferPool>,
        admission: Admission,
        answer_replays: &Arc<rtdb_tx::transact::answer_replay::AnswerReplays>,
        kernel: &Request,
        write_ctx: rtdb_tx::decide::WriteContext<'_>,
    ) -> Result<Planned> {
        let now = match witnessed {
            Some(time) => time.lower(),
            None if request.window.not_before.is_some() || request.retry_horizon().is_some() => self.database.keeper_time().await?.lower(),
            None => self.database.durable_transactions()?.cut().system_time,
        };
        let mut validating = match self.database.seat.phase.serving() {
            Some(_) => None,
            None => Some(self.database.write_view().new_pipeline()?),
        };
        let pipeline = match validating.as_mut() {
            Some(pipeline) => pipeline,
            None => &mut self.database.seat.phase.writer_mut().ok_or_else(no_writer)?.pipeline,
        };
        // A validation answers at the durable head and takes no position.
        let (head, keys) = pipeline.read_keys_for(kernel, scope)?;
        let reads = ReadRound::missing(&head, keys);
        let context = rtdb_tx::decide::DecisionContext::for_write(validation_frame(witnessed), now, write_ctx);
        let decision = resolve_reads(
            pipeline, head, buffers, reads, admission, Some(answer_replays), None, kernel, context, None, Preparation::Pinned,
        ).await?.pinned()?.0;
        validated_answer(decision)
    }

    /// Resolves `requests` in order on the speculative head, each from the reads its caller prefetched at a snapshot
    /// when it has them ([`first_reads`]), and emits [`GroupDecision`] values for the Log stage.
    /// Distinct keys can pass a miss until a pinned request closes the group.
    pub(super) async fn decide_group(
        &mut self,
        requests: Vec<DecisionInput<'_>>,
    ) -> Vec<GroupDecision> {
        let mut missed = false;
        let features = self.database.write_view().write_features();
        let buffers = Arc::clone(&self.database.buffers);
        let mut decisions = Vec::with_capacity(requests.len());
        let closure = match self.database.erasure_work().hold_family_closure().await {
            Ok(()) => self.database.family_hold_mask_read(),
            Err(error) => Err(error),
        };
        let mut clock = GroupClock::default();
        let mut deferred_drops: Vec<Prefetched> = Vec::new();
        let mut remaining = requests.into_iter();
        while !remaining.as_slice().is_empty() {
            if !missed && let Ok(family_mask_read) = &closure && decisions_w29_step::wave_repays(remaining.len()) {
                let installed = Box::pin(self.try_parallel_adapter_wave(
                    remaining.as_mut_slice(), &mut decisions, &mut deferred_drops, &mut clock,
                    features, family_mask_read,
                )).await;
                if let Some(last) = resolution_step::installed_tail(installed) {
                    remaining.nth(last);
                    continue;
                }
            }
            let Some(input) = remaining.next() else { break };
            if input.preparation != Preparation::Pinned
                && let Some(writer) = self.database.seat.phase.serving()
                && self.database.require_locally_clear().is_ok()
                && self.database.durable_transactions()
                    .is_ok_and(|durable| input.needs_receipt_refresh(writer.pipeline.generation(), durable))
            {
                tracing::debug!(target: "rtdb::writer::commit", receipt_refreshes = 1u64);
                clock.invalidate();
                decisions.push(GroupDecision::Missed(None));
                missed = true;
                continue;
            }
            let DecisionInput { append_witness, request, prefetched, order, premises, preparation, claims } = input;
            let mut repair = None;
            if resolution_step::stop_at_pinned(missed, preparation == Preparation::Pinned) {
                break;
            }
            let decision = async {
                if let Some(receipt) = self.database.retry_transaction(request, order, premises, prefetched.as_ref()).await? {
                    return Ok(Some(Planned::Answer(Unsent::Current(receipt))));
                }
                let family_mask_read = closure.as_ref().map_err(Clone::clone)?;
                let authority = order.authority();
                let features = if authority.and_then(|scope| scope.labels).is_some() { SCOPED_FEATURES } else { features };
                let (mut admission, request_matched) = self.database.write_view().admit_prepared(request, prefetched.as_ref(), 0)?;
                let writer_epoch = self.database.authority()?;
                let stream = self.database.require_prefix()?.stream;
                let member_clock = clock.acquire_for_member(
                    self.database, request, writer_epoch.epoch, stream, append_witness, prefetched.as_mut(),
                ).await?;
                let checked = self.database.check_local_turn(request, self.database.reservation_now().max(member_clock.now))?;
                let kernel = enrich_group_request(self.database, request).await?;
                let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
                let census_moment = member_clock.census_moment.max(writer.pipeline.meta().census_fold().moment_time());
                let grant = writer.grant_at_floor(stream, census_moment.max(member_clock.now), rtdb_tx::time_window::TimeWindow::of(request))?;
                let (ceiling, decided_wall_us) = member_clock.append_ceiling(&grant)?;
                let frame = grant.frame().with_witnessed_lower(member_clock.now).with_census_moment(census_moment);
                let frame = match member_clock.ceiling {
                    Some(ceiling) => frame.with_witnessed_upper(ceiling),
                    None => frame,
                };
                let write = rtdb_tx::decide::WriteContext::new(features, claims, authority).with_visibility(order.visibility())
                    .with_counter_epoch(writer_epoch.epoch);
                if decisions_w30_step::takes_prepared(checked.is_some(), kernel.is_some())
                    && let Some(candidate) = try_resolve_preresolved(
                        &writer.pipeline,
                        prefetched,
                        request,
                        request_matched,
                        rtdb_tx::decide::DecisionContext::for_write(frame, member_clock.now, write),
                        writer_epoch.epoch,
                        &mut admission,
                        &mut deferred_drops,
                    )?
                {
                    let admission = admission.finish_staged(candidate.write().retained_batch_bytes())?;
                    let planned = stage_ordered(writer, SpeculationDecision::Append(candidate), grant,
                        writer_epoch, stream, family_mask_read.clone())?;
                    let planned = planned.mark_plain_put_without_deadlines(request);
                    tracing::debug!(target: "rtdb::writer::commit", judge_fast_hits = 1u64);
                    return Ok(Some(planned.with_ceiling(ceiling, decided_wall_us).holding(admission)));
                }
                let kernel = kernel.unwrap_or_else(|| Request::Write(Box::new(request.clone())));
                let (head, keys) = writer.pipeline.read_keys_for(&kernel, authority)?;
                let reads = first_reads(&writer.pipeline, &head, &kernel, keys, prefetched.take(), &mut admission)?;
                let answer_replays = Arc::new(rtdb_tx::transact::answer_replay::AnswerReplays::new(&self.database.options.memory));
                let context = rtdb_tx::decide::DecisionContext::for_write(frame, member_clock.now, write.with_answer_replays(&answer_replays));
                let resolution = resolve_reads(
                    &writer.pipeline,
                    head,
                    &buffers,
                    reads,
                    admission,
                    Some(&answer_replays),
                    checked.as_ref(),
                    &kernel,
                    context,
                    None,
                    preparation,
                ).await?;
                let (decision, admission) = match resolution {
                    Resolution::Complete(decision, admission) => (decision, admission),
                    Resolution::Incomplete(round, charge) => {
                        repair = build_repair(&writer.pipeline, &self.database.options.memory, round, &charge);
                        return Ok(None);
                    }
                };
                let planned = stage_ordered(writer, decision, grant, writer_epoch, stream, family_mask_read.clone())?;
                Ok(Some(planned.with_ceiling(ceiling, decided_wall_us).holding(admission)))
            }.await;
            let lower = self.database.seat.phase.serving().map(|writer| writer.keeper_time.witnessed_lower());
            self.database.write_state.erase_hold.observe(
                request.uses_erasure(), decision.as_ref().map(Option::is_some), lower,
            );
            match decision.transpose() {
                Some(result) => decisions.push(GroupDecision::Decided(self.database.answer_decided(request, result).await)),
                None => {
                    // A provisional ordered sample must not mask a later request's own witness.
                    clock.invalidate();
                    decisions.push(GroupDecision::Missed(repair));
                    missed = true;
                }
            }
        }
        if !deferred_drops.is_empty() {
            logkeeper_effects::release(self.database.options.monotonic.as_ref(), deferred_drops);
        }
        decisions
    }

    /// Deterministically orders a contiguous prefix of strictly disjoint, pre-resolved plain adapter
    /// writes, runs their CPU-intensive order rebinding (`SplitSubmitFrame`, `StoredReceipt`, Arrow
    /// `RecordBatch`es, `$changes` IID hashes, and census pre-computation) concurrently across CPU
    /// cores, and sequentially folds census and advances `DbHead` in exact commit order.
    #[allow(clippy::too_many_arguments)]
    async fn try_parallel_adapter_wave(
        &mut self,
        requests: &mut [DecisionInput<'_>],
        decisions: &mut Vec<GroupDecision>,
        deferred_drops: &mut Vec<Prefetched>,
        clock: &mut GroupClock,
        base_features: &'static [&'static str],
        family_mask_read: &rtdb_fold_core::erasure::LedgerMark,
    ) -> usize {
        // A prepared stamp can predate the other arrivals. Only an ordered round
        // acquired for the closed group or an append bound can cover a wave.
        let Some(append_witness) = requests.first().map(|first| first.append_witness) else { return 0; };
        let eligible = |input: &DecisionInput<'_>| {
            input.prefetched.as_ref().is_some_and(|prepared| decisions_w31_step::fits_wave(
                input.append_witness == append_witness, prepared.witness.is_some(),
                prepared.resolved.as_ref().is_some_and(|resolved| resolved.is_parallel_adapter_eligible()),
            ))
        };
        if !requests.iter().take(4).all(eligible) { return 0; }
        if self.database.require_locally_clear().is_err() { return 0; }
        let Ok(writer_epoch) = self.database.authority() else { return 0; };
        let Some(writer) = self.database.seat.phase.serving() else { return 0; };
        if writer.pipeline.meta().placed() { return 0; }
        let Ok(state) = self.database.require_prefix() else { return 0; };
        let stream = state.stream;
        let Ok(durable) = self.database.durable_transactions() else { return 0; };
        let durable_cut = durable.cut();
        let generation = writer.pipeline.generation();

        let Some(first) = requests.first_mut() else { return 0; };
        let Ok(member_clock) = clock.acquire_for_member(
            self.database,
            first.request,
            writer_epoch.epoch,
            stream,
            append_witness,
            first.prefetched.as_mut(),
        ).await else { return 0; };
        let now = member_clock.now;
        let census_moment = member_clock.census_moment;

        let Some(writer) = self.database.seat.phase.serving() else { return 0; };
        if writer.pipeline.generation() != generation { return 0; }
        let Some(room) = decisions_w29_step::wave_room(writer.pipeline.max_in_flight(), writer.pipeline.in_flight()) else {
            return 0;
        };
        let initial_predecessor = writer.pipeline.predecessor();
        let reservation_now = self.database.reservation_now().max(now);

        struct WaveCandidate {
            index: usize,
            identity: TxKey,
            admission: Admission,
        }

        let mut wave_identities = BTreeSet::new();
        let mut wave_footprints = rtdb_fold_persisted::persisted::FootprintIndex::default();
        let mut candidates: Vec<WaveCandidate> = Vec::with_capacity(resolution_step::wave_capacity(requests.len(), room));

        for (index, input) in requests.iter().enumerate() {
            // The wave validates every candidate against one predecessor. A later
            // check of the versions must see what the preceding members have staged.
            if resolution_step::needs_staged_versions(index, input.premises.versions.is_some()) { break; }
            if !decisions_w29_step::wave_takes(candidates.len(), room, eligible(input)) { break; }
            let request = input.request;
            let Some(prepared) = input.prefetched.as_ref() else { break; };
            if !decisions_w30_step::shares_basis(prepared.mark.generation == generation, prepared.durable.cut() == durable_cut) {
                break;
            }
            let authority = input.order.authority();
            let namespace = authority.map(|scope| scope.receipt_namespace);
            let receipt_key = TransactState::anchored_receipt_read_key(
                &request.key, namespace, request.anchor,
            );
            if !prepared.durable.contains(&receipt_key) { break; }
            let Some(resolved) = prepared.resolved.as_ref() else { break; };
            if !decisions_w30_step::joins_wave(resolved.mark == prepared.mark, resolved.is_parallel_adapter_eligible()) { break; }
            let fenced = request.fence_premises().is_some_and(|premises| !premises.claims.is_empty());
            if decisions_w30_step::needs_rewrite(needs_erasure_admit(request), fenced) {
                break;
            }
            if !matches!(
                self.database.retry_transaction(request, input.order, input.premises, Some(prepared)).await,
                Ok(None)
            ) {
                break;
            }
            if !matches!(self.database.check_local_turn(request, reservation_now), Ok(None)) {
                break;
            }
            let Ok((mut admission, request_matched)) = self.database.write_view().admit_prepared(request, Some(prepared), candidates.len()) else {
                break;
            };
            if !request_matched { break; }
            let Some(writer) = self.database.seat.phase.serving() else { break; };
            if request.admit_key(now, writer.pipeline.meta()).is_err() { break; }
            let charge = evidence_charge(
                prepared.reads.bytes() as u64, prepared.admission.charged(), prepared.reads.cut() == initial_predecessor,
            );
            let staging_room = decisions_w30_step::room_after(admission.staging_room(), charge);
            let features = if authority.and_then(|scope| scope.labels).is_some() { SCOPED_FEATURES } else { base_features };
            let write_ctx = rtdb_tx::decide::WriteContext::new(features, input.claims, authority)
                .with_visibility(input.order.visibility())
                .with_counter_epoch(writer_epoch.epoch);
            let Some((identity, _)) = writer.pipeline.validate_preresolved_for_parallel(
                resolved,
                &prepared.reads,
                request,
                write_ctx,
                writer_epoch.epoch,
                staging_room,
                &wave_identities,
                &wave_footprints,
            ) else {
                break;
            };
            // Fund the entire prefix before launching CPU work. Later candidates see
            // earlier reservations, including reads and the expected retained payload.
            if admission.charge(charge).is_err() || admission.hold_staged(resolved.write().retained_batch_bytes()).is_err() {
                break;
            }
            wave_identities.insert(identity.clone());
            wave_footprints.record_at_position(index as u64 + 1, resolved.footprint(), resolved.write());
            candidates.push(WaveCandidate {
                index,
                identity,
                admission,
            });
        }

        if !decisions_w29_step::wave_repays(candidates.len()) {
            return 0;
        }

        let Some(writer) = self.database.seat.phase.serving() else { return 0; };
        let census_moment = census_moment.max(writer.pipeline.meta().census_fold().moment_time());
        let Ok(grants) = writer.grant_batch_at_floor(stream, census_moment.max(now), candidates.len()) else {
            return 0;
        };
        let memory = Arc::clone(writer.pipeline.durable().memory());
        let mut pred = writer.pipeline.predecessor();
        let mut tx_basis = writer.pipeline.tx_basis();
        let db_id = pred.basis.database_id();

        struct ParallelJob {
            append: Box<rtdb_tx::transact::RebindableAppend>,
            frame: Frame,
            predecessor: rtdb_value::coord::TimedCut,
            tx_basis: Option<rtdb_value::position::TransactionKey>,
        }

        // The entire span fits before we take the first resolved input.
        // Staging below traverses a second copy of this same cursor.
        let mut jobs = Vec::with_capacity(candidates.len());
        for (cand, (grant, key)) in candidates.iter().zip(grants) {
            // Nothing is staged yet, so without this input the ordinary path decides every member.
            let Some(resolved) = requests.get_mut(cand.index)
                .and_then(|input| input.prefetched.as_mut())
                .and_then(|prepared| prepared.resolved.take())
            else { return 0; };
            jobs.push(ParallelJob {
                append: resolved.into_append(),
                frame: grant.frame().with_witnessed_lower(now).with_census_moment(census_moment),
                predecessor: pred,
                tx_basis,
            });
            pred = rtdb_value::coord::TimedCut {
                basis: Basis::new(db_id, grant.version.0),
                system_time: key.system_time,
            };
            tx_basis = Some(key);
        }

        let runtime = self.database.options.monotonic.as_ref();
        let workers = decision_step::parallel_wave_workers(runtime.parallel(), jobs.len(), PREPARE_WIDTH);
        let chunk_size = jobs.len().div_ceil(workers);
        let mut jobs = jobs.into_iter();
        let mut tasks = Vec::with_capacity(workers);
        while !jobs.as_slice().is_empty() {
            let chunk = jobs.by_ref().take(chunk_size).collect::<Vec<_>>();
            let mem = Arc::clone(&memory);
            tasks.push(logkeeper_effects::run_offloaded(runtime, move || {
                chunk.into_iter().map(|job| {
                    job.append.rebind_adapter_parallel(job.frame, now, job.predecessor, job.tx_basis, &mem)
                }).collect::<Vec<_>>()
            }));
        }
        let results = logkeeper_effects::join_all(tasks).await.into_iter().flatten();

        // Sequentially fold census + advance DbHead + stage in exact commit order.
        let mut installed = 0usize;
        for ((cand, (grant, _)), outcome) in candidates.into_iter().zip(grants).zip(results) {
            let payload = match outcome {
                Ok(Some(payload)) if decisions_w31_step::fits_room(payload.retained_batch_bytes(), cand.admission.staging_room()) => payload,
                _ => break,
            };
            let Some(writer) = self.database.seat.phase.writer_mut() else { break; };
            let frame = grant.frame().with_witnessed_lower(now).with_census_moment(census_moment);
            let Ok((ceiling, decided_wall_us)) = member_clock.append_ceiling(&grant) else { break; };
            let Some(input) = requests.get_mut(cand.index) else { break; };
            let candidate = match writer.pipeline.finalize_parallel_rebound(cand.identity, frame, payload, input.request) {
                Ok(candidate) => candidate,
                Err(_) => break,
            };
            let Ok(admission) = cand.admission.finish_staged(candidate.write().retained_batch_bytes()) else { break };
            let planned = match stage_ordered(
                writer,
                SpeculationDecision::Append(candidate),
                grant,
                writer_epoch,
                stream,
                family_mask_read.clone(),
            ) {
                Ok(planned) => planned,
                Err(_) => break,
            };
            if let Some(prepared) = input.prefetched.take() {
                deferred_drops.push(prepared);
            }
            let planned = planned
                .mark_plain_put_without_deadlines(input.request)
                .with_ceiling(ceiling, decided_wall_us)
                .holding(admission);
            decisions.push(GroupDecision::Decided(Ok(planned)));
            installed += 1;
        }
        if installed > 0 {
            tracing::debug!(target: "rtdb::writer::commit", judge_fast_hits = installed as u64, parallel_rebound_writes = installed as u64);
        }
        installed
    }
}

async fn enrich_group_request(database: &WriterCore, request: &GuardedWrite) -> Result<Option<Request>> {
    let needs_erasure = needs_erasure_admit(request);
    let needs_fences = request.fence_premises().is_some_and(|premises| !premises.claims.is_empty());
    if !decision_step::enrich_group_needed(needs_erasure, needs_fences) {
        return Ok(None);
    }
    Box::pin(enrich_group_request_slow(database, request, needs_erasure, needs_fences)).await
}

#[cold]
async fn enrich_group_request_slow(
    database: &WriterCore,
    request: &GuardedWrite,
    needs_erasure: bool,
    needs_fences: bool,
) -> Result<Option<Request>> {
    let admitted = if needs_erasure {
        database.erasure().admit_erase_ancestry(request).await?
    } else {
        request.clone()
    };
    let admitted = if needs_fences {
        let head = database.seat.phase.writer().ok_or_else(no_writer)?.pipeline.meta();
        database.with_local_fence_gate(admitted, head)?
    } else {
        admitted
    };
    Ok(Some(Request::Write(Box::new(admitted))))
}

#[allow(clippy::too_many_arguments)]
fn try_resolve_preresolved(
    pipeline: &SpeculativeHead,
    prefetched: &mut Option<Prefetched>,
    request: &GuardedWrite,
    request_matched: bool,
    context: rtdb_tx::decide::DecisionContext<'_>,
    epoch: WriterEpoch,
    admission: &mut Admission,
    deferred_drops: &mut Vec<Prefetched>,
) -> Result<Option<UnpublishedDecision>> {
    let Some(prepared) = prefetched.as_mut() else { return Ok(None); };
    let Some(resolved) = prepared.resolved.take() else { return Ok(None); };
    if !decision_step::preresolved_eligible(true, true, resolved.mark == prepared.mark) {
        return Ok(None);
    }
    let charge = evidence_charge(
        prepared.reads.bytes() as u64, prepared.admission.charged(), prepared.reads.cut() == pipeline.predecessor(),
    );
    let Some(candidate) = pipeline.judge_preresolved(
        resolved,
        &mut prepared.reads,
        request,
        request_matched,
        context,
        epoch,
        decisions_w30_step::room_after(admission.staging_room(), charge),
    )? else {
        return Ok(None);
    };
    if let Some(prepared) = prefetched.take() {
        deferred_drops.push(prepared);
    }
    admission.charge(charge)?;
    Ok(Some(candidate))
}

fn build_repair(
    pipeline: &SpeculativeHead,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    round: ReadRound,
    charge: &Admission,
) -> Option<Repair> {
    let ReadRound { reads, missing, .. } = round;
    tracing::debug!(
        target: "rtdb::writer::commit",
        deferred_after_witness = 1u64,
        missing_read_keys = missing.len() as u64,
    );
    let mark = SnapshotMark {
        generation: pipeline.generation(),
        position: pipeline.predecessor().basis.position(),
    };
    // Never carry unpublished-write credit into the preparation task.
    let mut admission = Admission::read(memory).ok()?;
    admission.charge(resolution_step::repair_charge(charge.charged(), reads.bytes() as u64)).ok()?;
    Some(Repair { mark, reads, missing, admission })
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn resolve_prefetched(
    pipeline: &SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    keys: BTreeSet<ReadKey>,
    admission: Admission,
    kernel: &Request,
    context: rtdb_tx::decide::DecisionContext<'_>,
    resident: Option<&HeadState>,
) -> Result<(SpeculationDecision, Admission)> {
    let reads = ReadRound::missing(&head, keys);
    resolve_reads(pipeline, head, buffers, reads, admission, None, None, kernel, context, resident, Preparation::Pinned).await?.pinned()
}

/// A child owns only its immutable input and private read budget.
/// Joining at the front of the queue pins the predecessor and grant through every round.
/// Dropping the ordering future requests cancellation of its child.
pub(super) async fn read_task<T: Send + 'static>(
    read: impl std::future::Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    AbortOnDropHandle::new(rtdb_effects::task::spawn(read)).await.map_err(|_| order_error("Decision read task stopped"))?
}

/// No read in this set can be used until its missing keys have been replaced at the ordered cut.
struct ReadRound {
    reads: ReadSet,
    missing: BTreeSet<ReadKey>,
}

impl ReadRound {
    fn missing(head: &HeadState, missing: BTreeSet<ReadKey>) -> Self {
        Self { reads: ReadSet::empty(head.cut()), missing }
    }
}

/// Validate the complete suffix before transferring any prepared evidence to the write.
fn first_reads(
    pipeline: &SpeculativeHead,
    head: &HeadState,
    kernel: &Request,
    keys: BTreeSet<ReadKey>,
    prefetched: Option<Prefetched>,
    admission: &mut Admission,
) -> Result<ReadRound> {
    let cut = head.cut();
    let Some(Prefetched { mark, mut reads, durable, admission: snapshot_admission, .. }) = prefetched else {
        return Ok(ReadRound::missing(head, keys));
    };
    let Some((written, staged)) = pipeline.staged_since(mark) else {
        return Ok(ReadRound::missing(head, keys));
    };
    if !brings_forward(reads.cut().basis.position(), mark.position, reads.cut() == cut, !written.is_empty()) {
        return Ok(ReadRound::missing(head, keys));
    }
    let valid_from = rtdb_tx::decide::read_valid_from(head, kernel);
    if !reads.covers_valid_from(valid_from) {
        return Ok(ReadRound::missing(head, keys));
    }
    let touched = reads.touched(mark.position, &written);
    admission.charge(evidence_charge(reads.bytes() as u64, snapshot_admission.charged(), reads.cut() == cut))?;
    drop(durable);
    drop(snapshot_admission);
    let mut stale = reads.bring_forward(touched, &staged, cut, head.snapshot().lineage_erasures(), admission)?;
    stale.extend(keys.into_iter().filter(|key| !reads.contains(key)));
    Ok(ReadRound { reads, missing: stale })
}

/// The frame of a validation, which takes no position: its witness bounds it where it has one.
fn validation_frame(witnessed: Option<rtdb_log::Witnessed>) -> Frame {
    witnessed.map_or(Frame::at(Version(0)), |time| Frame::at(Version(0))
        .with_witnessed_lower(time.lower()).with_census_moment(time.upper()))
}

/// A speculative basis stands for a write, so an order that only validates may not name one.
fn require_write_basis(request: &GuardedWrite, premises: rtdb_tx_contract::premises::FreshPremises<'_>) -> Result<()> {
    if decisions_w32_step::lacks_write(premises.generation.is_some(), request.validates_only()) {
        return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
            "A speculative basis requires a write decision"));
    }
    Ok(())
}

/// What a validation answers. It writes nothing, so a decision for the log is an error of the resolver.
fn validated_answer(decision: SpeculationDecision) -> Result<Planned> {
    match decision {
        SpeculationDecision::Answer(receipt) => Ok(Planned::Answer(Unsent::Judged(receipt))),
        SpeculationDecision::NotYet { retry_after } => Err(rtdb_tx::time_window::window_pending(retry_after)),
        SpeculationDecision::Append(_) | SpeculationDecision::NeedReads(_) | SpeculationDecision::Publication(_) => {
            Err(order_error("Validation produced a log decision"))
        }
    }
}

/// The only dispatch is synchronous. No candidate or verdict crosses the read boundary.
#[allow(clippy::too_many_arguments)]
async fn resolve_reads(
    pipeline: &SpeculativeHead,
    head: HeadState,
    buffers: &Arc<BufferPool>,
    round: ReadRound,
    mut admission: Admission,
    answer_replays: Option<&Arc<rtdb_tx::transact::answer_replay::AnswerReplays>>,
    reservation: Option<&rtdb_typed::reservation::Check>,
    kernel: &Request,
    context: rtdb_tx::decide::DecisionContext<'_>,
    resident: Option<&HeadState>,
    preparation: Preparation,
) -> Result<Resolution> {
    let cut = head.cut();
    let ReadRound { mut reads, mut missing } = round;
    let mut replay: Option<Arc<rtdb_tx::transact::answer_replay::AnswerReplays>> = None;
    loop {
        let deadlines = pipeline.deadline_reader();
        let needs_task = resolution_step::needs_read_task(!missing.is_empty(), replay.is_some());
        if resolution_step::rebase_locally(reads.cut() == cut, needs_task) {
            reads = reads.rebase(cut, ReadSet::empty(cut))?;
        }
        if needs_task
            || deadlines.as_ref().map(|reader| reader.needed(&head, &reads)).transpose()?.unwrap_or(false)
        {
            if preparation != Preparation::Pinned {
                return Ok(Resolution::Incomplete(ReadRound { reads, missing }, admission));
            }
            let base = head.clone();
            let storage = Arc::clone(buffers);
            let answers = replay.take();
            let valid_from = rtdb_tx::decide::read_valid_from(&base, kernel);
            (reads, admission) = Box::pin(read_task(async move {
                if let Some(replays) = answers {
                    replays.read_pending(&storage, &mut admission).await?;
                }
                let fresh = rtdb_fold_persisted::persisted::prefetch_from(&base, &storage, &missing, cut, valid_from, &mut admission).await?;
                let mut complete = reads.rebase(cut, fresh)?;
                if let Some(deadlines) = deadlines {
                    deadlines.settle(&base, &mut complete, &mut admission).await?;
                }
                Ok((complete, admission))
            })).await?;
        }
        match pipeline.decide_kernel(kernel, &reads, context, resident, admission.room_to_stage())? {
            SpeculationDecision::NeedReads(more) => {
                replay = answer_replays.cloned();
                missing = more;
            }
            SpeculationDecision::Append(candidate) => {
                if let Some(check) = reservation {
                    Box::pin(order_local_candidate(&candidate, check, &reads, &head, buffers)).await?;
                }
                drop(reads);
                let admission = admission.finish_staged(candidate.write().retained_batch_bytes())?;
                return Ok(Resolution::Complete(SpeculationDecision::Append(candidate), admission));
            }
            decided => return Ok(Resolution::Complete(decided, admission)),
        }
    }
}

async fn retained_occupancy<'a>(
    probes: BTreeSet<rtdb_typed::reservation::OccupancyProbe<'a>>, base: &HeadState, buffers: &Arc<BufferPool>,
) -> Result<BTreeSet<rtdb_typed::reservation::OccupancyProbe<'a>>> {
    let mut occupied = BTreeSet::new();
    if !probes.is_empty() {
        let ranges = probes.iter().map(|probe| (probe.table.clone(), probe.range(), probe.generation))
            .collect::<Vec<_>>();
        let base = base.clone();
        let buffers = Arc::clone(buffers);
        let retained = read_task(async move {
            let tables = ranges.iter().map(|(table, ..)| table.clone()).collect::<BTreeSet<_>>();
            let tables = tables.into_iter().collect::<Vec<_>>();
            let cut = base.cut();
            let open = rtdb_fold_persisted::read::open(&base, cut, &tables).await?;
            let mut retained = Vec::with_capacity(ranges.len());
            for (table, range, generation) in ranges {
                let mut found = false;
                rtdb_fold_persisted::index::visit_occupancy_runs(
                    open.snapshot(), &buffers, &table, &range, cut.basis.position(), buffers.read_memory(),
                    |entries| {
                        found |= rtdb_index::occupancy::has_retained(entries, generation)?;
                        Ok(())
                    },
                ).await?;
                retained.push(found);
            }
            Ok(retained)
        }).await?;
        for (probe, found) in probes.into_iter().zip(retained) {
            if found { occupied.insert(probe); }
        }
    }
    Ok(occupied)
}

/// A held candidate is decided over the same read set as its effects, before taking its position.
async fn order_local_candidate(
    candidate: &UnpublishedDecision, check: &rtdb_typed::reservation::Check, reads: &ReadSet, base: &HeadState,
    buffers: &Arc<BufferPool>,
) -> Result<()> {
    if member_step::reservation_expired(candidate.cut().system_time.0, check.lapse.map(|end| end.0)) {
        return Err(rtdb_tx_contract::reservation::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
    }
    if check.rivals.is_empty() { return Ok(()); }
    let at = candidate.cut().basis.position();
    let write = candidate.write();
    let changes = rtdb_tx::typed::derive::candidate_changes(write, at, reads, base)?;
    let probes = check.occupancy_probes(write.index());
    let occupied = retained_occupancy(probes, base, buffers).await?;
    if let Some(until) = check.defer_with_occupancy(&changes, write.index(), &occupied) {
        return Err(rtdb_tx_contract::reservation::reservation_deferred(until));
    }
    Ok(())
}

impl WriterCore {
    /// Applies a transaction inside an operation that already owns this database.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn apply_transaction(&mut self, request: &GuardedWrite) -> Result<Receipt> {
        self.apply_serial_transaction(request, TransactionOrder::Local, rtdb_tx_contract::premises::FreshPremises::NONE).await.map(SerialReceipt::into_receipt)
    }

    pub(in crate::pipeline) async fn apply_serial_transaction(
        &mut self, request: &GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<SerialReceipt> {
        let started = self.monotonic().now();
        let mut resolved = loop {
            match Box::pin(self.resolve_serial_transaction(request, order, premises)).await {
                Ok(resolved) => break resolved,
                Err(error) => self.recover_or_answer(error, started).await?,
            }
        };
        if !matches!(order, TransactionOrder::Granted { .. } | TransactionOrder::Typed { grant: Some(_), .. }) {
            let recorded = decision_step::serial_answer_is_recorded(resolved.new_position.is_some(), resolved.receipt.replayed);
            resolved.receipt = self.write_view().project_answer(resolved.receipt, order.authority()).await
                .map_err(|error| if recorded { error.with_prior_use_unknown() } else { error })?;
        }
        if decisions_w30_step::needs_live_seat(request.validates_only(), resolved.receipt.replayed) {
            self.require_live_seat().map_err(interrupted)?;
        }
        Ok(resolved)
    }

    /// Recovers the writer from a failed decision. `Ok` asks for another attempt, and an error is the answer.
    async fn recover_or_answer(&mut self, error: Anomaly, started: logkeeper_effects::Tick) -> Result<()> {
        if error.code == rtdb_tx::errors::BINDING_REPLAN { return Err(error); }
        Box::pin(self.writes().recover_after_failure()).await;
        let retries = match decisions_w31_step::after_failure(error.code == rtdb_budget::errors::ERASE_RESERVE_LENT) {
            decisions_w31_step::Failed::Waits => self.waits_for_reserve(started).await,
            decisions_w31_step::Failed::Answers => false,
        };
        if retries { return Ok(()); }
        if let Some(refused) = self.erase_over_memory(&error) { return Err(refused); }
        Err(error)
    }

    /// Waits a moment for the erase that holds the node's memory beyond the budget. False ends the wait that began at `started`.
    async fn waits_for_reserve(&self, started: logkeeper_effects::Tick) -> bool {
        let clock = self.monotonic();
        let now = clock.now();
        if !decision_step::reserve_wait_continues(now.saturating_duration_since(started).as_micros(), RESERVE_WAIT.as_micros()) {
            return false;
        }
        clock.sleep_until(now.saturating_add(RESERVE_POLL)).await;
        true
    }

    /// The answer to an erase that reads more than one erase may, told to the operator too. Nothing was decided.
    fn erase_over_memory(&self, cause: &Anomaly) -> Option<Anomaly> {
        let (code, metric, why) = match decision_step::erase_memory_fault_kind(
            cause.code == rtdb_budget::errors::ERASE_READS_TOO_LONG,
            cause.code == rtdb_budget::errors::ERASE_PAGE_TOO_LARGE,
        ) {
            decision_step::EraseMemoryFault::HistoryTooLong => (
                crate::errors::ERASE_HISTORY_TOO_LONG,
                crate::incidents::ERASE_HISTORY_TOO_LONG_TOTAL,
                "The history of what it names is too long to be read at once",
            ),
            decision_step::EraseMemoryFault::PageTooLarge => (
                crate::errors::ERASE_PAGE_TOO_LARGE,
                crate::incidents::ERASE_PAGE_TOO_LARGE_TOTAL,
                "A page of a file that it has to go through is too large to be read",
            ),
            decision_step::EraseMemoryFault::Other => return None,
        };
        let refused = Anomaly::from_code(code, format!(
            "This attempt erased nothing, the request is not at fault, and a repeat changes nothing. {why}: {cause}"));
        self.options.incidents.record(rtdb_observe::Incident::new(metric, refused.code.name, refused.to_string())
            .with_database(self.options.database.to_string()));
        Some(refused.in_place_of(cause))
    }

    /// A granted transaction's scope: the grant's writer epoch, and, unless the transaction is a granted erasure
    /// ([`granted_kind`]), an unsuspended database. A suspension never blocks the right to erasure.
    pub(in crate::pipeline) async fn require_granted_scope(&self, request: &GuardedWrite, epoch: u64, erases: bool) -> Result<()> {
        self.require_scope_admitting(epoch, None, granted_kind(request, erases)?).await
    }

    /// The recorded receipt of the request, or `None` for a fresh order that may be decided. A refusal of that order
    /// follows a missed lookup, so it needs evidence too.
    async fn retry_transaction(
        &self, request: &GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>, prepared: Option<&Prefetched>,
    ) -> Result<Option<Answer>> {
        match self.retry_or_order(request, order, premises, prepared).await {
            Err(refused) if !request.validates_only() => Err(self.refused_after_miss(self.missed_prefix(), refused).await),
            retried => retried,
        }
    }

    /// Compares the receipt at the durable owner before admitting a fresh order.
    async fn retry_or_order(
        &self, request: &GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>, prepared: Option<&Prefetched>,
    ) -> Result<Option<Answer>> {
        match order {
            TransactionOrder::Maintenance(permit) => {
                permit.check(self, request)?;
                self.settled_prefix()?;
            }
            _ => {
                if let Some((_, submit)) = request.adapter_submit() {
                    maintenance_authority::require_public_submit(submit)?;
                }
            }
        }
        let view = self.write_view();
        let verdict = match view.retry_receipt(request, order.authority(), prepared).await? {
            Some(recorded) => Some(Answer::retried(recorded, &self.current_receipts().await?)?),
            None => None,
        };
        match verdict {
            Some(Ok(receipt)) => Ok(Some(receipt)),
            Some(Err(receipt)) => Err(Box::pin(view.retry_conflict(receipt, order.authority(), request)).await),
            None => {
                self.require_unfenced(request)?;
                self.require_fresh_transaction_order(request, order).await?;
                self.require_fresh_premises(premises)?;
                Ok(None)
            }
        }
    }

    /// What a decision that followed a missed lookup tells the caller. An append is settled by the log, and a replayed
    /// receipt was opened when [`Self::retry_transaction`] found it. A refusal needs evidence
    /// ([`WriterCore::refused_after_miss`]). The caller applies nothing between the decision and this check.
    ///
    /// Under a held head lease the evidence costs no round. A guard-only request records nothing, so no earlier send of it
    /// can have been applied.
    ///
    /// A write that alone holds more than the limit of unpublished bytes is refused for good here, and not inside the decision,
    /// where work may still do with less. No receipt records it.
    pub(super) async fn answer_decided(&self, request: &GuardedWrite, decided: Result<Planned>) -> Result<Planned> {
        let decided = decided.map_err(|refused| {
            let ended = rtdb_budget::memory::end_of_write(refused.clone());
            if ended.code != refused.code {
                tracing::warn!(database = %self.options.database, sizes = ?refused.context,
                    "A write alone needs more than the limit of unpublished bytes");
            }
            ended
        });
        if request.validates_only() {
            return decided.map(|planned| match planned {
                Planned::Answer(Unsent::Judged(receipt)) => Planned::Answer(Unsent::Waiting(receipt)),
                planned => planned,
            });
        }
        match decided {
            Ok(Planned::Answer(unsent)) => unsent.opened(self).await.map(Planned::Answer),
            Err(refused) => Err(self.refused_after_miss(self.missed_prefix(), refused).await),
            decided => decided,
        }
    }

    /// A key a definite refusal fenced is never applied while the placements it freed would hold (`PinRefusalFence`),
    /// and a key a pin is armed on is ordered only within the arm's fence (`PinFenceSettlement`).
    fn require_unfenced(&self, request: &GuardedWrite) -> Result<()> {
        if self.require_prefix()?.transactions.head().meta.pin_request_refused(request.key.as_bytes(), None) {
            return Err(Anomaly::from_code(crate::errors::PIN_REQUEST_REFUSED,
                "A definite refusal of this key settled the pins it armed; it is not run again under that key"));
        }
        let armed = self.require_prefix()?.transactions.head().meta.arm_fence(request.key.as_bytes());
        // Every later frame carries the newest witness, so a request whose fence it has reached can never be sealed again.
        let witnessed = self.db_log.seat().and_then(|seat| seat.witnessed.latest_safe_lower())
            .map(rtdb_domain::lapse::WitnessedLower::from_safe_lower);
        if let Some(armed) = armed && rtdb_history::history_pin::past_fence(armed, witnessed) {
            return Err(Anomaly::from_code(crate::errors::PIN_REQUEST_OUTSIDE_FENCE,
                "The fence of a history pin armed on this submission has passed, so it is not run again under that key")
                .with_context("fence", armed.fence.0.into()));
        }
        require_within_arm_fence(armed, rtdb_tx::time_window::TimeWindow::of(request).before)
    }

    async fn require_fresh_transaction_order(&self, request: &GuardedWrite, order: TransactionOrder<'_>) -> Result<()> {
        let (order, require_dedicated_turn) = match order {
            TransactionOrder::Maintenance(permit) => return permit.check(self, request),
            TransactionOrder::Typed { epoch, grant, scope, require_dedicated_turn } => {
                if let Some(scope) = scope {
                    Box::pin(self.require_scope_in_pool(scope.epoch, scope.pool.as_deref())).await.map_err(Anomaly::with_prior_use_unknown)?;
                }
                let order = match grant {
                    Some(grant) => TransactionOrder::Granted { epoch, expiry: grant.expiry, erases: grant.erases },
                    None => TransactionOrder::Bound { epoch },
                };
                (order, require_dedicated_turn)
            }
            order => (order, false),
        };
        // A writer without this port is in no cell, so no roots admitted the write.
        if let (Some(admission), Some(roots)) = (&request.write_admission, &self.options.admission_roots) {
            roots.require_current(admission).map_err(Anomaly::with_prior_use_unknown)?;
        }
        self.require_ordered_authority(request, order, require_dedicated_turn).await
    }

    /// Whether this database can keep a change interest and the deadline that it arms.
    pub(super) fn require_interest_custody(&self) -> Result<()> {
        if !decisions_w30_step::may_keep_interests(
            self.options.row_deadline_store.is_some(), self.options.due_reporter.is_some(), self.db_log.seat().is_some(),
            self.applied_head()?.meta.placed(),
        ) {
            return Err(Anomaly::from_code(rtdb_dues::errors::ROW_DEADLINE_TIMER,
                "A change interest needs a durable deadline index with its timer, and one owner of every place"));
        }
        Ok(())
    }

    /// Checks the grant or the bound epoch of a typed order, and the dedicated turn that it asks for.
    async fn require_ordered_authority(
        &self, request: &GuardedWrite, order: TransactionOrder<'_>, require_dedicated_turn: bool,
    ) -> Result<()> {
        if let TransactionOrder::Granted { epoch, expiry, erases } = order {
            Box::pin(self.require_granted_scope(request, epoch, erases)).await.map_err(Anomaly::with_prior_use_unknown)?;
            self.require_grant_unexpired(expiry).map_err(Anomaly::with_prior_use_unknown)?;
        }
        if let TransactionOrder::Bound { epoch } = order {
            self.write_view().require_adapter_epoch(epoch).map_err(Anomaly::with_prior_use_unknown)?;
        }
        if require_dedicated_turn {
            self.require_dedicated_turn().map_err(Anomaly::with_prior_use_unknown)?;
        }
        Ok(())
    }

    pub(super) fn require_grant_unexpired(&self, expiry: Timestamp) -> Result<()> {
        if decision_step::grant_expired(self.options.wall.now().as_micros(), expiry.0) {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT,
                "The workload grant expired before the writer decision"));
        }
        Ok(())
    }

    async fn resolve_serial_transaction(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<SerialReceipt> {
        let refreshed = if request.validates_only() { self.refresh().await } else { self.refresh_for_write().await };
        refreshed.map_err(Anomaly::with_prior_use_unknown)?;
        if let Some(receipt) = self.retry_transaction(request, order, premises, None).await? {
            return Ok(self.finish_transaction_replay(receipt).await?);
        }
        self.resolve_missed_transaction(request, order, premises).await
    }

    /// Decides a transaction whose key the lookup missed. Whatever step refuses it, the refusal needs the evidence of that
    /// miss ([`WriterCore::refused_after_miss`]). A failed append does too: the log refuses the append of a writer that a
    /// successor fenced, and the successor can have recorded the key. A guard-only request records nothing.
    async fn resolve_missed_transaction(
        &mut self, request: &GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<SerialReceipt> {
        let missed = self.missed_prefix();
        match Box::pin(self.decide_missed_transaction(request, order, premises)).await {
            Err(refused) if !request.validates_only() => Err(self.refused_after_miss(missed, refused).await),
            resolved => resolved,
        }
    }

    async fn decide_missed_transaction(
        &mut self, request: &GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<SerialReceipt> {
        require_write_basis(request, premises)?;
        if let Some((fence, request, _capture)) = self.prepare_family_hold(request).await? {
            let prepared = Box::pin(self.write_held_copies(request, order, premises)).await;
            let result = match prepared {
                Ok(request) => Box::pin(self.resolve_admitted_serial_transaction(&request, order, premises, Some(&fence))).await,
                Err(refused) => Err(refused),
            };
            // An erase that landed and could not be applied leaves no prefix and no writer. Its own failure is the answer.
            // The instance stays, because the erase may stand without its mark, and the stored timer settles both.
            if result.is_err() && !self.recover_failed_hold(&fence).await? { return result; }
            // Removes the hold instance where it did not become its publication; a no-op where it did.
            self.close_family_hold(&fence).await.map_err(interrupted)?;
            // An erase that did not commit leaves its copies unfinished. They go now, or before the next decision where that fails.
            if let Err(error) = self.erasure_work().remove_unfinished_copies().await {
                tracing::warn!(code = %error.code, database = %self.options.database, "Unfinished held copies wait for the next decision");
            }
            return result;
        }
        self.resolve_admitted_serial_transaction(request, order, premises, None).await
    }

    /// Recovers the writer behind a hold erase that failed, and publishes what of it landed. False where no prefix is left.
    async fn recover_failed_hold(&mut self, fence: &ForkFence) -> Result<bool> {
        self.writes().recover_writer().await.map_err(interrupted)?;
        let Some(prefix) = self.seat.phase.prefix() else { return Ok(false) };
        // H.19 G4: a hold erase that landed leaves the entry it owes; its instance becomes the publication of that
        // mark before anything publishes it. The caller removes one that did not land.
        if let Some(position) = prefix.transactions.owed_notice().map(|owed| owed.at().0) {
            fence.publish_hold(self.store.as_ref(), |phase| *phase == FencePhase::Captured, position).await
                .map_err(interrupted)?;
        }
        self.erasure_work().finish_owed_erasure().await.map_err(interrupted)?;
        Ok(true)
    }

    /// Writes the held copies of `request` ahead of it where one record does not carry them, and answers the request that
    /// closes them. Its guards and holds, the size of its record, and room in the ledger for the record and for the removal of
    /// every copy are asked before the first copy. So an erase that is refused for want of room writes nothing, however often
    /// it is repeated.
    ///
    /// The closing record can still be refused for what that judgement does not see: staging that is settled with the commit,
    /// which adds to the record, and a time limit that ends while the copies are written. Both are safe. Nothing is erased
    /// then, and the copies are removed.
    async fn write_held_copies(
        &mut self, request: GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<GuardedWrite> {
        let Some(plan) = self.erasure_work().held_copies_plan(&request)? else { return Ok(request) };
        let closing = request.clone().with_held_copies(rtdb_tx::transact::HeldCopiesAhead::Planned, plan.copied());
        // One that would be refused is decided as it came, and that decision records and answers why.
        let Some(closing) = Box::pin(self.rehearse(&closing, order, premises)).await? else { return Ok(request) };
        self.erasure().require_room_for(resolution_step::erase_room(closing, plan.removal_subjects()))?;
        // A writer that stops after the first copy may be the last that anybody asks for. So the due that finishes or removes
        // the copies stands before them. The erase's own record arms it again, because it can fire in between.
        self.erasure().arm_unfinished_erase().await?;
        Box::pin(self.erasure_work().write_held_copies(request, plan)).await
    }

    /// What the record of `request` would add to the ledger, judged as if its copies stood. `None` where it would close nothing.
    async fn rehearse(
        &mut self, request: &GuardedWrite, order: TransactionOrder<'_>, premises: rtdb_tx_contract::premises::FreshPremises<'_>,
    ) -> Result<Option<usize>> {
        let labels = order.authority().and_then(|authority| authority.labels);
        let claims = verify_claims_in(self.options.database, self.tokens.as_ref(), request.claims(), labels).await;
        let judged = match self.writes().decide_fresh(request, order, &claims, None, premises).await {
            Err(error) if lags_an_erase(&error) => {
                self.erasure_work().follow_successors().await?;
                self.erasure_work().refresh_ledgers_now().await?;
                self.writes().decide_fresh(request, order, &claims, None, premises).await
            }
            judged => judged,
        };
        match judged? {
            Planned::Rehearsed(closing) => Ok(closing),
            Planned::Answer(_) => Ok(None),
            Planned::Append(_) => Err(self.writes().begin_write_recovery(AttemptError::BeforeAppend(
                order_error("The rehearsal of a held erase was staged")))),
        }
    }

    async fn resolve_admitted_serial_transaction(
        &mut self,
        request: &GuardedWrite,
        order: TransactionOrder<'_>,
        premises: rtdb_tx_contract::premises::FreshPremises<'_>,
        hold: Option<&ForkFence>,
    ) -> Result<SerialReceipt> {
        let scope = order.authority();
        let claims = verify_claims_in(
            self.options.database,
            self.tokens.as_ref(),
            request.claims(),
            scope.and_then(|authority| authority.labels),
        )
        .await;
        let decided = match self.writes().decide_fresh(request, order, &claims, None, premises).await {
            Err(error) if lags_an_erase(&error) => {
                self.erasure_work().follow_successors().await?;
                // A key an ancestor's erase or revocation removed while this writer's read of its mark was leased.
                self.erasure_work().refresh_ledgers_now().await?;
                // The re-decision is a new attempt: it dedupes again, and never reuses a verdict.
                match self.retry_transaction(request, order, premises, None).await? {
                    Some(receipt) => Ok(Planned::Answer(Unsent::Current(receipt))),
                    None => self.writes().decide_fresh(request, order, &claims, None, premises).await,
                }
            }
            decided => decided,
        };
        let planned = self.answer_decided(request, decided).await?;
        let planned = match planned {
            Planned::Answer(unsent) => {
                let receipt = unsent.answer(self).await?;
                if receipt.replayed { return Ok(self.finish_transaction_replay(receipt).await?); }
                Planned::Answer(Unsent::Current(receipt))
            }
            planned => planned,
        };
        if let Err(error) = self.require_fresh_transaction_order(request, order).await {
            return Err(match planned {
                Planned::Answer(_) | Planned::Rehearsed(_) => error,
                Planned::Append(_) => self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)),
            });
        }
        // An answered refusal folds no receipt: the pins it arms settle by a logged refusal, which also fences its key
        // (Forks::refuse_pin_request). A validation arms nothing.
        if matches!(planned, Planned::Answer(_)) {
            self.forks().refuse_pin_request(request.key.as_bytes()).await?;
        }
        let write = match planned {
            Planned::Answer(unsent) => {
                let receipt = unsent.answer(self).await?;
                if matches!(&receipt.adapter, Some(rtdb_typed::submit::Evidence::Unrecorded(
                    rtdb_typed::submit::Refusal::DescendantBindingUnread { .. },
                ))) {
                    return Ok(SerialReceipt { receipt, new_position: None });
                }
                if resolution_step::complete_attempt(receipt.replayed, self.is_suspended())
                    && let Some(ticket) = request.turn().and_then(|turn| turn.attempt.as_ref())
                {
                    if decisions_w29_step::ticket_lapsed(self.reservation_now().0, ticket.lapse().0) {
                        return Err(rtdb_tx_contract::reservation::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
                    }
                    let writer = self.authority()?;
                    self.writes().append_control(writer, Record::Reservation(ReservationRecord {
                        sequence: ticket.sequence(), event: ReservationEvent::Ended,
                    })).await?;
                }
                return Ok(self.finish_transaction_replay(receipt).await?);
            }
            Planned::Append(write) => write,
            Planned::Rehearsed(_) => return Err(order_error("A decision whose copies stand was only rehearsed")),
        };
        let writer_epoch = self.authority()?;
        let namespace = scope.map(|authority| authority.receipt_namespace);
        if !write.matches_request(self.database_id(), request, namespace) {
            let error = order_error("The staged decision belongs to another request");
            return Err(self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)));
        }
        let original = write.at;
        let erases = request.uses_erasure();
        if erases && let Err(error) = self.erasure().require_predecessor_told().await {
            return Err(self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)));
        }
        if erases && let Some(erase) = write.transaction() && let Err(error) = self.erasure().require_ledger_room(erase) {
            return Err(self.writes().begin_write_recovery(AttemptError::BeforeAppend(error)));
        }
        if erases {
            self.seat.phase.writer_mut().ok_or_else(no_writer)?.pipeline.next_generation();
        }
        let receipts = self.writes().commit_one(writer_epoch, write).await?;
        let receipt = submission::applied_receipt(&request.key, original, receipts).map_err(Anomaly::with_prior_use_unknown)?;
        if erases {
            // The erase is durable. Whatever keeps it from being acknowledged leaves its outcome to a retry, never refused.
            let acknowledged: AfterApply<()> = async {
                // H.19 G4: an N = 1 hold erase committed at v becomes the publication of v's mark by one CAS of its own Captured
                // instance, so the mask publishes under every-unit gating and the hold is never removed after publishing.
                if let Some(fence) = hold
                    && self.require_prefix()?.transactions.owed_notice().is_some_and(|owed| owed.at().0 == receipt.basis.position())
                {
                    fence.publish_hold(self.store.as_ref(), |phase| *phase == FencePhase::Captured, receipt.basis.position()).await?;
                }
                self.retire_staged_payload_keys().await?;
                self.erasure().write_owed_ledger_entry(receipt.basis.position()).await?;
                // A cut older than the erase hides its rows only through the ledger, so its reads take the entry before
                // the erase is acknowledged.
                self.erasure_work().refresh_ledgers().await?;
                self.publish_exact_mirror();
                self.erasure().report_due().await;
                self.erasure().require_acknowledgeable(receipt.basis.position()).await?;
                Ok(())
            }.await;
            acknowledged?;
        }
        Ok(SerialReceipt { new_position: Some(receipt.basis.position()), receipt })
    }

    async fn finish_transaction_replay(&mut self, receipt: Answer) -> AfterApply<SerialReceipt> {
        if receipt.erasure.is_some() {
            self.erasure_work().finish_owed_erasure().await?;
            self.erasure().require_acknowledgeable(receipt.basis.position()).await?;
        }
        Ok(SerialReceipt { receipt, new_position: None })
    }
}

pub(in crate::pipeline) struct SerialReceipt {
    pub(super) receipt: Answer,
    pub(super) new_position: Option<u64>,
}

impl SerialReceipt {
    pub(in crate::pipeline) fn into_receipt(self) -> Receipt { self.receipt.into_receipt() }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::{pipeline::tests::put, test_support::{Cell, DATABASE}};

    /// A cell whose newest cut covers `covered` of every database and lets a loss cost at most `limit` commits.
    struct Shipped { covered: std::sync::Mutex<Option<u64>>, limit: u64 }

    impl rtdb_log::database_scope::CellWriteFence for Shipped {
        fn check(&self, _: &rtdb_domain::names::CellName) -> logkeeper_contract::BoxFuture<'_, logkeeper_contract::ReadResult<()>> {
            Box::pin(async { Ok(()) })
        }

        fn coverage(&self, _: Uuid) -> Option<rtdb_log::database_scope::RegionCoverage> {
            Some(rtdb_log::database_scope::RegionCoverage {
                covered: *self.covered.lock().unwrap(), open_erase: None, census_us: None, limit: std::num::NonZeroU64::new(self.limit),
            })
        }
    }

    #[test]
    fn reads_prepared_at_the_cut_of_the_decision_count_once() {
        assert_eq!(evidence_charge(60, 70, true), 70, "the snapshot's charge holds the reads");
        assert_eq!(evidence_charge(60, 0, true), 60);
        assert_eq!(evidence_charge(60, 70, false), 60, "a later cut gave the snapshot's charge back");
    }

    #[tokio::test]
    async fn a_write_waits_for_a_newer_recovery_image_once_a_loss_would_cost_the_limit() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        database.apply_transaction(&put(1, 1, "covered")).await.unwrap();
        let version = |database: &WriterCore| database.head().cut().basis.version().0;
        let shipped = Arc::new(Shipped { covered: std::sync::Mutex::new(Some(version(&database))), limit: 1 });
        let mut seat = database.db_log.seat().unwrap().clone();
        seat.log = seat.log.pool().with_cell_write_fence(shipped.clone()).database(DATABASE);
        database.db_log = database.db_log.seated(seat);

        let last = put(2, 2, "uncovered");
        let receipt = database.apply_transaction(&last).await.unwrap();
        let refused = database.apply_transaction(&put(3, 3, "too many")).await.unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::REGION_UNCOVERED);
        assert_eq!(database.apply_transaction(&last).await.unwrap().basis, receipt.basis, "a retry of what was accepted is answered");

        *shipped.covered.lock().unwrap() = Some(version(&database));
        database.apply_transaction(&put(3, 3, "covered again")).await.unwrap();

        *shipped.covered.lock().unwrap() = None;
        let refused = database.apply_transaction(&put(4, 4, "never covered")).await.unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::REGION_UNCOVERED, "a database in no image counts from its birth");
        let view = database.write_view();
        let erasing = GuardedWrite::adapter([4; 32], typed_submit(database.database_id(), 9, vec![super::super::transact_kind_tests::erase()], None));
        view.require_covered(&erasing, 0).expect("an erasure waits for no image");
        view.require_covered(&put(5, 5, "refused"), 0).unwrap_err();
    }

    #[tokio::test]
    async fn a_wave_counts_the_members_admitted_before_each_one() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let covered = database.head().cut().basis.version().0;
        let mut seat = database.db_log.seat().unwrap().clone();
        seat.log = seat.log.pool()
            .with_cell_write_fence(Arc::new(Shipped { covered: std::sync::Mutex::new(Some(covered)), limit: 2 })).database(DATABASE);
        database.db_log = database.db_log.seated(seat);
        let view = database.write_view();
        assert!(view.require_covered(&put(1, 1, "first"), 0).is_ok());
        assert!(view.require_covered(&put(2, 2, "second"), 1).is_ok());
        assert_eq!(view.require_covered(&put(3, 3, "third"), 2).unwrap_err().code, rtdb_log::errors::REGION_UNCOVERED);
    }

    #[tokio::test]
    async fn a_hot_reader_can_ask_the_cell_for_time_without_accepting_writer_samples() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let sample = writer.db_log.seat().unwrap().prepare_witness().await.unwrap();
        let reader = cell.reader(DATABASE).await;
        assert!(reader.db_log.seat().unwrap().stand().installed_head.is_none());
        let clock = reader.keeper_time_source().unwrap();
        assert!(clock.consume(sample).is_none());
        assert!(clock.witness().await.unwrap().is_online());
    }

    #[test]
    fn an_append_proposal_includes_both_floors_even_before_the_epoch() {
        use member_step::append_floor;
        assert_eq!(append_floor(-5, -8, -9), -5);
        assert_eq!(append_floor(-8, -5, -9), -5);
        assert_eq!(append_floor(-8, -9, -5), -5);
        assert_eq!(append_floor(i64::MIN, i64::MAX, i64::MAX), i64::MAX);
    }

    #[test]
    fn only_a_current_ordered_round_can_supply_another_member() {
        use member_step::{Challenge, current_witness, distribute, may_consume};
        assert_eq!(distribute(Challenge::Prepared(17)), (17, None));
        assert_eq!(distribute(Challenge::Ordered(23)), (23, Some(23)));
        assert!(may_consume(true, false, false));
        assert!(!may_consume(false, false, false));
        assert!(!may_consume(true, true, false));
        assert!(!may_consume(true, false, true));
        assert!(current_witness(Some(true)));
        assert!(!current_witness(Some(false)));
        assert!(!current_witness(None));
    }

    #[tokio::test]
    async fn a_witness_is_shared_only_inside_one_closed_group_and_epoch() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap().epoch;
        let mut group = None;
        cell.at(10_000);
        let first = GroupTime::acquire(&mut group, &writer, &put(1, 1, "first"), epoch, None).await.unwrap();
        cell.at(20_000);
        let second = GroupTime::acquire(&mut group, &writer, &put(2, 2, "second"), epoch, None).await.unwrap();
        assert_eq!(first.0, second.0);
        assert!(GroupTime::acquire(&mut group, &writer, &put(3, 3, "fenced"), WriterEpoch(epoch.0 + 1), None).await.is_err());
        let next = GroupTime::acquire(&mut None, &writer, &put(4, 4, "next"), epoch, None).await.unwrap();
        assert!(next.0.upper() > first.0.upper());
        assert!(next.0.lower() > first.0.lower());
        let seat = writer.db_log.seat().unwrap();
        let wider = logkeeper_contract::ClockBounds::new(3_000_000, 5_000_000, 500).unwrap();
        seat.log.widen_policy_floor(wider);
        let fresh = GroupTime::acquire(&mut group, &writer, &put(5, 5, "wider"), epoch, None).await.unwrap();
        assert!(fresh.0.policy_floor().covers(wider));
        seat.stand().mark_fenced();
        assert!(GroupTime::acquire(&mut group, &writer, &put(6, 6, "revoked"), epoch, None).await.is_err());
    }

    #[tokio::test]
    async fn prepared_time_rejects_another_seat_and_keeps_a_newer_lower_bound() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let writer = cell.writer(DATABASE, 1).await;
        let seat = writer.db_log.seat().unwrap();
        cell.at(10_000);
        let foreign = seat.prepare_witness().await.unwrap();
        let stale = seat.prepare_witness().await.unwrap();
        let other = Cell::new();
        other.create(DATABASE).await;
        let second = other.writer(DATABASE, 1).await;
        assert!(second.seat.phase.serving().unwrap().keeper_time.consume(foreign).is_none());
        let keeper = &writer.seat.phase.serving().unwrap().keeper_time;
        cell.at(20_000);
        let newer = keeper.witness().await.unwrap();
        let delivered = keeper.consume(stale).unwrap();
        assert_eq!(delivered.lower(), newer.lower());
        assert_eq!(delivered.upper(), newer.lower().max(Timestamp(
            10_000 + i64::try_from(delivered.effective_bounds().max_behind_us).unwrap(),
        )));
    }

    #[tokio::test]
    async fn a_lower_bound_spends_the_reservation_but_requires_ordered_time() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap().epoch;
        let mut request = put(1, 1, "reserved");
        let mut reads = writer.writes().prefetch_at_snapshot(&request, &VerifiedClaims::default()).await.unwrap();
        cell.at(10_000);
        reads.witness = Some(writer.db_log.seat().unwrap().prepare_witness().await.unwrap());
        request.window.not_before = Some(Timestamp(10_001));
        cell.at(20_000);
        let mut group = None;
        let (ordered, _) = GroupTime::acquire(&mut group, &writer, &request, epoch, Some(&mut reads)).await.unwrap();
        assert_eq!(ordered.upper(), Timestamp(20_000 + i64::try_from(ordered.effective_bounds().max_behind_us).unwrap()));
        assert!(reads.witness.is_none());
        reads.witness = Some(writer.db_log.seat().unwrap().prepare_witness().await.unwrap());
        GroupTime::acquire(&mut group, &writer, &request, epoch, Some(&mut reads)).await.unwrap();
        assert!(reads.witness.is_none());
    }

    #[tokio::test]
    async fn prepared_time_belongs_to_one_request_and_cannot_seed_a_later_arrival() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap().epoch;
        let request = put(1, 1, "prepared");
        let mut reads = writer.writes().prefetch_at_snapshot(&request, &VerifiedClaims::default()).await.unwrap();
        cell.at(10_000);
        reads.witness = Some(writer.db_log.seat().unwrap().prepare_witness().await.unwrap());
        cell.at(20_000);
        let mut group = None;
        let (first, _) = GroupTime::acquire(&mut group, &writer, &request, epoch, Some(&mut reads)).await.unwrap();
        assert!(reads.witness.is_none());
        assert_eq!(first.upper(), Timestamp(10_000 + i64::try_from(first.effective_bounds().max_behind_us).unwrap()));
        let (later, _) = GroupTime::acquire(&mut group, &writer, &put(2, 2, "later"), epoch, None).await.unwrap();
        assert_eq!(later.lower(), Timestamp(20_000 - i64::try_from(later.effective_bounds().max_ahead_us).unwrap()));
    }

    #[tokio::test]
    async fn cancelling_before_preparation_releases_queue_credit_without_submitting() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);
        let capacity = handle.input.capacity();
        let held = handle.prepare_slots.acquire_many(PREPARE_WIDTH as u32).await.unwrap();
        let mut pending = Box::pin(handle.transact(put(1, 1, "cancelled")));
        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(handle.input.capacity(), capacity - 1);
        drop(pending);
        assert_eq!(handle.input.capacity(), capacity);
        drop(held);
        let receipt = handle.transact(put(1, 1, "new")).await.unwrap();
        assert!(!receipt.replayed);
        assert_eq!(handle.prepare_slots.available_permits(), PREPARE_WIDTH);
    }

    #[tokio::test]
    async fn scoped_preparation_reads_only_its_receipt_namespace_on_both_prefixes() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let handle = WriterHandle::new(cell.writer(DATABASE, 1).await);
        let request = put(1, 1, "scoped");
        let labels = ScopeGrant::default();
        let visibility = rtdb_domain::scope::ScopeFilter::scoped(labels.clone()).for_decision();
        let scope = Scope { labels, namespace: [7; 32], visibility };
        let namespace = scope.namespace;
        let work = Work {
            request, claims: VerifiedClaims::default(), origin: Origin::Scoped(scope, oneshot::channel().0),
            prefetched: None, timing: None, force_stamped: false, preparation: Preparation::Initial,
        };
        let work = handle.prepare_work(Box::new(work)).await.unwrap();
        let request = &work.request;
        let prepared = work.prefetched.unwrap();
        assert!(prepared.witness.is_none());
        for reads in [&prepared.durable, &prepared.reads] {
            assert!(reads.contains(&TransactState::anchored_receipt_read_key(&request.key, Some(namespace), request.anchor)));
            assert!(!reads.contains(&TransactState::anchored_receipt_read_key(&request.key, None, request.anchor)));
        }
    }

    #[tokio::test]
    async fn a_withdrawn_writer_replays_a_receipt_only_until_the_register_names_a_successor() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut displaced = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        let original = displaced.apply_transaction(&request).await.unwrap();

        let log = cell.logs.database_log(Arc::new(cell.logs.handle(2)), DATABASE);
        let segment = log.head().await.unwrap().value.segment().unwrap();
        log.fence(&segment).await.unwrap();
        let retained = displaced.apply_transaction(&request).await.unwrap();
        assert!(retained.replayed);
        assert_eq!(retained.basis, original.basis);
        assert!(displaced.seat.phase.writer().is_none());

        let mut successor = cell.writer(DATABASE, 2).await;
        let mut changed = put(1, 1, "changed");
        changed.key = request.key.clone();
        for retry in [&request, &changed] {
            let refused = displaced.apply_transaction(retry).await.unwrap_err();
            assert_eq!(refused.code.name, "rtdb/no-writer");
            assert!(refused.prior_use_unknown());
        }
        assert_eq!(successor.apply_transaction(&request).await.unwrap().basis, original.basis);
    }

    #[tokio::test]
    async fn a_deposed_writer_that_still_looks_seated_replays_nothing_once_its_lease_lapses() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut displaced = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        let original = displaced.apply_transaction(&request).await.unwrap();
        let mut successor = cell.writer(DATABASE, 2).await;
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(!displaced.db_log.seat().unwrap().has_head_lease());

        let claims = VerifiedClaims::default();
        for preparation in [Preparation::Initial, Preparation::Pinned] {
            assert!(displaced.seat.phase.serving().is_some());
            let prepared = displaced.writes().prefetch_at_snapshot(&request, &claims).await.unwrap();
            let mut decisions = displaced.writes().decide_group(vec![DecisionInput {
                append_witness: false,
                request: &request, prefetched: &mut Some(prepared), order: TransactionOrder::Local,
                premises: rtdb_tx_contract::premises::FreshPremises::NONE, preparation, claims: &claims,
            }]).await;
            assert_eq!(decisions.len(), 1);
            let Some(GroupDecision::Decided(Err(refused))) = decisions.pop() else { panic!("a deposed writer cannot replay") };
            assert_eq!(refused.code.name, "rtdb/no-writer");
            assert!(refused.prior_use_unknown());
        }
        let replayed = successor.apply_transaction(&request).await.unwrap();
        assert!(replayed.replayed);
        assert_eq!(replayed.basis, original.basis);
    }

    /// A client sends a new write to a writer that still believes it owns the database, then to the successor. The old
    /// writer stores nothing and never answers the key again. The successor applies it once.
    #[tokio::test]
    async fn a_write_a_deposed_writer_could_not_append_is_applied_once_by_the_successor() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut displaced = cell.writer(DATABASE, 1).await;
        let recovered = displaced.apply_transaction(&put(1, 1, "before")).await.unwrap();
        let mut successor = cell.writer(DATABASE, 2).await;
        assert!(displaced.seat.phase.serving().is_some(), "nothing told the old writer yet");

        let request = put(2, 2, "retried");
        displaced.apply_transaction(&request).await.unwrap_err();
        assert!(successor.write_view().retry_receipt(&request, None, None).await.unwrap().is_none());
        let applied = successor.apply_transaction(&request).await.unwrap();
        assert!(!applied.replayed);
        assert!(applied.basis.position() > recovered.basis.position());

        displaced.apply_transaction(&request).await.unwrap_err();
        let replayed = successor.apply_transaction(&request).await.unwrap();
        assert!(replayed.replayed);
        assert_eq!(replayed.basis, applied.basis);
    }

    /// The successor applied the write and the deposed writer has not seen it. Its lookup misses, and a refusal decided
    /// over that miss used to say that the write was not applied.
    #[tokio::test]
    async fn a_deposed_writer_refuses_no_retry_as_not_applied() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut displaced = cell.writer(DATABASE, 1).await;
        displaced.apply_transaction(&put(1, 1, "original")).await.unwrap();
        let request = put(2, 2, "applied by the successor");
        let refusal = || Err(rtdb_tx_contract::reservation::reservation_refused(rtdb_typed::reservation::Refusal::Expired));
        let Err(owned) = displaced.answer_decided(&request, refusal()).await else { panic!("a refusal stays one") };
        assert!(!owned.prior_use_unknown(), "the owner of the head holds every record of the key");

        let mut successor = cell.writer(DATABASE, 2).await;
        successor.apply_transaction(&request).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(!displaced.db_log.seat().unwrap().has_head_lease());
        assert!(displaced.seat.phase.serving().is_some());
        assert!(displaced.write_view().retry_receipt(&request, None, None).await.unwrap().is_none());
        let Err(deposed) = displaced.answer_decided(&request, refusal()).await else { panic!("a refusal stays one") };
        assert_eq!(deposed.code, owned.code, "the reason is kept");
        assert!(deposed.prior_use_unknown());

        // The serial path after its miss: the decision appends, and the log refuses the append of a fenced writer.
        let premises = rtdb_tx_contract::premises::FreshPremises::NONE;
        let Err(fenced) = displaced.resolve_missed_transaction(&request, TransactionOrder::Local, premises).await else {
            panic!("a fenced writer appends nothing")
        };
        assert!(fenced.prior_use_unknown());
    }

    /// The erase is stored and its reply is rejected. The register names this writer throughout, so only the row it owes
    /// tells that its prefix is behind the log.
    #[tokio::test]
    async fn a_writer_that_owes_a_stored_row_replays_nothing_until_it_applies_it() {
        use std::{collections::VecDeque, sync::Mutex};

        use logkeeper_contract::{Next, SealEnvelope, Sealed};
        use rtdb_log::{PoolLog, seat::test_support::{AckRewrite, InterceptAck}};

        #[derive(Clone, Copy, PartialEq)]
        enum Then { Recover, SettleOnly, Withdraw }

        for then in [Then::Recover, Then::SettleOnly, Then::Withdraw] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let log = PoolLog::over(
                rtdb_effects::system::monotonic(), Arc::new(cell.logs.handle(1)), cell.logs.segment_keys(), cell.logs.verifier(),
                rtdb_log::CellLimits::TEST_DEFAULT, crate::pipeline::test_support::cell_logs::CellLogs::scope(),
            ).database(DATABASE);
            let current = log.head().await.unwrap();
            let root = cell.logs.image_of(DATABASE, &current).await;
            let Sealed::Hot { head, writer } = log.heads().seal(
                SealEnvelope::new(&log.log_ref(), current.version, Next::Open { checkpoint: None, last_allowed: None }),
            ).await.unwrap() else { panic!("expected hot seal") };
            let script = Arc::new(Mutex::new(VecDeque::new()));
            let (wrapped, _) = InterceptAck::new(writer, Arc::clone(&script));
            let mut database = cell.storage.writer_state(DATABASE).await.unwrap();
            database.seat_lifecycle().open_writer(crate::recovery::Won {
                log, writer: Box::new(wrapped), version: head.version, root, tail: Vec::new(),
            }).await.unwrap();

            let request = put(1, 1, "original");
            let original = database.apply_transaction(&request).await.unwrap();
            script.lock().unwrap().push_back(AckRewrite::TruncateQuorum);
            let unknown = cell.erase(&mut database, &crate::pipeline::tests::erase(2, 1)).await.unwrap_err();
            assert_eq!(unknown.code, crate::errors::WRITE_OUTCOME_UNKNOWN);
            assert!(database.seat.phase.recovering());

            let premises = rtdb_tx_contract::premises::FreshPremises::NONE;
            let refuses = |refused: Anomaly| assert!(refused.prior_use_unknown(), "{refused:?}");
            assert!(database.write_view().retry_receipt(&request, None, None).await.unwrap().is_some(),
                "the prefix still holds the receipt the stored erase follows");
            refuses(database.retry_transaction(&request, TransactionOrder::Local, premises).await.unwrap_err());

            let seat = database.db_log.seat().unwrap().clone();
            let applied = database.state().head;
            match then {
                Then::Recover => {}
                Then::SettleOnly => {
                    // The recovery settles the append and stops before it replays: the fresh stand has no unknown outcome.
                    let from = seat.stand().segment.id;
                    seat.writer.recover_append(&seat.log, from, seat.epoch.0).await.unwrap().expect("the unknown append settles");
                    assert!(!seat.stand().unknown_seen());
                    assert!(seat.writer.owes_no_row_above(applied).is_none());
                    refuses(database.retry_transaction(&request, TransactionOrder::Local, premises).await.unwrap_err());
                }
                Then::Withdraw => {
                    database.writes().withdraw_writer();
                    refuses(database.retry_transaction(&request, TransactionOrder::Local, premises).await.unwrap_err());
                    continue;
                }
            }
            database.writes().recover_writer().await.unwrap();
            assert!(database.state().head > applied);
            assert!(database.current_receipts().await.is_ok());
            if let Ok(Some(replayed)) = database.retry_transaction(&request, TransactionOrder::Local, premises).await {
                assert_eq!(replayed.basis, original.basis);
            }
        }
    }

    #[tokio::test]
    async fn a_recovering_writer_that_owes_no_row_still_replays() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        let original = writer.apply_transaction(&request).await.unwrap();
        writer.writes().recover_unsettled();
        assert!(writer.seat.phase.recovering());
        let replayed = writer.retry_transaction(
            &request, TransactionOrder::Local, rtdb_tx_contract::premises::FreshPremises::NONE, None,
        ).await.unwrap().expect("the receipt is recorded");
        assert_eq!(replayed.basis, original.basis);
    }

    /// A reader's seat sees none of the writer's appends. It used to report that it owed nothing, so the receipt answered
    /// although the log already held the erase that redacts it.
    #[tokio::test]
    async fn a_reader_of_a_live_segment_has_no_evidence_once_its_writer_appends() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "original")).await.unwrap();
        let mut reader = cell.reader(DATABASE).await;
        reader.refresh().await.unwrap();
        assert!(reader.db_log.seat().is_some());
        let applied = reader.state().head;

        cell.erase(&mut writer, &crate::pipeline::tests::erase(2, 1)).await.unwrap();
        assert!(reader.db_log.seat().unwrap().writer.owes_no_row_above(applied).is_none());
        assert!(reader.current_receipts().await.unwrap_err().prior_use_unknown());
        reader.refresh().await.unwrap();
        assert!(reader.state().head > applied);
        assert!(reader.current_receipts().await.is_ok());
    }

    #[tokio::test]
    async fn a_reader_of_a_parked_root_answers_receipts_only_until_the_database_moves_past_it() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "original");
        let absent = put(2, 2, "later");
        let original = writer.apply_transaction(&request).await.unwrap();
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        writer.seat_lifecycle().seal_parked(parked).await.unwrap();

        let mut reader = cell.reader(DATABASE).await;
        assert!(reader.db_log.seat().is_none());
        assert_eq!(reader.writes().tx_status(&request.key).await.unwrap().basis, original.basis);
        assert_eq!(reader.apply_transaction(&request).await.unwrap().basis, original.basis);
        assert_eq!(reader.writes().tx_status(&absent.key).await.unwrap_err().code, rtdb_tx_contract::errors::UNKNOWN_TRANSACTION);

        let mut successor = cell.writer(DATABASE, 2).await;
        successor.apply_transaction(&absent).await.unwrap();
        for reparked in [false, true] {
            if reparked {
                let parked = successor.seat_lifecycle().park_cold().await.unwrap();
                successor.seat_lifecycle().seal_parked(parked).await.unwrap();
            }
            for key in [&request.key, &absent.key] {
                let refused = reader.writes().tx_status(key).await.unwrap_err();
                assert_eq!(refused.code.name, "rtdb/no-writer");
                assert!(refused.prior_use_unknown());
            }
            let refused = reader.apply_transaction(&request).await.unwrap_err();
            assert_eq!(refused.code.name, "rtdb/no-writer");
            assert!(refused.prior_use_unknown());
        }
    }

    #[tokio::test]
    async fn a_non_adapter_row_cannot_settle_a_prepared_or_cold_adapter_inquiry() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let submit = typed_submit(database.database_id(), 7,
            vec![rtdb_typed::submit::Mutation::Define(typed_items_def())], None);
        let request = GuardedWrite::adapter([4; 32], submit);
        let mut native = put(1, 1, "other");
        native.key = request.key.clone();
        database.apply_transaction(&native).await.unwrap();
        let prepared = database.writes().prefetch_at_snapshot(&native, &VerifiedClaims::default()).await.unwrap();
        let before = database.head().cut();
        for reads in [Some(&prepared), None] {
            let error = database.write_view().retry_receipt(&request, None, reads).await.err().unwrap();
            assert_eq!(error.code, rtdb_tx::errors::IDEMPOTENCY_KEY);
            assert!(error.prior_use_unknown());
        }
        assert_eq!(database.head().cut(), before);
    }

    #[tokio::test]
    async fn a_prepared_receipt_miss_cannot_hide_a_later_commit_before_fresh_admission() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let request = put(1, 1, "once");
        let claims = VerifiedClaims::default();
        let before = database.writes().prefetch_at_snapshot(&request, &claims).await.unwrap();
        let committed = database.apply_transaction(&request).await.unwrap();
        assert_ne!(before.durable.cut(), database.durable_transactions().unwrap().cut());
        database.seat.phase.begin_parking().unwrap();
        let planned = database.writes().decide_one(&request, TransactionOrder::Local, &claims, Some(before), rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap();
        let Planned::Answer(unsent) = planned else { panic!("a durable retry cannot append") };
        let receipt = unsent.receipt();
        assert!(receipt.replayed);
        assert_eq!(receipt.basis, committed.basis);
    }

    #[tokio::test]
    async fn a_missing_round_and_an_ended_snapshot_keep_their_order_and_grants() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let first = put(1, 1, "first");
        let mut second = put(2, 1, "second");
        second.guards.push(rtdb_tx::transact::Guard::Version {
            table: crate::pipeline::tests::table(), id: rtdb_value::id::EntityId::Integer(1),
            valid_at: None, expect: rtdb_tx::transact::Version::Absent,
        });
        let claims = VerifiedClaims::default();
        let ended = database.writes().prefetch_at_snapshot(&first, &claims).await.unwrap();
        database.seat.phase.writer_mut().unwrap().pipeline.next_generation();
        let mut incomplete = database.writes().prefetch_at_snapshot(&second, &claims).await.unwrap();
        incomplete.reads = ReadSet::empty(incomplete.reads.cut());
        let next = database.seat.phase.writer().unwrap().next;
        let decisions = database.writes().decide_group(vec![
            DecisionInput {
                append_witness: false,
                request: &first, prefetched: &mut Some(ended), order: TransactionOrder::Local,
                premises: rtdb_tx_contract::premises::FreshPremises::NONE, preparation: Preparation::Pinned, claims: &claims,
            },
            DecisionInput {
                append_witness: false,
                request: &second, prefetched: &mut Some(incomplete), order: TransactionOrder::Local,
                premises: rtdb_tx_contract::premises::FreshPremises::NONE, preparation: Preparation::Pinned, claims: &claims,
            },
        ]).await;
        let mut decisions = decisions.into_iter();
        for offset in 0..2 {
            let GroupDecision::Decided(Ok(Planned::Append(mut write))) = decisions.next().unwrap() else { panic!("expected an append") };
            write.materialize_entry().unwrap();
            assert_eq!(write.at, Lsn(next.0 + offset));
            if offset == 1 {
                let Some(rtdb_tx::transact::EntryBatch::Application(tx)) = rtdb_tx::transact::EntryBatch::read(
                    &write.entry.sections,
                ).unwrap() else { panic!("expected a transaction") };
                assert_eq!(tx.receipt().outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Otherwise { failed: vec![0] });
            }
        }
        assert!(decisions.next().is_none());
        assert_eq!(database.seat.phase.writer().unwrap().pipeline.in_flight(), 2);
    }

    #[tokio::test]
    async fn a_refresh_runs_outside_the_ordering_task_and_propagates_its_failure() {
        tokio::task_local! { static ORDERING: (); }
        let result = ORDERING.scope((), read_task(async {
            assert!(ORDERING.try_with(|_| ()).is_err());
            Err::<(), _>(no_writer())
        })).await;
        assert_eq!(result.unwrap_err().code, no_writer().code);
    }

    #[tokio::test]
    async fn an_expired_reservation_leaves_the_published_prefix_and_footprints_intact() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        database.apply_transaction(&put(9, 9, "prefix")).await.unwrap();
        let rejected = put(1, 1, "rejected");
        let kernel = Request::Write(Box::new(rejected.clone()));
        let admission = database.write_view().admit(&rejected).unwrap();
        let stream = database.state().stream;
        let writer = database.seat.phase.writer().unwrap();
        let snapshot = writer.pipeline.decision_snapshot().unwrap();
        let next = writer.next;
        let witnessed = writer.keeper_time.witness().await.unwrap();
        let grant = writer.grant_witnessed(stream, &witnessed, witnessed.upper(), rtdb_tx::time_window::TimeWindow::OPEN).unwrap();
        let reservation = rtdb_typed::reservation::Check { lapse: Some(grant.time.assigned().unwrap()), ..Default::default() };
        let (head, keys) = writer.pipeline.read_keys_for(&kernel, None).unwrap();
        let reads = ReadRound::missing(&head, keys);
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_write(
            grant.frame().with_witnessed_lower(witnessed.lower()).with_census_moment(witnessed.upper()),
            witnessed.lower(),
            rtdb_tx::decide::WriteContext::new(FEATURES, &claims, None),
        );

        let refused = resolve_reads(
            &writer.pipeline, head, &database.buffers, reads, admission, None, Some(&reservation), &kernel, context, None, Preparation::Pinned,
        ).await.err().expect("the reservation expires at the decision time");

        let expired = rtdb_tx_contract::reservation::reservation_refused(rtdb_typed::reservation::Refusal::Expired);
        assert_eq!(refused.code, expired.code);
        assert_eq!(refused.message, expired.message);
        assert!(!writer.pipeline.is_deciding(&TxKey { namespace: None, key: rejected.key.clone() }));
        assert_eq!(writer.pipeline.decision_snapshot().unwrap().mark, snapshot.mark);
        assert_eq!(writer.next, next);

        let replacement = put(2, 2, "replacement");
        let Planned::Append(write) = database.writes().decide_one(&replacement, TransactionOrder::Local, &claims, None, rtdb_tx_contract::premises::FreshPremises::NONE).await.unwrap()
        else { panic!("the fresh decision takes the available position") };
        let pipeline = &database.seat.phase.writer().unwrap().pipeline;
        let (footprints, effects) = pipeline.staged_since(snapshot.mark).unwrap();
        assert!(snapshot.is_live());
        assert_eq!(write.at, next);
        assert_eq!(footprints.len(), 1);
        assert_eq!(footprints[0].position(), grant.version.0);
        assert_eq!(effects.len(), 1);
    }

    #[tokio::test]
    async fn an_exact_retry_and_tx_status_disclose_the_admission_committed_at_the_receipts_position() {
        use rtdb_domain::admission::{AuthorityPosition, PermitOrigin, PermitProvenance};
        use rtdb_domain::{names::CellName, tenant::ActorKey};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let provenance = PermitProvenance::recorded(&realm, PermitProvenance::VERSION,
            AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12).unwrap(),
            PermitOrigin::Configured { actor: ActorKey { cell: realm.clone(), digest: [9; 32] }, grant: [3; 32] },
        ).unwrap();
        let tag = rtdb_domain::admission::client_tag::ClientAdmissionTag::from_versioned(1, &[7, 0, 7]).unwrap();
        let request = put(4, 4, "admitted").with_client_admission_tag(Some(tag)).with_permit_provenance(Some(provenance)).unwrap();
        let committed = database.apply_transaction(&request).await.unwrap();
        assert!(!committed.replayed);
        assert!(committed.admission.is_some());
        assert_eq!(committed.admission, request.write_admission);

        let retried = database.apply_transaction(&request).await.unwrap();
        let expected = Receipt { replayed: true, ..committed };
        assert_eq!(retried, expected);
        assert_eq!(database.writes().tx_status(&request.key).await.unwrap(), expected);

        let unadmitted = put(5, 5, "unadmitted");
        database.apply_transaction(&unadmitted).await.unwrap();
        assert_eq!(database.writes().tx_status(&unadmitted.key).await.unwrap().admission, None);
    }

    #[tokio::test]
    async fn decide_group_rebinds_multi_row_batches_identically_to_fresh_dispatch() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        cell.at(10_000);
        // Seed the table so column types exist before pre-resolution.
        let seed = put(1, 1, "seed");
        database.apply_transaction(&seed).await.unwrap();
        database.seat.phase.writer_mut().unwrap().census_fence = Timestamp(15_000);
        let claims = VerifiedClaims::default();

        // Build 16 disjoint requests mixing 1-row and 8-row SQL-style puts, all prefetched at the same snapshot.
        let mut batch_requests = Vec::new();
        for i in 0..16u8 {
            let mut req = put(10 + i, 100 + i64::from(i) * 16, "v0");
            if i % 2 == 1 {
                let rows = (0..8i64).map(|offset| rtdb_tx::transact::Row {
                    id: rtdb_value::id::EntityId::Integer(100 + i64::from(i) * 16 + offset),
                    valid: Some(rtdb_tx_contract::valid_time::ValidTime::new(
                        rtdb_tx_contract::valid_time::ValidTimeBound::TransactionMicros(0),
                        rtdb_tx_contract::valid_time::ValidTimeBound::Instant(Timestamp::MAX),
                    ).unwrap()),
                    cells: rtdb_value::ordered::StructFields::from([(
                        "text".into(),
                        rtdb_tx::transact::Cell::Value(rtdb_value::value::Value::Utf8(format!("batch-{i}-{offset}"))),
                    )]),
                }).collect();
                req.then = rtdb_tx::transact::Effects::rows(vec![rtdb_tx::transact::RowEffect::Put {
                    table: crate::pipeline::tests::table(), if_absent: false, rows,
                }]);
            }
            let prefetched = database.writes().prefetch_at_snapshot(&req, &claims).await.unwrap();
            assert!(prefetched.resolved.is_some(), "request {i} must pre-resolve");
            batch_requests.push((req, Some(prefetched)));
        }

        cell.at(20_000);
        let next_lsn = database.seat.phase.writer().unwrap().next;
        let inputs = batch_requests.iter_mut().map(|(request, prefetched)| DecisionInput {
            append_witness: true,
            request,
            prefetched,
            order: TransactionOrder::Local,
            premises: rtdb_tx_contract::premises::FreshPremises::NONE,
            preparation: Preparation::Initial,
            claims: &claims,
        }).collect();
        let decisions = database.writes().decide_group(inputs).await;
        assert_eq!(decisions.len(), 16);
        let mut fast_entries = Vec::new();
        for (offset, decision) in decisions.into_iter().enumerate() {
            let GroupDecision::Decided(Ok(Planned::Append(mut write))) = decision else {
                panic!("expected fast-path append at {offset}");
            };
            write.materialize_entry().unwrap();
            assert_eq!(write.at, Lsn(next_lsn.0 + offset as u64));
            assert!(write.witness_ceiling.is_some());
            fast_entries.push(write.entry.sections);
        }
        assert_eq!(database.seat.phase.writer().unwrap().pipeline.in_flight(), 16);

        // Compare against fresh non-preresolved dispatch on an identical writer state.
        let fresh_cell = Cell::new();
        fresh_cell.create(DATABASE).await;
        let mut fresh_db = fresh_cell.writer(DATABASE, 1).await;
        fresh_cell.at(10_000);
        fresh_db.apply_transaction(&seed).await.unwrap();
        fresh_db.seat.phase.writer_mut().unwrap().census_fence = Timestamp(15_000);
        fresh_cell.at(20_000);
        let mut slow_none: Vec<Option<Prefetched>> = (0..16).map(|_| None).collect();
        let slow_inputs = batch_requests.iter().zip(slow_none.iter_mut()).map(|((request, _), prefetched)| DecisionInput {
            append_witness: true,
            request,
            prefetched,
            order: TransactionOrder::Local,
            premises: rtdb_tx_contract::premises::FreshPremises::NONE,
            preparation: Preparation::Pinned,
            claims: &claims,
        }).collect();
        let slow_decisions = fresh_db.writes().decide_group(slow_inputs).await;
        for (offset, (fast_entry, slow)) in fast_entries.into_iter().zip(slow_decisions).enumerate() {
            let GroupDecision::Decided(Ok(Planned::Append(mut write))) = slow else {
                panic!("expected slow-path append at {offset}");
            };
            write.materialize_entry().unwrap();
            assert_eq!(fast_entry, write.entry.sections, "entry mismatch at group index {offset}");
        }
        assert_eq!(
            database.seat.phase.writer().unwrap().pipeline.meta().snapshots().unwrap(),
            fresh_db.seat.phase.writer().unwrap().pipeline.meta().snapshots().unwrap(),
        );
    }

    pub(in super::super) fn typed_items_table() -> rtdb_typed::model::TableName {
        rtdb_typed::model::TableName::new("app", "items").unwrap()
    }

    pub(in super::super) fn typed_items_def() -> rtdb_typed::model::TableDef {
        use rtdb_typed::model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableDef};
        let col = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
        TableDef {
            table: typed_items_table(),
            columns: vec![col("value", ColumnType::Binary), col("count", ColumnType::Int64)],
            indexes: vec![IndexDef { name: "by_val".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } }],
            valid_mode: false.into(),
            expires: false,
            place_by: None,
        }
    }

    pub(in super::super) fn typed_put(place: &[u8], id: &[u8], val: &[u8], count: i64) -> rtdb_typed::submit::Mutation {
        use rtdb_typed::{model::Value as TypedValue, submit::{Mutation, PutRow, Term}};
        Mutation::Put {
            table: typed_items_table(),
            row: PutRow {
                bound_debits: Default::default(),
                id: id.to_vec(),
                place: place.to_vec(),
                units: Default::default(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: [
                    ("value".to_owned(), Term::Value(TypedValue::Binary(val.to_vec()))),
                    ("count".to_owned(), Term::Value(TypedValue::Int64(count))),
                ].into(),
            },
        }
    }

    pub(in super::super) fn typed_submit(
        database_id: [u8; 16], retry: u8, ops: Vec<rtdb_typed::submit::Mutation>, within: Option<rtdb_typed::submit::HistoryWindow>,
    ) -> rtdb_typed::submit::Submit {
        rtdb_typed::submit::Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(database_id)).bytes(),
            retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([(retry).max(1); 16]).unwrap(),
            guards: vec![],
            ops,
            alternative: None,
            within,
        }
    }

    #[tokio::test]
    async fn decide_group_rebinds_typed_adapter_submits_identically_to_fresh_dispatch() {
        use rtdb_index::total::Overflow;
        use rtdb_typed::submit::{BoundedAdd, HistoryWindow, Mutation};

        async fn seed_db(cell: &Cell) -> (WriterCore, u64) {
            cell.create(DATABASE).await;
            let mut db = cell.writer(DATABASE, 1).await;
            cell.at(10_000);
            let epoch = db.writes().adapter_writer().await.unwrap().epoch;
            let db_id = db.database_id();
            let def_submit = typed_submit(db_id, 1, vec![Mutation::Define(typed_items_def())], None);
            db.writes().adapter_submit(epoch, [4; 32], def_submit, DecisionScope::unrestricted()).await.unwrap();
            let seed_submit = typed_submit(
                db_id,
                2,
                vec![
                    typed_put(b"p1", b"seed", b"s0", 10),
                    typed_put(b"p1", b"del_me", b"d0", 1),
                    typed_put(b"p1", b"ctr", b"c0", 100),
                ],
                None,
            );
            db.writes().adapter_submit(epoch, [4; 32], seed_submit, DecisionScope::unrestricted()).await.unwrap();
            (db, epoch)
        }

        let cell = Cell::new();
        let (mut database, epoch) = seed_db(&cell).await;
        let db_id = database.database_id();
        database.seat.phase.writer_mut().unwrap().census_fence = Timestamp(15_000);
        let claims = VerifiedClaims::default();
        let vis = DecisionScope::unrestricted();

        // Build 12 disjoint typed adapter submits: single-row puts, multi-row puts, delete, bounded-add, and Before-bounded puts.
        let mut batch_requests = Vec::new();
        for i in 0..12u8 {
            let (ops, within) = match i {
                0 => (vec![Mutation::Delete { table: typed_items_table(), place: b"p1".to_vec(), id: b"del_me".to_vec(), units: Default::default() }], None),
                1 => (vec![Mutation::Add(BoundedAdd {
                    table: typed_items_table(),
                    place: b"p1".to_vec(),
                    id: b"ctr".to_vec(),
                    column: "count".into(),
                    delta: 5,
                    min: 0,
                    max: 1000,
                    overflow: Overflow::Refuse,
                    expires: None,
                    units_on_create: Default::default(),
                    bound_debits: Default::default(),
                    bindings: Vec::new(),
                })], None),
                n if n % 3 == 0 => (
                    vec![
                        typed_put(b"p1", format!("m-{n}-0").as_bytes(), b"v0", i64::from(n)),
                        typed_put(b"p1", format!("m-{n}-1").as_bytes(), b"v1", i64::from(n) + 1),
                        typed_put(b"p1", format!("m-{n}-2").as_bytes(), b"v2", i64::from(n) + 2),
                    ],
                    Some(HistoryWindow::Before(Timestamp(30_000_000))),
                ),
                n => (
                    vec![typed_put(b"p1", format!("k-{n}").as_bytes(), b"val", i64::from(n))],
                    (n % 2 == 0).then_some(HistoryWindow::Before(Timestamp(30_000_000))),
                ),
            };
            let req = GuardedWrite::adapter_admitted([4; 32], typed_submit(db_id, 20 + i, ops, within), vis.clone());
            let snap = database.seat.phase.writer().unwrap().pipeline.decision_snapshot().unwrap();
            let seat = database.db_log.seat().unwrap();
            let mut admission = Admission::read(&database.options.memory).unwrap();
            let durable = snap.receipt_reads(&req, None, &database.buffers, &mut admission).await.unwrap();
            let (reads, resolved) = snap.prefetch(
                &req,
                database.write_view().write_features(),
                &claims,
                None,
                None,
                Some(seat.epoch),
                &database.buffers,
                &mut admission,
                None,
            ).await.unwrap();
            assert!(resolved.is_some(), "typed adapter submit {i} must pre-resolve");
            let prefetched = Prefetched { mark: snap.mark, durable, reads, resolved, admission, witness: None };
            batch_requests.push((req, Some(prefetched)));
        }

        cell.at(20_000);
        let next_lsn = database.seat.phase.writer().unwrap().next;
        let order = TransactionOrder::Typed {
            epoch,
            grant: None,
            scope: None,
            require_dedicated_turn: false,
        };
        let inputs = batch_requests.iter_mut().map(|(request, prefetched)| DecisionInput {
            append_witness: true,
            request,
            prefetched,
            order: order.clone(),
            premises: rtdb_tx_contract::premises::FreshPremises::NONE,
            preparation: Preparation::Initial,
            claims: &claims,
        }).collect();
        let decisions = database.writes().decide_group(inputs).await;
        assert_eq!(decisions.len(), 12);
        let mut fast_entries = Vec::new();
        for (offset, decision) in decisions.into_iter().enumerate() {
            let GroupDecision::Decided(Ok(Planned::Append(mut write))) = decision else {
                panic!("expected fast-path append at {offset}");
            };
            write.materialize_entry().unwrap();
            assert_eq!(write.at, Lsn(next_lsn.0 + offset as u64));
            assert!(write.witness_ceiling.is_some(), "typed adapter submit {offset} must use 1-RTT witness ceiling");
            fast_entries.push(write.entry.sections);
        }
        assert_eq!(database.seat.phase.writer().unwrap().pipeline.in_flight(), 12);

        // Compare bit-for-bit against fresh non-preresolved dispatch on an identical database state.
        let fresh_cell = Cell::new();
        let (mut fresh_db, _) = seed_db(&fresh_cell).await;
        fresh_db.seat.phase.writer_mut().unwrap().census_fence = Timestamp(15_000);
        fresh_cell.at(20_000);
        let mut slow_none: Vec<Option<Prefetched>> = (0..12).map(|_| None).collect();
        let slow_inputs = batch_requests.iter().zip(slow_none.iter_mut()).map(|((request, _), prefetched)| DecisionInput {
            append_witness: true,
            request,
            prefetched,
            order: order.clone(),
            premises: rtdb_tx_contract::premises::FreshPremises::NONE,
            preparation: Preparation::Pinned,
            claims: &claims,
        }).collect();
        let slow_decisions = fresh_db.writes().decide_group(slow_inputs).await;
        for (offset, (fast_entry, slow)) in fast_entries.into_iter().zip(slow_decisions).enumerate() {
            let GroupDecision::Decided(Ok(Planned::Append(mut write))) = slow else {
                panic!("expected slow-path append at {offset}");
            };
            write.materialize_entry().unwrap();
            assert_eq!(fast_entry, write.entry.sections, "typed adapter entry mismatch at group index {offset}");
        }
        assert_eq!(
            database.seat.phase.writer().unwrap().pipeline.meta().snapshots().unwrap(),
            fresh_db.seat.phase.writer().unwrap().pipeline.meta().snapshots().unwrap(),
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 8)]
    #[ignore = "release throughput measurement"]
    async fn disjoint_writer_throughput() {
        use rtdb_typed::submit::{Evidence, Mutation};
        use std::time::Instant;

        const TOTAL: usize = 2048;
        for clients in [1, 16, 64, 256] {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let mut database = cell.writer(DATABASE, 1).await;
            cell.at(10_000);
            let epoch = database.writes().adapter_writer().await.unwrap().epoch;
            let id = database.database_id();
            let define = typed_submit(id, 1, vec![Mutation::Define(typed_items_def())], None);
            database.writes().adapter_submit(epoch, [4; 32], define, DecisionScope::unrestricted()).await.unwrap();
            let writer = Arc::new(WriterHandle::new(database));
            let barrier = Arc::new(tokio::sync::Barrier::new(clients + 1));
            let mut tasks = Vec::new();
            for client in 0..clients {
                let writer = writer.clone();
                let barrier = barrier.clone();
                tasks.push(tokio::spawn(async move {
                    let mut times = Vec::with_capacity(TOTAL / clients);
                    barrier.wait().await;
                    barrier.wait().await;
                    for index in (client..TOTAL).step_by(clients) {
                        let key = (index as u128 + 1).to_be_bytes();
                        let mut submit = typed_submit(id, 2, vec![typed_put(b"p1", &key, &[7; 256], 1)], None);
                        submit.retry_key = rtdb_domain::retry_identity::RetryIdentity::perpetual(key).unwrap();
                        let start = Instant::now();
                        let (receipt, _) = writer.adapter_submit(
                            epoch, [4; 32], submit, None, DecisionScope::unrestricted(),
                        ).await.unwrap();
                        times.push(start.elapsed());
                        assert!(!receipt.replayed && matches!(receipt.adapter, Some(Evidence::Applied { .. })));
                    }
                    times
                }));
            }
            barrier.wait().await;
            let start = Instant::now();
            barrier.wait().await;
            let mut times = Vec::with_capacity(TOTAL);
            let samples = logkeeper_effects::join_all(tasks).await;
            let elapsed = start.elapsed();
            for sample in samples { times.extend(sample.unwrap()); }
            times.sort_unstable();
            assert_eq!(times.len(), TOTAL);
            println!("clients={clients} tx/s={:.2} p50_ns={} p99_ns={}", TOTAL as f64 / elapsed.as_secs_f64(),
                times[TOTAL / 2 - 1].as_nanos(), times[(TOTAL * 99).div_ceil(100) - 1].as_nanos());
        }
    }

    #[tokio::test]
    async fn typed_adapter_open_and_before_bounded_submits_commit_in_one_rtt() {
        use rtdb_typed::submit::{Evidence, HistoryWindow, Mutation};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut database = cell.writer(DATABASE, 1).await;
        cell.at(10_000);
        let epoch = database.writes().adapter_writer().await.unwrap().epoch;
        let db_id = database.database_id();
        let def_submit = typed_submit(db_id, 1, vec![Mutation::Define(typed_items_def())], None);
        database.writes().adapter_submit(epoch, [4; 32], def_submit, DecisionScope::unrestricted()).await.unwrap();
        let seed_submit = typed_submit(db_id, 2, vec![typed_put(b"p1", b"seed", b"s0", 1)], None);
        database.writes().adapter_submit(epoch, [4; 32], seed_submit, DecisionScope::unrestricted()).await.unwrap();

        let seat = database.db_log.seat().unwrap().clone();
        let writer = Arc::new(WriterHandle::new(database));
        let vis = DecisionScope::unrestricted();
        let rounds = seat.stamp_rounds();

        // 1. Open typed adapter submit commits in 1 RTT (0 Stamp rounds).
        let (r1, _) = writer.adapter_submit(
            epoch, [4; 32], typed_submit(db_id, 10, vec![typed_put(b"p1", b"open", b"v", 1)], None),
            None, vis.clone(),
        ).await.unwrap();
        assert!(matches!(r1.adapter, Some(Evidence::Applied { .. })), "{r1:?}");
        assert_eq!(seat.stamp_rounds(), rounds, "open typed adapter submit must commit in 1 RTT");

        // 2. HistoryWindow::Before(future_horizon) typed adapter submit commits in 1 RTT (0 Stamp rounds).
        let (r2, _) = writer.adapter_submit(
            epoch, [4; 32],
            typed_submit(db_id, 11, vec![typed_put(b"p1", b"before_ok", b"v", 2)], Some(HistoryWindow::Before(Timestamp(30_000_000)))),
            None, vis.clone(),
        ).await.unwrap();
        assert!(matches!(r2.adapter, Some(Evidence::Applied { .. })), "{r2:?}");
        assert_eq!(seat.stamp_rounds(), rounds, "Before-bounded typed adapter submit past ceiling must commit in 1 RTT");

        // 3. 8 concurrent disjoint open + Before-bounded typed adapter submits commit in 1 RTT (0 Stamp rounds).
        let replies = logkeeper_effects::join_all((0..8u8).map(|i| {
            let w = Arc::clone(&writer);
            let vis = vis.clone();
            let within = (i % 2 == 0).then_some(HistoryWindow::Before(Timestamp(30_000_000)));
            async move {
                w.adapter_submit(
                    epoch, [4; 32],
                    typed_submit(db_id, 30 + i, vec![typed_put(b"p1", format!("c-{i}").as_bytes(), b"v", i64::from(i))], within),
                    None, vis,
                ).await
            }
        })).await;
        for reply in replies {
            let (receipt, _) = reply.unwrap();
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "{receipt:?}");
        }
        assert_eq!(seat.stamp_rounds(), rounds, "concurrent open/Before typed submits must commit in 1 RTT");

        // 4. Tight Before(horizon <= ceiling) and NotBefore must fall back to stamped witness rounds.
        let (r_tight, _) = writer.adapter_submit(
            epoch, [4; 32],
            typed_submit(db_id, 50, vec![typed_put(b"p1", b"tight", b"v", 1)], Some(HistoryWindow::Before(Timestamp(15_000)))),
            None, vis.clone(),
        ).await.unwrap();
        assert!(matches!(r_tight.adapter, Some(Evidence::Refused(_))), "{r_tight:?}");
        assert_eq!(seat.stamp_rounds(), rounds + 1, "tight Before window must fall back to a stamp round");

        let (r_nb, _) = writer.adapter_submit(
            epoch, [4; 32],
            typed_submit(db_id, 51, vec![typed_put(b"p1", b"nb", b"v", 1)], Some(HistoryWindow::NotBefore(Timestamp(5_000)))),
            None, vis,
        ).await.unwrap();
        assert!(matches!(r_nb.adapter, Some(Evidence::Applied { .. })), "{r_nb:?}");
        assert_eq!(seat.stamp_rounds(), rounds + 2, "NotBefore window must stamp before append");
    }

    #[tokio::test]
    async fn prepared_stamp_cannot_cover_a_parallel_adapter_suffix() {
        use rtdb_typed::submit::Mutation;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        cell.at(10_000);
        let epoch = db.writes().adapter_writer().await.unwrap().epoch;
        let id = db.database_id();
        db.writes().adapter_submit(epoch, [4; 32],
            typed_submit(id, 1, vec![Mutation::Define(typed_items_def())], None),
            DecisionScope::unrestricted()).await.unwrap();
        db.writes().adapter_submit(epoch, [4; 32],
            typed_submit(id, 9, vec![typed_put(b"p1", b"seed", b"seed", 0)], None),
            DecisionScope::unrestricted()).await.unwrap();
        let claims = VerifiedClaims::default();
        cell.at(20_000);
        let stamp = db.db_log.seat().unwrap().prepare_witness().await.unwrap();
        cell.at(50_000);
        let mut batch = Vec::new();
        for n in 2..8 {
            let req = GuardedWrite::adapter_admitted([4; 32],
                typed_submit(id, n, vec![typed_put(b"p1", &[n], b"value", i64::from(n))], Some(rtdb_typed::submit::HistoryWindow::Before(Timestamp(999_999_999)))),
                DecisionScope::unrestricted());
            let prepared = db.writes().prefetch_at_snapshot(&req, &claims).await.unwrap();
            assert!(prepared.resolved.as_ref().is_some_and(|r| r.is_parallel_adapter_eligible()));
            batch.push((req, Some(prepared)));
        }
        batch[0].1.as_mut().unwrap().witness = Some(stamp);
        let inputs = batch.iter_mut().map(|(request, prefetched)| DecisionInput {
            append_witness: false, request, prefetched,
            order: TransactionOrder::Typed { epoch, grant: None, scope: None, require_dedicated_turn: false },
            premises: rtdb_tx_contract::premises::FreshPremises::NONE,
            preparation: Preparation::Initial, claims: &claims,
        }).collect();
        cell.at(90_000);
        let seat = db.db_log.seat().unwrap().clone();
        let rounds = seat.stamp_rounds();
        let decisions = db.writes().decide_group(inputs).await;
        assert_eq!(seat.stamp_rounds(), rounds + 1);
        let suffix_floor = Timestamp(90_000 + i64::try_from(seat.log.clock_bounds().max_behind_us).unwrap());
        assert_eq!(decisions.len(), 6);
        for (index, decision) in decisions.into_iter().enumerate() {
            let GroupDecision::Decided(Ok(Planned::Append(write))) = decision else { panic!("expected append") };
            if index > 0 { assert!(write.transaction().unwrap().receipt().system_time >= suffix_floor); }
        }
    }

    #[tokio::test]
    async fn decide_group_and_apply_staged_group_fast_promotes_typed_adapter_writes() {
        use rtdb_typed::submit::{Evidence, HistoryWindow, Mutation};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut db = cell.writer(DATABASE, 1).await;
        cell.at(10_000);
        let epoch = db.writes().adapter_writer().await.unwrap().epoch;
        let db_id = db.database_id();
        let def_submit = typed_submit(db_id, 1, vec![Mutation::Define(typed_items_def())], None);
        db.writes().adapter_submit(epoch, [4; 32], def_submit, DecisionScope::unrestricted()).await.unwrap();
        let seed_submit = typed_submit(db_id, 2, vec![typed_put(b"p1", b"seed", b"s0", 10)], None);
        db.writes().adapter_submit(epoch, [4; 32], seed_submit, DecisionScope::unrestricted()).await.unwrap();

        let claims = VerifiedClaims::default();
        let vis = DecisionScope::unrestricted();
        let order = TransactionOrder::Typed { epoch, grant: None, scope: None, require_dedicated_turn: false };
        cell.at(20_000);
        let snap = db.seat.phase.writer().unwrap().pipeline.decision_snapshot().unwrap();
        let seat = db.db_log.seat().unwrap();
        let mut batch = Vec::new();
        for seq in 10u64..18 {
            let mut rk = vec![0u8; 16];
            rk[..8].copy_from_slice(&seq.to_be_bytes());
            let id = format!("k-{seq}");
            let submit = rtdb_typed::submit::Submit {
                fence_lineage: None, blinding: None,
                database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(db_id)).bytes(),
                retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual(rk).unwrap(),
                guards: vec![],
                ops: vec![typed_put(b"p1", id.as_bytes(), b"val12345", seq as i64)],
                alternative: None,
                within: Some(HistoryWindow::Before(Timestamp(999_999_999))),
            };
            let req = GuardedWrite::adapter_admitted([4; 32], submit, vis.clone());
            let mut admission = Admission::read(&db.options.memory).unwrap();
            let durable = snap.receipt_reads(&req, None, &db.buffers, &mut admission).await.unwrap();
            let (reads, resolved) = snap.prefetch(
                &req, db.write_view().write_features(), &claims, None, None, Some(seat.epoch),
                &db.buffers, &mut admission, None,
            ).await.unwrap();
            assert!(resolved.is_some());
            let prefetched = Prefetched { mark: snap.mark, durable, reads, resolved, admission, witness: None };
            batch.push((req, Some(prefetched)));
        }

        let inputs = batch.iter_mut().map(|(request, prefetched)| DecisionInput {
            append_witness: true,
            request,
            prefetched,
            order: order.clone(),
            premises: rtdb_tx_contract::premises::FreshPremises::NONE,
            preparation: Preparation::Initial,
            claims: &claims,
        }).collect();
        let decisions = db.writes().decide_group(inputs).await;
        let mut writes = Vec::with_capacity(decisions.len());
        for decision in decisions {
            let GroupDecision::Decided(Ok(Planned::Append(mut write))) = decision else { panic!("expected append"); };
            let held = write._admission.as_ref().unwrap();
            assert_eq!(held.charged(), 0);
            assert!(held.reserved() > 0);
            write.materialize_entry().unwrap();
            writes.push(write);
        }
        for (write, (request, _)) in writes.iter().zip(&batch) {
            assert!(write.matches_request(db_id, request, None));
            assert!(!write.matches_request([0xff; 16], request, None));
            assert!(!write.matches_request(db_id, request, Some([1; 32])));
            let (_, original) = request.adapter_submit().unwrap();
            let mut changed = original.clone();
            changed.ops.push(typed_put(b"p1", b"extra", b"different", 1));
            let changed = GuardedWrite::adapter_admitted([4; 32], changed, vis.clone());
            assert_eq!(request.key, changed.key);
            assert!(!write.matches_request(db_id, &changed, None));
        }
        assert!(writes[0].entry.sections.section(<rtdb_fold_persisted::sections::RowAddresses as rtdb_value::schema::Schema>::NAME).is_some());

        let through = writes.last().unwrap().version;
        let stream = db.state().stream;
        for write in &mut writes {
            write.entry.coordinates = stream;
        }
        let mut frames: Vec<_> = writes.into_iter().map(|write| crate::acknowledged::Frame {
            write, charge: 256, digest: [0; 32], commit: [0; 32],
        }).collect();
        let (state_opt, occupant) = db.seat.phase.take_prefix();
        let mut fast_state = state_opt.unwrap();
        let live = occupant.as_ref().unwrap();
        let promoted = live.writer.pipeline.apply_staged_group(
            &mut fast_state,
            &db.db_log,
            &mut frames,
        ).unwrap();
        let receipts = promoted.expect("typed adapter writes with RowAddresses must fast-promote");
        assert_eq!(receipts.len(), 8);
        for receipt in &receipts {
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
        }

        // Compare against slow log-replay on an identical database state.
        let replay_cell = Cell::new();
        replay_cell.create(DATABASE).await;
        let mut replay_db = replay_cell.writer(DATABASE, 1).await;
        replay_cell.at(10_000);
        let replay_epoch = replay_db.writes().adapter_writer().await.unwrap().epoch;
        let replay_db_id = replay_db.database_id();
        assert_eq!(replay_db_id, db_id);
        replay_db.writes().adapter_submit(
            replay_epoch, [4; 32], typed_submit(replay_db_id, 1, vec![Mutation::Define(typed_items_def())], None),
            DecisionScope::unrestricted(),
        ).await.unwrap();
        replay_db.writes().adapter_submit(
            replay_epoch, [4; 32], typed_submit(replay_db_id, 2, vec![typed_put(b"p1", b"seed", b"s0", 10)], None),
            DecisionScope::unrestricted(),
        ).await.unwrap();
        replay_cell.at(20_000);
        let mut slow_none: Vec<Option<Prefetched>> = (0..batch.len()).map(|_| None).collect();
        let replay_inputs = batch.iter().zip(slow_none.iter_mut()).map(|((request, _), prefetched)| DecisionInput {
            append_witness: true,
            request,
            prefetched,
            order: TransactionOrder::Typed { epoch: replay_epoch, grant: None, scope: None, require_dedicated_turn: false },
            premises: rtdb_tx_contract::premises::FreshPremises::NONE,
            preparation: Preparation::Pinned,
            claims: &claims,
        }).collect();
        let replay_decisions = replay_db.writes().decide_group(replay_inputs).await;
        let replay_stream = replay_db.state().stream;
        let (replay_state_opt, _replay_occupant) = replay_db.seat.phase.take_prefix();
        let mut replay_state = replay_state_opt.unwrap();
        let mut replayed_receipts = Vec::with_capacity(replay_decisions.len());
        for decision in replay_decisions {
            let GroupDecision::Decided(Ok(Planned::Append(mut write))) = decision else { panic!("expected append"); };
            write.materialize_entry().unwrap();
            write.entry.coordinates = replay_stream;
            replayed_receipts.push(replay_state.apply_log(&replay_db.db_log, write.at, write.entry, 256).await.unwrap().unwrap());
        }
        assert_eq!(receipts, replayed_receipts);
        assert_eq!(fast_state.transactions.cut(), replay_state.transactions.cut());
        assert_eq!(
            fast_state.transactions.head().meta.census_fold().aggregate(),
            replay_state.transactions.head().meta.census_fold().aggregate(),
        );

        let observed = db.db_log.observe();
        db.install_committed(fast_state, observed).await.unwrap();
        db.seat.phase.reoccupy(occupant);
        let state = db.state();
        let transactions = TransactState::captured(state).unwrap();
        assert_eq!(transactions.cut(), state.transactions.cut());
        assert_eq!(transactions.head().applied_version(), through);
        let writer = db.seat.phase.serving_mut().unwrap();
        let acked = writer.pipeline.acknowledge_applied(through, transactions, receipts, &*rtdb_effects::system::monotonic()).unwrap();
        assert_eq!(acked.len(), 8);
    }

    #[test]
    fn an_armed_key_is_ordered_only_within_its_arms_fence() {
        use rtdb_history::history_pin::{PinSettling, SettlesOn, settling_key};
        let armed = PinSettling { request: settling_key(b"append"), on: SettlesOn::Refusal, fence: Timestamp(50) };
        assert!(super::require_within_arm_fence(None, None).is_ok(), "an unarmed key keeps its own window");
        assert!(super::require_within_arm_fence(Some(armed), Some(Timestamp(50))).is_ok());
        let late = super::require_within_arm_fence(Some(armed), Some(Timestamp(51))).unwrap_err();
        assert_eq!(late.code, crate::errors::PIN_REQUEST_OUTSIDE_FENCE);
        assert_eq!(super::require_within_arm_fence(Some(armed), None).unwrap_err().code, crate::errors::PIN_REQUEST_OUTSIDE_FENCE,
            "an unbounded window could be granted after the register settled the key");
    }
}
