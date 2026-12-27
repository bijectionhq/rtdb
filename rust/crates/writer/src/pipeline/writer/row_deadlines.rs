#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadline_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadlines_w40_step;
mod interests;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use logkeeper_contract::{Head, Lsn, Refusal, SegmentId, VerifiedAppendError, Versioned, WriteError};
use rtdb_row_deadlines::{ExpiryDeadline, RowRemovals};
use rtdb_row_deadline_store::{DeadlineStore, DeadlineTransition, DecidedInterests, RestoredDeadlines, RowDeadlineIndex};
use rtdb_history::row_deadline::RowAddress;
use rtdb_budget::memory::MemoryBudget;
use rtdb_history::row_deadline::RowDeadlineRoots;
use {
    rtdb_log::{
        DatabaseLog, append_capacity::AppendKind, deadline::{HeadRoots, RowDeadlineAppend, RowDeadlineHead},
        segment_log::{AppendFailure, SealedGroup, SealedRows, SeatedLog, SettlementPrefix, append_group_ranges},
    },
    rtdb_history::row_deadline::{Armed, Slot, Slots, Refusal as SlotRefusal},
};
use rtdb_store::register::Db;
use rtdb_dues::{DueReporter, RowDeadlineDue};
use rtdb_attachment::timer::DueTarget;
use {
    rtdb_typed_model::{judge::BatchOutcome, submit::{DeadlinePreviewError, Mutation, RowDeadlineAddress, RowDeadlineEdit, RowDeadlineEdited}},
    rtdb_tx::{adapter::SubmitFrame, transact::EntryBatch},
};
use rtdb_value::{coord::Version, error::{Anomaly, BusyKind, Kind, Result}, id::TableRef};
use uuid::Uuid;

use super::{Append, AttemptError, Authority, WriterCore};
use crate::acknowledged::Frame;
use append_step::{AfterCompare, AfterFailure, Compared, after_compare, after_failure, frees_position};
pub use interests::MaskedPlaces;
pub(super) use interests::OwnerInterests;
use interests::InterestEdits;

/// The row-deadline changes a record decides: the rows it removes, whose deadlines all end first
/// (NoDeadlineOutlivesItsRow), then its own deadline edits.
pub struct DeadlineEdits {
    removals: RowRemovals,
    edits: Vec<(RowDeadlineEdit, RowDeadlineEdited)>,
    transition: DeadlineTransition,
    automatic: AutomaticExpiryEdits,
    /// What the record does with the interests of the database. It follows the removals and the deadline edits.
    interests: Option<InterestEdits>,
    rewind: Option<Arc<RestoredDeadlines>>,
    /// The shard whose frame decided them, which a deadline they arm names as its hint (SHARD-v2 R4); `Unsharded` for a
    /// database of one shard.
    target: DueTarget,
}

impl DeadlineEdits {
    /// Every transaction's removals count, however it was decided: a typed or SQL delete, erase or drop, the expired-row
    /// sweep, or an erase resolution ([`rtdb_tx::transact::db_writer::row_removals`]).
    fn from_append(write: &Append, restore: u64, interests: Option<&mut OwnerInterests>, has_index: bool) -> Result<Option<Self>> {
        if row_deadline_step::can_skip_deadline_decode(
            write.skip_deadline_decode,
            write.interest_edits,
            write.automatic_expiries.is_empty(),
            write.head_removals.is_empty(),
            interests.as_ref().is_none_or(|owner| owner.is_empty()),
        ) {
            return Ok(None);
        }
        let decoded_tx;
        let tx: &rtdb_tx::transact::ResolvedTransact = if let Some(staged) = write.transaction() {
            staged
        } else {
            let Some(EntryBatch::Application(tx)) = EntryBatch::read(&write.entry.sections)? else {
                return Self::from_control_append(write, interests, has_index);
            };
            decoded_tx = tx;
            &decoded_tx
        };
        Self::from_resolved_tx(tx, write, restore, interests)
    }

    fn from_control_append(write: &Append, interests: Option<&mut OwnerInterests>, has_index: bool) -> Result<Option<Self>> {
        let restores = write.entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME).is_some();
        let rewind = write.rewind.clone();
        if !row_deadline_step::control_restore_consistent(has_index, restores, rewind.is_some()) { return Err(invalid_frame()); }
        let decided = match (interests, &rewind) {
            (Some(owner), Some(rewind)) => { owner.rewind(rewind); None }
            (Some(owner), None) => Some(owner.decide_mask(write.version, &write.head_removals, &write.masked)?),
            (None, _) => None,
        };
        let control = row_deadline_step::control_edits_needed(rewind.is_some(), write.head_removals.is_empty()).then(|| Self {
            removals: write.head_removals.clone(), transition: DeadlineTransition::LineageMask, rewind,
            automatic: AutomaticExpiryEdits { removals: write.head_removals.clone(), ..Default::default() },
            ..Self::transaction(RowRemovals::default(), Vec::new())
        });
        Ok(Self::with_interests(control, decided))
    }

    fn from_resolved_tx(
        tx: &rtdb_tx::transact::ResolvedTransact, write: &Append, restore: u64, interests: Option<&mut OwnerInterests>,
    ) -> Result<Option<Self>> {
        let mut application = Self::of_transaction(tx)?;
        if let Some(owner) = interests {
            let decided = owner.decide_transaction(tx, write)?;
            application = Self::with_interests(application, Some(decided));
        } else if write.interest_edits {
            return Err(timer_unavailable());
        }
        let automatic = AutomaticExpiryEdits::of_transaction(tx, write.automatic_expiries.clone(), restore)?;
        if automatic.is_empty() { return Ok(application); }
        Ok(Some(Self {
            automatic,
            ..application.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()))
        }))
    }

    fn transaction(removals: RowRemovals, edits: Vec<(RowDeadlineEdit, RowDeadlineEdited)>) -> Self {
        Self {
            removals, edits, transition: DeadlineTransition::Transaction, automatic: AutomaticExpiryEdits::default(), interests: None,
            rewind: None, target: DueTarget::Unsharded,
        }
    }

    /// Adds what the owner of the interests decided for this record, also where the record has no other deadline edit.
    fn with_interests(edits: Option<Self>, interests: Option<InterestEdits>) -> Option<Self> {
        let Some(interests) = interests.filter(|interests| !interests.is_empty()) else { return edits; };
        Some(Self { interests: Some(interests), ..edits.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new())) })
    }

    fn of_transaction(tx: &rtdb_tx::transact::ResolvedTransact) -> Result<Option<Self>> {
        let removals = tx.row_removals();
        let row_deadlines = match tx.receipt().adapter.as_ref() {
            Some(rtdb_typed_model::submit::Evidence::Applied { row_deadlines, .. }) if !row_deadlines.is_empty() => {
                Some(row_deadlines.clone())
            }
            _ => None,
        };
        let Some(row_deadlines) = row_deadlines else {
            return Ok((!removals.is_empty()).then(|| Self::transaction(removals, Vec::new())));
        };
        let request = tx.recorded_request().ok_or_else(invalid_frame)?.decode()?;
        let ops = request.submission().and_then(|submission| submission.applied_ops()).ok_or_else(invalid_frame)?;
        let edits = row_deadlines.iter().map(|receipt| {
            let Some(Mutation::RowDeadline(edit)) = ops.get(receipt.mutation_ordinal as usize) else { return Err(invalid_frame()); };
            Ok((edit.clone(), receipt.clone()))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Some(Self::transaction(removals, edits)))
    }
}

/// One owner's edits of its automatic-expiry index (SHARD-v2 R48, R69): the tables whose deadlines all end, then the deadlines
/// armed (`true`) or retired (`false`), and the restore marker an index first armed by them is covered at.
///
/// The append of the frame stages them under its reservation. The delta that the staging of the write derived travels to that
/// append in process, never on the wire.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AutomaticExpiryEdits {
    removals: RowRemovals,
    entries: BTreeMap<ExpiryDeadline, bool>,
    restore: u64,
}

impl AutomaticExpiryEdits {
    pub fn is_empty(&self) -> bool {
        row_deadline_step::automatic_expiry_is_empty(self.removals.is_empty(), self.entries.is_empty())
    }

    /// Stages these edits over `roots`, the removals first, covering an index they first arm.
    pub async fn stage(&self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots) -> Result<RowDeadlineRoots> {
        let next = index.stage_automatic_expiry(roots, &self.removals, self.entries.clone()).await?;
        let has_armed = self.entries.values().any(|armed| *armed);
        if has_armed && row_deadline_step::needs_automatic_expiry_coverage(true, index.automatic_expiry_coverage(next).await?.is_some()) {
            return index.cover_automatic_expiry(next, self.restore).await;
        }
        Ok(next)
    }

    fn sweep_entries_of(tx: &rtdb_tx::transact::ResolvedTransact) -> Result<Option<Vec<rtdb_typed_model::submit::ExpiryEntry>>> {
        let Some(request) = tx.recorded_request() else { return Ok(None) };
        let Some(frame) = tx.adapter_frame().map(SubmitFrame::decode).transpose()? else { return Ok(None) };
        if !matches!(frame.outcome(), BatchOutcome::Writes { .. }) { return Ok(None); }
        Ok(request.decode()?.submission().and_then(|s| s.sole()?.sweep_entries()).map(<[_]>::to_vec))
    }

    fn of_transaction(
        tx: &rtdb_tx::transact::ResolvedTransact, entries: BTreeMap<ExpiryDeadline, bool>, restore: u64,
    ) -> Result<Self> {
        let mut edits = Self {
            removals: RowRemovals { tables: tx.row_removals().tables, ..Default::default() },
            entries,
            restore,
        };
        if let Some(entries) = Self::sweep_entries_of(tx)? {
            for entry in entries {
                let row = RowAddress { table: entry.table.table_ref(), row_key: entry.key };
                edits.entries.insert(ExpiryDeadline::row(row, entry.expires), false);
            }
        }
        Ok(edits)
    }
}

/// The deadline transitions at their record offsets in a sealed writer group.
pub struct DeadlineBatch(Vec<Option<DeadlineEdits>>);

impl DeadlineBatch {
    fn needs_store(edits: &[Option<DeadlineEdits>]) -> bool {
        edits.iter().flatten().any(|e| row_deadline_step::edits_require_deadline_store(
            e.edits.is_empty(), e.automatic.entries.is_empty(), e.interests.is_some(),
        ))
    }

    fn record_armed_expiries(frames: &mut [Frame<Append>], edits: &[Option<DeadlineEdits>]) {
        for (Frame { write, .. }, edits) in frames.iter_mut().zip(edits) {
            write.armed_expiry_micros = edits.iter().flat_map(|edits| &edits.automatic.entries)
                .filter_map(|(deadline, armed)| armed.then_some(deadline.at_micros)).min();
        }
    }

    pub(super) fn from_writes(
        frames: &mut [Frame<Append>], objects: Option<&DeadlineStore>, restore: u64, mut interests: Option<&mut OwnerInterests>,
    ) -> Result<Option<Self>> {
        // Each record is decided over the interests that the one before it leaves.
        let edits = frames.iter()
            .map(|frame| DeadlineEdits::from_append(&frame.write, restore, interests.as_deref_mut(), objects.is_some()))
            .collect::<Result<Vec<_>>>()?;
        if objects.is_none() {
            if Self::needs_store(&edits) { return Err(timer_unavailable()); }
            return Ok(None);
        }
        Self::record_armed_expiries(frames, &edits);
        Ok(edits.iter().any(Option::is_some).then_some(Self(edits)))
    }
}

/// One step of the sweep that takes the superseded pages of the deadline index ([`rtdb_row_deadline_store::PageSweep`]). It holds
/// nothing of the writer, so it runs beside the commits.
pub(in crate::pipeline) struct DeadlinePageBeat {
    log: DatabaseLog,
    objects: DeadlineStore,
    memory: Arc<MemoryBudget>,
    clock: Arc<dyn logkeeper_effects::Monotonic>,
    units: Arc<rtdb_unit_store::unit_store::UnitStore>,
    sweep: Arc<rtdb_row_deadline_store::PageSweep>,
}

impl DeadlinePageBeat {
    /// A page left stored costs only its bytes, so an error is told and the next flush goes on.
    pub(in crate::pipeline) async fn run(self) {
        if let Err(error) = self.step().await {
            let error = self.told(error);
            tracing::warn!(database = %self.log.database(), code = %error.code.name, "Could not sweep the deadline index");
        }
    }

    /// Tells an operator of a page that is lost.
    fn told(&self, error: Anomaly) -> Anomaly {
        let Some(key) = error.context.get("key").and_then(serde_json::Value::as_str) else { return error };
        let Ok(object) = rtdb_blob::key::ObjectKey::new(key) else { return error };
        self.units.damaged_objects().found(&object, rtdb_unit_store::damaged::StoredKind::Object, error)
    }

    pub(in crate::pipeline) async fn step(&self) -> Result<()> {
        let index = RowDeadlineIndex::new(&self.objects, &self.memory, self.log.db.cell.as_str(), Db(self.log.database()));
        self.sweep.beat(&index, &self.log, self.clock.as_ref()).await
    }
}

impl WriterCore {
    pub(in crate::pipeline) fn deadline_page_beat(&self) -> Option<DeadlinePageBeat> {
        Some(DeadlinePageBeat {
            log: self.db_log.seat()?.log.clone(), objects: self.options().row_deadline_store.clone()?,
            memory: Arc::clone(&self.options().memory), clock: self.monotonic(), units: Arc::clone(&self.store),
            sweep: Arc::clone(&self.deadline_pages),
        })
    }

    /// The version of the newest root the register publishes, or `None` while the newest root is not registered and
    /// in a pool that keeps no deadlines.
    ///
    /// The successor of a declared loss starts there and takes the interests of that version. The restorable floor can stand
    /// above it, since a floor follows the head, so a trim of the interest checkpoints stops at the lower of the two.
    pub(in crate::pipeline) async fn loss_start(&self) -> Result<Option<Version>> {
        if self.options().row_deadline_store.is_none() { return Ok(None); }
        let Some(newest) = self.require_prefix()?.newest_root().map(|root| root.root_publish.clone()) else { return Ok(None) };
        let register = rtdb_reclaim_ledger::collection::CollectionRecords::new(self.store.as_ref())
            .read_root_register(self.options().database).await?;
        let registered = register.is_some_and(|register|
            register.root_published().any(|root| root == (newest.through.0, newest.root)));
        Ok(registered.then_some(newest.frontier))
    }

    pub(in crate::pipeline) async fn trim_row_deadline_history(
        &self, log: &DatabaseLog, mut observed: Versioned<Head>,
    ) -> Result<Versioned<Head>> {
        let Some(objects) = &self.options().row_deadline_store else { return Ok(observed); };
        let Some(loss_start) = self.loss_start().await? else { return Ok(observed); };
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()));
        for _ in 0..8 {
            if let Some(done) = self.trim_row_deadline_step(log, &index, observed, loss_start).await? {
                return Ok(done);
            }
            observed = log.observe_head().await.map_err(rtdb_log::log_error)?.into_head();
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    async fn trim_row_deadline_step(
        &self, log: &DatabaseLog, index: &RowDeadlineIndex<'_>, observed: Versioned<Head>, loss_start: Version,
    ) -> Result<Option<Versioned<Head>>> {
        use rtdb_log::restorable_floor::RestorableFloor;

        let floor = Version(RestorableFloor::from_head(&observed).map_err(rtdb_log::log_error)?.position).min(loss_start);
        if row_deadline_step::trim_should_stop(floor.0, matches!(observed.value, Head::Ended { .. })) { return Ok(Some(observed)); }
        let annex = log.read_annex(&observed).await.map_err(rtdb_log::log_error)?;
        if annex.has_pending_row_deadline_append() { return Ok(Some(observed)); }
        let roots = annex.row_deadlines;
        let next = index.trim_interest_cuts_below(roots, floor).await?;
        if next == roots { return Ok(Some(observed)); }
        let compared = log.publish_head_roots(HeadRoots::of(observed).map_err(rtdb_log::log_error)?.step(roots, next)).await;
        match after_head_compare(&compared, false) {
            AfterCompare::Done | AfterCompare::Fail => compared.map(Some).map_err(rtdb_log::write_error),
            AfterCompare::Again => Ok(None),
        }
    }
}

impl Authority {
    /// Reads the interests that stand below the next record, once for a burst. Every record of the burst then edits them here.
    pub(super) async fn open_owner_interests(&mut self) -> Result<()> {
        let Some(writer) = self.deadline_writer() else { return Ok(()); };
        let log = &writer.seat.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)? else {
            return Err(rtdb_log::no_writer());
        };
        let index = RowDeadlineIndex::new(&writer.objects, &writer.memory, log.db.cell.as_str(), writer.db);
        self.owner_interests = Some(OwnerInterests::new(index.interests(roots).await?));
        Ok(())
    }
}

/// A passive append port for a group that may reserve deadline roots at the head.
pub struct DeadlineWriter {
    seat: SeatedLog,
    leave: super::leave::LeaveAsks,
    /// The database whose head holds the roots.
    db: Db,
    /// The database the pool knows the deadlines under (SHARD-v2 R4): home's, never a shard database, whose id carries no
    /// marker the pool could tell it by. It is `db` itself for a database of one shard.
    reported: Db,
    objects: DeadlineStore,
    memory: Arc<MemoryBudget>,
    reporter: Option<Arc<dyn DueReporter>>,
}

impl Authority {
    pub(super) fn deadline_writer(&self) -> Option<DeadlineWriter> {
        Some(DeadlineWriter {
            seat: self.db_log.seat()?.clone(),
            leave: self.leave.clone(),
            db: Db(self.db_log.database),
            reported: Db(self.db_log.database),
            objects: self.row_deadline_store.clone()?,
            memory: Arc::clone(&self.memory),
            reporter: self.due_reporter.clone(),
        })
    }
}

pub enum DeadlineAppendFailure {
    Unsent(AttemptError),
    Unknown(AttemptError),
}

impl DeadlineAppendFailure {
    fn from_verified(error: VerifiedAppendError) -> Self {
        match AppendFailure::of_verified(error) {
            AppendFailure::Definite(error) => Self::Unsent(AttemptError::SegmentLog(error)),
            AppendFailure::Unknown(error) => Self::Unknown(AttemptError::MayHold(error)),
        }
    }

    fn for_group(self, empty: bool) -> Self {
        match append_step::group_failure(empty, self) {
            append_step::GroupFailure::First(error) => error,
            append_step::GroupFailure::Partial(error) => error.after_prefix(),
        }
    }

    fn after_prefix(self) -> Self {
        match self {
            Self::Unknown(error) | Self::Unsent(error) => Self::Unknown(error.unresolved()),
        }
    }
}

impl DeadlineWriter {
    /// Each keeper append is atomic. Settle its roots before preparing the next, so a failed multi-append group
    /// leaves the deadlines of precisely the committed prefix.
    pub async fn append(
        &self, edits: &DeadlineBatch, records: &SealedRows, kind: AppendKind, max_wall_us: Option<i64>,
    ) -> std::result::Result<Vec<rtdb_log::segment_log::PacketSettlement>, DeadlineAppendFailure> {
        let groups = append_group_ranges(records)
            .map_err(|error| DeadlineAppendFailure::Unsent(AttemptError::SegmentLog(error)))?;
        let mut landed = SettlementPrefix::default();
        let mut cancel_guard = super::append::CancelUnknownGuard { stand: None };
        for group in groups {
            let empty = landed.is_empty();
            let appended = match edits.0.get(group.clone()) {
                Some(frame_edits) => {
                    self.append_group(frame_edits, records.group(group), kind, max_wall_us, &mut landed, &mut cancel_guard).await
                }
                None => Err(DeadlineAppendFailure::Unsent(AttemptError::BeforeAppend(invalid_frame()))),
            };
            if let Err(error) = appended {
                cancel_guard.settle();
                return Err(error.for_group(empty));
            }
        }
        cancel_guard.settle();
        Self::landed_packets(landed)
    }

    fn landed_packets(landed: SettlementPrefix)
        -> std::result::Result<Vec<rtdb_log::segment_log::PacketSettlement>, DeadlineAppendFailure>
    {
        (!landed.is_empty()).then_some(landed.into_packets())
            .ok_or_else(|| DeadlineAppendFailure::Unsent(AttemptError::BeforeAppend(invalid_frame())))
    }

    async fn append_group(
        &self, edits: &[Option<DeadlineEdits>], records: SealedGroup<'_>, kind: AppendKind, max_wall_us: Option<i64>,
        prior: &mut SettlementPrefix,
        cancel_guard: &mut super::append::CancelUnknownGuard,
    ) -> std::result::Result<(), DeadlineAppendFailure> {
        loop {
            self.leave.room(self.seat.writer.ready()).await.map_err(DeadlineAppendFailure::Unsent)?;
            let stand = self.seat.stand();
            let segment = stand.segment.id;
            let reserved = self.reserve(
                edits.iter().flatten(), |roots| RowDeadlineAppend::for_group(&records, roots), segment,
            ).await?;
            let reserved = self.require_authority(prior, reserved).await?;
            let (sent, outcome) = match self.seat.send_group_on(segment, records, kind, max_wall_us).await {
                Ok(pending) => (true, pending.await),
                Err(error) => (false, Err(VerifiedAppendError::Write(error))),
            };
            match outcome {
                Ok(observation) => {
                    let sending = cancel_guard.stand.insert(stand);
                    return self.settle_group(prior, sending, observation, reserved).await;
                }
                Err(error) => Self::retry_group(sent, error, reserved).await?,
            }
        }
    }

    async fn require_authority(
        &self, prior: &SettlementPrefix, reserved: Option<ReservedRowDeadlines>,
    ) -> std::result::Result<Option<ReservedRowDeadlines>, DeadlineAppendFailure> {
        if let Err(error) = prior.require_authority(&self.seat) {
            if let Some(reserved) = reserved {
                reserved.cancel().await?;
            }
            return Err(DeadlineAppendFailure::Unknown(AttemptError::MayHold(error)));
        }
        Ok(reserved)
    }

    async fn settle_group(
        &self, prior: &mut SettlementPrefix, sending: &rtdb_log::seat::Stand,
        observation: rtdb_log::segment_log::VerifiedGroupObservation, reserved: Option<ReservedRowDeadlines>,
    ) -> std::result::Result<(), DeadlineAppendFailure> {
        let packet = prior.observe(observation).map_err(|error| {
            sending.mark_unknown();
            DeadlineAppendFailure::Unknown(AttemptError::MayHold(error))
        })?;
        let current = || self.seat.require_settlement(std::slice::from_ref(packet))
            .map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::MayHold(error)));
        current()?;
        if let Some(reserved) = reserved {
            reserved.settle(&self.seat).await.map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::Local(error)))?;
            current()?;
        }
        Ok(())
    }

    async fn retry_group(
        sent: bool, error: VerifiedAppendError, reserved: Option<ReservedRowDeadlines>,
    ) -> std::result::Result<(), DeadlineAppendFailure> {
        let busy = matches!(error, VerifiedAppendError::Write(WriteError::Definite(Refusal::Busy)));
        let failure = DeadlineAppendFailure::from_verified(error);
        let step = after_failure(sent, busy, matches!(failure, DeadlineAppendFailure::Unsent(_)));
        if frees_position(step) && let Some(reserved) = reserved {
            reserved.cancel().await?;
        }
        match step {
            AfterFailure::Again => Ok(()),
            AfterFailure::NotApplied | AfterFailure::Unknown => Err(failure),
        }
    }

    async fn arm_reserved_refired(
        &self, reporter: &Arc<dyn DueReporter>, reserved: ReservedRowDeadlines, refired: &[RowDeadlineDue],
    ) -> std::result::Result<ReservedRowDeadlines, DeadlineAppendFailure> {
        for due in refired {
            if let Err(error) = reporter.record_fired_row_deadline(self.reported.0, due).await {
                reserved.cancel().await?;
                return Err(before_append(error));
            }
        }
        Ok(reserved)
    }

    async fn arm_reserved_timers(
        &self, reporter: &Arc<dyn DueReporter>, reserved: ReservedRowDeadlines, timers: &Timers,
    ) -> std::result::Result<ReservedRowDeadlines, DeadlineAppendFailure> {
        for timer in timers.values() {
            if let Err(error) = reporter.arm_row_deadline(self.reported.0, timer).await {
                reserved.cancel().await?;
                return Err(before_append(error));
            }
        }
        Ok(reserved)
    }

    async fn arm_reserved_dues(
        &self,
        reserved: ReservedRowDeadlines,
        refired: &[RowDeadlineDue],
        timers: &Timers,
    ) -> std::result::Result<ReservedRowDeadlines, DeadlineAppendFailure> {
        let Some(reporter) = &self.reporter else { return Ok(reserved) };
        let reserved = self.arm_reserved_refired(reporter, reserved, refired).await?;
        self.arm_reserved_timers(reporter, reserved, timers).await
    }

    fn open_roots_for_reserve(
        observed: &Versioned<Head>, segment: SegmentId,
    ) -> std::result::Result<RowDeadlineRoots, DeadlineAppendFailure> {
        if observed.value.segment().is_none_or(|current| current.id != segment) {
            return Err(before_append(rtdb_log::no_writer()));
        }
        let RowDeadlineHead::Open(before) = RowDeadlineHead::from_head(observed).map_err(read_failure)? else {
            return Err(before_append(rtdb_log::no_writer()));
        };
        Ok(before)
    }

    async fn reserve_once<'a>(
        &self,
        observed: Versioned<Head>,
        decisions: impl Iterator<Item = &'a DeadlineEdits> + Clone,
        bind: &(impl Fn(RowDeadlineRoots) -> Option<RowDeadlineAppend> + Sync),
        segment: SegmentId,
    ) -> std::result::Result<std::result::Result<Option<ReservedRowDeadlines>, Versioned<Head>>, DeadlineAppendFailure> {
        let log = &self.seat.log;
        let before = Self::open_roots_for_reserve(&observed, segment)?;
        let index = RowDeadlineIndex::new(&self.objects, &self.memory, log.db.cell.as_str(), self.db)
            .over(log, observed.version.into());
        let mut roots = before;
        let mut timers = BTreeMap::new();
        let (mut ended, mut refired) = (Vec::new(), Vec::new());
        for edits in decisions.clone() {
            roots = edits.stage(&index, roots, &mut timers, &mut refired, &mut ended).await.map_err(before_append)?;
        }
        if roots == before { return Ok(Ok(None)); }
        if row_deadline_step::reserve_missing_reporter(self.reporter.is_some(), timers.is_empty()) {
            return Err(before_append(timer_unavailable()));
        }
        let append = bind(roots).ok_or_else(|| before_append(invalid_frame()))?;
        match log.reserve_row_deadline_append(observed, append).await {
            Ok(observed) => {
                let reserved = ReservedRowDeadlines {
                    log: log.clone(), observed, append, reported: self.reported, ended, reporter: self.reporter.clone(),
                    armed: timers.values().chain(&refired).cloned().collect(), objects: self.objects.clone(), memory: Arc::clone(&self.memory),
                };
                Ok(Ok(Some(self.arm_reserved_dues(reserved, &refired, &timers).await?)))
            }
            Err(WriteError::Definite(Refusal::HeadMoved { current })) => Ok(Err(*current)),
            Err(error) => Err(reservation_failure(error)),
        }
    }

    async fn reserve<'a>(
        &self, decisions: impl Iterator<Item = &'a DeadlineEdits> + Clone + Send,
        bind: impl Fn(RowDeadlineRoots) -> Option<RowDeadlineAppend> + Send + Sync, segment: SegmentId,
    ) -> std::result::Result<Option<ReservedRowDeadlines>, DeadlineAppendFailure> {
        if decisions.clone().next().is_none() { return Ok(None); }
        let mut observed = self.seat.log.head().await.map_err(read_failure)?;
        for _ in 0..8 {
            match self.reserve_once(observed, decisions.clone(), &bind, segment).await? {
                Ok(reserved) => return Ok(reserved),
                Err(current) => observed = current,
            }
        }
        Err(read_failure(Refusal::Busy))
    }
}

type Timers = BTreeMap<(RowAddress, String), RowDeadlineDue>;

/// The roots of a restored head, and what the pool has to hold before that head is public.
pub(in crate::pipeline) struct RestoredRoots {
    pub(in crate::pipeline) roots: RowDeadlineRoots,
    pub(in crate::pipeline) armed: Vec<RowDeadlineDue>,
    pub(in crate::pipeline) refired: Vec<RowDeadlineDue>,
}

impl DeadlineEdits {
    /// Stages what a parked restore returns `roots` to, by the steps of an awake restore's append.
    pub(in crate::pipeline) async fn stage_parked_restore(
        index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, rewind: RestoredDeadlines,
    ) -> Result<RestoredRoots> {
        let edits = Self {
            rewind: Some(Arc::new(rewind)), transition: DeadlineTransition::LineageMask,
            ..Self::transaction(RowRemovals::default(), Vec::new())
        };
        let (mut timers, mut refired, mut ended) = (Timers::new(), Vec::new(), Vec::new());
        let roots = edits.stage(index, roots, &mut timers, &mut refired, &mut ended).await?;
        Ok(RestoredRoots { roots, armed: timers.into_values().collect(), refired })
    }

    fn stage_rewind_timers(
        held: BTreeMap<RowAddress, Slots>,
        restored: BTreeMap<RowAddress, Slots>,
        timers: &mut Timers,
        refired: &mut Vec<RowDeadlineDue>,
    ) {
        for arm in rtdb_row_deadlines::rearmed_timers(&held, &restored) {
            let row = RowAddress { table: arm.table.clone(), row_key: arm.row_key.clone() };
            timers.insert((row, arm.role.clone()), RowDeadlineDue::from(&arm));
        }
        refired.extend(rtdb_row_deadlines::refired_timers(&held, &restored).iter().map(RowDeadlineDue::from));
    }

    /// Returns the slots to the restored cut, where the record is a restore.
    async fn stage_rewind(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, timers: &mut Timers, refired: &mut Vec<RowDeadlineDue>,
    ) -> Result<RowDeadlineRoots> {
        let Some(rewind) = self.rewind.as_deref()
            .filter(|rewind| row_deadline_step::rewind_applicable(roots == RowDeadlineRoots::default(), rewind.folded.rows.is_empty()))
        else {
            return Ok(roots);
        };
        let held = index.all_slots(roots).await?;
        let (next, restored) = index.stage_rewind(roots, rewind.clone()).await?;
        Self::stage_rewind_timers(held, restored, timers, refired);
        Ok(next)
    }

    /// The timers of one slot that an edit took from `before` to `after`. A cancel of an interest's event can arm the next one,
    /// so what stands after the edit decides, not what its receipt says.
    fn stage_slot_timers(
        &self, row: &RowAddress, role: &str, before: Option<Slot>, after: Option<Slot>, timers: &mut Timers, ended: &mut Vec<RowDeadlineDue>,
    ) {
        let armed = |slot| match slot { Some(Slot::Armed(armed)) => Some(armed), _ => None };
        let (before, after) = (armed(before), armed(after));
        let timer = |armed: Armed| RowDeadlineDue {
            target: self.target,
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(),
            at_micros: armed.at_micros, event_id: armed.event_id,
        };
        let key = (row.clone(), role.to_owned());
        let turn = row_deadlines_w40_step::timer_turn(before == after, before.is_some(), after.is_some(), timers.contains_key(&key));
        if turn.drops { timers.remove(&key); }
        if turn.ends { ended.extend(before.map(&timer)); }
        if turn.arms { timers.extend(after.map(|armed| (key, timer(armed)))); }
    }

    async fn slots_of<'s>(
        index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, row: &RowAddress, rows: &'s mut BTreeMap<RowAddress, Slots>,
    ) -> Result<&'s mut Slots> {
        Ok(match rows.entry(row.clone()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(index.slots(roots, row).await?),
        })
    }

    async fn stage_one_row_edit(
        &self,
        index: &RowDeadlineIndex<'_>,
        roots: RowDeadlineRoots,
        edit: &RowDeadlineEdit,
        receipt: &RowDeadlineEdited,
        rows: &mut BTreeMap<RowAddress, Slots>,
        timers: &mut Timers,
        ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<()> {
        let row = edit.address.row();
        let slots = Self::slots_of(index, roots, &row, rows).await?;
        let role = &edit.address.role;
        let before = slots.get(role);
        *slots = edit.preview_slots(std::mem::take(slots), receipt).map_err(|error| match error {
            DeadlinePreviewError::ReceiptMismatch => invalid_frame(),
            DeadlinePreviewError::Refused(cause) => refused(receipt.mutation_ordinal, cause),
        })?;
        let after = slots.get(role);
        self.stage_slot_timers(&row, role, before, after, timers, ended);
        Ok(())
    }

    async fn end_interest(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, deadline: &RowDeadlineAddress,
        rows: &mut BTreeMap<RowAddress, Slots>, timers: &mut Timers, ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<()> {
        let row = deadline.row();
        let slots = Self::slots_of(index, roots, &row, rows).await?;
        if slots.keeps_interest(&deadline.role) {
            let before = slots.end(&deadline.role);
            self.stage_slot_timers(&row, &deadline.role, before, None, timers, ended);
        }
        Ok(())
    }

    /// Ends the slots of the interests that this record ends, and applies its declarations and observations to the others.
    async fn stage_interests(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, interests: &InterestEdits,
        rows: &mut BTreeMap<RowAddress, Slots>, timers: &mut Timers, ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<()> {
        for address in &interests.ended {
            self.end_interest(index, roots, address, rows, timers, ended).await?;
        }
        for (address, edit) in interests.decision.slots() {
            let row = address.row();
            let slots = Self::slots_of(index, roots, &row, rows).await?;
            let before = slots.get(&address.role);
            edit.apply(interests.decision.at(), address, slots).map_err(interest_refused)?;
            let after = slots.get(&address.role);
            self.stage_slot_timers(&row, &address.role, before, after, timers, ended);
        }
        Ok(())
    }

    async fn stage(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, timers: &mut Timers,
        refired: &mut Vec<RowDeadlineDue>, ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<RowDeadlineRoots> {
        let roots = self.stage_rewind(index, roots, timers, refired).await?;
        let (mut rows, cancelled) = index.removed(roots, &self.removals).await?;
        for c in &cancelled {
            timers.remove(&(RowAddress { table: c.table.clone(), row_key: c.row_key.clone() }, c.role.clone()));
        }
        for (edit, receipt) in &self.edits {
            self.stage_one_row_edit(index, roots, edit, receipt, &mut rows, timers, ended).await?;
        }
        if let Some(interests) = &self.interests {
            self.stage_interests(index, roots, interests, &mut rows, timers, ended).await?;
        }
        let decided = self.interests.as_ref()
            .and_then(|interests| Some(DecidedInterests { at: interests.decision.at(), registry: interests.decision.registry()? }));
        let (next, fired) = index.stage_slots(roots, rows, self.transition, decided).await?;
        ended.extend(fired.into_iter().map(|fired| RowDeadlineDue {
            target: DueTarget::Unsharded,
            table: fired.row.table, row_key: fired.row.row_key, role: fired.role,
            at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
        }).chain(cancelled.iter().map(RowDeadlineDue::from)));
        self.automatic.stage(index, next).await
    }
}

/// A head reservation and the slots the exact atomic keeper append ends.
pub(super) struct ReservedRowDeadlines {
    log: DatabaseLog,
    observed: Versioned<Head>,
    append: RowDeadlineAppend,
    /// The database the pool knows the deadlines under (home's), not the one whose head holds the roots.
    reported: Db,
    ended: Vec<RowDeadlineDue>,
    /// The timers armed and the fired slots recorded for this append before it was sent.
    armed: Vec<RowDeadlineDue>,
    objects: DeadlineStore,
    memory: Arc<MemoryBudget>,
    reporter: Option<Arc<dyn DueReporter>>,
}

impl ReservedRowDeadlines {
    async fn cancel(self) -> std::result::Result<(), DeadlineAppendFailure> {
        let cancelled = self.log.cancel_unwritten_row_deadline_append(self.observed.clone(), self.append).await;
        if let Err(error) = self.withdraw_armed().await {
            tracing::warn!(code = %error.code, database = %self.reported.0,
                "The pool kept the timers of an append that was not written; their fires end them");
        }
        cancelled.map(|_| ())
            .map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::Reserving(rtdb_log::write_error(error))))
    }

    /// Takes back the timers of an append that was not written. Each holds its row's key, and its row can be erased long
    /// before the timer fires. A deadline the committed slots hold keeps its timer.
    async fn withdraw_armed(&self) -> Result<()> {
        let Some(reporter) = self.reporter.as_ref().filter(|_| !self.armed.is_empty()) else { return Ok(()) };
        let named = self.named(&self.armed).await?.ok_or_else(|| rtdb_log::log_error(Refusal::Busy))?;
        let unwritten: Vec<_> = self.armed.iter().filter(|due| !named.contains(&due.event_id)).cloned().collect();
        reporter.row_deadlines_ended(self.reported.0, &unwritten, Box::pin(self.named(&unwritten))).await
    }

    /// The events of `dues` that the head's slots name, or that its pending append will name, armed or fired.
    async fn named(&self, dues: &[RowDeadlineDue]) -> Result<Option<BTreeSet<Uuid>>> {
        let head = self.log.head().await.map_err(rtdb_log::log_error)?;
        let nameable = match self.log.nameable_row_deadline_roots(&head).await {
            Ok(roots) => roots,
            Err(Refusal::Busy) => return Ok(None),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let index = RowDeadlineIndex::new(&self.objects, &self.memory, self.log.db.cell.as_str(), Db(self.log.database()));
        let mut named = BTreeSet::new();
        for due in dues {
            let row = RowAddress { table: due.table.clone(), row_key: due.row_key.clone() };
            for &roots in &nameable {
                let slot = index.slots(roots, &row).await?.get(&due.role);
                if slot.is_some_and(|slot| slot.schedule().event_id == due.event_id) { named.insert(due.event_id); }
            }
        }
        Ok(Some(named))
    }

    /// The pool forgets a fired deadline only after the head confirms that the append ended its pending slot.
    async fn settle(self, seat: &SeatedLog) -> Result<()> {
        settle_reservation(&self.log, Some((seat, self.append))).await?;
        seat.require_current().map_err(super::super::segment_log_error)?;
        if let Some(reporter) = self.reporter.as_ref().filter(|_| !self.ended.is_empty())
            && let Err(error) = reporter.row_deadlines_ended(self.reported.0, &self.ended, Box::pin(self.named(&self.ended))).await
        {
            tracing::warn!(code = %error.code, database = %self.reported.0,
                "The pool did not forget the fired row deadlines this write ended; its readers forget them");
        }
        Ok(())
    }
}

pub async fn settle(log: &DatabaseLog) -> Result<()> {
    settle_reservation(log, None).await
}

fn after_head_compare<T>(answer: &std::result::Result<T, WriteError>, end_settles: bool) -> AfterCompare {
    let answer = match answer {
        Ok(_) => Compared::Settled,
        Err(WriteError::Definite(Refusal::HeadMoved { .. })) => Compared::Moved,
        Err(WriteError::Definite(Refusal::Ended { .. })) => Compared::Ended,
        Err(_) => Compared::Failed,
    };
    after_compare(answer, end_settles)
}

async fn settle_acknowledged_reservation(
    log: &DatabaseLog, seat: &SeatedLog, head: Versioned<Head>, append: RowDeadlineAppend,
) -> Result<std::result::Result<Versioned<Head>, WriteError>> {
    seat.require_current().map_err(super::super::segment_log_error)?;
    if head.value.segment().is_none_or(|segment| segment.id != seat.segment().id) {
        return Err(rtdb_log::no_writer());
    }
    Ok(log.settle_acknowledged_row_deadline_append(head, append).await)
}

async fn settle_reservation_step(
    log: &DatabaseLog, acknowledged: Option<(&SeatedLog, RowDeadlineAppend)>,
) -> Result<bool> {
    let head = log.head().await.map_err(rtdb_log::log_error)?;
    let settled = match acknowledged {
        Some((seat, append)) => settle_acknowledged_reservation(log, seat, head, append).await?,
        None if matches!(head.value, Head::Ended { .. }) => return Ok(true),
        None => log.settle_row_deadline_append(head).await,
    };
    match after_head_compare(&settled, acknowledged.is_none()) {
        AfterCompare::Done => Ok(true),
        AfterCompare::Again => Ok(false),
        AfterCompare::Fail => settled.map(|_| true).map_err(rtdb_log::write_error),
    }
}

async fn settle_reservation(log: &DatabaseLog, acknowledged: Option<(&SeatedLog, RowDeadlineAppend)>) -> Result<()> {
    for _ in 0..8 {
        if settle_reservation_step(log, acknowledged).await? {
            return Ok(());
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

fn refused(ordinal: u32, refusal: SlotRefusal) -> Anomaly {
    let code = match refusal {
        SlotRefusal::Limit => crate::errors::ROW_DEADLINE_LIMIT,
        _ => crate::errors::ROW_DEADLINE_EDIT,
    };
    Anomaly::from_code(code, format!("Row deadline mutation {ordinal} was refused: {refusal:?}"))
}

/// The registry judged the interest already, so a row that is busy has no room itself.
fn interest_refused(error: Anomaly) -> Anomaly {
    if error.is(&Kind::Busy(BusyKind::Busy)) {
        Anomaly::from_code(crate::errors::ROW_DEADLINE_LIMIT, "The row has no room for another deadline")
    } else {
        error
    }
}

fn before_append(error: Anomaly) -> DeadlineAppendFailure {
    DeadlineAppendFailure::Unsent(AttemptError::BeforeAppend(error))
}

fn read_failure(error: Refusal) -> DeadlineAppendFailure { before_append(rtdb_log::log_error(error)) }

fn reservation_failure(error: WriteError) -> DeadlineAppendFailure {
    match error {
        WriteError::Definite(_) => before_append(rtdb_log::write_error(error)),
        WriteError::Unknown(_) => DeadlineAppendFailure::Unknown(AttemptError::Reserving(rtdb_log::write_error(error))),
    }
}

fn invalid_frame() -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_FRAME, "The row deadline cannot be bound to this Submit") }

fn timer_unavailable() -> Anomaly { Anomaly::from_code(rtdb_dues::errors::ROW_DEADLINE_TIMER, "The pool has no row-deadline timer sink") }

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Record as KeeperRecord;
    use rtdb_log::segment_log::SegmentLogError;

    use rtdb_fold_persisted::head::ErasedRow;
    use rtdb_history::row_deadline::Edit;
    use rtdb_typed_model::{
        model::TableName,
        submit::{Key, RowDeadlineAddress, interest::{ChangeInterest, InterestEdit, InterestRegistry}},
    };
    use rtdb_value::place::{Selector, row_key};

    fn deadline(name: &[u8]) -> RowDeadlineAddress {
        RowDeadlineAddress { key: Key { table: TableRef::new("app", "watches"), bytes: row_key(b"p", name).into() }, role: "changed".into() }
    }

    fn jobs() -> TableName { TableName::new("app", "jobs").unwrap() }

    fn declare(name: &[u8], places: Option<Selector>) -> Mutation {
        Mutation::Interest(InterestEdit::Declare(ChangeInterest { deadline: deadline(name), table: jobs(), places }))
    }

    /// The slots of a database whose records are staged one by one, with what each group of them tells the pool.
    struct Staged {
        objects: DeadlineStore,
        memory: Arc<MemoryBudget>,
        owner: OwnerInterests,
        roots: RowDeadlineRoots,
        timers: Timers,
        ended: Vec<RowDeadlineDue>,
    }

    impl Staged {
        fn new() -> Self {
            Self {
                objects: DeadlineStore::in_memory(), memory: MemoryBudget::new(1 << 20), owner: OwnerInterests::new(InterestRegistry::default()),
                roots: RowDeadlineRoots::default(), timers: Timers::new(), ended: Vec::new(),
            }
        }

        fn index(&self) -> RowDeadlineIndex<'_> { RowDeadlineIndex::new(&self.objects, &self.memory, "cell", Db(Uuid::from_u128(1))) }

        async fn stage(&mut self, edits: DeadlineEdits) {
            let (mut timers, mut ended) = (std::mem::take(&mut self.timers), std::mem::take(&mut self.ended));
            self.roots = edits.stage(&self.index(), self.roots, &mut timers, &mut Vec::new(), &mut ended).await.unwrap();
            (self.timers, self.ended) = (timers, ended);
        }

        /// A record at `at` that removes `removals`, edits interests by `ops` and changes a row of `place`.
        async fn commit(&mut self, at: u64, removals: RowRemovals, ops: &[Mutation], place: Option<&[u8]>) {
            let table = jobs().table_ref();
            let decided = self.owner.decide(Version(at), &removals, Some(([1; 32], ops)), |interests, decision| {
                interests.observe_places(decision, place.map(|place| (&table, place)));
                Ok(())
            }).unwrap();
            let edits = DeadlineEdits::with_interests(Some(DeadlineEdits::transaction(removals, Vec::new())), Some(decided)).unwrap();
            self.stage(edits).await;
        }

        async fn cancel(&mut self, name: &[u8], event_id: Uuid) {
            let address = deadline(name);
            let receipt = RowDeadlineEdited { mutation_ordinal: 0, address: address.clone(), armed: None, minimum_arm: None };
            let edit = RowDeadlineEdit { address, edit: Edit::Cancel { event_id } };
            self.stage(DeadlineEdits::transaction(RowRemovals::default(), vec![(edit, receipt)])).await;
        }

        /// Takes the one timer that the group armed.
        fn sent(&mut self) -> RowDeadlineDue {
            let mut timers = std::mem::take(&mut self.timers).into_values();
            let timer = timers.next().expect("the group arms a timer");
            assert!(timers.next().is_none());
            timer
        }
    }

    #[tokio::test]
    async fn matching_commits_arm_an_interest_once_and_the_cancel_of_its_event_arms_it_for_a_later_change() {
        let mut staged = Staged::new();
        staged.commit(2, RowRemovals::default(), &[declare(b"one", None)], None).await;
        assert!(staged.timers.is_empty());
        staged.commit(3, RowRemovals::default(), &[], Some(b"a")).await;
        staged.commit(4, RowRemovals::default(), &[], Some(b"b")).await;
        let first = staged.sent();
        assert_eq!((first.at_micros, first.target, first.role.as_str()), (0, DueTarget::Unsharded, "changed"));

        let row = deadline(b"one").row();
        staged.roots = staged.index().stage_fire(staged.roots, row.clone(), "changed", first.event_id, 200).await.unwrap().unwrap().0;
        staged.commit(5, RowRemovals::default(), &[], Some(b"a")).await;
        assert!(staged.timers.is_empty() && staged.ended.is_empty());
        staged.cancel(b"one", first.event_id).await;
        assert_eq!(staged.ended.iter().map(|due| due.event_id).collect::<Vec<_>>(), [first.event_id]);
        let second = staged.sent();
        assert_ne!(second.event_id, first.event_id);

        staged.cancel(b"one", second.event_id).await;
        assert!(staged.timers.is_empty());
        assert!(staged.index().slots(staged.roots, &row).await.unwrap().keeps_interest("changed"));
        staged.commit(8, RowRemovals::default(), &[], Some(b"a")).await;
        assert!(![first.event_id, second.event_id].contains(&staged.sent().event_id));
    }

    #[tokio::test]
    async fn an_interest_ends_with_its_row_or_its_withdrawal_for_every_later_record_of_the_group() {
        let removed = RowRemovals { rows: [deadline(b"one").row()].into(), ..Default::default() };
        let withdrawn = [Mutation::Interest(InterestEdit::Withdraw { deadline: deadline(b"one") })];
        let none: &[Mutation] = &[];
        // A write that finds the deadline ended with its row before says so of the slot alone.
        let ended_before = RowRemovals { slots: [(deadline(b"one").row(), "changed".to_owned())].into(), ..Default::default() };
        for (removals, ops) in [(removed, none), (RowRemovals::default(), &withdrawn[..]), (ended_before, none)] {
            let mut staged = Staged::new();
            staged.commit(2, RowRemovals::default(), &[declare(b"one", None)], Some(b"a")).await;
            assert_eq!(staged.timers.len(), 1);
            staged.commit(3, removals, ops, None).await;
            staged.commit(4, RowRemovals::default(), &[], Some(b"a")).await;
            assert!(staged.timers.is_empty() && staged.owner.is_empty());
            assert!(staged.index().interests(staged.roots).await.unwrap().is_empty());
            assert!(staged.index().all_slots(staged.roots).await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn a_mask_tells_the_interests_of_the_places_that_it_takes_rows_and_samples_from() {
        let mut staged = Staged::new();
        let family = |place: &[u8]| Some(Selector::Family(place.to_vec()));
        staged.commit(2, RowRemovals::default(), &[declare(b"a", family(b"a")), declare(b"b", family(b"b")), declare(b"c", family(b"c"))], None).await;
        let masked = MaskedPlaces {
            rows: vec![ErasedRow { table: jobs().table_ref(), key: row_key(b"a\0one", b"r1") }], series: vec![(jobs().table_ref(), b"b".to_vec())],
        };
        let decided = staged.owner.decide_mask(Version(3), &RowRemovals::default(), &masked).unwrap();
        let edits = DeadlineEdits::with_interests(None, Some(decided)).unwrap();
        staged.stage(edits).await;
        assert_eq!(staged.timers.keys().map(|(row, _)| row.clone()).collect::<Vec<_>>(), [deadline(b"a").row(), deadline(b"b").row()]);
        let quiet = staged.owner.decide_mask(Version(4), &RowRemovals::default(), &MaskedPlaces::default()).unwrap();
        assert!(DeadlineEdits::with_interests(None, Some(quiet)).is_none());
    }

    #[tokio::test]
    async fn deadline_writer_rejects_short_quorum_and_wrong_end_without_mutating_witness_or_bounds() {
        use std::collections::VecDeque;
        use std::sync::Mutex;
        use std::time::Duration;

        use bytes::Bytes;
        use logkeeper_contract::{Birth, ClockBounds, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;
        use rtdb_log::{log_address, seat::{Seat, test_support::{AckRewrite, InterceptAck}}};
        use rtdb_value::coord::WriterEpoch;

        let verified_bounds = ClockBounds::new(2_000_000, 3_000_000, 500).unwrap();
        let wide_bounds = ClockBounds::new(10_000_000, 10_000_000, 1_000).unwrap();

        for wrong_end in [false, true] {
            let world = MemoryLog::world(Duration::from_millis(100));
            {
                let mut state = world.lock().unwrap();
                state.set_time(100_000_000);
                state.set_clock_bounds(verified_bounds);
            }
            let scope = rtdb_log::memory::named("cell", "pool");
            let handle = Arc::new(MemoryLog::handle(
                &world, [1; 32], NodeId(1), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool),
            ));
            let database = Uuid::from_u128(77);
            let log_ref = log_address::log_ref(&scope.db(database));
            let born = handle.birth(&log_ref, Birth::empty(log_ref.log, root_digest(b"root"))).await.unwrap();
            let Sealed::Hot { head, writer } = handle.seal(
                logkeeper_contract::SealEnvelope::new(&log_ref, born.version, Next::Open { checkpoint: None, last_allowed: None }),
            ).await.unwrap() else { panic!("expected hot writer") };
            let log = {
                let state = world.lock().unwrap();
                rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
                    .database(database)
            };
            let script = Arc::new(Mutex::new(VecDeque::from([AckRewrite::Pass])));
            let (wrapped, captured) = InterceptAck::new(writer, Arc::clone(&script));
            let seat_writer = Arc::new(Seat::new(Box::new(wrapped), Vec::new(), std::time::Instant::now));
            let witnessed = Arc::new(rtdb_log::WitnessedTime::new());
            let deadline_writer = DeadlineWriter {
                seat: SeatedLog {
                    log: log.clone(),
                    writer: Arc::clone(&seat_writer),
                    epoch: WriterEpoch(head.version.0),
                    witnessed: Arc::clone(&witnessed),
                },
                leave: Default::default(),
                db: Db(database),
                reported: Db(database),
                objects: DeadlineStore::in_memory(),
                memory: MemoryBudget::new(1 << 20),
                reporter: None,
            };

            // Group 1 (Lsn(1)): verified append propagates verified_bounds to DatabaseLog and creates W0.
            let first = SealedRows::raw(vec![(Lsn(1), KeeperRecord::new(Bytes::from_static(b"g1"), [1; 32]))]);
            let end1 = deadline_writer.append(&DeadlineBatch(vec![None]), &first, AppendKind::Submits, None)
                .await
                .ok()
                .expect("verified first deadline group");
            assert_eq!(end1[0].end(), Lsn(1));
            assert_eq!(log.clock_bounds(), verified_bounds);
            let ack_at_1 = captured.lock().unwrap().pop().expect("captured verified Lsn(1) ack");

            // Carry W0 (through = Lsn(1)) onto Group 2 (Lsn(2)).
            assert_eq!(witnessed.unfolded(Lsn(2)).iter().map(|w| w.through).collect::<Vec<_>>(), [Lsn(1)]);
            world.lock().unwrap().set_clock_bounds(wide_bounds);
            script.lock().unwrap().push_back(if wrong_end {
                AckRewrite::ReplaceWith(ack_at_1)
            } else {
                AckRewrite::TruncateQuorum
            });
            let second = SealedRows::raw(vec![(Lsn(2), KeeperRecord::new(Bytes::from_static(b"g2"), [2; 32]))]);
            let outcome = deadline_writer.append(&DeadlineBatch(vec![None]), &second, AppendKind::Submits, None).await;
            if wrong_end {
                assert!(matches!(outcome, Err(DeadlineAppendFailure::Unknown(AttemptError::MayHold(SegmentLogError::Unavailable)))));
            } else {
                assert!(matches!(outcome, Err(DeadlineAppendFailure::Unknown(AttemptError::MayHold(SegmentLogError::Corrupted)))));
            }
            assert!(seat_writer.stand().unknown_seen());
            assert_eq!(log.clock_bounds(), verified_bounds, "unverified or wrong-end reply must never widen clock bounds");
            assert_eq!(
                witnessed.unfolded(Lsn(3)).iter().map(|w| w.through).collect::<Vec<_>>(),
                [Lsn(1)],
                "carried pending witness W0 must remain preserved after rejected or wrong-end reply",
            );
        }
    }

    #[tokio::test]
    async fn deadline_writer_refuses_send_on_rolled_segment_and_marks_unknown_on_mid_batch_cancel() {
        use std::collections::VecDeque;
        use std::sync::Mutex;
        use std::time::Duration;

        use bytes::Bytes;
        use logkeeper_contract::{Birth, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;
        use rtdb_log::{log_address, seat::{Seat, test_support::{AckRewrite, InterceptAck}}};
        use rtdb_value::coord::WriterEpoch;

        let world = MemoryLog::world(Duration::from_millis(100));
        world.lock().unwrap().set_time(100_000_000);
        let scope = rtdb_log::memory::named("cell", "pool");
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool),
        ));
        let database = Uuid::from_u128(78);
        let log_ref = log_address::log_ref(&scope.db(database));
        let born = handle.birth(&log_ref, Birth::empty(log_ref.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = handle
            .seal(logkeeper_contract::SealEnvelope::new(&log_ref, born.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected hot writer");
        };
        let log = {
            let state = world.lock().unwrap();
            rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
                .database(database)
        };
        let (_hold_tx, hold_rx) = tokio::sync::oneshot::channel();
        let script = Arc::new(Mutex::new(VecDeque::from([AckRewrite::Pass, AckRewrite::Hold(hold_rx)])));
        let (wrapped, _) = InterceptAck::new(writer, script);
        let seat_writer = Arc::new(Seat::new(Box::new(wrapped), Vec::new(), std::time::Instant::now));
        let seated = SeatedLog {
            log: log.clone(),
            writer: Arc::clone(&seat_writer),
            epoch: WriterEpoch(head.version.0),
            witnessed: Arc::new(rtdb_log::WitnessedTime::new()),
        };

        // 1. `send_group_on` refuses `Definite(Expired)` if the seat rolled off `s1` before claiming.
        let s1 = seat_writer.segment();
        seat_writer.roll(s1.id, None).await.unwrap();
        assert_ne!(seat_writer.segment().id, s1.id);
        let record_at_1 = [(Lsn(1), KeeperRecord::new(Bytes::from_static(b"stale-seg"), [1; 32]))];
        let refused = seated.send_group_on(s1.id, SealedGroup::raw(&record_at_1), AppendKind::Submits, None).await;
        assert!(matches!(refused, Err(WriteError::Definite(Refusal::Expired))));
        assert!(!seat_writer.stand().unknown_seen());

        // 2. Dropping a multi-group `DeadlineWriter::append` after Group 0 lands marks stand unknown immediately.
        let deadline_writer = DeadlineWriter {
            seat: seated,
            leave: Default::default(),
            db: Db(database),
            reported: Db(database),
            objects: DeadlineStore::in_memory(),
            memory: MemoryBudget::new(1 << 20),
            reporter: None,
        };
        let count = logkeeper_contract::MAX_APPEND_RECORDS as u64 + 1;
        let records: Vec<_> = (1..=count)
            .map(|i| (Lsn(i), KeeperRecord::new(Bytes::from_static(b"d"), [(i & 0xff) as u8; 32])))
            .collect();
        let records = SealedRows::raw(records);
        let batch = DeadlineBatch((0..records.len()).map(|_| None).collect());
        {
            let append_fut = deadline_writer.append(&batch, &records, AppendKind::Submits, None);
            futures::pin_mut!(append_fut);
            // Poll past Group 0 (which passes immediately) until Group 1 blocks on `AckRewrite::Hold`, then drop on scope exit.
            let _ = tokio::time::timeout(Duration::from_millis(20), &mut append_fut).await;
        }
        assert!(seat_writer.stand().unknown_seen());
    }

    #[tokio::test]
    async fn deadline_writer_stops_without_sending_next_group_on_historical_only_observation() {
        use std::collections::VecDeque;
        use std::sync::Mutex;
        use std::time::Duration;

        use bytes::Bytes;
        use logkeeper_contract::{Birth, Heads, Next, NodeId, Sealed, root_digest};
        use logkeeper_testkit::MemoryLog;
        use rtdb_log::{log_address, seat::{Seat, test_support::{AckRewrite, InterceptAck}}};
        use rtdb_value::coord::WriterEpoch;

        let world = MemoryLog::world(Duration::from_millis(100));
        world.lock().unwrap().set_time(100_000_000);
        let scope = rtdb_log::memory::named("cell", "pool");
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), log_address::cluster(&scope.cell), log_address::group_id(&scope.pool),
        ));
        let database = Uuid::from_u128(79);
        let log_ref = log_address::log_ref(&scope.db(database));
        let born = handle.birth(&log_ref, Birth::empty(log_ref.log, root_digest(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = handle
            .seal(logkeeper_contract::SealEnvelope::new(&log_ref, born.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected hot writer");
        };
        let log = {
            let state = world.lock().unwrap();
            rtdb_log::PoolLog::over(rtdb_effects::system::monotonic(), handle, state.segment_keys(), state.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
                .database(database)
        };
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let script = Arc::new(Mutex::new(VecDeque::from([AckRewrite::Hold(release_rx)])));
        let (wrapped, captured) = InterceptAck::new(writer, script);
        let seat_writer = Arc::new(Seat::new(Box::new(wrapped), Vec::new(), std::time::Instant::now));
        let witnessed = Arc::new(rtdb_log::WitnessedTime::new());
        let deadline_writer = DeadlineWriter {
            seat: SeatedLog {
                log,
                writer: Arc::clone(&seat_writer),
                epoch: WriterEpoch(head.version.0),
                witnessed: Arc::clone(&witnessed),
            },
            leave: Default::default(),
            db: Db(database),
            reported: Db(database),
            objects: DeadlineStore::in_memory(),
            memory: MemoryBudget::new(1 << 20),
            reporter: None,
        };

        // Multi-group deadline batch: while Group 0 is in flight, the stand is fenced.
        // Group 0's genuine late reply still folds Group 0's witness, then returns `Unknown(Fenced)`
        // without ever sending Group 1.
        let count = logkeeper_contract::MAX_APPEND_RECORDS as u64 + 1;
        let records: Vec<_> = (1..=count)
            .map(|i| (Lsn(i), KeeperRecord::new(Bytes::from_static(b"h"), [(i & 0xff) as u8; 32])))
            .collect();
        let records = SealedRows::raw(records);
        let batch = DeadlineBatch((0..records.len()).map(|_| None).collect());
        let seat_for_fence = Arc::clone(&seat_writer);
        let fencer = tokio::spawn(async move {
            tokio::task::yield_now().await;
            seat_for_fence.stand().mark_fenced();
            let _ = release_tx.send(());
        });
        let outcome = deadline_writer.append(&batch, &records, AppendKind::Submits, None).await;
        fencer.await.unwrap();
        assert!(matches!(outcome, Err(DeadlineAppendFailure::Unknown(AttemptError::MayHold(SegmentLogError::Fenced)))));
        assert_eq!(captured.lock().unwrap().len(), 1, "Group 1 must never be sent after a HistoricalOnly Group 0 reply");
        assert_eq!(
            witnessed.unfolded(Lsn(count + 1)).iter().map(|w| w.through).collect::<Vec<_>>(),
            [Lsn(logkeeper_contract::MAX_APPEND_RECORDS as u64)],
            "Group 0's genuine late verified prefix is still recorded on its originating witness",
        );
    }
}
