#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_deadline_step;
pub mod reactions;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use logkeeper_contract::{Head, HeadVersion, Lsn, Refusal, SegmentId, VerifiedAppendError, Versioned, WriteError};
use rtdb_row_deadlines::{DeadlineStore, DeadlineTransition, ExpiryDeadline, LaneCursors, LaneHistory, RestoredDeadlines, RowDeadlineIndex, RowRemovals};
use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress};
use rtdb_keys::lineage::LineageKeys;
use rtdb_budget::memory::MemoryBudget;
use {
    rtdb_log::{
        DatabaseLog, append_capacity::AppendKind, deadline::{HeadRoots, RowDeadlineAppend, RowDeadlineHead, RowDeadlineRoots},
        segment_log::{AppendFailure, SealedGroup, SealedRows, SeatedLog, SettlementPrefix, append_group_ranges},
    },
    rtdb_history::row_deadline::{Armed, Slot, Slots, Refusal as SlotRefusal},
};
use rtdb_store::register::Db;
use crate::due::{DueReporter, DueTarget, RowDeadlineDue};
use {
    rtdb_typed::{judge::BatchOutcome, submit::{DeadlinePreviewError, Mutation, RowDeadlineEdit, RowDeadlineEdited}},
    rtdb_tx::{adapter::SubmitFrame, transact::EntryBatch},
};
use rtdb_typed::{changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard, LaneWork, MemberProgress}}, submit::reaction::{EnrollmentEdit, ReactionAddress, ReactionDecision, ReactionFiring, ReactionLaneLookup, ReactionRegistry}};
use rtdb_value::{coord::Version, error::{Anomaly, Kind, Result}, hash::Digest, id::{Iid, TableRef}};
use uuid::Uuid;

use super::{Append, AttemptError, Authority, WriterCore};
use crate::acknowledged::Frame;
use super::super::AppendAuthority;
use append_step::{AfterCompare, AfterFailure, Compared, after_compare, after_failure, frees_position};
use reactions::KeyedObservations;

/// The row-deadline changes a record decides: the rows it removes, whose deadlines all end first
/// (NoDeadlineOutlivesItsRow), then its own deadline edits.
pub struct DeadlineEdits {
    removals: RowRemovals,
    edits: Vec<(RowDeadlineEdit, RowDeadlineEdited)>,
    transition: DeadlineTransition,
    automatic: AutomaticExpiryEdits,
    reactions: Option<ReactionDecision>,
    /// The keyed rows that the frame changes, with the head before its group, which says how far an idle lane they wake moves up.
    keyed: Option<(KeyedObservations, Arc<rtdb_fold_persisted::history::DbHead>)>,
    rewind: Option<Arc<RestoredDeadlines>>,
    /// What the erase masks take from the places that the reactions of the restored head follow. The rewound registry decides
    /// the wakes.
    taken: Option<(reactions::MaskedPlaces, LineageKeys)>,
    lanes: Vec<OwnerLaneEdit>,
    /// The firing gate's keyed retirements recorded in a frameless refused entry, folded as recorded.
    retirements: Vec<rtdb_fold_persisted::history::KeyedRetirement>,
    /// The version of that refused entry.
    retired_at: Version,
    /// The shard whose frame decided them, which a deadline they arm names as its hint (SHARD-v2 R4); `Unsharded` for a
    /// database of one shard.
    target: DueTarget,
}

/// A guarded edit of one reaction place's lane partition and the owner's matching receipt evidence at this frame.
pub struct OwnerLaneEdit {
    pub address: ReactionAddress,
    pub principal: Digest,
    pub commit: LaneCommit<WriterChangeCursor>,
    pub at: Version,
    pub place_digest: Iid,
    pub receipts: Arc<rtdb_fold_persisted::history::IndexHead>,
    pub predecessor: Arc<rtdb_fold_persisted::history::DbHead>,
}

#[async_trait::async_trait]
impl LaneHistory for OwnerLaneEdit {
    async fn newest_work(
        &self, key: &KeySelector, lane: &Lane<WriterChangeCursor>, observed: Version,
    ) -> Result<Option<LaneWork<WriterChangeCursor>>> {
        let work = self.receipts.newest_lane_work(&self.address.row().table, self.place_digest, key, lane, observed, self.at)?;
        Ok(work.or_else(|| self.predecessor.named_line().lost_work(lane, observed.min(self.at))))
    }
}

#[async_trait::async_trait]
impl LaneCursors for OwnerLaneEdit {
    async fn require_cursor(&self, key: &KeySelector, lane: &Lane<WriterChangeCursor>, through: WriterChangeCursor) -> Result<()> {
        let through_version = through.version();
        self.predecessor.check_not_undone(through_version.0)?;
        // The firing gate judged the statement, so an advance that gives up its whole range names no change.
        let lost = self.commit.lost();
        if row_deadline_step::lane_cursor_needs_retained_check(lost.is_some(), lost.map_or(0, |l| l.through.0), through_version.0) {
            self.predecessor.check_retained_version(through_version)?;
        }
        if matches!(self.commit, LaneCommit::CheckFiring { .. }) {
            self.check_firing_cursor(key, lane, through)
        } else {
            self.check_retained_receipt(key, lane, through)
        }
    }
}

impl OwnerLaneEdit {
    fn check_firing_cursor(&self, key: &KeySelector, lane: &Lane<WriterChangeCursor>, through: WriterChangeCursor) -> Result<()> {
        let table = &self.address.row().table;
        let oldest = lane.retained_after().version();
        self.predecessor.check_not_undone(oldest.0)?;
        self.predecessor.check_retained_version(oldest)?;
        if lane.is_retired(through)
            || !self.receipts.contains_keyed_firing_cursor(table, self.place_digest, key, lane, through)
        {
            return Err(reaction_edit_refused("The firing cursor does not bind an unconsumed reaction prefix"));
        }
        Ok(())
    }

    fn check_retained_receipt(&self, key: &KeySelector, lane: &Lane<WriterChangeCursor>, through: WriterChangeCursor) -> Result<()> {
        let table = &self.address.row().table;
        let through_version = through.version();
        if let Some(receipt) = through.receipt()
            && !self.receipts.keyed_row_addresses(
                table, self.place_digest, lane.range(), key, std::ops::Bound::Included((through_version, receipt)), through_version,
            ).any(|(at, posting)| at == through_version && posting.writer_receipt == receipt)
        {
            return Err(reaction_edit_refused("The cursor does not name a retained receipt in this reaction lane"));
        }
        Ok(())
    }
}

impl DeadlineEdits {
    /// Every transaction's removals count, however it was decided: a typed or SQL delete, erase or drop, the expired-row
    /// sweep, or an erase resolution ([`rtdb_tx::transact::db_writer::row_removals`]).
    fn from_append(write: &Append, restore: u64, reactions: Option<&OwnerReactions>, has_index: bool) -> Result<Option<Self>> {
        if row_deadline_step::can_skip_deadline_decode(
            write.skip_deadline_decode,
            write.reaction_edits,
            write.automatic_expiries.is_empty(),
            write.head_removals.is_empty(),
            reactions.is_none_or(|owner| owner.registry.is_empty()),
        ) {
            return Ok(None);
        }
        let decoded_tx;
        let tx: &rtdb_tx::transact::ResolvedTransact = if let Some(staged) = write.transaction() {
            staged
        } else {
            let Some(EntryBatch::Application(tx)) = EntryBatch::read(&write.entry.sections)? else {
                return Self::from_control_append(write, reactions, has_index);
            };
            decoded_tx = tx;
            &decoded_tx
        };
        Self::from_resolved_tx(tx, write, restore, reactions)
    }

    fn control_edits_from_write(write: &Append, reactions: Option<&OwnerReactions>) -> Option<Self> {
        let rewind = write.rewind.clone();
        let taken = reactions.filter(|_| rewind.is_some() && !write.masked.is_empty())
            .map(|owner| (write.masked.clone(), owner.head.snapshot().lineage_keys().clone()));
        row_deadline_step::control_edits_needed(rewind.is_some(), write.head_removals.is_empty()).then(|| Self {
            taken,
            removals: write.head_removals.clone(), transition: DeadlineTransition::LineageMask, rewind,
            automatic: AutomaticExpiryEdits { removals: write.head_removals.clone(), ..Default::default() },
            ..Self::transaction(RowRemovals::default(), Vec::new())
        })
    }

    fn from_control_append(write: &Append, reactions: Option<&OwnerReactions>, has_index: bool) -> Result<Option<Self>> {
        let restores = write.entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME).is_some();
        let rewind = write.rewind.clone();
        if !row_deadline_step::control_restore_consistent(has_index, restores, rewind.is_some()) { return Err(invalid_frame()); }
        let woken = match reactions {
            Some(owner) if rewind.is_none() && !write.masked.is_empty() =>
                Some((write.masked.decide(&owner.registry, write.version, owner.head.snapshot().lineage_keys())?, owner)),
            _ => None,
        };
        let control = Self::control_edits_from_write(write, reactions);
        let Some(((decision, keyed), owner)) = woken else { return Ok(control); };
        return Ok(Self::with_keyed(Self::with_reactions(control, decision), keyed, owner));
    }

    fn apply_owner_reactions(
        mut application: Option<Self>,
        tx: &rtdb_tx::transact::ResolvedTransact,
        write: &Append,
        owner: &OwnerReactions,
    ) -> Result<Option<Self>> {
        let decision = owner.decide(tx, write.reaction_edits, &write.erased_series)?;
        let registry = decision.registry().unwrap_or(&owner.registry);
        let keyed = KeyedObservations::of(registry.enrollments(), decision.version(), tx, owner.head.snapshot().lineage_keys());
        for (address, principal, edit) in decision.lane_edits() {
            owner.require_keyed_custody()?;
            if !owner.can_arm { return Err(timer_unavailable()); }
            let receipts = write.reaction_receipts.as_ref().ok_or_else(invalid_frame)?;
            let place_digest = owner.head.snapshot().lineage_keys().change_place(&address.row().table, &edit.place);
            application = Some(Self::with_reaction_lane(application, OwnerLaneEdit {
                address: address.clone(), principal: *principal, commit: edit.commit, at: decision.version(),
                place_digest, receipts: Arc::clone(receipts), predecessor: Arc::clone(&owner.head.meta),
            }));
        }
        application = Self::with_reactions(application, decision);
        Ok(Self::with_keyed(application, keyed, owner))
    }

    fn from_resolved_tx(
        tx: &rtdb_tx::transact::ResolvedTransact, write: &Append, restore: u64, reactions: Option<&OwnerReactions>,
    ) -> Result<Option<Self>> {
        if let Some(retired) = tx.reaction_retirements() {
            // The refused firing's only owner edits: no row, deadline, reaction observation or lane advance applies.
            let owner = reactions.ok_or_else(timer_unavailable)?;
            owner.require_keyed_custody()?;
            return Ok(Some(Self {
                retirements: retired.retirements.clone(), retired_at: write.version,
                ..Self::transaction(RowRemovals::default(), Vec::new())
            }));
        }
        let mut application = Self::of_transaction(tx)?;
        if let Some(owner) = reactions {
            application = Self::apply_owner_reactions(application, tx, write, owner)?;
        } else if write.reaction_edits {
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
            removals, edits, transition: DeadlineTransition::Transaction, automatic: AutomaticExpiryEdits::default(), reactions: None,
            rewind: None, taken: None, lanes: Vec::new(), retirements: Vec::new(), retired_at: Version(0), keyed: None,
            target: DueTarget::Unsharded,
        }
    }

    /// Add the reactions the owner judged for this exact frame, even when it has no ordinary
    /// deadline edits. Their roots are reserved with the frame that changes rows or advances a cursor.
    pub fn with_reactions(edits: Option<Self>, reactions: ReactionDecision) -> Option<Self> {
        if reactions.slots().is_empty() && reactions.enrollments().is_empty() { return edits; }
        Some(Self {
            reactions: Some(reactions),
            ..edits.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()))
        })
    }

    fn with_keyed(edits: Option<Self>, keyed: Option<KeyedObservations>, owner: &OwnerReactions) -> Option<Self> {
        let Some(keyed) = keyed else { return edits; };
        Some(Self { keyed: Some((keyed, Arc::clone(&owner.head.meta))), ..edits.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new())) })
    }

    /// Include the lane edit in the same reservation as the transaction's other effects.
    pub fn with_reaction_lane(edits: Option<Self>, lane: OwnerLaneEdit) -> Self {
        let mut edits = edits.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()));
        edits.lanes.push(lane);
        edits
    }

    fn of_transaction(tx: &rtdb_tx::transact::ResolvedTransact) -> Result<Option<Self>> {
        let removals = tx.row_removals();
        let row_deadlines = match tx.receipt().adapter.as_ref() {
            Some(rtdb_typed::submit::Evidence::Applied { branch, row_deadlines, .. }) if !row_deadlines.is_empty() => {
                Some((*branch, row_deadlines.clone()))
            }
            _ => None,
        };
        let Some((branch, row_deadlines)) = row_deadlines else {
            return Ok((!removals.is_empty()).then(|| Self::transaction(removals, Vec::new())));
        };
        let request = tx.recorded_request().ok_or_else(invalid_frame)?.decode()?;
        let ops = request.submission().and_then(|submission| submission.applied_ops(branch)).ok_or_else(invalid_frame)?;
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

    fn sweep_entries_of(tx: &rtdb_tx::transact::ResolvedTransact) -> Result<Option<Vec<rtdb_typed::submit::ExpiryEntry>>> {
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
            e.edits.is_empty(), e.automatic.entries.is_empty(), e.reactions.is_some(), e.keyed.is_some(), e.lanes.is_empty(),
        ))
    }

    fn record_armed_expiries(frames: &mut [Frame<Append>], edits: &[Option<DeadlineEdits>]) {
        for (Frame { write, .. }, edits) in frames.iter_mut().zip(edits) {
            write.armed_expiry_micros = edits.iter().flat_map(|edits| &edits.automatic.entries)
                .filter_map(|(deadline, armed)| armed.then_some(deadline.at_micros)).min();
        }
    }

    pub(super) fn from_writes(
        frames: &mut [Frame<Append>], objects: Option<&DeadlineStore>, restore: u64, reactions: Option<&OwnerReactions>,
    ) -> Result<Option<Self>> {
        let edits = frames.iter().map(|frame| DeadlineEdits::from_append(&frame.write, restore, reactions, objects.is_some())).collect::<Result<Vec<_>>>()?;
        if objects.is_none() {
            if Self::needs_store(&edits) { return Err(timer_unavailable()); }
            return Ok(None);
        }
        Self::record_armed_expiries(frames, &edits);
        Ok(edits.iter().any(Option::is_some).then_some(Self(edits)))
    }
}

/// The passive enrollment view of a single owner. Enrollment mutations are ordering barriers,
/// so no other frame can change this view while the append authority owns a burst.
pub(super) struct OwnerReactions {
    head: rtdb_tx::transact::HeadState,
    registry: ReactionRegistry,
    can_arm: bool,
}

/// One step of the sweep that takes the superseded pages of the deadline index ([`rtdb_row_deadlines::PageSweep`]). It holds
/// nothing of the writer, so it runs beside the commits.
pub(in crate::pipeline) struct DeadlinePageBeat {
    log: DatabaseLog,
    objects: DeadlineStore,
    memory: Arc<MemoryBudget>,
    clock: Arc<dyn bijection_effects::Monotonic>,
    units: Arc<rtdb_unit_store::unit_store::UnitStore>,
    sweep: Arc<rtdb_row_deadlines::PageSweep>,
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
    /// The successor of a declared loss starts there and takes the reactions of that version. The restorable floor can stand
    /// above it, since a floor follows the head, so a trim of the reaction checkpoints stops at the lower of the two.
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
        if row_deadline_step::trim_should_stop(floor.0, matches!(observed.value, Head::End { .. })) { return Ok(Some(observed)); }
        let annex = log.read_annex(&observed).await.map_err(rtdb_log::log_error)?;
        if annex.has_pending_row_deadline_append() { return Ok(Some(observed)); }
        let roots = annex.row_deadlines;
        let next = index.trim_reaction_cuts_below(roots, floor).await?;
        if next == roots { return Ok(Some(observed)); }
        let compared = log.publish_head_roots(HeadRoots::of(observed).map_err(rtdb_log::log_error)?.step(roots, next)).await;
        match after_head_compare(&compared, false) {
            AfterCompare::Done | AfterCompare::Fail => compared.map(Some).map_err(rtdb_log::write_error),
            AfterCompare::Again => Ok(None),
        }
    }

    async fn upgrade_reaction_debt_step(
        log: &DatabaseLog, index: &RowDeadlineIndex<'_>, observed: rtdb_log::scoped_head::HeadObservation, authority: AppendAuthority,
    ) -> Result<bool> {
        if !row_deadline_step::head_epoch_matches(observed.writer_epoch.0, authority.epoch.0) {
            return Err(rtdb_log::no_writer());
        }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(rtdb_log::log_error)?
            else { return Ok(true); };
        let next = index.stage_reaction_debt_upgrade(roots).await?;
        if next == roots { return Ok(true); }
        let compared = log.publish_head_roots(HeadRoots::of(observed.into_head()).map_err(rtdb_log::log_error)?.step(roots, next)).await;
        match after_head_compare(&compared, false) {
            AfterCompare::Done | AfterCompare::Fail => compared.map(|_| true).map_err(rtdb_log::write_error),
            AfterCompare::Again => Ok(false),
        }
    }

    pub(in crate::pipeline) async fn upgrade_reaction_debt(&self, log: &DatabaseLog, authority: AppendAuthority) -> Result<()> {
        let Some(objects) = &self.options().row_deadline_store else { return Ok(()); };
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()));
        let mut observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        for _ in 0..8 {
            if Self::upgrade_reaction_debt_step(log, &index, observed, authority).await? {
                return Ok(());
            }
            observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    pub(in crate::pipeline) async fn arm_recovered_reaction_conversions(&self, log: &DatabaseLog) -> Result<()> {
        let (Some(objects), Some(reporter)) = (&self.options().row_deadline_store, &self.options().due_reporter)
            else { return Ok(()); };
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Ok(()); };
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()));
        for (enrollment, generation) in index.reaction_conversions_due(roots).await? {
            reporter.arm_reaction_conversion(log.database(), enrollment, generation).await?;
        }
        Ok(())
    }

    pub(super) async fn open_reaction_lane(
        &self, address: &ReactionAddress, principal: Digest, guard: LaneGuard,
    ) -> Result<(KeySelector, Lane<WriterChangeCursor>)> {
        let ReactionHead { index, roots, at, .. } = self.keyed_read_head().await?;
        index.open_reaction_lane(roots, address, principal, at, guard).await
    }

    pub(super) async fn reaction_lane_for_firing(
        &self, firing: &ReactionFiring, principal: Digest,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        let ReactionHead { index, roots, at, .. } = self.keyed_read_head().await?;
        index.reaction_lane_for_firing(roots, firing, principal, at).await
    }

    pub(super) async fn lookup_reaction_layout(&self, id: Uuid, principal: [u8; 32]) -> Result<rtdb_tx::transact::LayoutRead> {
        let ReactionHead { log, index, roots, at } = self.keyed_read_head().await?;
        let layout = index.reaction_layout(roots, id, principal).await?;
        if !row_deadline_step::reaction_layout_valid(layout.generation.0, at.0) { return Err(invalid_frame()); }
        let head = self.applied_head()?;
        let cut = head.cut();
        let incarnation = head.meta.incarnation_at(at.0);
        let issuer = rtdb_unit_store::crypt::tokens::issuer(log.database(), Arc::clone(&self.tokens)).await?;
        let read = rtdb_tx::transact::seal_layout_read(&issuer, cut, incarnation, principal, id, layout)?;
        issuer.check_readable().await?;
        Ok(read)
    }

    pub(super) async fn require_declared_key_history(
        &self, table: &TableRef, key: &KeySelector, predecessor: Version,
    ) -> Result<()> {
        let ReactionHead { index, roots, .. } = self.keyed_read_head().await?;
        if !index.covers_declared_key(roots, table, key, predecessor).await? {
            return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::UnindexedTx).code(),
                "The declared key was not indexed from the requested cursor"));
        }
        Ok(())
    }

    pub(super) async fn keyed_read_head(&self) -> Result<ReactionHead<'_>> {
        self.require_reaction_index()?;
        let authority = self.authority()?;
        let head = self.applied_head()?;
        if head.meta.placed() {
            return Err(Anomaly::from_code(crate::errors::INCOMPLETE, "Keyed Changes requires certified historical owner coverage"));
        }
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        if !row_deadline_step::head_epoch_matches(observed.writer_epoch.0, authority.epoch.0) {
            return Err(rtdb_log::no_writer());
        }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        Ok(ReactionHead { log, index: self.reaction_index(log, observed.head.version, &head)?, roots, at: head.cut().basis.version() })
    }

    fn reaction_index<'a>(
        &'a self, log: &'a DatabaseLog, seen: HeadVersion, head: &rtdb_tx::transact::HeadState,
    ) -> Result<RowDeadlineIndex<'a>> {
        let objects = self.options().row_deadline_store.as_ref().ok_or_else(timer_unavailable)?;
        Ok(RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()))
            .with_lineage(head.snapshot().lineage_keys()).over(log, seen.into()))
    }
}

impl WriterCore {
    /// The deadline roots the firing gate reads at the writer's own committed head, and the version of the last record there:
    /// the ordered predecessor of the decision it gates. A page of changes ends at that record too. It can be one that wrote
    /// no batch, such as the mask of an ancestor's erase, and then it lies above the head's cut.
    pub(super) async fn gate_read_head(&self) -> Result<ReactionHead<'_>> {
        self.require_reaction_index()?;
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        let head = self.applied_head()?;
        Ok(ReactionHead { log, index: self.reaction_index(log, observed.version, &head)?, roots, at: last_record(&head) })
    }
}

/// The reactions at one head of the writer's log, and the version they are read at.
pub(super) struct ReactionHead<'a> {
    pub(super) log: &'a DatabaseLog,
    pub(super) index: RowDeadlineIndex<'a>,
    pub(super) roots: RowDeadlineRoots,
    pub(super) at: Version,
}

/// The version of the last record that `head` applied, whether or not it wrote a batch.
pub(super) fn last_record(head: &rtdb_tx::transact::HeadState) -> Version { head.cut().frontier(head.applied_version()) }

impl Authority {
    pub(super) async fn open_owner_reactions(&mut self) -> Result<()> {
        let Some(head) = self.reaction_head.take() else { return Ok(()); };
        let Some(writer) = self.deadline_writer() else { return Ok(()); };
        let log = &writer.seat.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)? else {
            return Err(rtdb_log::no_writer());
        };
        let index = RowDeadlineIndex::new(&writer.objects, &writer.memory, log.db.cell.as_str(), writer.db);
        let registry = ReactionRegistry::from_enrollments(index.reaction_enrollments(roots).await?.into_iter().map(Into::into))?;
        self.owner_reactions = Some(OwnerReactions { head, registry, can_arm: writer.reporter.is_some() });
        Ok(())
    }
}

impl OwnerReactions {
    fn require_keyed_custody(&self) -> Result<()> {
        use rtdb_fold_persisted::sections::RowAddresses;
        use rtdb_value::schema::Schema;
        let has_schema = self.head.meta.admitted_schemas().schemas()
            .any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID);
        if !row_deadline_step::keyed_custody_admitted(self.head.meta.placed(), has_schema) {
            return Err(keyed_custody_unavailable());
        }
        Ok(())
    }

    fn enrollment_needs_custody(edit: &EnrollmentEdit) -> bool {
        match edit {
            EnrollmentEdit::Enroll { interest, .. } => interest.keyed().is_some(),
            EnrollmentEdit::Repartition { .. } => true,
            EnrollmentEdit::Withdraw { .. } => false,
        }
    }

    fn check_enrollment_custody(&self, decision: &ReactionDecision) -> Result<()> {
        if decision.enrollments().iter().any(Self::enrollment_needs_custody) {
            self.require_keyed_custody()?;
        }
        if !self.can_arm && decision.enrollments().iter().any(|edit| matches!(edit, EnrollmentEdit::Enroll { .. } | EnrollmentEdit::Repartition { .. })) {
            return Err(timer_unavailable());
        }
        Ok(())
    }

    fn decide(
        &self, tx: &rtdb_tx::transact::ResolvedTransact, edits: bool, erased_series: &BTreeSet<(TableRef, Vec<u8>)>,
    ) -> Result<ReactionDecision> {
        let frame = if edits { tx.adapter_frame().map(SubmitFrame::decode).transpose()? } else { None };
        let request;
        let selected = match frame.as_ref().map(SubmitFrame::outcome) {
            Some(BatchOutcome::Writes { branch, .. }) => {
                request = tx.recorded_request().ok_or_else(invalid_frame)?.decode()?;
                let submission = request.submission().ok_or_else(invalid_frame)?;
                let ops = submission.applied_ops(*branch).ok_or_else(invalid_frame)?;
                Some((*submission.principal(), ops))
            }
            Some(BatchOutcome::Refused(_)) | None => None,
        };
        let decision = self.registry.decide(tx.receipt().basis.version(), selected, |interests, decision| {
            reactions::observe(interests, tx, self.head.snapshot().lineage_keys(), decision)?;
            interests.observe_places(decision, erased_series.iter().map(|(table, place)| (table, place.as_slice())))
        })?;
        self.check_enrollment_custody(&decision)?;
        Ok(decision)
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
    lineage_keys: LineageKeys,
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
            lineage_keys: self.lineage_keys.clone(),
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
            let after_prefix = !landed.is_empty();
            let appended = match edits.0.get(group.clone()) {
                Some(frame_edits) => {
                    self.append_group(frame_edits, records.group(group), kind, max_wall_us, &mut landed, &mut cancel_guard).await
                }
                None => Err(DeadlineAppendFailure::Unsent(AttemptError::BeforeAppend(invalid_frame()))),
            };
            if let Err(error) = appended {
                cancel_guard.settle();
                return Err(if after_prefix { error.after_prefix() } else { error });
            }
        }
        cancel_guard.settle();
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
            if let Err(error) = prior.require_authority(&self.seat) {
                if let Some(reserved) = reserved {
                    reserved.cancel().await?;
                }
                return Err(DeadlineAppendFailure::Unknown(AttemptError::MayHold(error)));
            }
            let (sent, outcome) = match self.seat.send_group_on(segment, records, kind, max_wall_us).await {
                Ok(pending) => (true, pending.await),
                Err(error) => (false, Err(VerifiedAppendError::Write(error))),
            };
            match outcome {
                Ok(observation) => {
                    let sending = cancel_guard.stand.insert(stand);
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
                    return Ok(());
                }
                Err(error) => {
                    let busy = matches!(error, VerifiedAppendError::Write(WriteError::Definite(Refusal::Busy)));
                    let failure = DeadlineAppendFailure::from_verified(error);
                    let step = after_failure(sent, busy, matches!(failure, DeadlineAppendFailure::Unsent(_)));
                    if frees_position(step) && let Some(reserved) = reserved {
                        reserved.cancel().await?;
                    }
                    match step {
                        AfterFailure::Again => continue,
                        AfterFailure::NotApplied | AfterFailure::Unknown => return Err(failure),
                    }
                }
            }
        }
    }

    fn collect_conversions<'a>(decisions: impl Iterator<Item = &'a DeadlineEdits>) -> Vec<(Uuid, Version)> {
        decisions.filter_map(|edits| edits.reactions.as_ref()).flat_map(|reaction| {
            reaction.enrollments().iter().filter_map(|edit| match edit {
                EnrollmentEdit::Repartition { id, .. } => Some((*id, reaction.version())),
                _ => None,
            })
        }).collect()
    }

    async fn arm_reserved_conversions(
        &self, reporter: &Arc<dyn DueReporter>, reserved: ReservedRowDeadlines, conversions: &[(Uuid, Version)],
    ) -> std::result::Result<ReservedRowDeadlines, DeadlineAppendFailure> {
        for &(id, generation) in conversions {
            if let Err(error) = reporter.arm_reaction_conversion(self.reported.0, id, generation).await {
                reserved.cancel().await?;
                return Err(before_append(error));
            }
        }
        Ok(reserved)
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
        conversions: &[(Uuid, Version)],
        refired: &[RowDeadlineDue],
        timers: &Timers,
    ) -> std::result::Result<ReservedRowDeadlines, DeadlineAppendFailure> {
        let Some(reporter) = &self.reporter else { return Ok(reserved) };
        let reserved = self.arm_reserved_conversions(reporter, reserved, conversions).await?;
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
        conversions: &[(Uuid, Version)],
        bind: &(impl Fn(RowDeadlineRoots) -> Option<RowDeadlineAppend> + Sync),
        segment: SegmentId,
    ) -> std::result::Result<std::result::Result<Option<ReservedRowDeadlines>, Versioned<Head>>, DeadlineAppendFailure> {
        let log = &self.seat.log;
        let before = Self::open_roots_for_reserve(&observed, segment)?;
        let index = RowDeadlineIndex::new(&self.objects, &self.memory, log.db.cell.as_str(), self.db)
            .with_lineage(&self.lineage_keys).over(log, observed.version.into());
        let mut roots = before;
        let mut timers = BTreeMap::new();
        let (mut ended, mut refired) = (Vec::new(), Vec::new());
        for edits in decisions.clone() {
            roots = edits.stage(&index, roots, &mut timers, &mut refired, &mut ended).await.map_err(before_append)?;
        }
        if roots == before { return Ok(Ok(None)); }
        if row_deadline_step::reserve_missing_reporter(self.reporter.is_some(), timers.is_empty(), conversions.is_empty()) {
            return Err(before_append(timer_unavailable()));
        }
        let append = bind(roots).ok_or_else(|| before_append(invalid_frame()))?;
        match log.reserve_row_deadline_append(observed, append).await {
            Ok(observed) => {
                let reserved = ReservedRowDeadlines {
                    log: log.clone(), observed, append, reported: self.reported, ended, reporter: self.reporter.clone(),
                    armed: timers.values().chain(&refired).cloned().collect(), objects: self.objects.clone(), memory: Arc::clone(&self.memory),
                };
                Ok(Ok(Some(self.arm_reserved_dues(reserved, conversions, &refired, &timers).await?)))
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
        let conversions = Self::collect_conversions(decisions.clone());
        let mut observed = self.seat.log.head().await.map_err(read_failure)?;
        for _ in 0..8 {
            match self.reserve_once(observed, decisions.clone(), &conversions, &bind, segment).await? {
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
        index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, rewind: RestoredDeadlines, taken: reactions::MaskedPlaces, keys: &LineageKeys,
    ) -> Result<RestoredRoots> {
        let edits = Self {
            rewind: Some(Arc::new(rewind)), taken: (!taken.is_empty()).then(|| (taken, keys.clone())),
            transition: DeadlineTransition::LineageMask,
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

    async fn stage_rewind_and_wakes(
        &self,
        index: &RowDeadlineIndex<'_>,
        mut roots: RowDeadlineRoots,
        timers: &mut Timers,
        refired: &mut Vec<RowDeadlineDue>,
    ) -> Result<(RowDeadlineRoots, Option<(ReactionDecision, Option<KeyedObservations>)>)> {
        let mut woken = None;
        let Some(rewind) = self.rewind.as_deref()
            .filter(|rewind| row_deadline_step::rewind_applicable(roots == RowDeadlineRoots::default(), rewind.folded.rows.is_empty()))
        else {
            return Ok((roots, None));
        };
        let held = index.all_slots(roots).await?;
        let (next, restored) = index.stage_rewind(roots, rewind.clone()).await?;
        Self::stage_rewind_timers(held, restored, timers, refired);
        roots = next;
        if let Some((taken, keys)) = &self.taken {
            let registry = ReactionRegistry::from_enrollments(index.reaction_enrollments(roots).await?.into_iter().map(Into::into))?;
            woken = Some(taken.decide(&registry, rewind.marker, keys)?).filter(|(wakes, keyed)| !wakes.slots().is_empty() || keyed.is_some());
        }
        Ok((roots, woken))
    }

    async fn stage_withdraw_enrollment(
        &self,
        index: &RowDeadlineIndex<'_>,
        roots: RowDeadlineRoots,
        principal: Digest,
        id: Uuid,
        owed: &rtdb_typed::submit::reaction::OwedWork,
        rows: &mut BTreeMap<RowAddress, Slots>,
        cancelled: &mut Vec<rtdb_row_deadlines::RowDeadlineTimer>,
    ) -> Result<RowDeadlineRoots> {
        let (next, withdrawn) = index.stage_reaction_withdraw(roots, principal, id).await?;
        if let Some(withdrawn) = withdrawn {
            let slots = index.reaction_slots(roots, &withdrawn).await?;
            owed.admit(!slots.is_empty())?;
            for (address, slot) in slots {
                cancelled.extend(slot.armed().map(|(role, armed)| rtdb_row_deadlines::RowDeadlineTimer {
                    table: address.table.clone(), row_key: address.row_key.clone(), role: role.to_owned(),
                    at_micros: armed.at_micros, event_id: armed.event_id, target: self.target,
                }));
                rows.insert(address, Slots::default());
            }
        }
        Ok(next)
    }

    async fn stage_enrollments(
        &self,
        index: &RowDeadlineIndex<'_>,
        mut roots: RowDeadlineRoots,
        reactions: &ReactionDecision,
        rows: &mut BTreeMap<RowAddress, Slots>,
        cancelled: &mut Vec<rtdb_row_deadlines::RowDeadlineTimer>,
    ) -> Result<RowDeadlineRoots> {
        for edit in reactions.enrollments() {
            match edit {
                EnrollmentEdit::Enroll { principal, interest } => {
                    roots = index.stage_reaction_enroll(roots, *principal, interest.clone(), reactions.version()).await?;
                }
                EnrollmentEdit::Repartition { principal, id, expected_generation, lane_count } => {
                    roots = index.stage_repartition(roots, *principal, *id, *expected_generation, *lane_count, reactions.version()).await?;
                }
                EnrollmentEdit::Withdraw { principal, id, owed } => {
                    roots = self.stage_withdraw_enrollment(index, roots, *principal, *id, owed, rows, cancelled).await?;
                }
            }
        }
        Ok(roots)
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
        let key = &edit.address.key;
        let row = RowAddress { table: key.table.clone(), row_key: key.bytes.to_vec() };
        let slots = match rows.entry(row.clone()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(index.slots(roots, &row).await?),
        };
        let role = &edit.address.role;
        let before = slots.get(role);
        *slots = edit.preview_slots(std::mem::take(slots), receipt).map_err(|error| match error {
            DeadlinePreviewError::ReceiptMismatch => invalid_frame(),
            DeadlinePreviewError::Refused(cause) => refused(receipt.mutation_ordinal, cause),
        })?;
        let target = self.target;
        let timer = |armed: Armed| RowDeadlineDue {
                target,
                table: key.table.clone(), row_key: key.bytes.to_vec(), role: role.to_owned(),
                at_micros: armed.at_micros, event_id: armed.event_id,
            };
        let timer_key = (row, role.clone());
        if let Some(Slot::Armed(previous)) = before && timers.remove(&timer_key).is_none() {
            ended.push(timer(previous));
        }
        if let Some(armed) = receipt.armed {
            timers.insert(timer_key, timer(armed));
        }
        Ok(())
    }

    async fn stage(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, timers: &mut Timers,
        refired: &mut Vec<RowDeadlineDue>, ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<RowDeadlineRoots> {
        let predecessor = roots;
        let (mut roots, woken) = self.stage_rewind_and_wakes(index, roots, timers, refired).await?;
        let (mut rows, mut cancelled) = index.removed(roots, &self.removals).await?;
        let reactions = self.reactions.as_ref().or(woken.as_ref().map(|(wakes, _)| wakes));
        if let Some(reactions) = reactions {
            roots = self.stage_enrollments(index, roots, reactions, &mut rows, &mut cancelled).await?;
        }
        for c in &cancelled {
            timers.remove(&(RowAddress { table: c.table.clone(), row_key: c.row_key.clone() }, c.role.clone()));
        }
        for (edit, receipt) in &self.edits {
            self.stage_one_row_edit(index, roots, edit, receipt, &mut rows, timers, ended).await?;
        }
        let observations = self.keyed.as_ref().map(|(o, _)| o).or(woken.as_ref().and_then(|(_, k)| k.as_ref()));
        let keyed = match observations {
            Some(obs) => { let (next, keyed) = obs.stage(index, roots).await?; roots = next; Some(keyed) }
            None => None,
        };
        let mut idle = BTreeMap::<ReactionAddress, BTreeSet<u32>>::new();
        for reactions in reactions.into_iter().chain(keyed.as_ref()) {
            for (address, edit) in reactions.slots() {
                roots = self.stage_one_reaction_slot(index, roots, reactions, address, edit, &mut rows, &mut idle, timers).await?;
            }
        }
        let next = self.stage_idle_and_ending(index, predecessor, roots, rows, &cancelled, &idle, reactions.or(keyed.as_ref()), ended).await?;
        self.stage_reaction_lanes_and_retirements(index, next, timers, ended).await
    }

    async fn stage_member_slot_progress(
        index: &RowDeadlineIndex<'_>,
        roots: RowDeadlineRoots,
        reactions: &ReactionDecision,
        address: &ReactionAddress,
        edit: &rtdb_typed::submit::reaction::ReactionSlotEdit,
        vacant: bool,
    ) -> Result<RowDeadlineRoots> {
        let stored = index.member_progress(roots, address).await?;
        let progress = match (edit.consumed(), stored) {
            (Some((_, through)), Some(stored)) => Some(stored.consume(through)),
            (Some((_, through)), None) => Some(MemberProgress::through(through)),
            (None, None) if vacant && edit.observed() => Some(MemberProgress::fresh(reactions.version())),
            (None, _) => None,
        };
        if let Some(progress) = progress.filter(|progress| Some(*progress) != stored) {
            return index.write_member_progress(roots, address, progress).await;
        }
        Ok(roots)
    }

    async fn stage_one_reaction_slot(
        &self,
        index: &RowDeadlineIndex<'_>,
        mut roots: RowDeadlineRoots,
        reactions: &ReactionDecision,
        address: &ReactionAddress,
        edit: &rtdb_typed::submit::reaction::ReactionSlotEdit,
        rows: &mut BTreeMap<RowAddress, Slots>,
        idle: &mut BTreeMap<ReactionAddress, BTreeSet<u32>>,
        timers: &mut Timers,
    ) -> Result<RowDeadlineRoots> {
        let row = address.row();
        let slots = match rows.entry(row.clone()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => entry.insert(index.slots(roots, row).await?),
        };
        let vacant = slots.get(REACTION_PURPOSE).is_none();
        let armed = edit.apply(reactions.version(), slots)?;
        if ReactionAddress::is_of_enrollment(&row.row_key) {
            // It holds a loss and no change, so nothing is consumed and no progress stands.
        } else if ReactionAddress::lane_parts(&row.row_key).is_none() {
            roots = Self::stage_member_slot_progress(index, roots, reactions, address, edit, vacant).await?;
        } else if vacant && let Some((place, id, _, start)) = ReactionAddress::lane_parts(&row.row_key) {
            let place = ReactionAddress::new(row.table.clone(), place, id).ok_or_else(invalid_frame)?;
            idle.entry(place).or_default().insert(start);
        }
        if let Some(armed) = armed {
            timers.insert((row.clone(), REACTION_PURPOSE.to_owned()), RowDeadlineDue {
                target: self.target, table: row.table.clone(), row_key: row.row_key.clone(), role: REACTION_PURPOSE.to_owned(),
                at_micros: armed.at_micros, event_id: armed.event_id,
            });
        }
        Ok(roots)
    }

    async fn stage_idle_and_ending(
        &self,
        index: &RowDeadlineIndex<'_>,
        predecessor: RowDeadlineRoots,
        mut roots: RowDeadlineRoots,
        rows: BTreeMap<RowAddress, Slots>,
        cancelled: &[rtdb_row_deadlines::RowDeadlineTimer],
        idle: &BTreeMap<ReactionAddress, BTreeSet<u32>>,
        reactions: Option<&ReactionDecision>,
        ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<RowDeadlineRoots> {
        // A lane that a restore wakes stays at its frontier: what lies between it and the restore was undone.
        if let Some((observations, head)) = &self.keyed {
            for (place, starts) in idle {
                roots = index.stage_idle_lanes(roots, place, starts, observations.at(),
                    |after| head.idle_lane_goes_on_from(&place.row().table, after, observations.at())).await?;
            }
        }
        let (next, fired) = index.stage_rows_ending(roots, rows, self.transition).await?;
        ended.extend(fired.into_iter().map(|fired| RowDeadlineDue {
            target: DueTarget::Unsharded,
            table: fired.row.table, row_key: fired.row.row_key, role: fired.role,
            at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
        }).chain(cancelled.iter().map(RowDeadlineDue::from)));
        let next = if let Some(reactions) = reactions && next != predecessor {
            index.record_reaction_cut(next, reactions.version()).await?
        } else {
            next
        };
        self.automatic.stage(index, next).await
    }

    fn record_staged_ended_timers(
        staged_ended: &[rtdb_row_deadlines::RowDeadlineTimer],
        timers: &mut Timers,
        ended: &mut Vec<RowDeadlineDue>,
    ) {
        for timer in staged_ended {
            let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
            if timers.remove(&(row, timer.role.clone())).is_none() {
                ended.push(RowDeadlineDue::from(timer));
            }
        }
    }

    fn record_staged_armed_timers(
        staged_armed: &[rtdb_row_deadlines::RowDeadlineTimer],
        timers: &mut Timers,
    ) {
        for timer in staged_armed {
            let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
            timers.insert((row, timer.role.clone()), RowDeadlineDue::from(timer));
        }
    }

    async fn stage_reaction_lanes_and_retirements(
        &self,
        index: &RowDeadlineIndex<'_>,
        mut next: RowDeadlineRoots,
        timers: &mut Timers,
        ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<RowDeadlineRoots> {
        for keyed in &self.retirements {
            next = index.stage_reaction_retirement(next, &keyed.address, &keyed.retirement, self.retired_at).await?;
        }
        for lane in &self.lanes {
            let staged = index.stage_reaction_lane(next, &lane.address, lane.principal,
                lane.commit, lane.at, self.target, lane).await?;
            Self::record_staged_ended_timers(&staged.ended, timers, ended);
            Self::record_staged_armed_timers(&staged.armed, timers);
            next = staged.roots;
        }
        Ok(next)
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
        None if matches!(head.value, Head::End { .. }) => return Ok(true),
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

fn reaction_edit_refused(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT, message)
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

fn timer_unavailable() -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "The pool has no row-deadline timer sink") }

fn keyed_custody_unavailable() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::UnindexedTx).code(),
        "Keyed reaction custody requires a never-placed owner")
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Record as KeeperRecord;
    use rtdb_log::segment_log::SegmentLogError;
    use rtdb_row_deadlines::enrollments::ReactionEnrollment;
    use rtdb_value::error::ConflictKind;

    #[tokio::test]
    async fn a_withdrawal_ends_owed_work_only_where_its_caller_gives_it_up() {
        use rtdb_typed::submit::reaction::OwedWork;

        let objects = DeadlineStore::in_memory();
        let budget = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &budget, "cell", Db(Uuid::from_u128(1)))
            .with_lineage(&rtdb_keys::memory::lineage_keys());
        let table = rtdb_typed::model::TableName::new("app", "jobs").unwrap();
        let id = Uuid::from_u128(73);
        let interest = rtdb_typed::submit::reaction::ReactionInterest::new(id, table.clone(), None, None).unwrap();
        let address = ReactionAddress::new(table.table_ref(), b"p", id).unwrap();
        let principal = [1; 32];
        let withdraw = |at, owed| {
            let mut decision = ReactionDecision::new(Version(at));
            decision.edit_enrollment(EnrollmentEdit::Withdraw { principal, id, owed });
            DeadlineEdits::with_reactions(None, decision).unwrap()
        };
        let mut enrolled = ReactionDecision::new(Version(2));
        enrolled.edit_enrollment(EnrollmentEdit::Enroll { principal, interest });
        enrolled.observe(address.clone());
        let enrolled = DeadlineEdits::with_reactions(None, enrolled).unwrap();

        let (mut timers, mut refired, mut ended) = (Timers::new(), Vec::new(), Vec::new());
        let roots = enrolled.stage(&index, RowDeadlineRoots::default(), &mut timers, &mut refired, &mut ended).await.unwrap();
        let armed = timers.clone();
        let refused = withdraw(3, OwedWork::Refuse).stage(&index, roots, &mut timers, &mut refired, &mut ended).await.unwrap_err();
        assert!(refused.is(&Kind::Conflict(ConflictKind::Conflict)));
        assert!(timers == armed && ended.is_empty());
        let gone = withdraw(3, OwedWork::GiveUp).stage(&index, roots, &mut timers, &mut refired, &mut ended).await.unwrap();
        assert!(index.reaction_enrollment(gone, id).await.unwrap().is_none());
        assert!(index.all_slots(gone).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_matching_cursor_commit_rearms_through_its_own_write_in_the_deadline_append() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)))
            .with_lineage(&rtdb_keys::memory::lineage_keys());
        let interest = Uuid::from_u128(3);
        let address = ReactionAddress::new(TableRef::new("app", "jobs"), b"place", interest).unwrap();
        assert_eq!(ReactionAddress::parts(&address.row().row_key), Some((b"place".as_slice(), interest)));
        assert_eq!(ReactionAddress::parts(&rtdb_value::place::row_key(b"place", interest.as_bytes())), None);
        let mut timers = Timers::new();
        let mut ended = Vec::new();

        let mut matched = ReactionDecision::new(Version(10));
        matched.observe(address.clone());
        matched.observe(address.clone());
        let roots = DeadlineEdits::with_reactions(None, matched).unwrap()
            .stage(&index, RowDeadlineRoots::default(), &mut timers, &mut Vec::new(), &mut ended).await.unwrap();
        assert!(ended.is_empty());
        assert_eq!(timers.len(), 1);
        let first = std::mem::take(&mut timers).into_values().next().unwrap();
        let (roots, _) = index.stage_fire(roots, address.row().clone(), REACTION_PURPOSE, first.event_id, 200).await.unwrap().unwrap();

        let mut cursor = ReactionDecision::new(Version(11));
        cursor.consume(address.clone(), first.event_id, Version(10)).unwrap();
        cursor.observe(address.clone());
        let cursor_frame = DeadlineEdits::with_reactions(None, cursor).unwrap();
        let next = cursor_frame.stage(&index, roots, &mut timers, &mut Vec::new(), &mut ended).await.unwrap();
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].event_id, first.event_id);
        assert!(next.fired.is_none());
        assert_eq!(timers.len(), 1);
        let second = timers.into_values().next().unwrap();
        assert_ne!(second.event_id, first.event_id);
        assert_eq!(second.at_micros, 0);
        assert_eq!(second.target, DueTarget::Unsharded);
        assert!(matches!(index.slots(next, address.row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::Armed(_))));
        assert!(matches!(index.slots(roots, address.row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::FiredPending(_))));
    }

    #[tokio::test]
    async fn a_never_placed_lane_reservation_rejects_a_superseded_firing_before_its_revision() {
        use rtdb_typed::{changes::lanes::LaneCount, model::TableName, submit::reaction::ReactionInterest};

        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)))
            .with_lineage(&rtdb_keys::memory::lineage_keys());
        let table = TableName::new("app", "jobs").unwrap();
        let principal = [3; 32];
        let id = Uuid::from_u128(2);
        let selected = ReactionInterest::new_keyed(id, table.clone(), None, KeySelector::RowId, LaneCount::ONE).unwrap();
        let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), principal, selected, Version(1)).await.unwrap();
        let roots = index.stage_repartition(roots, principal, id, Version(1), LaneCount::try_from(2).unwrap(), Version(3)).await.unwrap();
        let address = ReactionAddress::new(table.table_ref(), b"place", id).unwrap();
        let predecessor = Arc::new(rtdb_fold_persisted::history::DbHead::genesis([1; 16]));
        let guard = LaneGuard { start: 0, revised_at: Version(1), layout_generation: Version(1) };
        let lane = DeadlineEdits::with_reaction_lane(None, OwnerLaneEdit {
            address, principal, at: Version(4), place_digest: Iid([4; 16]),
            receipts: Arc::clone(predecessor.index()), predecessor,
            commit: LaneCommit::CheckFiring {
                lane: guard, firing: Uuid::from_u128(3), through: WriterChangeCursor::commit(Version(2)),
            },
        });
        let (mut timers, mut ended) = (Timers::new(), Vec::new());
        let error = lane.stage(&index, roots, &mut timers, &mut Vec::new(), &mut ended).await.unwrap_err();
        assert!(error.is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));
        assert!(timers.is_empty() && ended.is_empty());
    }

    /// A mask that records an ancestor's erase wakes each reaction that follows a place it takes a row or a sample from. One of
    /// another place or table is not woken.
    #[test]
    fn a_mask_wakes_the_reactions_of_the_places_that_it_takes_rows_from() {
        use super::reactions::MaskedPlaces;
        use rtdb_fold_persisted::head::ErasedRow;
        use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::reaction::ReactionInterest};
        use rtdb_value::place::{Selector, row_key};

        let jobs = rtdb_typed::model::TableName::new("app", "jobs").unwrap();
        let other = rtdb_typed::model::TableName::new("app", "other").unwrap();
        let family = |place: &[u8]| Some(Selector::Family(place.to_vec()));
        let enroll = |id: u128, table: &rtdb_typed::model::TableName, members| ReactionEnrollment::new(
            [1; 32], ReactionInterest::new(Uuid::from_u128(id), table.clone(), members, None).unwrap(), Version(2));
        let keyed = |id: u128, members| ReactionEnrollment::new([1; 32], ReactionInterest::new_keyed(
            Uuid::from_u128(id), jobs.clone(), members, KeySelector::RowId, LaneCount::ONE).unwrap(), Version(2));
        let registry = ReactionRegistry::from_enrollments([
            enroll(1, &jobs, family(b"a")), enroll(2, &jobs, family(b"b")), enroll(3, &other, None), keyed(4, family(b"a")),
        ]).unwrap();
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[5; 32]).unwrap();
        let place = b"a\0one";
        let woken = |masked: MaskedPlaces| {
            let (decision, lanes) = masked.decide(&registry, Version(9), &keys).unwrap();
            (decision.slots().keys().cloned().collect::<Vec<_>>(), lanes.is_some())
        };
        let reaction = ReactionAddress::new(jobs.table_ref(), place, Uuid::from_u128(1)).unwrap();
        let rows = vec![ErasedRow { table: jobs.table_ref(), key: row_key(place, b"r1") }];
        assert_eq!(woken(MaskedPlaces { rows, ..Default::default() }), (vec![reaction.clone()], true));
        // No keyed reaction follows a series.
        assert_eq!(woken(MaskedPlaces { series: vec![(jobs.table_ref(), place.to_vec())], ..Default::default() }), (vec![reaction], false));
        // Nothing names the place, so each enrollment on the table is told once, also a keyed one and one of another place.
        let told = [1, 2, 4].map(|id| ReactionAddress::of_enrollment(jobs.table_ref(), Uuid::from_u128(id)).unwrap());
        let (woken_whole, lanes) = woken(MaskedPlaces { unnamed: [jobs.table_ref()].into(), ..Default::default() });
        assert_eq!((woken_whole.into_iter().collect::<std::collections::BTreeSet<_>>(), lanes), (told.into(), false));
        assert_eq!(woken(MaskedPlaces::default()), (Vec::new(), false));
    }

    #[tokio::test]
    async fn a_cursor_that_names_no_firing_refuses_the_edits_of_its_frame() {
        let objects = DeadlineStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, "cell", Db(Uuid::from_u128(1)))
            .with_lineage(&rtdb_keys::memory::lineage_keys());
        let address = ReactionAddress::new(TableRef::new("app", "jobs"), b"place", Uuid::from_u128(3)).unwrap();
        let (mut timers, mut ended) = (Timers::new(), Vec::new());
        let mut first = ReactionDecision::new(Version(10));
        first.observe(address.clone());
        let roots = DeadlineEdits::with_reactions(None, first).unwrap()
            .stage(&index, RowDeadlineRoots::default(), &mut timers, &mut Vec::new(), &mut ended).await.unwrap();
        let mut stale = ReactionDecision::new(Version(12));
        stale.consume(address.clone(), Uuid::from_u128(0xdead), Version(10)).unwrap();
        let refused = DeadlineEdits::with_reactions(None, stale).unwrap()
            .stage(&index, roots, &mut timers, &mut Vec::new(), &mut ended).await;
        assert!(refused.is_err(), "an armed wake holds no firing to consume");
        assert!(matches!(index.slots(roots, address.row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::Armed(_))));
    }

    #[tokio::test]
    async fn deadline_writer_rejects_short_quorum_and_wrong_end_without_mutating_witness_or_bounds() {
        use std::collections::VecDeque;
        use std::sync::Mutex;
        use std::time::Duration;

        use bytes::Bytes;
        use logkeeper_contract::{Birth, CellId, ClockBounds, DbId, DbRef, Heads, Next, NoRoots, NodeId, Scope, Sealed};
        use logkeeper_testkit::MemoryLog;
        use rtdb_log::seat::{Seat, test_support::{AckRewrite, InterceptAck}};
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
            let (cell, pool) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
            let handle = Arc::new(MemoryLog::handle(
                &world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots),
            ));
            let db = DbRef { cell: cell.clone(), pool: pool.clone(), db: DbId(77) };
            let born = handle.birth(&db, Birth::empty(db.db, Bytes::from_static(b"root"))).await.unwrap();
            let Sealed::Hot { head, writer } = handle.seal(
                logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Hot { checkpoint: None, last_allowed: None }),
            ).await.unwrap() else { panic!("expected hot writer") };
            let scope = Scope { cell, pool };
            let database = Uuid::from_u128(db.db.0);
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
                lineage_keys: rtdb_keys::memory::lineage_keys(),
            };

            // Group 1 (Lsn(1)): verified append propagates verified_bounds to DatabaseLog and creates W0.
            let first = SealedRows::raw(vec![(Lsn(1), KeeperRecord::plain(Bytes::from_static(b"g1"), [1; 32]))]);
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
            let second = SealedRows::raw(vec![(Lsn(2), KeeperRecord::plain(Bytes::from_static(b"g2"), [2; 32]))]);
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
        use logkeeper_contract::{Birth, CellId, DbId, DbRef, Heads, Next, NoRoots, NodeId, Scope, Sealed};
        use logkeeper_testkit::MemoryLog;
        use rtdb_log::seat::{Seat, test_support::{AckRewrite, InterceptAck}};
        use rtdb_value::coord::WriterEpoch;

        let world = MemoryLog::world(Duration::from_millis(100));
        world.lock().unwrap().set_time(100_000_000);
        let (cell, pool) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots),
        ));
        let db = DbRef { cell: cell.clone(), pool: pool.clone(), db: DbId(78) };
        let born = handle.birth(&db, Birth::empty(db.db, Bytes::from_static(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = handle
            .seal(logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Hot { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected hot writer");
        };
        let scope = Scope { cell, pool };
        let database = Uuid::from_u128(db.db.0);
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
        let record_at_1 = [(Lsn(1), KeeperRecord::plain(Bytes::from_static(b"stale-seg"), [1; 32]))];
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
            lineage_keys: rtdb_keys::memory::lineage_keys(),
        };
        let count = logkeeper_contract::MAX_APPEND_RECORDS as u64 + 1;
        let records: Vec<_> = (1..=count)
            .map(|i| (Lsn(i), KeeperRecord::plain(Bytes::from_static(b"d"), [(i & 0xff) as u8; 32])))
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
        use logkeeper_contract::{Birth, CellId, DbId, DbRef, Heads, Next, NoRoots, NodeId, Scope, Sealed};
        use logkeeper_testkit::MemoryLog;
        use rtdb_log::seat::{Seat, test_support::{AckRewrite, InterceptAck}};
        use rtdb_value::coord::WriterEpoch;

        let world = MemoryLog::world(Duration::from_millis(100));
        world.lock().unwrap().set_time(100_000_000);
        let (cell, pool) = (CellId::new("cell").unwrap(), logkeeper_testkit::test_pool("pool"));
        let handle = Arc::new(MemoryLog::handle(
            &world, [1; 32], NodeId(1), cell.clone(), pool.clone(), Arc::new(NoRoots),
        ));
        let db = DbRef { cell: cell.clone(), pool: pool.clone(), db: DbId(79) };
        let born = handle.birth(&db, Birth::empty(db.db, Bytes::from_static(b"root"))).await.unwrap();
        let Sealed::Hot { head, writer } = handle
            .seal(logkeeper_contract::SealEnvelope::new(&db, born.version, Next::Hot { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected hot writer");
        };
        let scope = Scope { cell, pool };
        let database = Uuid::from_u128(db.db.0);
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
            lineage_keys: rtdb_keys::memory::lineage_keys(),
        };

        // Multi-group deadline batch: while Group 0 is in flight, the stand is fenced.
        // Group 0's genuine late reply still folds Group 0's witness, then returns `Unknown(Fenced)`
        // without ever sending Group 1.
        let count = logkeeper_contract::MAX_APPEND_RECORDS as u64 + 1;
        let records: Vec<_> = (1..=count)
            .map(|i| (Lsn(i), KeeperRecord::plain(Bytes::from_static(b"h"), [(i & 0xff) as u8; 32])))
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
