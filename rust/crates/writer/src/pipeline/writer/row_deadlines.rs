pub mod reactions;

use rtdb_value::coord::HOME_OWNER;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use logkeeper_contract::{Head, Lsn, Refusal, SegmentId, VerifiedAppendError, Versioned, WriteError};
use rtdb_row_deadlines::{DeadlineStore, DeadlineTransition, ExpiryDeadline, RestoredDeadlines, RowDeadlineIndex, RowRemovals, enrollments::ReactionEnrollment};
use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress};
use rtdb_keys::lineage::LineageKeys;
use rtdb_budget::memory::MemoryBudget;
use {
    rtdb_log::{
        DatabaseLog, append_capacity::AppendKind, deadline::{RowDeadlineAppend, RowDeadlineHead, RowDeadlineRoots},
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
use rtdb_typed::{changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard, MemberProgress}}, submit::reaction::{EnrollmentEdit, ReactionAddress, ReactionDecision, ReactionFiring, ReactionLaneLookup, ReactionRegistry}};
use rtdb_value::{coord::Version, error::{Anomaly, ConflictKind, ForbiddenKind, Kind, Result}, hash::Digest, id::{Iid, TableRef}, timestamp::Timestamp};
use uuid::Uuid;

use super::{Append, AttemptError, Authority, WriterCore};
use crate::acknowledged::Frame;
use super::super::AppendAuthority;
use reactions::{KeyedObservations, ReactionInterests};

/// The row-deadline changes a record decides: the rows it removes, whose deadlines all end first
/// (NoDeadlineOutlivesItsRow), then its own deadline edits.
pub struct DeadlineEdits {
    removals: RowRemovals,
    edits: Vec<(RowDeadlineEdit, RowDeadlineEdited)>,
    transition: DeadlineTransition,
    automatic: AutomaticExpiryEdits,
    reactions: Option<ReactionDecision>,
    keyed: Option<KeyedObservations>,
    rewind: Option<Arc<RestoredDeadlines>>,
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

impl DeadlineEdits {
    /// Every transaction's removals count, however it was decided: a typed or SQL delete, erase or drop, the expired-row
    /// sweep, or an erase resolution ([`rtdb_tx::transact::db_writer::row_removals`]).
    fn from_append(write: &Append, restore: u64, reactions: Option<&OwnerReactions>, has_index: bool) -> Result<Option<Self>> {
        if write.skip_deadline_decode
            && !write.reaction_edits
            && write.automatic_expiries.is_empty()
            && write.head_removals.is_empty()
            && reactions.is_none_or(|owner| owner.registry.is_empty())
        {
            return Ok(None);
        }
        let decoded_tx;
        let tx: &rtdb_tx::transact::ResolvedTransact = if let Some(staged) = write.transaction() {
            staged
        } else {
            let Some(EntryBatch::Application(tx)) = EntryBatch::read(&write.entry.sections)? else {
                let restores = write.entry.sections.section(<rtdb_history::lineage::Restored as rtdb_value::schema::Schema>::NAME).is_some();
                let rewind = write.rewind.clone();
                if has_index && restores != rewind.is_some() { return Err(invalid_frame()); }
                return Ok((rewind.is_some() || !write.head_removals.is_empty()).then(|| Self {
                    removals: write.head_removals.clone(), transition: DeadlineTransition::LineageMask, rewind,
                    automatic: AutomaticExpiryEdits { removals: write.head_removals.clone(), ..Default::default() },
                    ..Self::transaction(RowRemovals::default(), Vec::new())
                }));
            };
            decoded_tx = tx;
            &decoded_tx
        };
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
            if let Some(keyed) = keyed {
                application = Some(Self {
                    keyed: Some(keyed),
                    ..application.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()))
                });
            }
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
            rewind: None, lanes: Vec::new(), retirements: Vec::new(), retired_at: Version(0), keyed: None,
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

    /// Include the lane edit in the same reservation as the transaction's other effects.
    pub fn with_reaction_lane(edits: Option<Self>, lane: OwnerLaneEdit) -> Self {
        let mut edits = edits.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()));
        edits.lanes.push(lane);
        edits
    }

    /// Reads the transaction in the recorded Home frame and stages its own expiry delta.
    pub fn of_frame(
        record: &rtdb_format::log_record::ContinuingRecord, sections: &rtdb_history::Entry, staged: &AutomaticExpiryEdits,
        facts: &dyn rtdb_format::log_record::RecordFacts,
    ) -> Result<Option<Self>> {
        let projection = rtdb_format::log_record::record_projection(record, facts)?;
        let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections)? else { return Ok(None) };
        Self::of_frame_transaction(&tx, staged)
    }

    /// The edits of the transaction `tx` a frame carries, with `staged`, the owner's automatic-expiry delta of the frame.
    fn of_frame_transaction(tx: &rtdb_tx::transact::ResolvedTransact, staged: &AutomaticExpiryEdits) -> Result<Option<Self>> {
        let application = Self::of_transaction(tx)?;
        let automatic = AutomaticExpiryEdits::of_transaction(tx, staged.entries.clone(), staged.restore)?;
        if automatic.is_empty() { return Ok(application); }
        Ok(Some(Self {
            automatic,
            ..application.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()))
        }))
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

/// The custody address of the cursor of `interest` at the member place `place`, by the enrollment `enrollments` holds of
/// it: `None` where the custody root holds none (SHARD-v2 R73).
pub fn cursor_address(enrollments: &[ReactionEnrollment], interest: Uuid, place: &[u8]) -> Option<ReactionAddress> {
    let entry = enrollments.iter().find(|entry| entry.interest.id == interest)?;
    ReactionAddress::new(entry.interest.table.table_ref(), place, interest)
}

/// The event of the pending firing `slots`, a custody slot, holds: `None` where it is armed or absent (SHARD-v2 R73).
pub fn pending_firing(slots: &Slots) -> Option<Uuid> {
    match slots.get(REACTION_PURPOSE) {
        Some(Slot::FiredPending(fired)) => Some(fired.armed.event_id),
        _ => None,
    }
}

/// One owner's edits of its automatic-expiry index (SHARD-v2 R48, R69): the tables whose deadlines all end, then the deadlines
/// armed (`true`) or retired (`false`), and the restore marker an index first armed by them is covered at.
///
/// An owner's own append stages its frame's edits under that append's reservation ([`DeadlineEdits::of_frame`]); the delta its
/// staging derived travels to that append in process, never on the wire. Edits an owner makes outside an append of its own
/// (a share it folds, a validated page it retires, the cells a handoff moves to or from it) are published by a head CAS.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AutomaticExpiryEdits {
    removals: RowRemovals,
    entries: BTreeMap<ExpiryDeadline, bool>,
    restore: u64,
}

impl AutomaticExpiryEdits {
    /// The delta an owner's staging derived for one write (`StagedWrite::automatic_expiries`), at the restore marker of the
    /// head it staged over.
    pub fn staged(entries: BTreeMap<ExpiryDeadline, bool>, restore: u64) -> Self {
        Self { removals: RowRemovals::default(), entries, restore }
    }

    /// Retires exactly `deadlines`: a validated page's nominations, or the giver's release of the rows a handoff moved.
    pub fn retiring(deadlines: impl IntoIterator<Item = ExpiryDeadline>) -> Self {
        Self::staged(deadlines.into_iter().map(|deadline| (deadline, false)).collect(), 0)
    }

    /// Arms exactly `deadlines`, keeping every other: the receiver's adoption of the rows a handoff moved to it.
    pub fn adopting(deadlines: impl IntoIterator<Item = ExpiryDeadline>) -> Self {
        Self::staged(deadlines.into_iter().map(|deadline| (deadline, true)).collect(), 0)
    }

    /// Ends every automatic expiry of `tables`, which a global record dropped.
    pub fn dropping(tables: std::collections::BTreeSet<rtdb_value::id::TableRef>) -> Self {
        Self { removals: RowRemovals { rows: Default::default(), tables }, ..Self::default() }
    }

    pub fn is_empty(&self) -> bool { self.removals.is_empty() && self.entries.is_empty() }

    /// The earliest deadline these edits arm: where the owner's sweep timer arms once they are durable.
    pub fn earliest_armed(&self) -> Option<i64> {
        self.entries.iter().filter_map(|(deadline, armed)| armed.then_some(deadline.at_micros)).min()
    }

    /// Stages these edits over `roots`, the removals first, covering an index they first arm.
    pub async fn stage(&self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots) -> Result<RowDeadlineRoots> {
        let next = index.stage_automatic_expiry(roots, &self.removals, self.entries.clone()).await?;
        if self.entries.values().any(|armed| *armed) && index.automatic_expiry_coverage(next).await?.is_none() {
            return index.cover_automatic_expiry(next, self.restore).await;
        }
        Ok(next)
    }

    /// These edits applied to `held`, as [`Self::stage`] applies them to an index.
    fn apply_to(&self, held: &mut std::collections::BTreeSet<ExpiryDeadline>) {
        held.retain(|deadline| !self.removals.removes(&deadline.row));
        for (deadline, armed) in &self.entries {
            if *armed { held.insert(deadline.clone()); } else { held.remove(deadline); }
        }
    }

    fn of_transaction(
        tx: &rtdb_tx::transact::ResolvedTransact, entries: BTreeMap<ExpiryDeadline, bool>, restore: u64,
    ) -> Result<Self> {
        let mut edits = Self {
            removals: RowRemovals { rows: Default::default(), tables: tx.row_removals().tables },
            entries,
            restore,
        };
        if let Some(request) = tx.recorded_request()
            && let Some(frame) = tx.adapter_frame().map(SubmitFrame::decode).transpose()?
            && matches!(frame.outcome(), BatchOutcome::Writes { .. })
            && let Some(entries) = request.decode()?.submission().and_then(|submission| submission.sole()?.sweep_entries())
        {
            for entry in entries {
                let row = RowAddress { table: entry.table.table_ref(), row_key: entry.key.clone() };
                edits.entries.insert(ExpiryDeadline::row(row, entry.expires), false);
            }
        }
        Ok(edits)
    }
}

/// The rows an erase ends at one owner that no row effect of its frame names (SHARD-v2 R73): a scoped erase's closure of its
/// units (§5.1 K6), read off the owner's head before the closure folds, or an inherited family mask (R52), read before it
/// applies. The reaction interests whose selection holds one of them observe the erase at its version `at`, as an erase that
/// names its row is observed by the owner's append, so the handler woken reads the erased rows' address-only entries (R61) at
/// their positions. Travels in process only: the owner that folds the erase publishes it by a head CAS over its custody root
/// before it decides above it, and an owner that folds it again (a replay, a successor) observes it again, which changes
/// nothing a wake already holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasedReactions {
    at: Version,
    rows: Vec<rtdb_fold_persisted::head::ErasedRow>,
}

impl ErasedReactions {
    pub fn new(at: Version, rows: Vec<rtdb_fold_persisted::head::ErasedRow>) -> Self { Self { at, rows } }

    pub fn is_empty(&self) -> bool { self.rows.is_empty() }

    /// The version of the erase.
    pub fn at(&self) -> Version { self.at }

    /// The owner's reaction decision for these rows over `enrollments`, its custody root's: an enrollment at or above the
    /// erase observes nothing of it. `None` where no interest's selection holds a row.
    pub fn decision(&self, enrollments: &[ReactionEnrollment], keys: &rtdb_keys::lineage::LineageKeys) -> Result<Option<ReactionDecision>> {
        if self.rows.is_empty() || enrollments.is_empty() { return Ok(None); }
        let mut decision = ReactionDecision::new(self.at);
        ReactionInterests::from_durable(enrollments)?
            .observe_rows(self.rows.iter().map(|row| (&row.table, row.key.as_slice())), keys, &mut decision)?;
        Ok((!decision.slots().is_empty()).then_some(decision))
    }

    /// Stages these observations over `roots`, the custody root a head CAS publishes (SHARD-v2 R73), answering the roots and
    /// the wakes they arm, which the pool is told of once the CAS lands. No reaction checkpoint is recorded: the erase's own
    /// version was checkpointed, or not, by the append that ordered it, and a later CAS must not rewrite that exact cut.
    pub async fn stage(
        &self, index: &RowDeadlineIndex<'_>, roots: rtdb_log::deadline::RowDeadlineRoots, keys: &rtdb_keys::lineage::LineageKeys,
        target: DueTarget,
    ) -> Result<(rtdb_log::deadline::RowDeadlineRoots, Vec<RowDeadlineDue>)> {
        let enrollments = index.reaction_enrollments(roots).await?;
        let Some(decision) = self.decision(&enrollments, keys)? else { return Ok((roots, Vec::new())) };
        let mut rows = BTreeMap::new();
        let mut armed = Vec::new();
        for (address, edit) in decision.slots() {
            let row = address.row();
            let mut slots = index.slots(roots, row).await?;
            if let Some(next) = edit.apply(decision.version(), &mut slots)? {
                armed.push(RowDeadlineDue {
                    target, table: row.table.clone(), row_key: row.row_key.clone(), role: REACTION_PURPOSE.to_owned(),
                    at_micros: next.at_micros, event_id: next.event_id,
                });
            }
            rows.insert(row.clone(), slots);
        }
        Ok((index.stage_rows(roots, rows).await?, armed))
    }
}

/// The deadline transitions at their record offsets in a sealed writer group.
pub struct DeadlineBatch(Vec<Option<DeadlineEdits>>);

impl DeadlineBatch {
    /// The transitions of the frames of one append, at their record offsets (SHARD-v2 R16): `None` where no frame edits
    /// a deadline, so the append is an ordinary one.
    pub fn from_frames(edits: Vec<Option<DeadlineEdits>>) -> Option<Self> {
        edits.iter().any(Option::is_some).then_some(Self(edits))
    }

    pub(super) fn from_writes(
        frames: &mut [Frame<Append>], objects: Option<&DeadlineStore>, restore: u64, reactions: Option<&OwnerReactions>,
    ) -> Result<Option<Self>> {
        let edits = frames.iter().map(|frame| DeadlineEdits::from_append(&frame.write, restore, reactions, objects.is_some())).collect::<Result<Vec<_>>>()?;
        if objects.is_none() {
            if edits.iter().flatten().any(|edits| !edits.edits.is_empty() || !edits.automatic.entries.is_empty()
                || edits.reactions.is_some() || edits.keyed.is_some() || !edits.lanes.is_empty())
            {
                return Err(timer_unavailable());
            }
            return Ok(None);
        }
        for (Frame { write, .. }, edits) in frames.iter_mut().zip(&edits) {
            write.armed_expiry_micros = edits.iter().flat_map(|edits| &edits.automatic.entries)
                .filter_map(|(deadline, armed)| armed.then_some(deadline.at_micros)).min();
        }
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

impl WriterCore {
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
        use rtdb_log::restorable_floor::RestorableFloor;

        let Some(objects) = &self.options().row_deadline_store else { return Ok(observed); };
        let Some(loss_start) = self.loss_start().await? else { return Ok(observed); };
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()));
        for _ in 0..8 {
            let floor = Version(RestorableFloor::from_head(&observed).map_err(rtdb_log::log_error)?.position).min(loss_start);
            if floor == Version(0) || matches!(observed.value, Head::End { .. }) { return Ok(observed); }
            let annex = log.read_annex(&observed).await.map_err(rtdb_log::log_error)?;
            if annex.has_pending_row_deadline_append() { return Ok(observed); }
            let roots = annex.row_deadlines;
            let next = index.trim_reaction_cuts_below(roots, floor).await?;
            if next == roots { return Ok(observed); }
            match log.compare_row_deadline_roots(observed, next).await {
                Ok(committed) => return Ok(committed),
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) =>
                    observed = log.observe_head().await.map_err(rtdb_log::log_error)?.head,
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
        Err(rtdb_log::log_error(Refusal::Busy))
    }

    pub(in crate::pipeline) async fn upgrade_reaction_debt(&self, log: &DatabaseLog, authority: AppendAuthority) -> Result<()> {
        let Some(objects) = &self.options().row_deadline_store else { return Ok(()); };
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()));
        let mut observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        for _ in 0..8 {
            if observed.writer_epoch != authority.epoch.0 { return Err(rtdb_log::no_writer()); }
            let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(rtdb_log::log_error)?
                else { return Ok(()); };
            let next = index.stage_reaction_debt_upgrade(roots).await?;
            if next == roots { return Ok(()); }
            match log.compare_row_deadline_roots(observed.head, next).await {
                Ok(_) => return Ok(()),
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) =>
                    observed = log.observe_head().await.map_err(rtdb_log::log_error)?,
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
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
        let (log, roots, at) = self.keyed_read_head().await?;
        let objects = self.options().row_deadline_store.as_ref().ok_or_else(timer_unavailable)?;
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()))
            .with_lineage(self.applied_head()?.snapshot().lineage_keys());
        index.open_reaction_lane(roots, address, principal, at, guard).await
    }

    pub(super) async fn reaction_lane_for_firing(
        &self, firing: &ReactionFiring, principal: Digest,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        let (log, roots, at) = self.keyed_read_head().await?;
        let objects = self.options().row_deadline_store.as_ref().ok_or_else(timer_unavailable)?;
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()))
            .with_lineage(self.applied_head()?.snapshot().lineage_keys());
        index.reaction_lane_for_firing(roots, firing, principal, at).await
    }

    pub(super) async fn lookup_reaction_layout(&self, id: Uuid, principal: [u8; 32]) -> Result<rtdb_tx::transact::LayoutRead> {
        let (log, roots, at) = self.keyed_read_head().await?;
        let objects = self.options().row_deadline_store.as_ref().ok_or_else(timer_unavailable)?;
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()));
        let layout = index.reaction_layout(roots, id, principal).await?;
        if layout.generation > at { return Err(invalid_frame()); }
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
        let (log, roots, _) = self.keyed_read_head().await?;
        let objects = self.options().row_deadline_store.as_ref().ok_or_else(timer_unavailable)?;
        let index = RowDeadlineIndex::new(objects, &self.options().memory, log.db.cell.as_str(), Db(log.database()));
        if !index.covers_declared_key(roots, table, key, predecessor).await? {
            return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::UnindexedTx).code(),
                "The declared key was not indexed from the requested cursor"));
        }
        Ok(())
    }

    pub(super) async fn keyed_read_head(&self) -> Result<(&DatabaseLog, RowDeadlineRoots, Version)> {
        self.require_reaction_index()?;
        let authority = self.authority()?;
        let head = self.applied_head()?;
        if head.meta.placed() {
            return Err(Anomaly::from_code(crate::errors::INCOMPLETE, "Keyed Changes requires certified historical owner coverage"));
        }
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        if observed.writer_epoch != authority.epoch.0 {
            return Err(rtdb_log::no_writer());
        }
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        Ok((log, roots, head.cut().basis.version()))
    }
}

impl WriterCore {
    /// The deadline roots the firing gate reads at the writer's own committed head, and that head's version: the ordered
    /// predecessor of the decision it gates.
    pub(super) async fn gate_read_head(&self) -> Result<(&DatabaseLog, RowDeadlineRoots, Version)> {
        self.require_reaction_index()?;
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)?
            else { return Err(rtdb_log::no_writer()); };
        Ok((log, roots, self.applied_head()?.cut().basis.version()))
    }
}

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
        if self.head.meta.placed() || !self.head.meta.admitted_schemas().schemas()
            .any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID)
        {
            return Err(keyed_custody_unavailable());
        }
        Ok(())
    }

    fn decide(
        &self, tx: &rtdb_tx::transact::ResolvedTransact, edits: bool, erased_series: &[(TableRef, Vec<u8>)],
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
        if decision.enrollments().iter().any(|edit| match edit {
            EnrollmentEdit::Enroll { interest, .. } => interest.keyed().is_some(),
            EnrollmentEdit::Repartition { .. } => true,
            EnrollmentEdit::Withdraw { .. } => false,
        }) {
            self.require_keyed_custody()?;
        }
        if !self.can_arm && decision.enrollments().iter().any(|edit| matches!(edit, EnrollmentEdit::Enroll { .. } | EnrollmentEdit::Repartition { .. })) {
            return Err(timer_unavailable());
        }
        Ok(decision)
    }
}

/// A passive append port for a group that may reserve deadline roots at the head.
pub struct DeadlineWriter {
    seat: SeatedLog,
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
            let frame_edits = &edits.0[group.clone()];
            let frames = records.group(group);
            let after_prefix = !landed.is_empty();
            if let Err(error) = self.append_group(frame_edits, frames, kind, max_wall_us, &mut landed, &mut cancel_guard).await {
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
            self.seat.writer.ready().await;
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
            let outcome = match self.seat.send_group_on(segment, records, kind, max_wall_us).await {
                Ok(pending) => pending.await,
                Err(error) => Err(VerifiedAppendError::Write(error)),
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
                    let retry_busy = matches!(
                        error,
                        VerifiedAppendError::Write(WriteError::Definite(Refusal::Busy))
                    );
                    let failure = DeadlineAppendFailure::from_verified(error);
                    if matches!(failure, DeadlineAppendFailure::Unsent(_)) {
                        if let Some(reserved) = reserved {
                            reserved.cancel().await?;
                        }
                        if retry_busy {
                            continue;
                        }
                    }
                    return Err(failure);
                }
            }
        }
    }

    async fn reserve<'a>(
        &self, decisions: impl Iterator<Item = &'a DeadlineEdits> + Clone + Send,
        bind: impl Fn(RowDeadlineRoots) -> Option<RowDeadlineAppend> + Send, segment: SegmentId,
    ) -> std::result::Result<Option<ReservedRowDeadlines>, DeadlineAppendFailure> {
        if decisions.clone().next().is_none() { return Ok(None); }
        let conversions: Vec<_> = decisions.clone().filter_map(|edits| edits.reactions.as_ref()).flat_map(|reaction| {
            reaction.enrollments().iter().filter_map(|edit| match edit {
                EnrollmentEdit::Repartition { id, .. } => Some((*id, reaction.version())),
                _ => None,
            })
        }).collect();
        let log = &self.seat.log;
        let db = self.db;
        let index = RowDeadlineIndex::new(&self.objects, &self.memory, log.db.cell.as_str(), db).with_lineage(&self.lineage_keys);
        let mut observed = log.head().await.map_err(read_failure)?;
        for _ in 0..8 {
            if observed.value.segment().is_none_or(|current| current.id != segment) {
                return Err(before_append(rtdb_log::no_writer()));
            }
            let RowDeadlineHead::Open(before) = RowDeadlineHead::from_head(&observed).map_err(read_failure)? else {
                return Err(before_append(rtdb_log::no_writer()));
            };
            let mut roots = before;
            let mut timers = BTreeMap::new();
            let (mut ended, mut refired) = (Vec::new(), Vec::new());
            for edits in decisions.clone() {
                roots = edits.stage(&index, roots, &mut timers, &mut refired, &mut ended).await.map_err(before_append)?;
            }
            if roots == before { return Ok(None); }
            if self.reporter.is_none() && (!timers.is_empty() || !conversions.is_empty()) {
                return Err(before_append(timer_unavailable()));
            }
            let append = bind(roots).ok_or_else(|| before_append(invalid_frame()))?;
            match log.reserve_row_deadline_append(observed, append).await {
                Ok(observed) => {
                    let reserved = ReservedRowDeadlines {
                        log: log.clone(), observed, append, reported: self.reported, ended, reporter: self.reporter.clone(),
                        armed: timers.values().chain(&refired).cloned().collect(), objects: self.objects.clone(), memory: Arc::clone(&self.memory),
                    };
                    if let Some(reporter) = &self.reporter {
                        for &(id, generation) in &conversions {
                            if let Err(error) = reporter.arm_reaction_conversion(self.reported.0, id, generation).await {
                                reserved.cancel().await?;
                                return Err(before_append(error));
                            }
                        }
                        for due in &refired {
                            if let Err(error) = reporter.record_fired_row_deadline(self.reported.0, due).await {
                                reserved.cancel().await?;
                                return Err(before_append(error));
                            }
                        }
                        for timer in timers.values() {
                            if let Err(error) = reporter.arm_row_deadline(self.reported.0, timer).await {
                                reserved.cancel().await?;
                                return Err(before_append(error));
                            }
                        }
                    }
                    return Ok(Some(reserved));
                }
                Err(WriteError::Definite(Refusal::HeadMoved { current })) => observed = *current,
                Err(error) => return Err(reservation_failure(error)),
            }
        }
        Err(read_failure(Refusal::Busy))
    }
}

type Timers = BTreeMap<(RowAddress, String), RowDeadlineDue>;

impl DeadlineEdits {
    async fn stage(
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, timers: &mut Timers,
        refired: &mut Vec<RowDeadlineDue>, ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<RowDeadlineRoots> {
        let predecessor = roots;
        let mut roots = roots;
        if let Some(rewind) = self.rewind.as_deref().filter(|rewind| roots != RowDeadlineRoots::default() || !rewind.folded.rows.is_empty()) {
            let held = index.all_slots(roots).await?;
            let (next, restored) = index.stage_rewind(roots, rewind.clone()).await?;
            for arm in rtdb_row_deadlines::rearmed_timers(&held, &restored) {
                let row = RowAddress { table: arm.table.clone(), row_key: arm.row_key.clone() };
                timers.insert((row, arm.role.clone()), RowDeadlineDue::from(&arm));
            }
            refired.extend(rtdb_row_deadlines::refired_timers(&held, &restored).iter().map(RowDeadlineDue::from));
            roots = next;
        }
        let (mut rows, mut cancelled) = index.removed(roots, &self.removals).await?;
        let reactions = self.reactions.as_ref();
        if let Some(reactions) = reactions {
            for edit in reactions.enrollments() {
                match edit {
                    EnrollmentEdit::Enroll { principal, interest } => {
                        roots = index.stage_reaction_enroll(roots, *principal, interest.clone(), reactions.version()).await?;
                    }
                    EnrollmentEdit::Repartition { principal, id, expected_generation, lane_count } => {
                        roots = index.stage_repartition(roots, *principal, *id, *expected_generation, *lane_count, reactions.version()).await?;
                    }
                    EnrollmentEdit::Withdraw { principal, id, owed } => {
                        let (next, withdrawn) = index.stage_reaction_withdraw(roots, *principal, *id).await?;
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
                        roots = next;
                    }
                }
            }
        }
        for cancelled in &cancelled {
            let row = RowAddress { table: cancelled.table.clone(), row_key: cancelled.row_key.clone() };
            timers.remove(&(row, cancelled.role.clone()));
        }
        for (edit, receipt) in &self.edits {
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
            if let Some(Slot::Armed(previous)) = before
                && timers.remove(&timer_key).is_none()
            {
                ended.push(timer(previous));
            }
            if let Some(armed) = receipt.armed {
                timers.insert(timer_key, timer(armed));
            }
        }
        let keyed = match &self.keyed {
            Some(observations) => {
                let (next, keyed) = observations.stage(index, roots).await?;
                roots = next;
                Some(keyed)
            }
            None => None,
        };
        for reactions in reactions.into_iter().chain(keyed.as_ref()) {
            for (address, edit) in reactions.slots() {
                let row = address.row();
                let slots = match rows.entry(row.clone()) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => entry.insert(index.slots(roots, row).await?),
                };
                let vacant = slots.get(REACTION_PURPOSE).is_none();
                let armed = edit.apply(reactions.version(), slots)?;
                if ReactionAddress::lane_parts(&row.row_key).is_none() {
                    // A non-keyed reaction's member progress is reaction-cut state: every consume passes it in the
                    // consuming commit, and a slot created fresh starts it at the commit that created it.
                    let stored = index.member_progress(roots, address).await?;
                    let progress = match (edit.consumed(), stored) {
                        (Some((_, through)), Some(stored)) => Some(stored.consume(through)),
                        (Some((_, through)), None) => Some(MemberProgress::through(through)),
                        (None, None) if vacant && edit.observed() => Some(MemberProgress::fresh(reactions.version())),
                        (None, _) => None,
                    };
                    if let Some(progress) = progress.filter(|progress| Some(*progress) != stored) {
                        roots = index.write_member_progress(roots, address, progress).await?;
                    }
                }
                if let Some(armed) = armed {
                    timers.insert((row.clone(), REACTION_PURPOSE.to_owned()), RowDeadlineDue {
                        target: self.target, table: row.table.clone(), row_key: row.row_key.clone(), role: REACTION_PURPOSE.to_owned(),
                        at_micros: armed.at_micros, event_id: armed.event_id,
                    });
                }
            }
        }
        let (next, fired) = index.stage_rows_ending(roots, rows, self.transition).await?;
        ended.extend(fired.into_iter().map(|fired| RowDeadlineDue {
            target: DueTarget::Unsharded,
            table: fired.row.table, row_key: fired.row.row_key, role: fired.role,
            at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
        }).chain(cancelled.iter().map(RowDeadlineDue::from)));
        let next = if let Some(reactions) = reactions.or(keyed.as_ref()) && next != predecessor {
            index.record_reaction_cut(next, reactions.version()).await?
        } else {
            next
        };
        let mut next = self.automatic.stage(index, next).await?;
        for keyed in &self.retirements {
            next = index.stage_reaction_retirement(next, &keyed.address, &keyed.retirement, self.retired_at).await?;
        }
        for lane in &self.lanes {
            let staged = index.stage_reaction_lane(next, &lane.address, lane.principal,
                lane.commit, lane.at, self.target, |key, current, through| {
                    let through_version = through.version();
                    lane.predecessor.check_not_undone(through_version.0)?;
                    // The firing gate judged the statement, so an advance that gives up its whole range names no change.
                    if lane.commit.lost().is_none_or(|lost| lost.through < through_version) {
                        lane.predecessor.check_retained_version(through_version)?;
                    }
                    if matches!(lane.commit, LaneCommit::CheckFiring { .. }) {
                        let oldest = current.retained_after().version();
                        lane.predecessor.check_not_undone(oldest.0)?;
                        lane.predecessor.check_retained_version(oldest)?;
                        if current.is_retired(through)
                            || !lane.receipts.contains_keyed_firing_cursor(&lane.address.row().table, lane.place_digest, key, current, through)
                        {
                            return Err(reaction_edit_refused("The firing cursor does not bind an unconsumed reaction prefix"));
                        }
                    } else if let Some(receipt) = through.receipt()
                        && !lane.receipts.keyed_row_addresses(
                            &lane.address.row().table, lane.place_digest, current.range(), key,
                            std::ops::Bound::Included((through_version, receipt)), through_version,
                        ).any(|(at, posting)| at == through_version && posting.writer_receipt == receipt)
                    {
                        return Err(reaction_edit_refused("The cursor does not name a retained receipt in this reaction lane"));
                    }
                    Ok(())
                }, |key, successor| {
                    let newest = lane.receipts.newest_keyed_lane_row_address(&lane.address.row().table, lane.place_digest, key, successor, lane.at);
                    newest.map(|(at, posting)| {
                        let hash = posting.coordinate(key).ok_or_else(invalid_frame)?;
                        Ok((hash, WriterChangeCursor::event(at, posting.writer_receipt)))
                    }).transpose()
                },
            ).await?;
            for timer in staged.ended {
                let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
                if timers.remove(&(row, timer.role.clone())).is_none() {
                    ended.push(RowDeadlineDue::from(&timer));
                }
            }
            for timer in staged.armed {
                let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
                timers.insert((row, timer.role.clone()), RowDeadlineDue::from(&timer));
            }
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
            .map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::Local(rtdb_log::write_error(error))))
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

async fn settle_reservation(log: &DatabaseLog, acknowledged: Option<(&SeatedLog, RowDeadlineAppend)>) -> Result<()> {
    for _ in 0..8 {
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        let settled = match acknowledged {
            Some((seat, append)) => {
                seat.require_current().map_err(super::super::segment_log_error)?;
                if head.value.segment().is_none_or(|segment| segment.id != seat.segment().id) {
                    return Err(rtdb_log::no_writer());
                }
                log.settle_acknowledged_row_deadline_append(head, append).await
            }
            None if matches!(head.value, Head::End { .. }) => return Ok(()),
            None => log.settle_row_deadline_append(head).await,
        };
        match settled {
            Ok(_) => return Ok(()),
            Err(WriteError::Definite(Refusal::Ended { .. })) if acknowledged.is_none() => return Ok(()),
            Err(WriteError::Definite(Refusal::HeadMoved { .. })) => {}
            Err(error) => return Err(rtdb_log::write_error(error)),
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

fn reaction_edit_refused(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT, message)
}

fn stale_reaction(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Conflict).code(), message)
}

fn before_append(error: Anomaly) -> DeadlineAppendFailure {
    DeadlineAppendFailure::Unsent(AttemptError::BeforeAppend(error))
}

fn read_failure(error: Refusal) -> DeadlineAppendFailure { before_append(rtdb_log::log_error(error)) }

fn reservation_failure(error: WriteError) -> DeadlineAppendFailure {
    match error {
        WriteError::Definite(_) => before_append(rtdb_log::write_error(error)),
        WriteError::Unknown(_) => DeadlineAppendFailure::Unknown(AttemptError::Local(rtdb_log::write_error(error))),
    }
}

fn invalid_frame() -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_FRAME, "The row deadline cannot be bound to this Submit") }

fn timer_unavailable() -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "The pool has no row-deadline timer sink") }

fn keyed_custody_unavailable() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::UnindexedTx).code(),
        "Keyed reaction custody requires a never-placed owner")
}

/// The row-deadline slots of a shard's database held in memory, for the memory logs of tests and the simulator: what a
/// log's head annex holds with a Logkeeper database (SHARD-v2 R12). A frame's edits settle in the append that holds it:
/// its removals end every slot on their rows, then its own edits arm and disarm.
#[derive(Default)]
pub struct MemoryDeadlines {
    slots: std::sync::Mutex<BTreeMap<(rtdb_value::id::TableRef, Vec<u8>, String), rtdb_history::row_deadline::Armed>>,
    /// The owner's automatic expiries (SHARD-v2 R69), as its index's time and row orders hold them.
    expiries: std::sync::Mutex<std::collections::BTreeSet<ExpiryDeadline>>,
    /// The reaction custody this database holds (SHARD-v2 R73): its enrollments and its custody slots, as a Logkeeper
    /// database's custody root holds them.
    reactions: std::sync::Mutex<MemoryReactions>,
    /// The exact reaction checkpoints: the custody after each owner decision that changed it, by that decision's version, as
    /// the custody root's index records them in the same append (`RowDeadlineIndex::record_reaction_cut`, R73).
    checkpoints: std::sync::Mutex<BTreeMap<Version, MemoryReactions>>,
}

#[derive(Clone, Default, PartialEq)]
struct MemoryReactions {
    enrollments: BTreeMap<Uuid, ReactionEnrollment>,
    slots: BTreeMap<RowAddress, Slots>,
}

impl MemoryReactions {
    /// Applies one frame's reaction decision as the custody root's staging does, answering the wakes it ends and arms.
    /// Refuses, changing nothing the caller keeps, on a stale cursor guard or a refused enrollment edit.
    fn apply(&mut self, reactions: &ReactionDecision, target: DueTarget, ended: &mut Vec<RowDeadlineDue>, armed: &mut Vec<RowDeadlineDue>) -> Result<()> {
        let due = |row: &RowAddress, slot: Armed| RowDeadlineDue {
            target, table: row.table.clone(), row_key: row.row_key.clone(), role: REACTION_PURPOSE.to_owned(),
            at_micros: slot.at_micros, event_id: slot.event_id,
        };
        for edit in reactions.enrollments() {
            match edit {
                EnrollmentEdit::Enroll { principal, interest } => match self.enrollments.get(&interest.id) {
                    Some(prior) if prior.principal != *principal => return Err(Anomaly::from_code(
                        Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "The authenticated principal does not own the reaction interest")),
                    Some(prior) if prior.interest != *interest => return Err(stale_reaction("The reaction interest id is already bound to another selection")),
                    Some(_) => {}
                    None => { self.enrollments.insert(interest.id, ReactionEnrollment::new(*principal, interest.clone(), reactions.version())); }
                },
                EnrollmentEdit::Repartition { principal, id, expected_generation, lane_count } => {
                    let entry = self.enrollments.get_mut(id).ok_or_else(|| stale_reaction("The reaction enrollment is absent"))?;
                    entry.repartition(*principal, *expected_generation, *lane_count, reactions.version())?;
                }
                EnrollmentEdit::Withdraw { principal, id, owed } => {
                    let Some(prior) = self.enrollments.get(id) else { continue };
                    if prior.principal != *principal {
                        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
                            "The authenticated principal does not own the reaction interest"));
                    }
                    let withdrawn: Vec<RowAddress> = self.slots.keys()
                        .filter(|row| ReactionAddress::parts(&row.row_key).is_some_and(|(_, interest)| interest == *id)).cloned().collect();
                    owed.admit(!withdrawn.is_empty())?;
                    self.enrollments.remove(id);
                    for row in withdrawn {
                        if let Some(slot) = self.slots.remove(&row).and_then(|slots| slots.get(REACTION_PURPOSE)) {
                            ended.push(due(&row, slot.schedule()));
                        }
                    }
                }
            }
        }
        for (address, edit) in reactions.slots() {
            let row = address.row();
            let slots = self.slots.entry(row.clone()).or_default();
            let before = slots.get(REACTION_PURPOSE);
            edit.apply(reactions.version(), slots)?;
            let after = slots.get(REACTION_PURPOSE);
            if slots.is_empty() { self.slots.remove(row); }
            if before != after {
                if let Some(before) = before { ended.push(due(row, before.schedule())); }
                if let Some(Slot::Armed(next)) = after { armed.push(due(row, next)); }
            }
        }
        Ok(())
    }
}

impl MemoryDeadlines {
    /// Settles the edits of one append's frames in order, all or none (SHARD-v2 R73): a frame whose reaction projection
    /// refuses (a stale cursor guard) refuses the whole append before anything of it commits, as the custody root's
    /// reservation does. Answers the slots the edits ended, in frame order.
    pub fn settle_all(&self, edits: &[DeadlineEdits]) -> Result<Vec<RowDeadlineDue>> {
        let mut reactions = self.reactions.lock().unwrap_or_else(|error| error.into_inner());
        let mut staged = reactions.clone();
        let mut ended = Vec::new();
        let mut armed = Vec::new();
        let mut checkpoints = Vec::new();
        for edit in edits {
            if let Some(decision) = &edit.reactions {
                let before = staged.clone();
                staged.apply(decision, edit.target, &mut ended, &mut armed)?;
                if staged != before { checkpoints.push((decision.version(), staged.clone())); }
            }
        }
        *reactions = staged;
        drop(reactions);
        self.checkpoints.lock().unwrap_or_else(|error| error.into_inner()).extend(checkpoints);
        for edit in edits {
            ended.extend(self.settle(edit));
        }
        Ok(ended)
    }

    /// Observes `erased` in this database's custody as [`ErasedReactions::stage`] does over a Logkeeper database's custody root
    /// (SHARD-v2 R73), answering the wakes it arms. An erase observed again changes nothing.
    pub fn observe_erased(&self, erased: &ErasedReactions, keys: &rtdb_keys::lineage::LineageKeys, target: DueTarget) -> Result<Vec<RowDeadlineDue>> {
        let mut reactions = self.reactions.lock().unwrap_or_else(|error| error.into_inner());
        let enrollments: Vec<ReactionEnrollment> = reactions.enrollments.values().cloned().collect();
        let Some(decision) = erased.decision(&enrollments, keys)? else { return Ok(Vec::new()) };
        let mut staged = reactions.clone();
        let (mut ended, mut armed) = (Vec::new(), Vec::new());
        staged.apply(&decision, target, &mut ended, &mut armed)?;
        *reactions = staged;
        Ok(armed)
    }

    /// The reaction custody slots this database holds now, by custody address (SHARD-v2 R73).
    pub fn reaction_slots(&self) -> BTreeMap<RowAddress, Slots> {
        self.reactions.lock().unwrap_or_else(|error| error.into_inner()).slots.clone()
    }

    /// The enrollments this database's custody holds now (SHARD-v2 R73).
    pub fn reaction_enrollments(&self) -> Vec<ReactionEnrollment> {
        self.reactions.lock().unwrap_or_else(|error| error.into_inner()).enrollments.values().cloned().collect()
    }

    /// The event of the pending firing this database's custody slot of the cursor of `interest` at `place` holds now
    /// (SHARD-v2 R73), `None` where it holds none.
    pub fn custody_firing(&self, interest: Uuid, place: &[u8]) -> Option<Uuid> {
        let reactions = self.reactions.lock().unwrap_or_else(|error| error.into_inner());
        let enrollments: Vec<ReactionEnrollment> = reactions.enrollments.values().cloned().collect();
        let address = cursor_address(&enrollments, interest, place)?;
        reactions.slots.get(address.row()).and_then(pending_firing)
    }

    /// Fires the custody slot at `row` armed under `event`, at `witnessed_micros`, as the pool's fire publishes it over a
    /// Logkeeper database's index: what the memory logs of tests and the simulator fire through.
    pub fn fire_reaction(&self, row: &RowAddress, event: Uuid, witnessed_micros: i64) -> Option<rtdb_history::row_deadline::FiredPending> {
        let mut reactions = self.reactions.lock().unwrap_or_else(|error| error.into_inner());
        reactions.slots.get_mut(row)?.fire(REACTION_PURPOSE, event, witnessed_micros)
    }

    /// Rewinds reaction enrollments and slots to the exact checkpoint through `cut`.
    /// A fire above `cap` re-arms under the marker's event identity, once per marker.
    /// Returns the rearmed wakes for `target`.
    pub fn restore_reactions(&self, cut: Version, cap: Timestamp, marker: Version, target: DueTarget) -> Vec<RowDeadlineDue> {
        let mut checkpoints = self.checkpoints.lock().unwrap_or_else(|error| error.into_inner());
        if checkpoints.last_key_value().is_none_or(|(latest, _)| *latest >= marker) { return Vec::new(); }
        let historical = checkpoints.range(..=cut).next_back().map(|(_, at_cut)| at_cut.clone()).unwrap_or_default();
        let mut reactions = self.reactions.lock().unwrap_or_else(|error| error.into_inner());
        let mut restored = MemoryReactions { enrollments: historical.enrollments.clone(), slots: BTreeMap::new() };
        let mut rearmed = Vec::new();
        for (row, archived) in &historical.slots {
            let current = reactions.slots.get(row).cloned().unwrap_or_default();
            let state = archived.rewind_reaction(Some(&current), cap, marker.0, cut.0);
            if state.is_empty() { continue; }
            if state != current
                && let Some(Slot::Armed(armed)) = state.get(REACTION_PURPOSE)
            {
                rearmed.push(RowDeadlineDue {
                    target, table: row.table.clone(), row_key: row.row_key.clone(), role: REACTION_PURPOSE.to_owned(),
                    at_micros: armed.at_micros, event_id: armed.event_id,
                });
            }
            restored.slots.insert(row.clone(), state);
        }
        *reactions = restored.clone();
        checkpoints.insert(marker, restored);
        rearmed
    }

    /// Adopts a giver's enrollments beside this database's own, as a handoff carries them (SHARD-v2 R73): an identical
    /// enrollment is kept as it stands.
    pub fn adopt_enrollments(&self, enrollments: Vec<ReactionEnrollment>) {
        let mut reactions = self.reactions.lock().unwrap_or_else(|error| error.into_inner());
        for entry in enrollments {
            reactions.enrollments.entry(entry.interest.id).or_insert(entry);
        }
    }

    /// Settles `edits` and answers the slots its removals ended, in row and role order.
    pub fn settle(&self, edits: &DeadlineEdits) -> Vec<RowDeadlineDue> {
        let mut slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        let mut ended = Vec::new();
        slots.retain(|(table, row_key, role), armed| {
            let removed = edits.removals.removes(&RowAddress { table: table.clone(), row_key: row_key.clone() });
            if removed {
                ended.push(RowDeadlineDue {
                    target: DueTarget::Unsharded,
                    table: table.clone(), row_key: row_key.clone(), role: role.clone(),
                    at_micros: armed.at_micros, event_id: armed.event_id,
                });
            }
            !removed
        });
        for (edit, receipt) in &edits.edits {
            let key = (edit.address.key.table.clone(), edit.address.key.bytes.to_vec(), edit.address.role.clone());
            match receipt.armed {
                Some(armed) => { slots.insert(key, armed); }
                None => { slots.remove(&key); }
            }
        }
        edits.automatic.apply_to(&mut self.expiries.lock().unwrap_or_else(|error| error.into_inner()));
        ended
    }

    /// Publishes `edits` in order, as a head CAS publishes them over an index (SHARD-v2 R69).
    pub fn stage_automatic(&self, edits: &[AutomaticExpiryEdits]) {
        let mut held = self.expiries.lock().unwrap_or_else(|error| error.into_inner());
        for edit in edits {
            edit.apply_to(&mut held);
        }
    }

    /// The automatic expiries of the rows `holds` names, as a handoff of those cells carries them (SHARD-v2 R69).
    pub fn moved_expiries(&self, holds: &dyn Fn(&ExpiryDeadline) -> bool) -> std::collections::BTreeSet<ExpiryDeadline> {
        self.expiries.lock().unwrap_or_else(|error| error.into_inner()).iter().filter(|deadline| holds(deadline)).cloned().collect()
    }

    /// The first `limit` automatic expiries due at or before `through`, in time order, as the owner's time index pages them.
    pub fn fired_expiries(&self, through: i64, limit: std::num::NonZeroUsize, after: Option<&ExpiryDeadline>) -> Vec<ExpiryDeadline> {
        let after = after.map(ExpiryDeadline::time_key);
        let mut due: Vec<ExpiryDeadline> = self.expiries.lock().unwrap_or_else(|error| error.into_inner())
            .iter().filter(|deadline| deadline.at_micros <= through
                && after.as_ref().is_none_or(|key| deadline.time_key() > *key)).cloned().collect();
        due.sort_by_cached_key(ExpiryDeadline::time_key);
        due.truncate(limit.get());
        due
    }

    /// The earliest automatic expiry held, due or not.
    pub fn next_expiry(&self) -> Option<i64> {
        self.expiries.lock().unwrap_or_else(|error| error.into_inner()).iter().map(|deadline| deadline.at_micros).min()
    }

    /// The slots of the rows `holds` names, as a handoff of those places carries them (SHARD-v2 R12).
    pub fn moved(&self, holds: &dyn Fn(&RowAddress) -> bool) -> BTreeMap<RowAddress, rtdb_history::row_deadline::Slots> {
        let slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        let mut carried = BTreeMap::<RowAddress, rtdb_history::row_deadline::Slots>::new();
        for ((table, row_key, role), armed) in slots.iter() {
            let row = RowAddress { table: table.clone(), row_key: row_key.clone() };
            if !holds(&row) { continue; }
            // A slot armed before holds a valid role and time, so its edit is never refused.
            let _ = carried.entry(row).or_default().edit(role, rtdb_history::row_deadline::Edit::Set { at_micros: armed.at_micros }, || armed.event_id);
        }
        carried
    }

    /// Makes the slots of the rows `holds` names exactly `incoming`: the receiver's state for the moved places equals the
    /// giver's (SHARD-v1 V8), and asked again it changes nothing.
    pub fn adopt(&self, holds: &dyn Fn(&RowAddress) -> bool, incoming: BTreeMap<RowAddress, rtdb_history::row_deadline::Slots>) {
        let mut slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        slots.retain(|(table, row_key, _), _| !holds(&RowAddress { table: table.clone(), row_key: row_key.clone() }));
        for (row, held) in incoming {
            for (role, armed) in held.armed() {
                slots.insert((row.table.clone(), row.row_key.clone(), role.to_owned()), Armed { at_micros: armed.at_micros, event_id: armed.event_id });
            }
        }
    }

    /// The slots armed now, in row and role order.
    pub fn armed(&self) -> Vec<RowDeadlineDue> {
        self.slots.lock().unwrap_or_else(|error| error.into_inner()).iter().map(|((table, row_key, role), armed)| RowDeadlineDue {
            target: DueTarget::Unsharded,
            table: table.clone(), row_key: row_key.clone(), role: role.clone(), at_micros: armed.at_micros, event_id: armed.event_id,
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::Record as KeeperRecord;
    use rtdb_log::segment_log::SegmentLogError;
    use rtdb_value::id::TableRef;

    fn edits() -> DeadlineEdits {
        DeadlineEdits::transaction(RowRemovals::default(), Vec::new())
    }

    #[test]
    fn a_memory_reaction_restores_its_exact_checkpoint_once_per_marker() {
        let deadlines = MemoryDeadlines::default();
        let table = rtdb_typed::model::TableName::new("app", "jobs").unwrap();
        let interest = rtdb_typed::submit::reaction::ReactionInterest::new(Uuid::from_u128(73), table.clone(), None, None).unwrap();
        let row = ReactionAddress::new(table.table_ref(), b"p", interest.id).unwrap().row().clone();
        let enrollment = ReactionEnrollment::new([1; 32], interest, Version(2));
        let event = Uuid::from_u128(74);
        let mut woken = Slots::default();
        woken.observe_reaction(3, || event).unwrap();
        let at_cut = MemoryReactions {
            enrollments: BTreeMap::from([(enrollment.interest.id, enrollment.clone())]),
            slots: BTreeMap::from([(row.clone(), woken)]),
        };
        deadlines.checkpoints.lock().unwrap().insert(Version(3), at_cut);
        // Above the cut the cursor covered the wake and the enrollment was withdrawn.
        deadlines.checkpoints.lock().unwrap().insert(Version(7), MemoryReactions::default());

        let rearmed = deadlines.restore_reactions(Version(4), Timestamp(10), Version(9), DueTarget::Unsharded);

        let rekeyed = rtdb_history::row_deadline::restored_deadline_event_id(event, 9, 4);
        assert_eq!(rearmed.iter().map(|due| (due.event_id, due.target)).collect::<Vec<_>>(), vec![(rekeyed, DueTarget::Unsharded)]);
        assert_eq!(deadlines.reaction_enrollments(), vec![enrollment], "the enrollment and its stock are the checkpoint's");
        assert!(matches!(deadlines.reaction_slots()[&row].get(REACTION_PURPOSE), Some(Slot::Armed(armed)) if armed.event_id == rekeyed));
        let restored = deadlines.reaction_slots();
        assert!(deadlines.restore_reactions(Version(4), Timestamp(10), Version(9), DueTarget::Unsharded).is_empty());
        assert_eq!(deadlines.reaction_slots(), restored, "a restore is done once per marker");
    }

    #[test]
    fn an_owner_s_staged_delta_settles_with_its_frame_and_a_published_edit_changes_only_the_deadlines_it_names() {
        let deadlines = MemoryDeadlines::default();
        let row = |key: &[u8]| RowAddress { table: TableRef::new("app", "jobs"), row_key: key.to_vec() };
        let early = ExpiryDeadline::row(row(b"a"), 5);
        let late = ExpiryDeadline::row(row(b"b"), 9);
        let staged = AutomaticExpiryEdits::staged(BTreeMap::from([(early.clone(), true), (late.clone(), true)]), 0);
        assert_eq!(staged.earliest_armed(), Some(5));
        deadlines.settle(&DeadlineEdits { automatic: staged, ..edits() });
        assert_eq!(deadlines.next_expiry(), Some(5));
        assert_eq!(deadlines.fired_expiries(5, std::num::NonZeroUsize::MIN, None), vec![early.clone()]);
        assert!(deadlines.fired_expiries(4, std::num::NonZeroUsize::MIN, None).is_empty());

        deadlines.stage_automatic(&[AutomaticExpiryEdits::retiring([early.clone()])]);
        assert_eq!(deadlines.fired_expiries(i64::MAX, std::num::NonZeroUsize::new(4).unwrap(), None), vec![late.clone()]);
        assert_eq!(deadlines.moved_expiries(&|entry| entry.row.row_key == b"b"), BTreeSet::from([late.clone()]));
        deadlines.stage_automatic(&[AutomaticExpiryEdits::adopting([early.clone()]), AutomaticExpiryEdits::adopting([early.clone()])]);
        assert_eq!(deadlines.next_expiry(), Some(5), "an adoption repeated adds nothing more");
        deadlines.stage_automatic(&[AutomaticExpiryEdits::dropping(BTreeSet::from([late.row.table.clone()]))]);
        assert_eq!(deadlines.next_expiry(), None);
    }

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

        let memory = MemoryDeadlines::default();
        memory.settle_all(std::slice::from_ref(&enrolled)).unwrap();
        let slots = memory.reaction_slots();
        assert!(memory.settle_all(&[withdraw(3, OwedWork::Refuse)]).unwrap_err().is(&Kind::Conflict(ConflictKind::Conflict)));
        assert_eq!((memory.reaction_enrollments().len(), memory.reaction_slots()), (1, slots));
        assert_eq!(memory.settle_all(&[withdraw(3, OwedWork::GiveUp)]).unwrap().len(), 1);
        assert!(memory.reaction_enrollments().is_empty());
        memory.settle_all(&[{
            let mut quiet = ReactionDecision::new(Version(4));
            quiet.edit_enrollment(EnrollmentEdit::Enroll {
                principal, interest: rtdb_typed::submit::reaction::ReactionInterest::new(id, table, None, None).unwrap(),
            });
            DeadlineEdits::with_reactions(None, quiet).unwrap()
        }]).unwrap();
        memory.settle_all(&[withdraw(5, OwedWork::Refuse)]).unwrap();
        assert!(memory.reaction_enrollments().is_empty(), "nothing is owed");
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

    /// SHARD-v2 R73 over §5.1 K6 and R52: rows an erase ends without a row effect naming them (a scoped erase's closure, an
    /// inherited family mask) wake every interest whose selection holds one, at the erase's version, in the owner's custody;
    /// an interest of another place or table, or one enrolled at or above the erase, is not woken. Observed again it arms no
    /// second wake.
    #[test]
    fn rows_an_erase_ends_without_a_row_effect_wake_the_interests_whose_selection_holds_them() {
        use rtdb_fold_persisted::head::ErasedRow;
        use rtdb_value::place::{Selector, row_key};
        let jobs = rtdb_typed::model::TableName::new("app", "jobs").unwrap();
        let other = rtdb_typed::model::TableName::new("app", "other").unwrap();
        let enroll = |id: u128, table: &rtdb_typed::model::TableName, members: Option<Selector>, at: u64| ReactionEnrollment::new(
            [1; 32], rtdb_typed::submit::reaction::ReactionInterest::new(Uuid::from_u128(id), table.clone(), members, None).unwrap(),
            Version(at),
        );
        let place_a = enroll(1, &jobs, Some(Selector::Family(b"a".to_vec())), 2);
        let place_b = enroll(2, &jobs, Some(Selector::Family(b"b".to_vec())), 2);
        let other_table = enroll(3, &other, None, 2);
        let late = enroll(4, &jobs, None, 9);
        let deadlines = MemoryDeadlines::default();
        deadlines.adopt_enrollments(vec![place_a.clone(), place_b.clone(), other_table.clone(), late.clone()]);
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[5; 32]).unwrap();
        // Guessed fixture: a row of `jobs` at the member place `a\0one`, which no effect of the erase's frame names.
        let erased = ErasedReactions::new(Version(9), vec![ErasedRow { table: jobs.table_ref(), key: row_key(b"a\0one", b"r1") }]);
        assert!(!erased.is_empty());
        assert_eq!(erased.at(), Version(9));

        let armed = deadlines.observe_erased(&erased, &keys, DueTarget::Unsharded).unwrap();
        let woken = ReactionAddress::new(jobs.table_ref(), b"a\0one", place_a.interest.id).unwrap();
        assert_eq!(armed.len(), 1, "one wake, for the one interest whose selection holds the erased row");
        assert_eq!(armed[0].row_key, woken.row().row_key);
        assert_eq!(armed[0].target, DueTarget::Unsharded);
        let slots = deadlines.reaction_slots();
        assert!(slots[woken.row()].get(REACTION_PURPOSE).is_some(), "the custody slot holds the erase's wake");
        assert!(slots.keys().all(|row| ReactionAddress::parts(&row.row_key).is_some_and(|(_, id)| id == place_a.interest.id)),
            "another place's, another table's and a later enrollment's interests observe nothing");

        let again = deadlines.observe_erased(&erased, &keys, DueTarget::Unsharded).unwrap();
        assert!(again.is_empty(), "an erase observed again (a replay, a successor) arms no second wake");
        assert_eq!(deadlines.reaction_slots(), slots);
        assert!(ErasedReactions::new(Version(9), Vec::new()).decision(&[place_a], &keys).unwrap().is_none(), "no row, no decision");
    }

    /// SHARD-v2 R73: the in-memory owner append refuses a stale cursor guard before any of it commits, as the custody root's
    /// reservation does: the frames before it in the same append change nothing either.
    #[test]
    fn the_in_memory_owner_append_refuses_a_stale_cursor_before_committing() {
        let deadlines = MemoryDeadlines::default();
        let address = ReactionAddress::new(TableRef::new("app", "jobs"), b"place", Uuid::from_u128(3)).unwrap();
        let mut first = ReactionDecision::new(Version(10));
        first.observe(address.clone());
        deadlines.settle_all(&[DeadlineEdits::with_reactions(None, first).unwrap()]).unwrap();
        let before = deadlines.reaction_slots();
        assert!(matches!(before[address.row()].get(REACTION_PURPOSE), Some(Slot::Armed(_))));

        let other = ReactionAddress::new(TableRef::new("app", "jobs"), b"other", Uuid::from_u128(3)).unwrap();
        let mut earlier = ReactionDecision::new(Version(11));
        earlier.observe(other.clone());
        let mut stale = ReactionDecision::new(Version(12));
        stale.consume(address.clone(), Uuid::from_u128(0xdead), Version(10)).unwrap();
        let refused = deadlines.settle_all(&[
            DeadlineEdits::with_reactions(None, earlier).unwrap(), DeadlineEdits::with_reactions(None, stale).unwrap(),
        ]);
        assert!(refused.is_err(), "an armed wake holds no firing to consume");
        assert_eq!(deadlines.reaction_slots(), before, "nothing of the refused append committed");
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
