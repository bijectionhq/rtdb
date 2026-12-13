pub mod reactions;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use logkeeper_contract::{Head, Lsn, Record as KeeperRecord, Refusal, SegmentId, Versioned, WriteError};
use rtdb_fold_persisted::row_deadlines::{DeadlineTransition, ExpiryDeadline, RowDeadlineIndex, RowRemovals, enrollments::ReactionEnrollment};
use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress};
use rtdb_budget::memory::MemoryBudget;
use {
    rtdb_log::{DatabaseLog, append_capacity::AppendKind, deadline::{RowDeadlineAppend, RowDeadlineHead, RowDeadlineRoots}, segment_log::{AppendFailure, SeatedLog, SegmentLogError, append_group_ranges}},
    rtdb_history::row_deadline::{Armed, Covered, Slot, Slots, Refusal as SlotRefusal},
};
use rtdb_store::register::{Db, Pool, RegisterStore};
use crate::due::{DueReporter, DueTarget, RowDeadlineDue};
use {
    rtdb_typed::{judge::BatchOutcome, submit::{Mutation, RowDeadlineEdit, RowDeadlineEdited}},
    rtdb_tx::{adapter::SubmitFrame, transact::TransactionRecord},
};
use rtdb_typed::{changes::{KeySelector, WriterChangeCursor, lanes::{Lane, LaneCommit, LaneGuard}}, submit::reaction::{EnrollmentEdit, ReactionAddress, ReactionDecision, ReactionFiring, ReactionLaneLookup, ReactionMutation, ReactionRegistry}};
use rtdb_value::{coord::Version, error::{Anomaly, ConflictKind, ForbiddenKind, Kind, Result}, hash::Digest, id::{Iid, TableRef}, timestamp::Timestamp};
use uuid::Uuid;

use super::{Append, AttemptError, Authority, WriterCore};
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
    /// The owner's own decision of a shard frame (SHARD-v2 R73 at N > 1), projected into its reactions against the custody
    /// root the append stages over, at the frame's exact record offset.
    owner: Option<OwnerProjection>,
    rewind: Option<ReactionRewind>,
    lanes: Vec<OwnerLaneEdit>,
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
    fn from_append(write: &Append, restore: u64, reactions: Option<&OwnerReactions>, has_index: bool, facts: &dyn rtdb_format::log_record::RecordFacts) -> Result<Option<Self>> {
        let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&write.entry.sections, facts)? else {
            let rewind = if has_index {
                write.entry.sections.decode_section::<rtdb_history::lineage::Restored>()?.map(|restore| ReactionRewind {
                    at: write.version, position: restore.position, cap: Timestamp(restore.cap),
                })
            } else {
                None
            };
            return Ok((rewind.is_some() || !write.head_removals.is_empty()).then(|| Self {
                removals: write.head_removals.clone(), transition: DeadlineTransition::LineageMask, rewind,
                ..Self::transaction(RowRemovals::default(), Vec::new())
            }));
        };
        let mut application = Self::of_transaction(&tx)?;
        if let Some(owner) = reactions {
            let decision = owner.decide(&tx, write.reaction_edits)?;
            let registry = decision.registry().unwrap_or(&owner.registry);
            let keyed = KeyedObservations::of(registry.enrollments(), decision.version(), &tx, owner.head.snapshot().lineage_keys());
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
        let automatic = AutomaticExpiryEdits::of_transaction(&tx, write.automatic_expiries.clone(), restore)?;
        if automatic.is_empty() { return Ok(application); }
        Ok(Some(Self {
            automatic,
            ..application.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()))
        }))
    }

    fn transaction(removals: RowRemovals, edits: Vec<(RowDeadlineEdit, RowDeadlineEdited)>) -> Self {
        Self {
            removals, edits, transition: DeadlineTransition::Transaction, automatic: AutomaticExpiryEdits::default(), reactions: None,
            owner: None, rewind: None, lanes: Vec::new(), keyed: None, target: DueTarget::Unsharded,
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

    /// These edits as `shard`'s frame decided them: the deadlines they arm name it as their hint (SHARD-v2 R4).
    pub fn by_shard(self, shard: rtdb_format::log_record::shard::ShardId) -> Self {
        Self { target: DueTarget::Shard(shard), ..self }
    }

    /// The edits a shard's frame decides (SHARD-v2 R12): its own transaction, or the share of a cross-shard transaction
    /// it carries (a participant's `Copy`, the coordinator's `Xact`), which holds the rows the shard owns alone. A frame
    /// that carries no transaction edits nothing.
    ///
    /// `staged` is the automatic-expiry delta the owner's own staging derived for the frame (SHARD-v2 R69), which travels
    /// beside it in process: it settles under this frame's append, with the frame's dropped tables and swept rows. A frame
    /// the owner did not decide (a copy home mailed it) carries none, and the owner publishes its share's delta when it folds
    /// the share ([`AutomaticExpiryEdits::staged`]).
    pub fn of_frame(
        record: &rtdb_format::log_record::ContinuingRecord, sections: &rtdb_history::Entry, staged: &AutomaticExpiryEdits,
        facts: &dyn rtdb_format::log_record::RecordFacts,
    ) -> Result<Option<Self>> {
        let projection = rtdb_format::log_record::record_projection(record, facts)?;
        let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections, facts)? else { return Ok(None) };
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

    /// [`Self::of_frame`], with the owner's reaction projection of the frame (SHARD-v2 R73 at N > 1): the owner that
    /// appends the frame matches the effects of its own share against the enrollments of its own custody root, and
    /// applies the frame's enrollment edits and cursor advances, in the same append, at the frame's record offset. A
    /// participant's `Copy` covers its custody slots of an advanced cursor, which the coordinator's append guarded; any
    /// other frame is the owner's own decision and guards its cursor advances, refusing a stale one before its append
    /// commits. `keys` locates a row's placement coordinate. A refused, voided or empty share holds no transaction, so it
    /// projects nothing; replay never appends, so nothing replayed projects either.
    /// `staged` is the owner's automatic-expiry delta of the frame, as [`Self::of_frame`] settles it (SHARD-v2 R69).
    /// `guarded` names the cursor advances of the owner's own decision whose pending firing another custody owner's slot
    /// holds, which that owner's held copy consumes: the decision covers its own slot of each instead of guarding it
    /// ([`GuardedElsewhere`]). A copy ignores it.
    pub fn of_owner_frame(
        record: &rtdb_format::log_record::ContinuingRecord, sections: &rtdb_history::Entry, staged: &AutomaticExpiryEdits,
        facts: &dyn rtdb_format::log_record::RecordFacts,
        keys: &rtdb_keys::lineage::LineageKeys, can_arm: bool, guarded: &GuardedElsewhere,
    ) -> Result<Option<Self>> {
        let projection = rtdb_format::log_record::record_projection(record, facts)?;
        let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections, facts)? else { return Ok(None) };
        let custody = match projection {
            rtdb_format::log_record::RecordProjection::Copy(_) => ReactionCustody::Copied,
            _ => ReactionCustody::Decided(guarded.clone()),
        };
        let edits_registry = reaction_mutations(&tx)?.is_some_and(|(_, ops)| ops.iter().any(|edit| {
            matches!(edit, ReactionMutation::Enroll(_) | ReactionMutation::Withdraw(_))
        }));
        let owner = OwnerProjection { tx: tx.clone(), keys: keys.clone(), custody, can_arm, edits_registry };
        Ok(Some(Self {
            owner: Some(owner),
            ..Self::of_frame_transaction(&tx, staged)?.unwrap_or_else(|| Self::transaction(RowRemovals::default(), Vec::new()))
        }))
    }

    /// Whether this frame's owner projection edits the custody root's enrollments (an enrollment or a withdrawal).
    pub fn edits_reaction_registry(&self) -> bool { self.owner.as_ref().is_some_and(|owner| owner.edits_registry) }

    /// Whether this frame's owner projection advances a reaction cursor or edits an enrollment: a frame the owner must
    /// project even where its custody root holds no enrollment.
    pub fn has_reaction_edits(&self) -> bool {
        self.owner.as_ref().is_some_and(|owner| reaction_mutations(&owner.tx).ok().flatten().is_some())
    }

    /// These edits with no owner projection: what an owner whose custody root holds no enrollment appends for a frame
    /// that edits none, which matches nothing. `None` where nothing else is left to settle.
    pub fn without_projection(self) -> Option<Self> {
        let edits = Self { owner: None, ..self };
        (!edits.removals.is_empty() || !edits.edits.is_empty() || !edits.automatic.is_empty() || edits.reactions.is_some()
            || edits.rewind.is_some() || !edits.lanes.is_empty() || edits.keyed.is_some()).then_some(edits)
    }

    fn of_transaction(tx: &rtdb_tx::transact::ResolvedTransact) -> Result<Option<Self>> {
        let removals = tx.row_removals();
        let row_deadlines = match tx.adapter_frame().map(SubmitFrame::decode).transpose()? {
            Some(frame) => match frame.outcome() {
                BatchOutcome::Writes { branch, row_deadlines, .. } if !row_deadlines.is_empty() => Some((*branch, row_deadlines.clone())),
                BatchOutcome::Writes { .. } | BatchOutcome::Refused(_) => None,
            },
            None => None,
        };
        let Some((branch, row_deadlines)) = row_deadlines else {
            return Ok((!removals.is_empty()).then(|| Self::transaction(removals, Vec::new())));
        };
        let request = tx.canonical_request().ok_or_else(invalid_frame)?.decode()?;
        let (_, submit) = request.adapter_submit().ok_or_else(invalid_frame)?;
        let ops = submit.selected_ops(branch).ok_or_else(invalid_frame)?;
        let edits = row_deadlines.iter().map(|receipt| {
            let Some(Mutation::RowDeadline(edit)) = ops.get(receipt.mutation_ordinal as usize) else { return Err(invalid_frame()); };
            Ok((edit.clone(), receipt.clone()))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Some(Self::transaction(removals, edits)))
    }
}

/// Whose decision a shard frame's reactions are projected from (SHARD-v2 R73 at N > 1).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReactionCustody {
    /// The owner's own ordered decision: its own transaction, or the coordinator's own share of its committed `Xact`.
    /// A stale cursor guard, or an advance outside its enrollment, refuses the frame before its append commits. The guard
    /// of an advance is judged by the one custody slot that holds its pending firing: this owner's, unless it is among the
    /// advances [`GuardedElsewhere`] names, whose firing a held participant's slot holds; this owner then covers its own.
    Decided(GuardedElsewhere),
    /// A participant's copy of a committed `Xact`: it must land (SHARD-v2 §4 X4), so a cursor advance covers its own
    /// custody slots without the guard, which the coordinator's append judged.
    Copied,
}

/// One pending firing of a logical reaction cursor: the interest, the member place and the event a custody slot holds fired
/// (SHARD-v2 R73).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CursorFiring {
    pub interest: Uuid,
    pub place: Vec<u8>,
    pub event: Uuid,
}

/// The cursor advances of an owner's own decision whose guard another custody owner judged (SHARD-v2 R73 at N > 1): the
/// coordinator of a reaction `Xact` read, with every participant held at the `Xact`'s version, that a participant's custody
/// slot holds the advance's pending firing, so that participant's copy consumes it ([`Slots::cover_reaction`] of a slot
/// holding the firing is its consumption) and the coordinator covers its own slot. Travels beside the frame in process
/// only, never encoded; empty for every other frame, which keeps the guard where it is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GuardedElsewhere(BTreeSet<CursorFiring>);

impl GuardedElsewhere {
    /// Records that a held participant's custody slot holds `firing`.
    pub fn insert(&mut self, firing: CursorFiring) { self.0.insert(firing); }

    /// Whether a held participant's custody slot holds the firing `event` of the cursor of `interest` at `place`.
    pub fn holds(&self, interest: Uuid, place: &[u8], event: Uuid) -> bool {
        self.0.iter().any(|firing| firing.interest == interest && firing.place == place && firing.event == event)
    }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }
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

/// The owner's own share of a frame, which the append projects into its reactions against the custody root it stages over.
#[derive(Clone)]
struct OwnerProjection {
    tx: rtdb_tx::transact::ResolvedTransact,
    keys: rtdb_keys::lineage::LineageKeys,
    custody: ReactionCustody,
    /// Whether the owner's database reports to a timer sink, which an enrollment's later wakes need.
    can_arm: bool,
    edits_registry: bool,
}

impl OwnerProjection {
    /// The owner's reaction decision for this frame over `enrollments`, the custody root's enrollments at the frame's
    /// record offset; `None` where none is enrolled and the frame edits none.
    fn decision(&self, enrollments: &[ReactionEnrollment]) -> Result<Option<ReactionDecision>> {
        let mutations = reaction_mutations(&self.tx)?;
        if enrollments.is_empty() && mutations.is_none() { return Ok(None); }
        // The frame's own enrollment edits come first, so the interests it observes for are those after them, as the single
        // owner decides (`OwnerReactions::decide`); a durable enrollment observes only changes ordered after it.
        let mut decision = ReactionDecision::new(self.tx.receipt().basis.version());
        let mut interests: BTreeMap<Uuid, (rtdb_typed::submit::reaction::ReactionInterest, Option<Version>)> =
            enrollments.iter().map(|entry| (entry.interest.id, (entry.interest.clone(), Some(entry.enrolled_at)))).collect();
        if let Some((principal, ops)) = mutations {
            let registry: BTreeMap<Uuid, ReactionEnrollment> = enrollments.iter().map(|entry| (entry.interest.id, entry.clone())).collect();
            reaction_edits(&ops, principal, &registry, self.can_arm, &self.custody, &mut decision)?;
            for edit in decision.enrollments() {
                match edit {
                    EnrollmentEdit::Enroll { interest, .. } => { interests.entry(interest.id).or_insert_with(|| (interest.clone(), None)); }
                    EnrollmentEdit::Withdraw { id: withdrawn, .. } => { interests.remove(withdrawn); }
                    EnrollmentEdit::Repartition { .. } => return Err(invalid_frame()),
                }
            }
        }
        ReactionInterests::from_admitted(interests.into_values())?.observe(&self.tx, &self.keys, &mut decision)?;
        Ok(Some(decision))
    }
}

/// The authenticated principal and the reaction mutations of `tx`'s selected branch, `None` where it carries none.
fn reaction_mutations(tx: &rtdb_tx::transact::ResolvedTransact) -> Result<Option<([u8; 32], Vec<ReactionMutation>)>> {
    let Some(frame) = tx.adapter_frame().map(SubmitFrame::decode).transpose()? else { return Ok(None); };
    let BatchOutcome::Writes { branch, .. } = frame.outcome() else { return Ok(None); };
    let request = tx.canonical_request().ok_or_else(invalid_frame)?.decode()?;
    let (principal, submit) = request.adapter_submit().ok_or_else(invalid_frame)?;
    let ops = submit.selected_ops(*branch).ok_or_else(invalid_frame)?;
    let edits: Vec<ReactionMutation> = ops.iter().filter_map(|op| match op {
        Mutation::Reaction(edit) => Some(edit.clone()),
        _ => None,
    }).collect();
    Ok((!edits.is_empty()).then_some((*principal, edits)))
}

/// Applies a submission's reaction mutations to `decision`: enrollment and withdrawal edits of the custody root, and each
/// cursor advance at its custody slot, guarded where the owner decided it, covering where it copies the decision.
fn reaction_edits(
    ops: &[ReactionMutation], principal: [u8; 32], enrollments: &BTreeMap<Uuid, ReactionEnrollment>, can_arm: bool,
    custody: &ReactionCustody, decision: &mut ReactionDecision,
) -> Result<()> {
    let mut registry_edits = BTreeSet::new();
    let mut advances = BTreeSet::new();
    for edit in ops {
        edit.check()?;
        let id = edit.id();
        match edit {
            ReactionMutation::Enroll(interest) => {
                interest.require_ordinary_custody()?;
                if matches!(custody, ReactionCustody::Decided(_)) && !can_arm { return Err(timer_unavailable()); }
                if advances.contains(&id) || !registry_edits.insert(id) {
                    return Err(reaction_edit_refused("The submission edits the same reaction enrollment twice"));
                }
                decision.edit_enrollment(EnrollmentEdit::Enroll { principal, interest: interest.clone() });
            }
            ReactionMutation::Withdraw(id) => {
                if advances.contains(id) || !registry_edits.insert(*id) {
                    return Err(reaction_edit_refused("The submission edits the same reaction enrollment twice"));
                }
                decision.edit_enrollment(EnrollmentEdit::Withdraw { principal, id: *id });
            }
            ReactionMutation::Advance { interest, place, event, through } => {
                if registry_edits.contains(interest) {
                    return Err(reaction_edit_refused("A cursor cannot advance in an edit of its enrollment"));
                }
                advances.insert(*interest);
                match custody {
                    ReactionCustody::Decided(guarded) => {
                        let entry = enrollments.get(interest).ok_or_else(|| stale_reaction("The reaction enrollment is absent"))?;
                        if entry.principal != principal {
                            return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
                                "The authenticated principal does not own the reaction interest"));
                        }
                        if entry.interest.keyed().is_some() {
                            return Err(reaction_edit_refused("A keyed reaction requires a guarded lane advance"));
                        }
                        if *through < entry.enrolled_at || entry.interest.members.as_ref().is_some_and(|filter| !filter.admits(place)) {
                            return Err(reaction_edit_refused("The cursor is outside its reaction enrollment"));
                        }
                        let address = ReactionAddress::new(entry.interest.table.table_ref(), place, *interest).ok_or_else(invalid_frame)?;
                        // SHARD-v2 R73: the guard lies with the one custody slot holding the pending firing. Where a held
                        // participant's slot holds it, its copy consumes it, and this owner's own slot is covered.
                        if guarded.holds(*interest, place, *event) {
                            if *through >= decision.version() {
                                return Err(reaction_edit_refused("The reaction cursor must name a position before its commit"));
                            }
                            decision.cover(address, *through);
                        } else {
                            decision.consume(address, *event, *through)?;
                        }
                    }
                    // The coordinator judged the guard, the principal and the enrollment: a copy covers what its own custody
                    // root holds of the cursor, and an interest its root does not hold has no custody slot here.
                    ReactionCustody::Copied => {
                        let Some(entry) = enrollments.get(interest) else { continue };
                        if entry.interest.keyed().is_some() { continue; }
                        let Some(address) = ReactionAddress::new(entry.interest.table.table_ref(), place, *interest) else { continue };
                        if *through < decision.version() { decision.cover(address, *through); }
                    }
                }
            }
            ReactionMutation::Lane(_) => return Err(keyed_custody_unavailable()),
            ReactionMutation::Repartition { .. } => return edit.require_placed_admission(),
        }
    }
    Ok(())
}

struct ReactionRewind {
    at: Version,
    position: Version,
    cap: Timestamp,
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
        if let Some(request) = tx.canonical_request()
            && let Some(frame) = tx.adapter_frame().map(SubmitFrame::decode).transpose()?
            && matches!(frame.outcome(), BatchOutcome::Writes { .. })
            && let Some((_, submit)) = request.decode()?.adapter_submit()
            && let Some(entries) = submit.sweep_entries()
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
        writes: &mut [Append], objects: Option<&RegisterStore>, restore: u64, reactions: Option<&OwnerReactions>,
        facts: &dyn rtdb_format::log_record::RecordFacts,
    ) -> Result<Option<Self>> {
        let edits = writes.iter().map(|write| DeadlineEdits::from_append(write, restore, reactions, objects.is_some(), facts)).collect::<Result<Vec<_>>>()?;
        if objects.is_none() {
            if edits.iter().flatten().any(|edits| !edits.edits.is_empty() || !edits.automatic.entries.is_empty()
                || edits.reactions.is_some() || edits.keyed.is_some() || !edits.lanes.is_empty())
            {
                return Err(timer_unavailable());
            }
            return Ok(None);
        }
        for (write, edits) in writes.iter_mut().zip(&edits) {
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
    pub(in crate::pipeline) async fn upgrade_reaction_debt(&self, log: &DatabaseLog, authority: AppendAuthority) -> Result<()> {
        let Some(objects) = &self.options().row_deadline_store else { return Ok(()); };
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options().memory, &pool, Db(log.database()));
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
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options().memory, &pool, Db(log.database()));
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
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options().memory, &pool, Db(log.database()));
        index.open_reaction_lane(roots, address, principal, at, guard).await
    }

    pub(super) async fn reaction_lane_for_firing(
        &self, firing: &ReactionFiring, principal: Digest,
    ) -> Result<ReactionLaneLookup<WriterChangeCursor>> {
        let (log, roots, at) = self.keyed_read_head().await?;
        let objects = self.options().row_deadline_store.as_ref().ok_or_else(timer_unavailable)?;
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options().memory, &pool, Db(log.database()));
        index.reaction_lane_for_firing(roots, firing, principal, at).await
    }

    /// Finish old wake conversion at the seated single writer before first Place assigns slots to other custodians.
    pub async fn prepare_placed_reaction_layouts(&self) -> Result<()> {
        let Some(objects) = &self.options().row_deadline_store else { return Ok(()); };
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        let authority = self.authority()?;
        let head = self.head();
        let at = head.cut().basis.version();
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options().memory, &pool, Db(log.database()));
        let limit = std::num::NonZeroUsize::new(32).expect("a reaction page is nonempty");
        let mut moved = 0;
        loop {
            let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
            if observed.writer_epoch != authority.epoch.0 { return Err(rtdb_log::no_writer()); }
            let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed.head).await.map_err(rtdb_log::log_error)?
                else { return Err(rtdb_log::no_writer()); };
            index.require_placed_reaction_layouts(roots, None).await?;
            let mut firings = Vec::new();
            for entry in index.reaction_enrollments(roots).await? {
                firings = index.superseded_reaction_slots(roots, &entry, limit).await?;
                if !firings.is_empty() { break; }
            }
            if firings.is_empty() { return Ok(()); }
            let reporter = self.options().due_reporter.as_ref().ok_or_else(timer_unavailable)?;
            let mut next = roots;
            let mut ended = Vec::new();
            for firing in firings {
                let address = firing.address();
                let table = &address.row().table;
                let (place, _) = ReactionAddress::parts(&address.row().row_key).ok_or_else(invalid_frame)?;
                let place = head.snapshot().lineage_keys().change_place(table, place);
                let Some(converted) = index.stage_reaction_conversion(next, &firing, at, DueTarget::Unsharded, |key, lane| {
                    head.meta.newest_reaction_cursor(table, place, key, lane, at)
                }).await? else { continue; };
                for due in &converted.armed {
                    reporter.arm_row_deadline(log.database(), &RowDeadlineDue::from(due)).await?;
                }
                ended.extend(converted.ended.iter().map(RowDeadlineDue::from));
                next = converted.roots;
            }
            match log.compare_row_deadline_roots(observed.head, next).await {
                Ok(_) => {
                    moved = 0;
                    reporter.row_deadlines_ended(log.database(), &ended).await?;
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) if moved < 7 => moved += 1,
                Err(error) => return Err(rtdb_log::write_error(error)),
            }
        }
    }

    pub(super) async fn lookup_reaction_layout(&self, id: Uuid, principal: [u8; 32]) -> Result<rtdb_tx::transact::LayoutRead> {
        let (log, roots, at) = self.keyed_read_head().await?;
        let objects = self.options().row_deadline_store.as_ref().ok_or_else(timer_unavailable)?;
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options().memory, &pool, Db(log.database()));
        let layout = index.reaction_layout(roots, id, principal).await?;
        if layout.generation > at { return Err(invalid_frame()); }
        let head = self.head();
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
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options().memory, &pool, Db(log.database()));
        if !index.covers_declared_key(roots, table, key, predecessor).await? {
            return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::UnindexedTx).code(),
                "The declared key was not indexed from the requested cursor"));
        }
        Ok(())
    }

    async fn keyed_read_head(&self) -> Result<(&DatabaseLog, RowDeadlineRoots, Version)> {
        self.require_reaction_index()?;
        let authority = self.authority()?;
        let head = self.head();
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

impl Authority {
    pub(super) async fn open_owner_reactions(&mut self) -> Result<()> {
        let Some(head) = self.reaction_head.take() else { return Ok(()); };
        let Some(writer) = self.deadline_writer() else { return Ok(()); };
        let log = &writer.seat.log;
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&observed).await.map_err(rtdb_log::log_error)? else {
            return Err(rtdb_log::no_writer());
        };
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(&writer.objects, &writer.memory, &pool, writer.db);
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

    fn decide(&self, tx: &rtdb_tx::transact::ResolvedTransact, edits: bool) -> Result<ReactionDecision> {
        let frame = if edits { tx.adapter_frame().map(SubmitFrame::decode).transpose()? } else { None };
        let request;
        let selected = match frame.as_ref().map(SubmitFrame::outcome) {
            Some(BatchOutcome::Writes { branch, .. }) => {
                request = tx.canonical_request().ok_or_else(invalid_frame)?.decode()?;
                let (principal, submit) = request.adapter_submit().ok_or_else(invalid_frame)?;
                let ops = submit.selected_ops(*branch).ok_or_else(invalid_frame)?;
                Some((*principal, ops))
            }
            Some(BatchOutcome::Refused(_)) | None => None,
        };
        let decision = self.registry.decide(tx.receipt().basis.version(), selected, |interests, decision| {
            reactions::observe(interests, tx, self.head.snapshot().lineage_keys(), decision)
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
    objects: RegisterStore,
    memory: Arc<MemoryBudget>,
    reporter: Option<Arc<dyn DueReporter>>,
}

impl DeadlineWriter {
    /// The port of a shard's database `db`, over the sink its frames' deadlines settle into (SHARD-v2 R12, R16), reporting
    /// them to the pool under `home` (SHARD-v2 R4).
    pub fn of_shard(
        seat: &SeatedLog, db: Db, home: Db, objects: &RegisterStore, memory: &Arc<MemoryBudget>, reporter: Option<&Arc<dyn DueReporter>>,
    ) -> Self {
        Self { seat: seat.clone(), db, reported: home, objects: objects.clone(), memory: Arc::clone(memory), reporter: reporter.cloned() }
    }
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
        })
    }
}

pub enum DeadlineAppendFailure {
    Unsent(AttemptError),
    Unknown(AttemptError),
}

impl DeadlineAppendFailure {
    /// The failure as the attempt error it carries, whether or not anything was sent.
    pub fn into_attempt(self) -> AttemptError {
        match self {
            Self::Unsent(error) | Self::Unknown(error) => error,
        }
    }

    fn from_write(error: WriteError) -> Self {
        match AppendFailure::of(error) {
            AppendFailure::Definite(error) => Self::Unsent(AttemptError::SegmentLog(error)),
            AppendFailure::Unknown(error) => Self::Unknown(AttemptError::SegmentLog(error)),
        }
    }

    fn after_prefix(self) -> Self {
        match self {
            Self::Unknown(error) => Self::Unknown(error),
            Self::Unsent(AttemptError::BeforeAppend(error) | AttemptError::Local(error)) =>
                Self::Unknown(AttemptError::Local(error)),
            Self::Unsent(AttemptError::SegmentLog(error)) =>
                Self::Unknown(AttemptError::Local(super::super::segment_log_error(error))),
        }
    }
}

impl DeadlineWriter {
    /// Each keeper append is atomic. Settle its roots before preparing the next, so a failed multi-append group
    /// leaves the deadlines of precisely the committed prefix.
    pub async fn append(
        &self, edits: &DeadlineBatch, records: &[(Lsn, KeeperRecord)], kind: AppendKind,
    ) -> std::result::Result<(Lsn, Timestamp), DeadlineAppendFailure> {
        let groups = append_group_ranges(records)
            .map_err(|error| DeadlineAppendFailure::Unsent(AttemptError::SegmentLog(error)))?;
        let mut landed = None;
        for group in groups {
            let frame_edits = &edits.0[group.clone()];
            let frames = &records[group];
            let (at, upper) = self.append_group(frame_edits, frames, kind).await
                .map_err(|error| if landed.is_some() { error.after_prefix() } else { error })?;
            landed = Some((at, upper));
        }
        landed.ok_or_else(|| DeadlineAppendFailure::Unsent(AttemptError::BeforeAppend(invalid_frame())))
    }

    async fn append_group(
        &self, edits: &[Option<DeadlineEdits>], records: &[(Lsn, KeeperRecord)], kind: AppendKind,
    ) -> std::result::Result<(Lsn, Timestamp), DeadlineAppendFailure> {
        let at = records[0].0;
        let expected = records[records.len() - 1].0;
        loop {
            self.seat.writer.ready().await;
            let segment = self.seat.segment().id;
            let reserved = self.reserve(
                edits.iter().flatten(), |roots| RowDeadlineAppend::for_group(records, roots), segment,
            ).await?;
            let packet = records.iter().map(|(_, record)| record.clone()).collect();
            let outcome = match self.seat.writer.send(at, packet, kind) {
                Ok(pending) => pending.await,
                Err(error) => Err(error),
            };
            match outcome {
                Ok(ack) => {
                    self.seat.witnessed.committed(at, ack.end);
                    let upper = ack.stamps.time_floor().map_or(Timestamp::MAX, Timestamp);
                    self.seat.witnessed.witnessed(ack.end, ack.stamps);
                    if ack.end != expected {
                        return Err(DeadlineAppendFailure::Unknown(AttemptError::SegmentLog(SegmentLogError::Unavailable)));
                    }
                    if let Some(reserved) = reserved {
                        reserved.settle().await.map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::Local(error)))?;
                    }
                    return Ok((ack.end, upper));
                }
                Err(error) => {
                    let failure = DeadlineAppendFailure::from_write(error.clone());
                    if matches!(failure, DeadlineAppendFailure::Unsent(_)) {
                        if let Some(reserved) = reserved {
                            reserved.cancel().await?;
                        }
                        match error {
                            WriteError::Definite(Refusal::Busy) => continue,
                            _ => {}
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
        let log = &self.seat.log;
        let db = self.db;
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(&self.objects, &self.memory, &pool, db);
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
            let mut ended = Vec::new();
            for edits in decisions.clone() {
                roots = edits.stage(&index, roots, &mut timers, &mut ended).await.map_err(before_append)?;
            }
            if roots == before { return Ok(None); }
            let conversions = decisions.clone().filter_map(|edits| edits.reactions.as_ref()).flat_map(|reaction| {
                reaction.enrollments().iter().filter_map(|edit| match edit {
                    EnrollmentEdit::Repartition { id, .. } => Some((*id, reaction.version())),
                    _ => None,
                })
            });
            if self.reporter.is_none() && (!timers.is_empty() || conversions.clone().next().is_some()) {
                return Err(before_append(timer_unavailable()));
            }
            let append = bind(roots).ok_or_else(|| before_append(invalid_frame()))?;
            match log.reserve_row_deadline_append(observed, append).await {
                Ok(observed) => {
                    let reserved = ReservedRowDeadlines {
                        log: log.clone(), observed, append, reported: self.reported, ended, reporter: self.reporter.clone(),
                    };
                    if let Some(reporter) = &self.reporter {
                        for (id, generation) in conversions {
                            if let Err(error) = reporter.arm_reaction_conversion(self.reported.0, id, generation).await {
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
        &self, index: &RowDeadlineIndex<'_>, roots: RowDeadlineRoots, timers: &mut Timers, ended: &mut Vec<RowDeadlineDue>,
    ) -> Result<RowDeadlineRoots> {
        let predecessor = roots;
        let mut roots = roots;
        if let Some(rewind) = &self.rewind {
            let (next, rearmed) = index.stage_reaction_rewind(roots, rewind.position, rewind.cap, rewind.at).await?;
            for arm in rtdb_fold_persisted::row_deadlines::armed_timers(&rearmed) {
                let row = RowAddress { table: arm.table.clone(), row_key: arm.row_key.clone() };
                timers.insert((row, arm.role.clone()), RowDeadlineDue::from(&arm));
            }
            roots = next;
        }
        let (mut rows, mut cancelled) = index.removed(roots, &self.removals).await?;
        // The owner's projection reads the enrollments its custody root holds at this frame's record offset: an
        // enrollment an earlier frame of the same append staged is the owner's from that frame on (SHARD-v2 R73).
        let projected = match &self.owner {
            Some(owner) => owner.decision(&index.reaction_enrollments(roots).await?)?,
            None => None,
        };
        let reactions = projected.as_ref().or(self.reactions.as_ref());
        if let Some(reactions) = reactions {
            for edit in reactions.enrollments() {
                match edit {
                    EnrollmentEdit::Enroll { principal, interest } => {
                        roots = index.stage_reaction_enroll(roots, *principal, interest.clone(), reactions.version()).await?;
                    }
                    EnrollmentEdit::Repartition { principal, id, expected_generation, lane_count } => {
                        roots = index.stage_repartition(roots, *principal, *id, *expected_generation, *lane_count, reactions.version()).await?;
                    }
                    EnrollmentEdit::Withdraw { principal, id } => {
                        let (next, withdrawn) = index.stage_reaction_withdraw(roots, *principal, *id).await?;
                        if let Some(withdrawn) = withdrawn {
                            for (address, slot) in index.reaction_slots(roots, &withdrawn).await? {
                                cancelled.extend(slot.armed().map(|(role, armed)| rtdb_fold_persisted::row_deadlines::RowDeadlineTimer {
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
            let slot_edit = edit.slot_edit(receipt).ok_or_else(invalid_frame)?;
            let armed = slots.edit(role, slot_edit, || receipt.armed.expect("an arming edit has an arming receipt").event_id)
                .map_err(|error| refused(receipt.mutation_ordinal, error))?;
            if armed != receipt.armed { return Err(invalid_frame()); }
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
            if let Some(armed) = armed {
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
                let mut armed = edit.apply(reactions.version(), slots)?;
                let timer_key = (row.clone(), REACTION_PURPOSE.to_owned());
                match edit.apply_coverage(slots)? {
                    Covered::Unchanged => {}
                    // A covered armed wake ends at the pool, unless this same staging armed it; a covered firing ends
                    // with its fired entry, which the slot change reports below.
                    Covered::Ended(Slot::Armed(previous)) => {
                        armed = None;
                        if timers.remove(&timer_key).is_none() {
                            ended.push(RowDeadlineDue {
                                target: self.target, table: row.table.clone(), row_key: row.row_key.clone(),
                                role: REACTION_PURPOSE.to_owned(), at_micros: previous.at_micros, event_id: previous.event_id,
                            });
                        }
                    }
                    Covered::Ended(Slot::FiredPending(_)) => armed = None,
                    Covered::Rearmed { armed: next, .. } => armed = Some(next),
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
        for lane in &self.lanes {
            let staged = index.stage_reaction_lane(next, &lane.address, lane.principal,
                lane.commit, lane.at, self.target, |key, current, through| {
                    let through_version = through.version();
                    lane.predecessor.check_not_undone(through_version.0)?;
                    lane.predecessor.check_retained_version(through_version)?;
                    if let Some(receipt) = through.receipt()
                        && !lane.receipts.keyed_row_addresses(
                            &lane.address.row().table, lane.place_digest, current.range(), key,
                            std::ops::Bound::Included((through_version, receipt)), through_version,
                        ).any(|(at, posting)| at == through_version && posting.writer_receipt == receipt)
                    {
                        return Err(reaction_edit_refused("The cursor does not name a retained receipt in this reaction lane"));
                    }
                    Ok(())
                }, |key, successor| {
                    let windows = successor.windows().map(|(range, after)| (range, after.unconsumed()));
                    let newest = lane.receipts.newest_keyed_lane_row_address(&lane.address.row().table, lane.place_digest, key, windows, lane.at);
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
    reporter: Option<Arc<dyn DueReporter>>,
}

impl ReservedRowDeadlines {
    async fn cancel(self) -> std::result::Result<(), DeadlineAppendFailure> {
        self.log.cancel_unwritten_row_deadline_append(self.observed, self.append).await
            .map(|_| ())
            .map_err(|error| DeadlineAppendFailure::Unknown(AttemptError::Local(rtdb_log::write_error(error))))
    }

    /// The pool forgets a fired deadline only after the head confirms that the append ended its pending slot.
    async fn settle(self) -> Result<()> {
        settle(&self.log).await?;
        if let Some(reporter) = self.reporter.filter(|_| !self.ended.is_empty())
            && let Err(error) = reporter.row_deadlines_ended(self.reported.0, &self.ended).await
        {
            tracing::warn!(code = %error.code, database = %self.reported.0,
                "The pool did not forget the fired row deadlines this write ended; its readers forget them");
        }
        Ok(())
    }
}

pub async fn settle(log: &DatabaseLog) -> Result<()> {
    for _ in 0..8 {
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        if matches!(head.value, Head::End { .. }) { return Ok(()); }
        match log.settle_row_deadline_append(head).await {
            Ok(_) | Err(WriteError::Definite(Refusal::Ended { .. })) => return Ok(()),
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

/// The anomaly of a failed settlement attempt, as a shard's log reports it.
pub fn attempt_anomaly(error: AttemptError) -> Anomaly {
    match error {
        AttemptError::BeforeAppend(error) | AttemptError::Local(error) => error,
        AttemptError::SegmentLog(error) => rtdb_log::segment_log::segment_log_error(error),
    }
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
                EnrollmentEdit::Withdraw { principal, id } => {
                    let Some(prior) = self.enrollments.get(id) else { continue };
                    if prior.principal != *principal {
                        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
                            "The authenticated principal does not own the reaction interest"));
                    }
                    self.enrollments.remove(id);
                    let withdrawn: Vec<RowAddress> = self.slots.keys()
                        .filter(|row| ReactionAddress::parts(&row.row_key).is_some_and(|(_, interest)| interest == *id)).cloned().collect();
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
            edit.apply_coverage(slots)?;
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
            let projected = match &edit.owner {
                Some(owner) => owner.decision(&staged.enrollments.values().cloned().collect::<Vec<_>>())?,
                None => None,
            };
            if let Some(decision) = projected.as_ref().or(edit.reactions.as_ref()) {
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

    /// What an exact restore of this custody to `cut` adopts, as the custody root's index answers it
    /// (`RowDeadlineIndex::reaction_restore_basis`, SHARD-v2 R73 at N > 1): `None` where it never held reaction custody.
    pub fn reaction_restore_basis(&self, cut: Version) -> Option<rtdb_fold_persisted::row_deadlines::ReactionBasis> {
        let current = self.reactions.lock().unwrap_or_else(|error| error.into_inner()).clone();
        let checkpoints = self.checkpoints.lock().unwrap_or_else(|error| error.into_inner());
        let latest = checkpoints.last_key_value().map(|(_, newest)| newest);
        if latest.is_none() && current.enrollments.is_empty() { return None; }
        let selected = checkpoints.range(..=cut).next_back();
        let held: BTreeSet<Uuid> = selected.map(|(_, at_cut)| at_cut.enrollments.keys().copied().collect()).unwrap_or_default();
        let later = current.enrollments.values().chain(latest.into_iter().flat_map(|newest| newest.enrollments.values()));
        Some(rtdb_fold_persisted::row_deadlines::ReactionBasis::judge(selected.map(|(at, _)| *at), &held, later, cut))
    }

    /// Rewinds this custody to its exact checkpoint at `cut` under the restore marker `marker` and the cap `cap`, as the
    /// custody root's index stages it (`RowDeadlineIndex::stage_reaction_rewind`, SHARD-v2 R73 at N > 1, R60 §4): the
    /// enrollments and their stock become the checkpoint's, each custody slot the checkpoint's generation at the cap (a wake
    /// whose firing lies above the cap re-armed under the marker's event identity), and nothing of what was decided above the
    /// cut is kept. Done once per marker: run again it changes nothing. Answers the wakes it armed anew, under `target`.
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

    /// Makes the reaction custody slots of the rows `holds` names the reconciliation of `incoming`, the giver's, with this
    /// database's own ([`Slots::reconcile_reaction`]).
    pub fn adopt_reactions(&self, holds: &dyn Fn(&RowAddress) -> bool, incoming: &BTreeMap<RowAddress, Slots>) {
        let mut reactions = self.reactions.lock().unwrap_or_else(|error| error.into_inner());
        for (row, given) in incoming.iter().filter(|(row, _)| holds(row)) {
            let held = reactions.slots.get(row).cloned().unwrap_or_default();
            let (merged, _) = given.reconcile_reaction(&held);
            if merged.is_empty() { reactions.slots.remove(row); } else { reactions.slots.insert(row.clone(), merged); }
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
    use rtdb_value::id::TableRef;
    use rtdb_format::log_record::shard::ShardId;

    fn edits() -> DeadlineEdits {
        DeadlineEdits::transaction(RowRemovals::default(), Vec::new())
    }

    /// SHARD-v2 R73 at N > 1, R60 §4: an owner's in-memory custody restores to its exact checkpoint at the cut, its enrollment and
    /// its wake back, the wake re-keyed under the marker, and nothing decided above the cut kept; run again it changes nothing.
    #[test]
    fn a_memory_custody_restores_its_exact_checkpoint_at_the_cut_once_per_marker() {
        use rtdb_fold_persisted::row_deadlines::ReactionBasis;
        let deadlines = MemoryDeadlines::default();
        assert_eq!(deadlines.reaction_restore_basis(Version(5)), None, "a custody that never reacted has nothing to restore");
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
        assert_eq!(deadlines.reaction_restore_basis(Version(4)), Some(ReactionBasis { checkpoint: Some(Version(3)), unrecorded: false }));

        let rearmed = deadlines.restore_reactions(Version(4), Timestamp(10), Version(9), DueTarget::Shard(ShardId(1)));

        let rekeyed = rtdb_history::row_deadline::restored_deadline_event_id(event, 9, 4);
        assert_eq!(rearmed.iter().map(|due| (due.event_id, due.target)).collect::<Vec<_>>(), vec![(rekeyed, DueTarget::Shard(ShardId(1)))]);
        assert_eq!(deadlines.reaction_enrollments(), vec![enrollment], "the enrollment and its stock are the checkpoint's");
        assert!(matches!(deadlines.reaction_slots()[&row].get(REACTION_PURPOSE), Some(Slot::Armed(armed)) if armed.event_id == rekeyed));
        let restored = deadlines.reaction_slots();
        assert!(deadlines.restore_reactions(Version(4), Timestamp(10), Version(9), DueTarget::Shard(ShardId(1))).is_empty());
        assert_eq!(deadlines.reaction_slots(), restored, "a restore is done once per marker");
    }

    #[test]
    fn the_deadlines_of_a_shard_s_frame_name_that_shard_as_their_hint_and_a_database_of_one_shard_names_none() {
        assert_eq!(edits().target, DueTarget::Unsharded);
        assert_eq!(edits().by_shard(ShardId(2)).target, DueTarget::Shard(ShardId(2)));
        assert_eq!(edits().by_shard(ShardId::HOME).target, DueTarget::Shard(ShardId::HOME));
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
    async fn a_matching_cursor_commit_rearms_through_its_own_write_in_the_deadline_append() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(1)));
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
            .stage(&index, RowDeadlineRoots::default(), &mut timers, &mut ended).await.unwrap();
        assert!(ended.is_empty());
        assert_eq!(timers.len(), 1);
        let first = std::mem::take(&mut timers).into_values().next().unwrap();
        let (roots, _) = index.stage_fire(roots, address.row().clone(), REACTION_PURPOSE, first.event_id, 200).await.unwrap().unwrap();

        let mut cursor = ReactionDecision::new(Version(11));
        cursor.consume(address.clone(), first.event_id, Version(10)).unwrap();
        cursor.observe(address.clone());
        let cursor_frame = DeadlineEdits::with_reactions(None, cursor).unwrap().by_shard(ShardId(2));
        let next = cursor_frame.stage(&index, roots, &mut timers, &mut ended).await.unwrap();
        assert_eq!(ended.len(), 1);
        assert_eq!(ended[0].event_id, first.event_id);
        assert!(next.fired.is_none());
        assert_eq!(timers.len(), 1);
        let second = timers.into_values().next().unwrap();
        assert_ne!(second.event_id, first.event_id);
        assert_eq!(second.at_micros, 0);
        assert_eq!(second.target, DueTarget::Shard(ShardId(2)));
        assert!(matches!(index.slots(next, address.row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::Armed(_))));
        assert!(matches!(index.slots(roots, address.row()).await.unwrap().get(REACTION_PURPOSE), Some(Slot::FiredPending(_))));
    }

    #[tokio::test]
    async fn a_never_placed_lane_reservation_rejects_a_superseded_firing_before_its_revision() {
        use rtdb_typed::{changes::lanes::LaneCount, model::TableName, submit::reaction::ReactionInterest};

        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let pool = Pool::new("pool");
        let index = RowDeadlineIndex::new(&objects, &memory, &pool, Db(Uuid::from_u128(1)));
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
            commit: LaneCommit::CheckFiring { lane: guard, firing: Uuid::from_u128(3) },
        }).unwrap();
        let (mut timers, mut ended) = (Timers::new(), Vec::new());
        let error = lane.stage(&index, roots, &mut timers, &mut ended).await.unwrap_err();
        assert!(error.is(&Kind::Conflict(ConflictKind::LayoutGenerationStale)));
        assert!(timers.is_empty() && ended.is_empty());
    }

    /// SHARD-v2 R73: a logical cursor spanning two owners advances both custody slots under the one guard. The coordinator's own
    /// decision consumes its firing; the participant's copy covers its own slot through the same position, ending the armed
    /// wake the cursor covers. A stale guard refuses the coordinator's staging, so no `Xact` commits and no copy is written.
    #[tokio::test]
    async fn a_cursor_spanning_owners_advances_every_custody_slot_under_one_guard() {
        let objects = RegisterStore::in_memory();
        let memory = MemoryBudget::new(1 << 20);
        let coordinator = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(1)));
        let participant = RowDeadlineIndex::new(&objects, &memory, &Pool::new("pool"), Db(Uuid::from_u128(2)));
        let address = ReactionAddress::new(TableRef::new("app", "jobs"), b"place", Uuid::from_u128(3)).unwrap();
        let (mut timers, mut ended) = (Timers::new(), Vec::new());
        let observe = |at: u64| {
            let mut decision = ReactionDecision::new(Version(at));
            decision.observe(address.clone());
            DeadlineEdits::with_reactions(None, decision).unwrap()
        };
        let guarded = observe(10).stage(&coordinator, RowDeadlineRoots::default(), &mut timers, &mut ended).await.unwrap();
        let fired = std::mem::take(&mut timers).into_values().next().unwrap();
        let (guarded, _) = coordinator.stage_fire(guarded, address.row().clone(), REACTION_PURPOSE, fired.event_id, 200).await.unwrap().unwrap();
        let covered = observe(9).stage(&participant, RowDeadlineRoots::default(), &mut timers, &mut ended).await.unwrap();
        let participant_wake = std::mem::take(&mut timers).into_values().next().unwrap();

        let mut stale = ReactionDecision::new(Version(12));
        stale.consume(address.clone(), Uuid::from_u128(0xdead), Version(10)).unwrap();
        assert!(DeadlineEdits::with_reactions(None, stale).unwrap().stage(&coordinator, guarded, &mut timers, &mut ended).await.is_err(),
            "a stale guard refuses the coordinator's staging before its append");

        let mut consume = ReactionDecision::new(Version(12));
        consume.consume(address.clone(), fired.event_id, Version(10)).unwrap();
        let consumed = DeadlineEdits::with_reactions(None, consume).unwrap().stage(&coordinator, guarded, &mut timers, &mut ended).await.unwrap();
        let mut cover = ReactionDecision::new(Version(12));
        cover.cover(address.clone(), Version(10));
        let copied = DeadlineEdits::with_reactions(None, cover).unwrap().stage(&participant, covered, &mut timers, &mut ended).await.unwrap();
        assert!(coordinator.slots(consumed, address.row()).await.unwrap().is_empty(), "the guarded firing is consumed");
        assert!(participant.slots(copied, address.row()).await.unwrap().is_empty(), "the sibling slot the cursor covers ends");
        assert!(ended.iter().any(|due| due.event_id == participant_wake.event_id), "the covered armed wake ends at the pool");
        assert!(ended.iter().any(|due| due.event_id == fired.event_id), "the consumed firing ends");
        assert!(timers.is_empty(), "no uncovered change re-arms");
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

        let armed = deadlines.observe_erased(&erased, &keys, DueTarget::Shard(ShardId(1))).unwrap();
        let woken = ReactionAddress::new(jobs.table_ref(), b"a\0one", place_a.interest.id).unwrap();
        assert_eq!(armed.len(), 1, "one wake, for the one interest whose selection holds the erased row");
        assert_eq!(armed[0].row_key, woken.row().row_key);
        assert_eq!(armed[0].target, DueTarget::Shard(ShardId(1)));
        let slots = deadlines.reaction_slots();
        assert!(slots[woken.row()].get(REACTION_PURPOSE).is_some(), "the custody slot holds the erase's wake");
        assert!(slots.keys().all(|row| ReactionAddress::parts(&row.row_key).is_some_and(|(_, id)| id == place_a.interest.id)),
            "another place's, another table's and a later enrollment's interests observe nothing");

        let again = deadlines.observe_erased(&erased, &keys, DueTarget::Shard(ShardId(1))).unwrap();
        assert!(again.is_empty(), "an erase observed again (a replay, a successor) arms no second wake");
        assert_eq!(deadlines.reaction_slots(), slots);
        assert!(ErasedReactions::new(Version(9), Vec::new()).decision(&[place_a], &keys).unwrap().is_none(), "no row, no decision");
    }

    /// SHARD-v2 R73: the guard of a cursor advance lies with the one custody slot holding its pending firing. Where a held
    /// participant's slot holds it, the coordinator's own decision covers its own slot instead of guarding it, and the
    /// participant's copy consumes the firing; where none is named elsewhere, the coordinator's guard refuses a firing its
    /// own slot does not hold, as before.
    #[test]
    fn a_cursor_whose_firing_a_held_participant_holds_is_guarded_there_and_covered_by_the_coordinator() {
        let interest = Uuid::from_u128(3);
        let principal = [7; 32];
        let table = rtdb_typed::model::TableName::new("app", "jobs").unwrap();
        let entry = ReactionEnrollment::new(
            principal, rtdb_typed::submit::reaction::ReactionInterest::new(interest, table, None, None).unwrap(), Version(1),
        );
        let enrollments = BTreeMap::from([(interest, entry.clone())]);
        let address = cursor_address(std::slice::from_ref(&entry), interest, b"place").unwrap();
        let observe = |at: u64| {
            let mut decision = ReactionDecision::new(Version(at));
            decision.observe(address.clone());
            DeadlineEdits::with_reactions(None, decision).unwrap()
        };
        let advance = |event: Uuid| [ReactionMutation::Advance { interest, place: b"place".to_vec(), event, through: Version(10) }];
        let decide = |event: Uuid, custody: ReactionCustody| {
            let mut decision = ReactionDecision::new(Version(12));
            reaction_edits(&advance(event), principal, &enrollments, true, &custody, &mut decision).map(|()| DeadlineEdits::with_reactions(None, decision).unwrap())
        };

        let participant = MemoryDeadlines::default();
        participant.adopt_enrollments(vec![entry.clone()]);
        participant.settle_all(&[observe(9)]).unwrap();
        let wake = participant.reaction_slots()[address.row()].get(REACTION_PURPOSE).unwrap().schedule().event_id;
        assert!(participant.fire_reaction(address.row(), wake, 200).is_some());
        assert_eq!(participant.custody_firing(interest, b"place"), Some(wake));

        let coordinator = MemoryDeadlines::default();
        coordinator.adopt_enrollments(vec![entry.clone()]);
        coordinator.settle_all(&[observe(10)]).unwrap();
        assert_eq!(coordinator.custody_firing(interest, b"place"), None, "the coordinator's own slot is armed, not fired");
        let before = coordinator.reaction_slots();
        assert!(coordinator.settle_all(&[decide(wake, ReactionCustody::Decided(GuardedElsewhere::default())).unwrap()]).is_err(),
            "with the guard at the coordinator, a firing its own slot does not hold is stale");
        assert_eq!(coordinator.reaction_slots(), before);

        let mut guarded = GuardedElsewhere::default();
        guarded.insert(CursorFiring { interest, place: b"place".to_vec(), event: wake });
        assert!(guarded.holds(interest, b"place", wake));
        assert!(!guarded.holds(interest, b"place", Uuid::from_u128(0xdead)), "only the firing the participant holds is guarded there");
        coordinator.settle_all(&[decide(wake, ReactionCustody::Decided(guarded)).unwrap()]).unwrap();
        assert!(!coordinator.reaction_slots().contains_key(address.row()), "the coordinator's own wake the cursor covers ends");

        participant.settle_all(&[decide(wake, ReactionCustody::Copied).unwrap()]).unwrap();
        assert!(!participant.reaction_slots().contains_key(address.row()), "the participant's copy consumes the firing it holds");
        assert_eq!(participant.custody_firing(interest, b"place"), None);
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
}
