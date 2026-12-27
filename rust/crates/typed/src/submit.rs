//! The typed adapter submission (`dev/doc/typed-tables.adoc`): predicate guards and typed mutations over typed
//! tables, decided at one ordered predecessor by [`crate::judge::SubmitJudge`].

mod branch;
pub mod columnar;
pub mod decision;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_support;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod edit_time;
mod envelope;
mod ordinal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod erase_only;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod fit;
pub mod global_changes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod guard_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod instant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scope_ceiling;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page;
pub mod wakeup_lane;
mod recorded;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reply_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod sorts;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submit_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;

use row_support::{RestsOn, tells_of_rows};
use guard_order::{Part as GuardPart, part_of};
use scope_ceiling::Unlabelled;
use sorts::{Ask, Sort};
use submit_w29_step::{BindingTables, binding_tables};
pub use branch::Branch;
pub use envelope::{PreparedSubmission, SubmissionPlan, SubmitRecords};
pub use ordinal::SubmissionOrdinals;
pub use columnar::ColumnarSubmitBatch;
pub use erase_only::erases_only;
pub use instant::Instant;
pub use recorded::{ArmEffects, Blinding, Commitments, Part, PartBlinding};
pub use window::HistoryWindow;
pub use crate::judge::judge_step::WindowSide;

use std::borrow::Cow;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use rtdb_history::row_deadline::{Refusal as SlotRefusal, Slots};
use rtdb_index::total::Overflow;
use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange, WitnessEvidence};
use rtdb_value::{counter::count, id::TableRef, retry_identity::RetryIdentity, timestamp::Timestamp, coord::{DatabaseId, Version, LogCut, LogId, SpeculativeGeneration, TimedCut}, error::Result as AnomalyResult, hash::Digest, scope::ScopeFilter};

use rtdb_index::lifecycle::{SectionCoverage, StageLease};
use crate::{bound::BoundKey, filter::{MembershipOperand, Predicate, WitnessSelection}, model::{Defined, Row, TableDef, TableName, Value as TypedValue}, summary_witness::SummaryWitness};
use rtdb_value::place::row_key;
use crate::erase::row_ends::{Ending, VersionName, ends_taken};

/// The published speculative generation and position of a new typed decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Decided {
    pub generation: SpeculativeGeneration,
    pub position: u64,
}

/// Work performed for this attempt, excluded from receipts and the ordered request encoding.
#[derive(Clone, Debug, Default)]
pub struct SubmitWork(Arc<Mutex<SubmitWorkReport>>);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SubmitWorkReport {
    pub receipt_checks: u64,
    pub witness_checks: u64,
    pub guard_checks: u64,
    pub mutation_checks: u64,
}

impl SubmitWork {
    pub fn report(&self) -> SubmitWorkReport { *self.0.lock() }

    pub fn witness_checked(&self) { count(&mut self.0.lock().witness_checks); }

    pub(crate) fn receipt_checked(&self) { count(&mut self.0.lock().receipt_checks); }

    pub(crate) fn guard_checked(&self) { count(&mut self.0.lock().guard_checks); }

    pub(crate) fn mutation_checked(&self) { count(&mut self.0.lock().mutation_checks); }
}

/// A departing writer's handoff: the epoch it departs from, the cut its last batch committed at, and what the successor's
/// seal needs.
///
/// The seal is the cell lifecycle's planned move on the successor node: its seal of the head register at `version`
/// to `Hot{successor}`, which installs head version `version + 1` as the successor's epoch, then
/// opening the writer on the `Won` that seal returns. A seal expecting any other version fails, so no other
/// seal lands between this handoff and that one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdapterHandoff {
    pub epoch: u64,
    pub cut: rtdb_value::coord::TimedCut,
    /// The head register's version this writer's seat stands at: the version the successor's seal expects.
    pub version: u64,
    /// The departing writer's key, the `writer` of the `Hot` head the successor's seal replaces.
    pub last_writer: [u8; 32],
    /// The schemas that the database has admitted, which the successor must read.
    pub schemas: rtdb_history::admission::AdmittedSchemas,
}

/// The grant a granted adapter submission carries to its writer decision: the instant the grant expires, and whether it
/// carries erase rights. A suspended database admits a granted submit only when its operations erase and nothing else
/// and its grant carries erase rights (`rtdb_writer` `granted_kind`); the scope is checked either way.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmitGrant {
    pub expiry: Timestamp,
    pub erases: bool,
}

/// The applied cut and adapter outcome from a submission.
pub struct AdapterReceipt {
    pub basis: rtdb_value::coord::Cut,
    pub system_time: Timestamp,
    pub adapter: Option<Evidence>,
    /// The common guard judged in an unrecorded caller conflict.
    pub reservation_guard: Option<Guard>,
    /// The encoded `rtdb.admission.v1.WriteAdmission` the writer committed with this decision's events, present only
    /// on the reply of the decision that committed them.
    pub admission: Option<Vec<u8>>,
    /// Opens the commitment the decision's frame header signed ([`decision::commitment`]).
    pub decision: Option<decision::Binding>,
    /// Whether an earlier send committed this decision, rather than the turn this receipt answers.
    pub replayed: bool,
}

/// The writer an adapter exchange binds to at admission: the log it appends to and its writer epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdapterWriter {
    pub db_log: LogId,
    pub epoch: u64,
}

/// One row a row deadline names: its table and its `_id`.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Key {
    pub table: TableRef,
    pub bytes: Bytes,
}

impl Key {
    pub(crate) fn typed_table(&self) -> Option<TableName> { TableName::new(&self.table.schema, &self.table.table) }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RowDeadlineAddress {
    pub key: Key,
    pub role: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RowDeadlineEdit {
    pub address: RowDeadlineAddress,
    pub edit: rtdb_history::row_deadline::Edit<i64>,
}

impl RowDeadlineEdit {
    /// Whether it applies only to the event it names, so its refusal compares the event that the row holds.
    fn names_event(&self) -> bool {
        use rtdb_history::row_deadline::Edit;
        match self.edit {
            Edit::Move { .. } | Edit::MoveAtCommit { .. } | Edit::Cancel { .. } => true,
            Edit::Set { .. } | Edit::SetAtCommit { .. } | Edit::SetMinimum { .. } => false,
        }
    }

    /// Previews a selected edit on the slots left after the batch's row removals.
    /// Relative edits use the absolute time from the selected receipt.
    pub fn preview_slots(&self, mut slots: Slots, receipt: &RowDeadlineEdited) -> Result<Slots, DeadlinePreviewError> {
        let edit = self.edit.resolve_relative(|_| receipt.armed.map(|armed| armed.at_micros))
            .ok_or(DeadlinePreviewError::ReceiptMismatch)?;
        let armed = slots.edit(&self.address.role, edit, || {
            // The nil event of a receipt that armed nothing refuses the edit.
            receipt.armed.map_or(uuid::Uuid::nil(), |armed| armed.event_id)
        }).map_err(DeadlinePreviewError::Refused)?;
        if armed != receipt.armed { return Err(DeadlinePreviewError::ReceiptMismatch); }
        Ok(slots)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeadlinePreviewError {
    ReceiptMismatch,
    Refused(SlotRefusal),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RowDeadlineEdited {
    pub mutation_ordinal: u32,
    pub address: RowDeadlineAddress,
    pub armed: Option<rtdb_history::row_deadline::Armed>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimum_arm: Option<DeadlineMinimumArm>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum DeadlineMinimumArm {
    Absolute,
    CommitRelative,
}

/// A row deadline the batch cancelled by removing its row (NoDeadlineOutlivesItsRow): operation `mutation_ordinal` of
/// the selected arm deleted the row, erased its visible version or dropped its table, and the deadline `armed`, armed
/// at the predecessor (fired or not), ended with it. A row the batch removes twice is reported at its first removal.
/// A batch that writes to a row reports as well each deadline of it that had ended before, by the clock alone.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RowDeadlineCancelled {
    pub mutation_ordinal: u32,
    pub address: RowDeadlineAddress,
    pub armed: rtdb_history::row_deadline::Armed,
}

/// A deadline ended by the removal effects of an ordinary or internal transaction.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CancelledDeadline {
    pub address: RowDeadlineAddress,
    pub armed: rtdb_history::row_deadline::Armed,
}

/// One armed row deadline as the predecessor holds it: its row's storage key, its purpose and its schedule.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeldDeadline {
    pub row_key: Vec<u8>,
    pub role: String,
    pub armed: rtdb_history::row_deadline::Armed,
}

/// A guard, judged at the batch's predecessor.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Guard {
    /// No commit in `(since, predecessor]` wrote a version of a row whose before-image or after-image satisfies
    /// `predicate`; an erase, a restore or a schema change of the table after `since` counts as such a write.
    Unchanged { predicate: Predicate, since: u64 },
    /// No row version visible at the predecessor satisfies `predicate`.
    Absent { predicate: Predicate },
    /// An authenticated dependency of an earlier index-served read: an encoded
    /// [`GuardToken`](rtdb_index::guard_token::GuardToken), exactly as the read answered it.
    Witnessed { sealed: Vec<u8> },
    /// An authenticated earlier answer, compared only when its dependency may have changed. `sealed` is an
    /// encoded [`GuardToken`](rtdb_index::guard_token::GuardToken) too.
    Answer { sealed: Vec<u8>, recipe: Vec<u8> },
    Global { record: GlobalRef, generation: Version },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum GlobalRef {
    Definition(TableName),
    Named(Vec<u8>),
}

/// Generation observations together with the cut and incarnation they describe.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GlobalGenerationsAt {
    pub cut: TimedCut,
    pub incarnation: crate::fence::FenceIncarnation,
    pub entries: Vec<(GlobalRef, Option<Version>)>,
}

impl Guard {
    pub fn predicate(&self) -> Option<&Predicate> {
        match self {
            Self::Unchanged { predicate, .. } | Self::Absent { predicate } => Some(predicate),
            Self::Witnessed { .. } | Self::Answer { .. } | Self::Global { .. } => None,
        }
    }

    pub fn resolve_literal_union(&mut self) {
        match self {
            Self::Unchanged { predicate, .. } | Self::Absent { predicate } => {
                if let Some(resolved) = predicate.literal_union() { *predicate = resolved; }
            }
            Self::Witnessed { .. } | Self::Answer { .. } | Self::Global { .. } => {}
        }
    }

    pub fn indexed_basis(&self) -> Option<(&Predicate, Option<Version>)> {
        match self {
            Self::Absent { predicate } if predicate.has_membership() => Some((predicate, None)),
            Self::Unchanged { predicate, since } if predicate.has_membership() => Some((predicate, Some(Version(*since)))),
            _ => None,
        }
    }
}

/// A guard's destinations at its admitted basis and the registry dependency that selected them.
pub struct IndexedGuardBasis {
    pub data: Option<Predicate>,
    pub registry: WitnessEvidence<WitnessSelection, SummaryWitness>,
}

impl IndexedGuardBasis {
    /// The caller supplies admitted registry entries from the same cut, including the table's own visibility and mask.
    pub fn capture(
        predicate: &Predicate, cut: TimedCut, incarnation: u64, scope: &ScopeFilter,
        mut members: impl FnMut(&[u8], MembershipOperand<'_>) -> AnomalyResult<(BTreeSet<Vec<u8>>, MembershipRange)>,
    ) -> AnomalyResult<Self> {
        let mut places: BTreeSet<_> = predicate.exact_destinations().cloned().collect();
        let mut footprint = DerivedFootprint::place_selection();
        for (family, operand) in predicate.memberships() {
            let (selected, dependency) = members(family, operand)?;
            places.extend(selected);
            footprint = footprint.with_membership(dependency);
        }
        let registry = WitnessEvidence::new(cut, incarnation, scope, WitnessSelection::from(predicate), footprint, cut.system_time);
        Ok(Self { data: predicate.at(places), registry })
    }

    /// Folds another owner's part of the same guard at the same basis (SHARD-v2 R43, R57 §3): the destinations are the
    /// deduplicated union of every registry owner's members, and the registry evidence stays this (the deciding owner's) one.
    pub fn absorb(&mut self, part: Self) {
        match (&mut self.data, part.data) {
            (Some(data), Some(more)) => data.places.extend(more.places),
            (slot, more) => if slot.is_none() { *slot = more; },
        }
    }
}

#[derive(Clone, Debug)]
pub struct IndexedGuardSelection {
    pub data: Option<Predicate>,
    pub registry_changed: Option<Version>,
}

#[derive(Clone, Copy, Debug)]
pub enum IndexedGuardError {
    InvalidPredicate,
    History(ChangeError),
}

/// Why the witness or the held answer of a guard has no judgment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WitnessError {
    Invalid,
    /// The answer is older than each that can still be held.
    TooOld { answer_floor: Version },
    EvidenceUnavailable,
}

/// A declared column's value in a put: a literal, or a commit term the judge fills at ordering.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Term {
    Value(TypedValue),
    /// The batch's assigned history time plus `plus_micros`, saturating, as a timestamp.
    CommitTime { plus_micros: i64 },
    /// The batch's position, as an `Int64`.
    CommitPosition,
}

/// One row version to write.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PutRow {
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub units: BTreeSet<Vec<u8>>,
    pub valid_from: Option<Instant>,
    pub valid_to: Option<Instant>,
    pub expires: Option<Instant>,
    pub columns: BTreeMap<String, Term>,
    #[serde(skip_serializing_if = "BoundDebits::is_empty")]
    pub bound_debits: BoundDebits,
}

/// A store-applied add to an `Int64` column of one row; a null column reads as zero, and an absent row is created at
/// `place` with only this column set.
/// A row expired at the batch's commit time is absent ([`Row::live_at`](crate::model::Row::live_at)): the add
/// starts from zero and creates the row afresh.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BoundedAdd {
    pub table: TableName,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    pub column: String,
    pub delta: i64,
    pub min: i64,
    pub max: i64,
    pub overflow: Overflow,
    /// The row's absolute expiry in microseconds, admitted only in a table with a lifetime: a row the add creates takes
    /// it, and a live row's expiry rises to it and never falls; no expiry is later than every instant.
    pub expires: Option<i64>,
    /// The erasure units of a counter created from zero. A live row keeps its own units.
    pub units_on_create: BTreeSet<Vec<u8>>,
    /// Ordered unit bindings, judged as a [`Mutation::PutBound`]'s are. A counter the add creates carries their units
    /// besides `units_on_create`. A live counter must already carry each of them. A condition's add names none.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub bindings: Vec<crate::erase::binding::BindingRef>,
    #[serde(skip_serializing_if = "BoundDebits::is_empty")]
    pub bound_debits: BoundDebits,
}

impl BoundedAdd {
    fn cell(&self) -> (&TableName, &[u8], &[u8], &str) { (&self.table, &self.place, &self.id, &self.column) }
}

/// A standing retention hold an erase copies its versions into `rtdb.held` under.
/// The hold ID is the copy's read label.
/// Release its copies by erasing [`crate::erase::hold_unit`] of the ID.
///
/// The hold names the units that it is `on`. Of the versions that the erase closes, those that carry one of them are copied, and
/// every other one goes without a copy in the same commit. A version from before its row had a unit of its own carries none that
/// says which record it is of. So the hold also names records by table and id (`rows`), and their versions are copied whatever
/// units they carry. Several holds on what one erase closes are several erases of one batch, each with its own hold, and a version is filed under each hold that covers it.
///
/// A row with too many units carries one derived unit in their place, and RTDB cannot tell it from any other unit. So whoever
/// orders the erase names in `on` every derived unit that has a held unit among its members, and every one whose members it does
/// not know: in doubt a version is copied, since a copy too few is evidence lost.
///
/// The erase answers success only when all its copies are durable and readable. A copy that went ahead of the erase has the
/// position of the record that wrote it. That is below the erase's own and above every commit answered before the request
/// was sent, so a reader that looks for the copies of an erase compares with such a commit and not with the erase.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Hold {
    pub id: Vec<u8>,
    pub at: HoldAt,
    /// Never empty, and ordinary units alone: no key generation, no held unit and no unit of a hold, a copy or a preparation.
    pub on: BTreeMap<Vec<u8>, HeldUnit>,
    /// The records whose every closed version is copied, by source table and row id, at whatever place. May be empty. No unit
    /// tells that such a version is gone, so nothing says that none was found.
    pub rows: BTreeSet<(TableName, Vec<u8>)>,
}

/// What whoever orders an erase knows of a unit that its hold is on.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum HeldUnit {
    /// A version that the erase closes carries it. If none does, the erase is refused as [`Refusal::HoldUnfound`].
    Stands,
    /// No version need carry it any more. If none does, the erase goes on.
    MayBeGone,
}

impl Hold {
    /// Whether the erase copies the version of `table` with this image. The copies written ahead and the count of the decision
    /// both ask here.
    pub fn covers(&self, table: &TableName, image: &Row) -> bool {
        image.units.iter().any(|unit| self.on.contains_key(unit)) || self.rows.iter().any(|(named, id)| named == table && *id == image.id)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum HoldAt {
    Place(Vec<u8>),
    Source,
}

/// Erase every row version that carries any of `units`, in every typed table, in all history and in every fork.
/// Submitted only at the root of a fork family: a database with an ancestor refuses it `InvalidMutation`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EraseUnits {
    pub units: BTreeSet<Vec<u8>>,
    pub permit: [u8; 32],
    pub hold: Option<Hold>,
    /// When the erasure was asked for. The legal deadline runs from it where it lies before the commit, so an erase that
    /// was asked for too long ago is late from the start. A time after the commit is refused `InvalidMutation`. What the
    /// erase answers states it beside the commit's time. RTDB takes the caller's word for it.
    pub requested_at: Option<Timestamp>,
}

/// The time the legal deadline of the erases in `ops` runs from where it lies before their commit: the earliest any of
/// them was asked for. One batch has one deadline.
pub fn erase_requested(ops: &[Mutation]) -> Option<Timestamp> {
    ops.iter().filter_map(|op| match op {
        Mutation::Erase(erase) => erase.requested_at,
        _ => None,
    }).min()
}

/// Checked addition to an existing live Int64 field. Missing endpoints span the i64 domain.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FieldDelta {
    pub table: TableName,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    pub column: String,
    pub delta: i64,
    pub min_bound: Option<i64>,
    pub max_bound: Option<i64>,
}

/// One mutation of an application's guarded batch ([`Submit`]), as `rtdb.data.v1` names it (`Mutation.op`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Mutation {
    InstantSeries(crate::instant::Edit),
    /// Create a table or evolve its definition while keeping its rows. The accepted definition ends its stages.
    Define(TableDef),
    DefineGoverned { def: TableDef, visibility: rtdb_value::scope::ScopeTagColumn },
    /// Prepare new projections or withdraw only this owner's stages by supplying the active definition.
    PrepareIndex { def: TableDef, lease: StageLease },
    ExpireIndexStage(crate::model::IndexStageExpiry),
    DropTable { table: TableName, permit: [u8; 32] },
    Put { table: TableName, row: PutRow },
    PutBound { table: TableName, row: PutRow, bindings: Vec<crate::erase::binding::BindingRef> },
    /// Ends the live row. `units` are what the removal depends on, judged whether or not the row is there.
    Delete { table: TableName, place: Vec<u8>, id: Vec<u8>, units: BTreeSet<Vec<u8>> },
    Add(BoundedAdd),
    Erase(EraseUnits),
    RowDeadline(RowDeadlineEdit),
    Wakeup(wakeup_lane::WakeupMutation),
    /// A page of the writer's expiry sweep (transaction.allium `SweepExpiredRows`).
    SweepExpired(Vec<ExpiryEntry>),
    /// A page of the writer's reclamation of ended bound generations (transaction.allium `ReclaimEndedBound`).
    ReclaimBounds(Vec<LedgerRow>),
    /// A page of the writer's seeding of a bound begun on a table with rows (transaction.allium `SeedBound`).
    SeedBound(BoundSeedPage),
    /// Retract the visible slices of a row in a valid-time interval resolved at ordering.
    /// Each ended slice depends on every one of `units`, judged as a delete's are.
    Retract { table: TableName, place: Vec<u8>, id: Vec<u8>, from: Option<Instant>, to: Option<Instant>, units: BTreeSet<Vec<u8>> },
    /// Require at most one live row for the indexed tuple after the selected arm's writes.
    RequireUnique(UniqueCondition),
    /// Authorizes expiry summaries over the named uncovered fields at table creation.
    DefineWithCoverage { def: TableDef, visibility: Option<rtdb_value::scope::ScopeTagColumn>, uncovered_fields: BTreeSet<String> },
    Fence(crate::fence::FenceWrite),
    SetGlobal { key: Vec<u8>, value_digest: Digest },
    AddOwnerCounter(crate::owner_counter::Add),
    SettleOwnerCounter(crate::owner_counter::Settlement),
    /// A predecessor guard required only if this operation's arm is selected.
    Observe(Guard),
    Delta(FieldDelta),
}

/// Whether the answer to `arm` tells the caller about stored rows that the request does not give. Such an arm needs Read.
/// A deadline set on a row that the arm does not write whole tells whether that row is there.
pub fn reads_rows(arm: &[Mutation]) -> bool {
    let written: BTreeSet<Key> = if arm.iter().any(|op| matches!(op, Mutation::RowDeadline(_))) {
        arm.iter().filter_map(Mutation::live_row).collect()
    } else {
        BTreeSet::new()
    };
    let parts: Vec<_> = arm.iter().map(|op| op.rests_on(&written)).collect();
    tells_of_rows(&parts)
}

impl Mutation {
    /// What its answer rests on, where its arm leaves the rows `written` live.
    fn rests_on(&self, written: &BTreeSet<Key>) -> RestsOn {
        match self {
            Self::Delta(_) | Self::Observe(_) | Self::RequireUnique(_) => RestsOn::Stored,
            Self::RowDeadline(edit) if edit.names_event() => RestsOn::Stored,
            Self::RowDeadline(edit) => RestsOn::Presence { given: written.contains(&edit.address.key) },
            Self::InstantSeries(_) | Self::Define(_) | Self::DefineGoverned { .. } | Self::DefineWithCoverage { .. }
            | Self::PrepareIndex { .. } | Self::ExpireIndexStage(_) | Self::DropTable { .. } | Self::Put { .. }
            | Self::PutBound { .. } | Self::Delete { .. } | Self::Retract { .. } | Self::Add(_) | Self::Erase(_)
            | Self::Wakeup(_) | Self::SweepExpired(_) | Self::ReclaimBounds(_) | Self::SeedBound(_) | Self::Fence(_)
            | Self::SetGlobal { .. } | Self::AddOwnerCounter(_) | Self::SettleOwnerCounter(_) => RestsOn::Request,
        }
    }

    /// Whether its decision needs a keeper time that only a round gives. An append that witnesses its own time offers an
    /// older lower bound and no upper bound. The binding of a new unit and the settlement of a due counter are judged at
    /// the lower bound and would be refused without cause, and an erase is stamped at the upper bound.
    pub fn needs_round(&self) -> bool { self.answers(Ask::Round) }

    /// The one place that sorts an operation. What each sort asks for is in [`sorts`].
    fn sort(&self) -> Sort {
        match self {
            Self::PutBound { .. } => Sort::Bound,
            Self::Add(add) if !add.bindings.is_empty() => Sort::Bound,
            Self::InstantSeries(_) => Sort::Series,
            Self::Erase(erase) => Sort::Erase { held: erase.hold.is_some() },
            Self::AddOwnerCounter(_) => Sort::AddCounter,
            Self::SettleOwnerCounter(_) => Sort::SettleCounter,
            Self::Fence(write) => Sort::Fence { issued: write.issuer().is_some() },
            Self::SetGlobal { .. } => Sort::Global,
            Self::Wakeup(_) => Sort::Wakeup,
            Self::SweepExpired(_) => Sort::Sweep,
            Self::ReclaimBounds(_) => Sort::Reclaim,
            Self::SeedBound(_) => Sort::Seed,
            Self::ExpireIndexStage(_) => Sort::ExpireStage,
            Self::Add(_) | Self::Define(_) | Self::DefineGoverned { .. } | Self::DefineWithCoverage { .. }
            | Self::PrepareIndex { .. } | Self::DropTable { .. } | Self::Put { .. } | Self::Delete { .. } | Self::Retract { .. }
            | Self::RowDeadline(_) | Self::RequireUnique(_) | Self::Observe(_) | Self::Delta(_) => Sort::Plain,
        }
    }

    pub(crate) fn answers(&self, ask: Ask) -> bool { sorts::answers(self.sort(), ask) }

    /// The row that it leaves live at the commit, whatever is stored.
    fn live_row(&self) -> Option<Key> {
        let (table, place, id) = match self {
            Self::Put { table, row } | Self::PutBound { table, row, .. } if row.valid_from.is_none() && row.valid_to.is_none() =>
                (table, &row.place, &row.id),
            Self::Add(add) => (&add.table, &add.place, &add.id),
            _ => return None,
        };
        Some(Key { table: table.table_ref(), bytes: row_key(place, id).into() })
    }

    /// Binding references in their original order within the carrier.
    pub fn binding_refs(&self) -> &[crate::erase::binding::BindingRef] {
        match self {
            Self::PutBound { bindings, .. } | Self::Add(BoundedAdd { bindings, .. }) => bindings,
            _ => &[],
        }
    }

    /// The rows that the judge may end for this operation, by storage key, and the table that it drops, without a key. The judge
    /// reads their row deadlines at the head to cancel them with the row, so it cannot decide where one is missing here.
    ///
    /// The rows of an erase are known once the versions of its units are read. The judge also ends accounts of bounds, after it
    /// has cancelled the deadlines, and asks for none on them.
    fn ends(&self) -> Vec<(TableName, Option<Vec<u8>>)> {
        use crate::erase::binding::{BindingIntent, attachment_table};
        match self {
            Self::Delete { table, place, id, .. } | Self::Retract { table, place, id, .. } =>
                vec![(table.clone(), Some(row_key(place, id)))],
            Self::DropTable { table, .. } => vec![(table.clone(), None)],
            Self::SweepExpired(entries) => entries.iter().map(|entry| (entry.table.clone(), Some(entry.key.clone()))).collect(),
            Self::ReclaimBounds(rows) => rows.iter().map(|row| (row.table.clone(), Some(row.key.clone()))).collect(),
            Self::PutBound { bindings, .. } | Self::Add(BoundedAdd { bindings, .. }) => bindings.iter().filter_map(|binding| match binding.intent {
                // The live binding takes the place of an attachment of the unit.
                BindingIntent::Adopt { .. } => Some((attachment_table(), Some(binding.attachment_key()))),
                BindingIntent::Propose(_) | BindingIntent::Existing(_) | BindingIntent::Attach { .. } => None,
            }).collect(),
            Self::Define(_) | Self::DefineGoverned { .. } | Self::DefineWithCoverage { .. } | Self::PrepareIndex { .. }
            | Self::ExpireIndexStage(_) | Self::Put { .. } | Self::Delta(_) | Self::Erase(_) | Self::InstantSeries(_) | Self::RowDeadline(_)
            | Self::SeedBound(_) | Self::RequireUnique(_) | Self::Wakeup(_) | Self::Fence(_) | Self::SetGlobal { .. }
            | Self::AddOwnerCounter(_) | Self::SettleOwnerCounter(_) | Self::Observe(_) => Vec::new(),
        }
    }

    pub fn bound_debits(&self) -> Option<&BoundDebits> {
        match self {
            Self::Put { row, .. } | Self::PutBound { row, .. } => Some(&row.bound_debits),
            Self::Add(add) => Some(&add.bound_debits),
            _ => None,
        }
    }

    /// The table definition carried by a schema mutation.
    pub fn definition(&self) -> Option<&TableDef> {
        match self {
            Self::Define(def) | Self::DefineGoverned { def, .. } | Self::DefineWithCoverage { def, .. }
            | Self::PrepareIndex { def, .. } => Some(def),
            _ => None,
        }
    }

    pub fn observation(&self) -> Option<&Guard> {
        match self {
            Self::Observe(guard) => Some(guard),
            _ => None,
        }
    }

    pub fn resolve_observation(&mut self) {
        if let Self::Observe(guard) = self { guard.resolve_literal_union(); }
    }
}

/// An exact ordered-index tuple at one logical place, judged at commit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct UniqueCondition {
    pub table: TableName,
    pub index: String,
    pub place: Vec<u8>,
    pub values: Vec<TypedValue>,
}

/// A count over an exact ordered-index prefix at the assigned instant.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct UniqueRead {
    pub table: TableName,
    pub projection: Digest,
    pub prefix: Vec<u8>,
    pub time: Timestamp,
    pub sliced: bool,
}

/// One source holder's indexed projection version, held for a scoped decision.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ScopedHolder {
    pub id: Vec<u8>,
    pub database: [u8; 16],
    pub position: u64,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
    pub custody: Digest,
}

impl ScopedHolder {
    /// The installed claim projection's protected typed custody column.
    pub const CUSTODY_COLUMN: &str = "claim_owner_custody";

    /// Commit to the dependencies used to prepare the protected receipt without storing their identities in the condition.
    pub fn custody_digest<'a>(units: impl IntoIterator<Item = &'a [u8]>) -> Digest {
        Self::custody_with_provenance(units, None)
    }

    pub fn custody_with_provenance<'a>(units: impl IntoIterator<Item = &'a [u8]>, provenance: Option<&[u8]>) -> Digest {
        use rtdb_value::key_id::{GenerationUnit, KeyId};

        let units: BTreeSet<_> = units.into_iter().filter(|unit| GenerationUnit::from_unit(unit).is_none())
            .map(|unit| KeyId::of(unit).0).collect();
        let mut hash = Sha256::new_with_prefix(b"rtdb.typed/scoped-holder/custody/v2\0");
        hash.update((units.len() as u64).to_be_bytes());
        for unit in units { hash.update(unit); }
        if let Some(provenance) = provenance {
            hash.update([1]);
            hash.update((provenance.len() as u64).to_be_bytes());
            hash.update(provenance);
        } else {
            hash.update([0]);
        }
        hash.finalize().into()
    }

    pub fn row_custody(row: &Row) -> Digest {
        let provenance = match row.columns.get(Self::CUSTODY_COLUMN) {
            Some(TypedValue::Binary(provenance)) => Some(provenance.as_slice()),
            _ => None,
        };
        Self::custody_with_provenance(row.units.iter().map(Vec::as_slice), provenance)
    }

    pub fn of(row: &Row, database: [u8; 16], position: u64) -> Self {
        Self {
            id: row.id.clone(),
            database,
            position,
            valid_from: row.valid.from,
            valid_to: row.valid.to,
            custody: Self::row_custody(row),
        }
    }
}

/// One final holder's owner key and custody commitment in a prepared reply.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ScopedFinalHolder {
    pub id: Vec<u8>,
    pub custody: Digest,
}

/// The predecessor witness and the final holders the reply was prepared for.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ScopedTuple {
    pub values: Vec<TypedValue>,
    pub holders: Vec<ScopedHolder>,
    pub final_holders: Vec<ScopedFinalHolder>,
}

/// One condition over an installed internal projection at one exact common scope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ScopedUnique {
    table: TableName,
    index: String,
    scope: Vec<u8>,
    // The memory fingerprint encodes the evidence variant and its complete payload.
    evidence: ScopedEvidence,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
enum ScopedEvidence {
    Awaiting {},
    Held { held_at: LogCut, tuples: Vec<ScopedTuple> },
}

impl ScopedUnique {
    /// Ask whether the local constraints let this candidate reach family preparation.
    pub fn awaiting(table: TableName, index: String, scope: Vec<u8>) -> Option<Self> {
        Self::valid_address(&table, &index, &scope).then_some(Self { table, index, scope, evidence: ScopedEvidence::Awaiting {} })
    }

    pub fn new(table: TableName, index: String, scope: Vec<u8>, held_at: LogCut, tuples: Vec<ScopedTuple>) -> Option<Self> {
        use crate::model::MAX_KEY_BYTES;

        if !submit_step::valid_scoped_header(Self::valid_address(&table, &index, &scope), held_at.through.0, tuples.len()) {
            return None;
        }
        let by_id = |earlier: &ScopedHolder, later: &ScopedHolder| earlier.id < later.id;
        let by_final_id = |earlier: &ScopedFinalHolder, later: &ScopedFinalHolder| earlier.id < later.id;
        let mut prefixes = Vec::with_capacity(tuples.len());
        for tuple in &tuples {
            prefixes.push(crate::seek::ordered_tuple_key(&scope, &tuple.values)?);
            let holders_valid = tuple.holders.iter().all(|h| submit_step::valid_scoped_holder(h.id.len(), MAX_KEY_BYTES, h.position));
            let finals_valid = tuple.final_holders.iter().all(|h| submit_step::valid_scoped_final_holder(h.id.len(), MAX_KEY_BYTES));
            if !submit_step::valid_scoped_tuple(
                tuple.values.len(), page::ascends(&tuple.holders, &by_id), holders_valid,
                page::ascends(&tuple.final_holders, &by_final_id), finals_valid,
            ) {
                return None;
            }
        }
        fit::index(prefixes)?;
        Some(Self { table, index, scope, evidence: ScopedEvidence::Held { held_at, tuples } })
    }

    /// The address names any typed table that is not the engine's own. Which table serves as a projection is the
    /// client's declaration, and the judge checks its structure (`judge::scoped_unique_fits`): defined, labelled by
    /// place, with an ordered index. No table name carries meaning here.
    fn valid_address(table: &TableName, index: &str, scope: &[u8]) -> bool {
        submit_step::valid_scoped_address(table.schema != crate::model::OWN, index.len(), scope.len(), crate::model::MAX_KEY_BYTES)
    }

    pub fn table(&self) -> &TableName { &self.table }
    pub fn index(&self) -> &str { &self.index }
    pub fn scope(&self) -> &[u8] { &self.scope }
    pub fn held(&self) -> Option<(LogCut, &[ScopedTuple])> {
        match &self.evidence {
            ScopedEvidence::Awaiting {} => None,
            ScopedEvidence::Held { held_at, tuples } => Some((*held_at, tuples)),
        }
    }
}

/// Exact holder point reads, requested only once mandatory local uniqueness has passed.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ScopedHolderRead {
    pub table: TableName,
    pub key: Vec<u8>,
    pub time: Timestamp,
}

/// The receipt scope reserved for system sweeps. Every principal's scope is its domain-separated receipt namespace.
pub const SWEEP_PRINCIPAL: Digest = *b"rtdb.typed.v1/expiry-sweep\0\0\0\0\0\0";

/// Bounds the point reads and writes of a sweep batch. Each entry can write at most three row effects.
pub const SWEEP_PAGE_SIZE: usize = 64;

/// One bounded attempt per maintenance page. The nonce comes from the host,
/// never from the contents of rows that a later erasure may retire.
pub fn maintenance_key(
    lower: Timestamp, history: std::time::Duration, nonce: impl AsRef<[u8]>,
) -> AnomalyResult<RetryIdentity> {
    let span = history.min(std::time::Duration::from_secs(60)).as_micros() as i64;
    RetryIdentity::bounded(Timestamp(lower.0.saturating_add(span)), nonce)
}

/// A bound ledger row the writer nominates for reclamation, by its table and storage key.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct LedgerRow {
    pub table: TableName,
    pub key: Vec<u8>,
}

/// Bounds the rows one page of a bound's seeding counts.
pub const SEED_PAGE_SIZE: usize = 256;

/// The next rows of a table a seeded bound counts. The page is judged only at the decision it was read at, so `keys` are every row
/// stored after `after`, up to `through` or to the table's end without one.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BoundSeedPage {
    pub table: TableName,
    pub index: String,
    pub generation: u64,
    /// The log position of the predecessor the rows were read at.
    pub basis: u64,
    pub after: Option<Vec<u8>>,
    pub through: Option<Vec<u8>>,
    pub keys: Vec<Vec<u8>>,
}

impl BoundSeedPage {
    fn valid(&self) -> bool {
        let bounds_non_empty = [&self.after, &self.through].into_iter().flatten().all(|key| !key.is_empty());
        let lies_between = page::lies_between(self.after.as_ref(), &self.keys, self.through.as_ref(), &|a: &Vec<u8>, b: &Vec<u8>| a < b);
        submit_step::valid_seed_page(self.keys.len(), SEED_PAGE_SIZE, bounds_non_empty, lies_between)
    }
}

/// An expiry-index entry nominated by the writer, identified by its table, storage key and absolute expiry.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ExpiryEntry {
    pub table: TableName,
    pub key: Vec<u8>,
    pub expires: i64,
}

/// Nonempty bounded adds on distinct cells, each refusing overflow.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct BoundedAddGroup {
    adds: Vec<BoundedAdd>,
    #[serde(skip)]
    pub(crate) procedure: Option<crate::procedure::Invocation>,
}

impl BoundedAddGroup {
    pub fn adds(&self) -> &[BoundedAdd] { &self.adds }
    pub fn procedure_digest(&self) -> Option<Digest> { self.procedure.as_ref().map(|p| p.digest()) }

    /// Opening a recorded request restores identity only. It cannot authorize fresh execution.
    pub fn recorded(mut self, digest: Digest) -> Self {
        self.procedure = Some(crate::procedure::Invocation::Recorded(digest));
        self
    }

    pub(crate) fn scaled(&self, amount: i64, invocation: crate::procedure::Invocation) -> Option<Self> {
        // Scaling preserves distinct addresses, bindings and overflow policy.
        let mut adds = self.adds.clone();
        for add in &mut adds { add.delta = add.delta.checked_mul(amount)?; }
        Some(Self { adds, procedure: Some(invocation) })
    }

    pub fn new(adds: Vec<BoundedAdd>) -> Option<Self> {
        (!adds.is_empty() && fit::index(adds.iter().map(BoundedAdd::cell).collect()).is_some()
            && adds.iter().all(|add| add.overflow == Overflow::Refuse && add.bindings.is_empty())).then_some(Self { adds, procedure: None })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AssertionGroup(Vec<Guard>);

impl AssertionGroup {
    pub fn guards(&self) -> &[Guard] { &self.0 }

    pub fn new(guards: Vec<Guard>) -> Option<Self> { (!guards.is_empty()).then_some(Self(guards)) }
}

/// One declared total bound at an exact group, named in the bound's scope order.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BoundGroup {
    pub table: TableName,
    pub index: String,
    pub scope: Vec<TypedValue>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize)))]
pub enum BoundDisposition {
    Refuse,
    OweDebt,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct BoundDebit {
    pub group: BoundGroup,
    pub disposition: BoundDisposition,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct BoundDebits(Vec<BoundDebit>);

impl BoundDebits {
    pub fn new(debits: Vec<BoundDebit>) -> Option<Self> {
        fit::index(debits.iter().map(|debit| debit.group.bound_key()).collect::<Option<Vec<_>>>()?)?;
        Some(Self(debits))
    }

    pub fn entries(&self) -> &[BoundDebit] { &self.0 }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
#[serde(transparent)]
pub struct AdmittedBoundFit(Vec<BoundGroup>);

impl AdmittedBoundFit {
    pub fn new(groups: Vec<BoundGroup>) -> Option<Self> {
        let fit = Self(groups);
        (!fit.0.is_empty() && fit.positions().is_some()).then_some(fit)
    }

    /// Each requested group's position by its own key. Admission leaves none repeated.
    pub(crate) fn positions(&self) -> Option<BTreeMap<BoundKey, usize>> {
        fit::index(self.0.iter().map(BoundGroup::bound_key).collect::<Option<_>>()?)
    }

    pub fn groups(&self) -> impl ExactSizeIterator<Item = &BoundGroup> { self.0.iter() }

    pub(crate) fn denials(&self, positions: &BTreeMap<BoundKey, usize>, crossed: &[&BoundKey]) -> Option<Vec<BoundGroup>> {
        fit::denied(&self.0, positions, crossed)
    }

    /// The decoded false arm must name a nonempty subsequence of this request.
    pub fn admits_denials(&self, denials: &[BoundGroup]) -> bool {
        fit::admits_denials(&self.0, denials, |group, denied| group == denied)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Condition {
    Guards(AssertionGroup),
    Adds(BoundedAddGroup),
    /// Selects the alternative if the proposed primary overlay has more than one live holder.
    RequireUnique(UniqueCondition),
    /// Selects the alternative when any of its declared groups denies the primary arm.
    AdmittedBoundFit(AdmittedBoundFit),
    /// Selects the alternative if any listed tuple has more than one live holder in the primary overlay.
    RequireUniqueAll(UniqueGroup),
    /// Selects the alternative if a scoped tuple has more than one final holder.
    ScopedUnique(ScopedUnique),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct UniqueGroup(Vec<UniqueCondition>);

impl UniqueGroup {
    pub fn new(tuples: Vec<UniqueCondition>) -> Option<Self> {
        (!tuples.is_empty()).then_some(Self(tuples))
    }

    pub fn tuples(&self) -> &[UniqueCondition] { &self.0 }
}

impl Condition {
    pub fn resolve_literal_unions(&mut self) {
        if let Self::Guards(group) = self {
            for guard in &mut group.0 { guard.resolve_literal_union(); }
        }
    }

    pub fn unique_conditions(&self) -> &[UniqueCondition] {
        match self {
            Self::RequireUnique(condition) => std::slice::from_ref(condition),
            Self::RequireUniqueAll(group) => group.tuples(),
            Self::Guards(_) | Self::Adds(_) | Self::AdmittedBoundFit(_) | Self::ScopedUnique(_) => &[],
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Alternative {
    pub condition: Condition,
    pub on_false: Vec<Mutation>,
}

/// Byte, mutation and guard limits owned by the write path.
/// The history window is not counted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SubmitEnvelope {
    pub max_guards: u32,
    pub max_mutations: u32,
    pub max_bytes: u32,
    pub max_bytes_per_operation: u32,
}

const MAX_SUBMIT_RECORDS: u32 = 4096;

impl SubmitEnvelope {
    /// An epoch premise uses the smaller envelope even for a single operation.
    pub fn limits(expects_epochs: bool) -> Self {
        if expects_epochs { SUBMIT_ENVELOPE } else { SUBMIT_BATCH }
    }
}

/// The limits of the erases of one batch and of a batch under an epoch premise.
pub const SUBMIT_ENVELOPE: SubmitEnvelope = SubmitEnvelope {
    max_guards: MAX_SUBMIT_RECORDS / 2,
    max_mutations: MAX_SUBMIT_RECORDS - MAX_SUBMIT_RECORDS / 2,
    max_bytes: rtdb_index::read_token::READ_ENVELOPE_BYTES as u32,
    max_bytes_per_operation: 2 * 1024 * 1024,
};

/// The limits of one logical batch, the same in every host. Its one decision is one log record, whatever its size.
/// A host charges the memory of a call for a multiple of these bytes, so a higher limit needs a larger budget there.
pub const SUBMIT_BATCH: SubmitEnvelope = SubmitEnvelope {
    max_guards: 4 * SUBMIT_ENVELOPE.max_guards,
    max_mutations: 4 * SUBMIT_ENVELOPE.max_mutations,
    max_bytes: 2 * SUBMIT_ENVELOPE.max_bytes,
    max_bytes_per_operation: SUBMIT_ENVELOPE.max_bytes_per_operation,
};

/// Physical storage addresses in either mutation arm and the primary condition's adds.
pub fn row_addresses<'a>(
    ops: impl IntoIterator<Item = &'a Mutation>, condition_adds: &[BoundedAdd],
) -> BTreeSet<(TableName, Vec<u8>)> {
    let mut rows: BTreeSet<_> = condition_adds.iter().map(|add| (add.table.clone(), row_key(&add.place, &add.id))).collect();
    for op in ops { add_rows(op, &mut rows); }
    rows
}

/// The one row that `op` names. The pages of the writer's upkeep name many ([`add_rows`]).
fn named_row(op: &Mutation) -> Option<(TableName, Vec<u8>)> {
    match op {
        Mutation::Put { table, row } | Mutation::PutBound { table, row, .. } => Some((table.clone(), row_key(&row.place, &row.id))),
        Mutation::Delete { table, place, id, .. } | Mutation::Retract { table, place, id, .. } => Some((table.clone(), row_key(place, id))),
        Mutation::InstantSeries(edit) => Some((edit.table.clone(), row_key(&edit.place, &edit.series_id))),
        Mutation::RowDeadline(edit) => edit.address.key.typed_table().map(|table| (table, edit.address.key.bytes.to_vec())),
        Mutation::Delta(d) => Some((d.table.clone(), row_key(&d.place, &d.id))),
        Mutation::Add(add) => Some((add.table.clone(), row_key(&add.place, &add.id))),
        Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
        | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. }
        | Mutation::ExpireIndexStage(_) | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::RequireUnique(_) | Mutation::Wakeup(_)
        | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_)
        | Mutation::Observe(_) => None,
    }
}

fn add_rows(op: &Mutation, rows: &mut BTreeSet<(TableName, Vec<u8>)>) {
    rows.extend(named_row(op));
    match op {
        Mutation::SweepExpired(entries) => rows.extend(entries.iter().map(|entry| (entry.table.clone(), entry.key.clone()))),
        Mutation::ReclaimBounds(nominated) => add_reclaimed_rows(nominated, rows),
        Mutation::SeedBound(page) => {
            rows.insert((crate::bound::bound_seeds_table().table, crate::bound::seed_key(&page.table, &page.index, page.generation)));
            rows.extend(page.keys.iter().map(|key| (page.table.clone(), key.clone())));
        }
        Mutation::Put { .. } | Mutation::PutBound { .. } | Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::InstantSeries(_)
        | Mutation::RowDeadline(_) | Mutation::Delta(_) | Mutation::Add(_)
        | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. }
        | Mutation::ExpireIndexStage(_) | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::RequireUnique(_) | Mutation::Wakeup(_)
        | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_)
        | Mutation::Observe(_) => {}
    }
}

/// Each row is deleted only under the end of its generation.
fn add_reclaimed_rows(nominated: &[LedgerRow], rows: &mut BTreeSet<(TableName, Vec<u8>)>) {
    for row in nominated {
        rows.insert((row.table.clone(), row.key.clone()));
        rows.extend(crate::bound::end_key(&row.table, &row.key).map(|end| (crate::bound::bound_ends_table().table, end)));
    }
}

/// The one table that `op` names. The operations that touch tables of the kernel beside it are in [`add_tables`].
fn named_table(op: &Mutation) -> Option<&TableName> {
    match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. }
        | Mutation::PrepareIndex { def, .. } => Some(&def.table),
        Mutation::DropTable { table, .. } | Mutation::Put { table, .. } | Mutation::PutBound { table, .. } | Mutation::Delete { table, .. }
        | Mutation::Retract { table, .. } => Some(table),
        Mutation::Delta(d) => Some(&d.table),
        Mutation::InstantSeries(edit) => Some(&edit.table),
        Mutation::ExpireIndexStage(expiry) => Some(&expiry.table),
        Mutation::RequireUnique(condition) => Some(&condition.table),
        Mutation::Wakeup(wakeup_lane::WakeupMutation::Enroll(interest)) => Some(&interest.table),
        Mutation::Wakeup(wakeup_lane::WakeupMutation::Withdraw { .. } | wakeup_lane::WakeupMutation::Advance { .. }
            | wakeup_lane::WakeupMutation::Lane(_) | wakeup_lane::WakeupMutation::Repartition { .. })
        | Mutation::Add(_) | Mutation::Erase(_) | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
        | Mutation::SettleOwnerCounter(_) | Mutation::Observe(_) | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_)
        | Mutation::SeedBound(_) | Mutation::RowDeadline(_) => None,
    }
}

fn add_tables(op: &Mutation, tables: &mut BTreeSet<TableName>) {
    tables.extend(named_table(op).cloned());
    match op {
        Mutation::PutBound { bindings, .. } => add_binding_tables(true, bindings, tables),
        Mutation::Add(add) => add_binding_tables(!add.bindings.is_empty(), &add.bindings, tables),
        Mutation::SweepExpired(entries) => tables.extend(entries.iter().map(|entry| entry.table.clone())),
        Mutation::ReclaimBounds(rows) => {
            tables.insert(crate::bound::bound_ends_table().table);
            tables.extend(rows.iter().map(|row| row.table.clone()));
        }
        Mutation::SeedBound(page) => tables.extend([page.table.clone(), crate::bound::bound_seeds_table().table]),
        Mutation::RowDeadline(edit) => tables.extend(edit.address.key.typed_table()),
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. }
        | Mutation::DropTable { .. } | Mutation::Put { .. } | Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::Delta(_)
        | Mutation::InstantSeries(_) | Mutation::ExpireIndexStage(_) | Mutation::RequireUnique(_) | Mutation::Wakeup(_)
        | Mutation::Erase(_) | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
        | Mutation::SettleOwnerCounter(_) | Mutation::Observe(_) => {}
    }
}

fn add_binding_tables(binds: bool, bindings: &[crate::erase::binding::BindingRef], tables: &mut BTreeSet<TableName>) {
    use crate::erase::binding::{attachment_table, table};
    match binding_tables(binds, bindings.iter().any(|binding| binding.intent.descendant().is_some())) {
        BindingTables::Neither => {}
        BindingTables::Live => { tables.insert(table()); }
        BindingTables::LiveAndAttachments => tables.extend([table(), attachment_table()]),
    }
}

/// Units carried by new row bytes or by a removal in either arm, or by the primary condition's adds.
pub fn new_units<'a>(
    ops: impl IntoIterator<Item = &'a Mutation>, condition_adds: &[BoundedAdd],
) -> BTreeSet<Vec<u8>> {
    let mut units: BTreeSet<_> = condition_adds.iter().flat_map(|add| add.units_on_create.iter().cloned()).collect();
    for op in ops {
        match op {
            Mutation::Put { row, .. } | Mutation::PutBound { row, .. } => units.extend(row.units.iter().cloned()),
            Mutation::Delete { units: carried, .. } | Mutation::Retract { units: carried, .. } => units.extend(carried.iter().cloned()),
            Mutation::InstantSeries(edit) => units.extend(edit.units().into_iter().flatten().cloned()),
            Mutation::Add(add) => units.extend(add.units_on_create.iter().cloned()),
            op => units.extend(held_unit(op)),
        }
    }
    units
}

/// The unit that an erase under a hold writes its copies for. Without a hold it writes no row, and `supplied_units` gives what it
/// closes.
fn held_unit(op: &Mutation) -> Option<Vec<u8>> {
    match op {
        Mutation::Erase(erase) => erase.hold.as_ref().map(|hold| crate::erase::hold_unit(&hold.id)),
        Mutation::Put { .. } | Mutation::PutBound { .. } | Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::InstantSeries(_)
        | Mutation::Add(_) | Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::PrepareIndex { .. } | Mutation::ExpireIndexStage(_) | Mutation::DropTable { .. } | Mutation::RowDeadline(_)
        | Mutation::Wakeup(_) | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_)
        | Mutation::RequireUnique(_) | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_)
        | Mutation::SettleOwnerCounter(_) | Mutation::Observe(_) | Mutation::Delta(_) => None,
    }
}

/// The units that `op` names for the rows it writes or removes, or that it closes.
pub(crate) fn supplied_units(op: &Mutation) -> Option<&BTreeSet<Vec<u8>>> {
    match op {
        Mutation::Put { row, .. } | Mutation::PutBound { row, .. } => Some(&row.units),
        Mutation::Delete { units, .. } | Mutation::Retract { units, .. } => Some(units),
        Mutation::InstantSeries(edit) => edit.units(),
        Mutation::Add(add) => Some(&add.units_on_create),
        Mutation::Erase(erase) => Some(&erase.units),
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. } | Mutation::PrepareIndex { .. }
        | Mutation::ExpireIndexStage(_) | Mutation::DropTable { .. } | Mutation::RowDeadline(_) | Mutation::Wakeup(_)
        | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::RequireUnique(_)
        | Mutation::Fence(_) | Mutation::SetGlobal { .. } | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_)
        | Mutation::Observe(_) | Mutation::Delta(_) => None,
    }
}

/// Check the unit identifiers of both mutation arms and the condition before ordering.
pub fn validate_unit_ids<'a>(
    ops: impl IntoIterator<Item = &'a Mutation>, condition_adds: &'a [BoundedAdd],
) -> rtdb_value::error::Result<()> {
    for op in ops {
        for unit in supplied_units(op).into_iter().flatten() { rtdb_value::key_id::unit_anchor_cell(unit)?; }
        if let Mutation::Erase(EraseUnits { hold: Some(hold), .. }) = op {
            for unit in hold.on.keys() { rtdb_value::key_id::unit_anchor_cell(unit)?; }
        }
    }
    for unit in condition_adds.iter().flat_map(|add| &add.units_on_create) { rtdb_value::key_id::unit_anchor_cell(unit)?; }
    Ok(())
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Submit {
    pub database_id: [u8; 32],
    pub retry_key: RetryIdentity,
    pub guards: Vec<Guard>,
    pub ops: Vec<Mutation>,
    pub alternative: Option<Alternative>,
    pub within: Option<HistoryWindow>,
    /// The caller's lineage for every fence write, present exactly when the submit carries one.
    pub fence_lineage: Option<crate::fence::FenceLineageName>,
    /// The requester's random value for this retry key. The commitments that outlive the submission hide its parts exactly
    /// when it has one. Another value, or none, under the same key is another submission.
    #[serde(skip)]
    pub blinding: Option<Blinding>,
}

impl Submit {
    /// A fence write needs a lineage name, and a lineage name needs a fence write.
    pub fn fence_lineage_matches_writes(&self) -> bool {
        submit_step::fence_lineage_matches(self.fence_lineage.is_some(), self.has_fence_writes())
    }

    /// The lineage every fence write acts in, owned by the authenticated stable `actor`.
    pub fn fence_namespace(&self, actor: crate::fence::FenceActor) -> Option<crate::fence::FenceNamespace> {
        self.fence_lineage.as_ref().map(|name| crate::fence::FenceNamespace::of_lineage(actor, name))
    }

    pub fn resolve_literal_unions(&mut self) {
        for guard in &mut self.guards { guard.resolve_literal_union(); }
        for op in &mut self.ops { op.resolve_observation(); }
        if let Some(arm) = &mut self.alternative {
            arm.condition.resolve_literal_unions();
            for op in &mut arm.on_false { op.resolve_observation(); }
        }
    }

    fn conditional_guards(&self) -> &[Guard] {
        match self.alternative.as_ref().map(|alternative| &alternative.condition) {
            Some(Condition::Guards(group)) => group.guards(),
            _ => &[],
        }
    }

    pub fn unique_conditions(&self) -> &[UniqueCondition] {
        self.alternative.as_ref().map_or(&[], |arm| arm.condition.unique_conditions())
    }

    pub fn scoped_unique(&self) -> Option<&ScopedUnique> {
        match &self.alternative.as_ref()?.condition {
            Condition::ScopedUnique(condition) => Some(condition),
            _ => None,
        }
    }

    pub fn fit_condition(&self) -> Option<&AdmittedBoundFit> {
        match &self.alternative.as_ref()?.condition {
            Condition::AdmittedBoundFit(condition) => Some(condition),
            Condition::Guards(_) | Condition::Adds(_) | Condition::RequireUnique(_) | Condition::RequireUniqueAll(_) | Condition::ScopedUnique(_) => None,
        }
    }

    /// Common guards and the guard reads that determine the selected arm.
    pub fn selection_guards(&self) -> impl Iterator<Item = &Guard> {
        self.guards.iter().chain(self.conditional_guards())
    }

    pub fn arm_observations(&self, branch: Branch) -> impl Iterator<Item = &Guard> {
        self.selected_ops(branch).into_iter().flatten().filter_map(Mutation::observation)
    }

    /// The guard dependencies of a decision at the selected branch.
    pub fn decision_guards(&self, branch: Branch) -> impl Iterator<Item = &Guard> {
        self.selection_guards().chain(self.arm_observations(branch))
    }

    /// The submitted guards for envelope and authority checks, in refusal-index order.
    pub fn all_guards(&self) -> impl Iterator<Item = &Guard> {
        self.decision_guards(Branch::Primary).chain(self.arm_observations(Branch::Alternative))
    }

    pub(crate) fn observation_offset(&self, branch: Branch) -> usize {
        let part = match branch { Branch::Primary => GuardPart::Primary, Branch::Alternative => GuardPart::Alternative };
        let (selection, primary) = self.guard_counts();
        guard_order::start(part, selection, primary)
    }

    /// How many guards select the arm, and how many observations the first arm has.
    fn guard_counts(&self) -> (usize, usize) {
        (self.guards.len() + self.conditional_guards().len(), self.arm_observations(Branch::Primary).count())
    }

    /// The guard dependencies reached on the way to an assertion conflict.
    pub fn conflict_guards(&self, index: usize) -> impl Iterator<Item = &Guard> {
        let (selection, primary) = self.guard_counts();
        let branch = match part_of(index, selection, primary) {
            GuardPart::Selection => None,
            GuardPart::Primary => Some(Branch::Primary),
            GuardPart::Alternative => Some(Branch::Alternative),
        };
        let condition = branch.is_some().then_some(self.conditional_guards()).into_iter().flatten();
        self.guards.iter().chain(condition).chain(branch.into_iter().flat_map(move |branch| self.arm_observations(branch)))
    }

    /// The submitted operations of the selected branch, in mutation ordinal order.
    pub fn selected_ops(&self, branch: Branch) -> Option<&[Mutation]> {
        match branch {
            Branch::Primary => Some(&self.ops),
            Branch::Alternative => self.alternative.as_ref().map(|alternative| alternative.on_false.as_slice()),
        }
    }

    /// The refusal of the definition of `table` in the selected branch, by an engine whose catalog keeps another declaration.
    pub fn incompatible_definition(&self, branch: Branch, table: &TableName) -> Option<Refusal> {
        let mutation = self.selected_ops(branch)?.iter().position(|op| op.definition().is_some_and(|def| def.table == *table))?;
        let refusal = Refusal::IncompatibleDefinition { mutation, table: table.clone() };
        Some(if self.alternative.is_some() { refusal.at(branch.into()) } else { refusal })
    }

    /// Input records for the writer's scheduling estimate, before an arm is selected.
    /// Each arm observation occupies one operation slot, already included in its arm.
    pub fn decision_records(&self) -> usize {
        let condition = match self.alternative.as_ref().map(|arm| &arm.condition) {
            None => 0,
            Some(Condition::Guards(group)) => group.guards().len(),
            Some(Condition::Adds(group)) => group.adds().len(),
            Some(Condition::RequireUnique(_)) => 1,
            Some(Condition::RequireUniqueAll(group)) => group.tuples().len(),
            Some(Condition::AdmittedBoundFit(fit)) => fit.groups().len(),
            Some(Condition::ScopedUnique(scope)) => scope.held().map_or(0, |(_, tuples)| {
                tuples.iter().fold(tuples.len(), |count, tuple| {
                    count.saturating_add(tuple.holders.len()).saturating_add(tuple.final_holders.len())
                })
            }),
        };
        submit_step::decision_record_total(self.guards.len(), condition, self.all_ops().count())
    }

    /// Every operation of either branch.
    pub fn all_ops(&self) -> impl Iterator<Item = &Mutation> {
        self.ops.iter().chain(self.alternative.iter().flat_map(|alternative| &alternative.on_false))
    }

    /// Whether either guarded branch settles a wakeup enrollment or cursor.
    pub fn has_wakeup_edits(&self) -> bool { self.asks(Ask::Wakeup) }

    /// Whether an operation of either branch answers `ask`.
    fn asks(&self, ask: Ask) -> bool { self.all_ops().any(|op| op.answers(ask)) }

    /// The ordinal of the first operation of either branch that answers `ask`.
    fn names(&self, ask: Ask) -> Option<usize> { self.all_ops().position(|op| op.answers(ask)) }

    /// Whether it carries one operation and nothing besides.
    fn is_alone(&self) -> bool { page::is_alone(self.ops.len(), self.guards.len(), self.alternative.is_some(), self.within.is_some()) }

    pub fn require_wakeup_admission(&self) -> rtdb_value::error::Result<()> {
        wakeup_lane::require_admission(self.all_ops())
    }

    pub fn procedure_digest(&self) -> Option<Digest> {
        match &self.alternative.as_ref()?.condition {
            Condition::Adds(group) => group.procedure_digest(),
            _ => None,
        }
    }

    /// Every bounded add of either branch and of the condition.
    pub fn all_adds(&self) -> impl Iterator<Item = &BoundedAdd> {
        let condition = match self.alternative.as_ref().map(|alternative| &alternative.condition) {
            Some(Condition::Adds(group)) => group.adds(),
            _ => &[],
        };
        condition.iter().chain(self.all_ops().filter_map(|op| match op {
            Mutation::Add(add) => Some(add),
            _ => None,
        }))
    }

    /// The condition's adds run only on the primary arm.
    pub fn selected_adds(&self, branch: Branch) -> &[BoundedAdd] {
        match (branch, self.alternative.as_ref().map(|alternative| &alternative.condition)) {
            (Branch::Primary, Some(Condition::Adds(group))) => group.adds(),
            _ => &[],
        }
    }

    /// Every typed table the submission names, its registry included where it defines or drops one.
    pub fn tables(&self) -> BTreeSet<TableName> {
        let mut tables = BTreeSet::new();
        tables.extend(self.all_guards().filter_map(|guard| Some(guard.predicate()?.table.clone())));
        tables.extend(self.all_adds().map(|add| add.table.clone()));
        tables.extend(self.unique_conditions().iter().map(|condition| condition.table.clone()));
        tables.extend(self.scoped_unique().map(|condition| condition.table.clone()));
        tables.extend(self.fit_condition().into_iter().flat_map(AdmittedBoundFit::groups).map(|group| group.table.clone()));
        for op in self.all_ops() { add_tables(op, &mut tables); }
        tables
    }

    /// Every definition target in either branch.
    pub fn definitions(&self) -> impl Iterator<Item = &TableDef> {
        self.all_ops().filter_map(|op| match op {
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => Some(def),
            _ => None,
        })
    }

    /// Whether either branch erases by unit, which reads every typed table's versions of the erased units.
    pub fn erases(&self) -> bool { self.asks(Ask::Erase) }

    /// Whether an erase of either branch copies what it ends under a hold.
    pub fn erases_under_hold(&self) -> bool { self.asks(Ask::EraseUnderHold) }

    pub fn owner_counter_settlement(&self) -> Option<&crate::owner_counter::Settlement> {
        match (self.ops.as_slice(), &self.alternative) {
            ([Mutation::SettleOwnerCounter(settlement)], None) => Some(settlement),
            _ => None,
        }
    }

    pub fn sets_global(&self) -> bool { self.asks(Ask::Global) }

    /// Whether the caller may set the named globals and settle the owner counters of the submission. Neither has a label, so
    /// both take Read and Write over every label.
    pub fn admits_unlabelled_writes(&self, visibility: &rtdb_value::scope::DecisionScope) -> bool {
        Self::admits_writes_to(Unlabelled::GlobalOrCounter, self.asks(Ask::Unlabelled), visibility)
    }

    pub fn has_fence_writes(&self) -> bool { self.asks(Ask::Fence) }

    /// Whether the caller may make the fence writes of the submission. A fence holds back the writes of others under every
    /// label, so it takes Write over every label.
    pub fn admits_fence_writes(&self, visibility: &rtdb_value::scope::DecisionScope) -> bool {
        Self::admits_writes_to(Unlabelled::Fence, self.has_fence_writes(), visibility)
    }

    fn admits_writes_to(state: Unlabelled, writes: bool, visibility: &rtdb_value::scope::DecisionScope) -> bool {
        scope_ceiling::admits(state, writes, visibility.is_unrestricted(), visibility.writes_every_label())
    }

    pub fn adds_owner_counters(&self) -> bool { self.asks(Ask::OwnCounter) }

    /// Whether the submission acts in state that belongs to its authenticated, stable actor: a fence lineage or a counter.
    pub fn needs_actor(&self) -> bool { submit_step::requires_actor(self.fence_lineage.is_some(), self.adds_owner_counters()) }

    pub fn has_issued_fence_writes(&self) -> bool { self.asks(Ask::IssuedFence) }

    pub fn fence_only(&self) -> bool {
        submit_step::is_fence_only(
            self.guards.len(), self.alternative.is_some(), self.ops.len(),
            self.ops.iter().all(|op| op.answers(Ask::Fence)),
        )
    }

    /// The units either branch erases.
    pub fn erased_units(&self) -> BTreeSet<Vec<u8>> {
        self.all_ops().filter_map(|op| match op {
            Mutation::Erase(erase) => Some(erase.units.iter().cloned()),
            _ => None,
        }).flatten().collect()
    }

    pub fn validate_unit_ids(&self) -> rtdb_value::error::Result<()> {
        validate_unit_ids(self.all_ops(), self.selected_adds(Branch::Primary))
    }

    /// Every unit supplied for a row either branch may write or a removal it may make, including the condition's counter
    /// creations.
    /// The live rows an add moves carry their current units, which the add reads at the head.
    pub fn put_units(&self) -> BTreeSet<Vec<u8>> {
        new_units(self.all_ops(), self.selected_adds(Branch::Primary))
    }

    /// Every row that the judge may end for either branch ([`Mutation::ends`]).
    pub fn removable(&self) -> BTreeSet<(TableName, Option<Vec<u8>>)> { self.all_ops().flat_map(Mutation::ends).collect() }

    /// Every row a deadline edit, an add, a put or a delete reads at the head, by storage key.
    pub fn rows(&self) -> BTreeSet<(TableName, Vec<u8>)> {
        row_addresses(self.all_ops(), self.selected_adds(Branch::Primary))
    }

    /// Binding points name potential participants. Only the selected arm reads or creates a binding.
    pub fn binding_points(&self) -> impl Iterator<Item = &crate::erase::binding::BindingRef> {
        self.all_ops().flat_map(Mutation::binding_refs)
    }

    /// A sweep page under `retry_key`. It is decided from the versions stored at its own time, so a page ordered again under
    /// another key removes no row that a later write has extended.
    pub fn sweep(database_id: [u8; 32], retry_key: RetryIdentity, mut entries: Vec<ExpiryEntry>) -> Self {
        entries.sort();
        entries.dedup();
        Self {
            fence_lineage: None, blinding: None,
            database_id, retry_key,
            guards: Vec::new(),
            ops: vec![Mutation::SweepExpired(entries)], alternative: None, within: None,
        }
    }

    /// The entries of a nonempty, bounded, canonical sweep with no user operations or conditions.
    pub fn sweep_entries(&self) -> Option<&[ExpiryEntry]> {
        let [Mutation::SweepExpired(entries)] = self.ops.as_slice() else { return None };
        let header_ok = self.is_alone() && page::is_filled(entries.len(), SWEEP_PAGE_SIZE);
        let valid_keys = entries.iter().all(|entry| rtdb_value::place::split_key(&entry.key).is_some_and(|(place, id)| {
            submit_step::valid_sweep_key_parts(place.len(), id.len(), crate::model::MAX_KEY_BYTES)
        }));
        let ok = submit_step::admits_canonical_page(
            header_ok, true,
            page::ascends(entries, &|earlier: &ExpiryEntry, later: &ExpiryEntry| earlier < later), valid_keys,
        );
        ok.then_some(entries)
    }

    /// A reclamation page under `retry_key`. It deletes only rows still stored of a generation that has ended, and no generation
    /// begins twice, so a page ordered again under another key deletes nothing else.
    pub fn reclaim_bounds(database_id: [u8; 32], retry_key: RetryIdentity, mut rows: Vec<LedgerRow>) -> Self {
        rows.sort();
        rows.dedup();
        Self {
            fence_lineage: None, blinding: None,
            database_id, retry_key,
            guards: Vec::new(),
            ops: vec![Mutation::ReclaimBounds(rows)], alternative: None, within: None,
        }
    }

    /// The rows of a nonempty, bounded, canonical reclamation page with no user operations or conditions.
    pub fn bound_reclaim(&self) -> Option<&[LedgerRow]> {
        let [Mutation::ReclaimBounds(rows)] = self.ops.as_slice() else { return None };
        let ok = submit_step::admits_canonical_page(
            self.is_alone(), page::is_filled(rows.len(), SWEEP_PAGE_SIZE),
            page::ascends(rows, &|earlier: &LedgerRow, later: &LedgerRow| earlier < later),
            rows.iter().all(|row| crate::bound::end_key(&row.table, &row.key).is_some()),
        );
        ok.then_some(rows)
    }

    /// The ordinal of an operation of either branch that reclaims bound rows, which only the writer's page carries, alone.
    pub fn names_bound_reclaim(&self) -> Option<usize> {
        self.names(Ask::Reclaim)
    }

    /// A seeding page under `retry_key`. Its own mark is the seed row: a page counts only where that row stands at the page's
    /// start, so a page ordered again under another key counts no row twice.
    pub fn seed_bound(database_id: [u8; 32], retry_key: RetryIdentity, page: BoundSeedPage) -> Self {
        Self {
            fence_lineage: None, blinding: None,
            database_id, retry_key,
            guards: Vec::new(),
            ops: vec![Mutation::SeedBound(page)], alternative: None, within: None,
        }
    }

    /// The canonical seeding page of a submission that carries nothing else.
    pub fn bound_seed(&self) -> Option<&BoundSeedPage> {
        let [Mutation::SeedBound(page)] = self.ops.as_slice() else { return None };
        (self.is_alone() && page.valid()).then_some(page)
    }

    /// The ordinal of an operation of either branch that seeds a bound, which only the writer's page carries, alone.
    pub fn names_bound_seed(&self) -> Option<usize> {
        self.names(Ask::Seed)
    }

    pub fn expire_index_stage(database_id: [u8; 32], expiry: crate::model::IndexStageExpiry, attempt: [u8; 32]) -> Self {
        // The exact stage check makes retries idempotent even after the first receipt has retired.
        let mut front = [0; 30];
        front.copy_from_slice(&attempt[..30]);
        let payload = rtdb_value::codec::image(&stored::StageExpiry { stamp: expiry.stamp, attempt: front });
        #[allow(clippy::expect_used, reason = "The payload starts with a one, so it is not the zero payload that a perpetual key refuses.")]
        let retry_key = RetryIdentity::perpetual(payload).expect("index stage expiry payload is 63 non-zero bytes");
        Self {
            fence_lineage: None, blinding: None,
            database_id, retry_key, guards: Vec::new(), alternative: None, within: None,
            ops: vec![Mutation::ExpireIndexStage(expiry)],
        }
    }

    pub fn index_stage_expiry(&self) -> Option<&crate::model::IndexStageExpiry> {
        let [Mutation::ExpireIndexStage(expiry)] = self.ops.as_slice() else { return None; };
        let RetryIdentity::Perpetual(perpetual) = &self.retry_key else { return None; };
        let named = rtdb_value::codec::read_image(perpetual.payload()).is_ok_and(|key: stored::StageExpiry| key.stamp == expiry.stamp);
        submit_step::admits_stage_expiry(self.is_alone(), named).then_some(expiry)
    }

    pub fn names_index_expiry(&self) -> Option<usize> {
        self.names(Ask::ExpireStage)
    }

    /// The ordinal of an operation of either branch that sweeps, which only the writer's sweep carries, alone.
    pub fn names_sweep(&self) -> Option<usize> {
        self.names(Ask::Sweep)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Head {
    pub cut: LogCut,
    pub time: Option<Timestamp>,
}

/// Which list a refusal's mutation index addresses in a conditional submission.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum SubmitSite {
    Condition,
    Primary,
    Alternative,
}

impl From<Branch> for SubmitSite {
    fn from(branch: Branch) -> Self {
        match branch {
            Branch::Primary => Self::Primary,
            Branch::Alternative => Self::Alternative,
        }
    }
}

/// The most units of a hold that one refusal names ([`Refusal::HoldUnfound`]).
pub const MAX_UNFOUND: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Refusal {
    OutsideWindow(WindowSide),
    #[serde(skip)]
    GlobalChanged,
    #[serde(skip)]
    GlobalChangedAt { guard: usize },
    NotAfterPredecessor { predecessor: Timestamp },
    LeadsTooFar,
    ClockExhausted,
    BasisRetired { guard: usize, floor: Version },
    BasisAfterPredecessor { guard: usize, predecessor: Version },
    AssertFailed {
        guard: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        competitor: Option<u64>,
    },
    CounterBound { mutation: usize },
    CounterType { mutation: usize },
    /// Mutation `mutation` puts a zero vector into a column that an index searches by cosine distance, active or staged, or
    /// defines such an index over one that this batch puts or a column fills in. A zero vector has no distance to anything, so
    /// a search would leave its row out. A column without such an index takes it.
    ZeroVector { mutation: usize },
    RowDeadline { mutation: usize },
    /// Operation `mutation` of the selected arm writes a row already expired at the batch's commit time: a put whose
    /// `_expires` or an add whose resulting expiry is at or before it. Inside `Condition::Adds` the same case is false.
    Expired { mutation: usize },
    /// The selected arm's row-deadline edit `mutation` arms a deadline (a set or a move) on a row absent at the batch's
    /// commit time ([`Row::live_at`](crate::model::Row::live_at)): never put, removed by the batch, or expired.
    /// A row the batch itself puts or adds to counts as present. No deadline outlives its row, so none is armed without one.
    RowAbsent { mutation: usize },
    /// A guard, mutation or condition names a table no definition holds.
    UnknownTable { table: TableName },
    /// A define names an index that needs a live stage and complete coverage.
    IndexBuilding { mutation: usize, coverage: SectionCoverage },
    /// Another owner holds the live stage for an index the mutation names.
    StageHeld { mutation: usize, owner: Vec<u8> },
    /// A guard's predicate, a put's row or a definition does not fit its table.
    InvalidMutation { mutation: usize },
    /// A definition changes a defined table in a way that would discard or reinterpret its stored values.
    IncompatibleDefinition { mutation: usize, table: TableName },
    RetryUnverifiable { position: Version },
    KeyConflict,
    KeyExpired,
    InvalidKey,
    /// The selected arm's operation `mutation` puts a row whose units include `unit`, which an erase at or before the
    /// batch's position closed, its own erases included ([`crate::erased_units`]).
    Erased { mutation: usize, unit: Vec<u8> },
    /// The proposed unit at this index in the selected carrier is closed or the required live binding is absent.
    #[serde(skip)]
    BindingClosed {
        mutation: usize,
        binding_ref_index: usize,
        binding_ref: crate::erase::binding::BindingRef,
    },
    /// The live binding differs from the proposal at this index in the selected carrier.
    #[serde(skip)]
    BindingConflict {
        mutation: usize,
        current: crate::erase::binding::BoundUnit,
        binding_ref_index: usize,
        binding_ref: crate::erase::binding::BindingRef,
    },
    /// Mint a fresh unit and reseal before retrying this carrier. The submitted unit can never be proposed again.
    #[serde(skip)]
    BindingProposalExpired { mutation: usize, binding_ref_index: usize },
    /// Internal replan: the selected arm needs a current authorized read of this descendant's binding.
    #[serde(skip)]
    DescendantBindingUnread { bindings: Vec<crate::erase::binding::BindingRef>, branch: Branch },
    /// The retirement frontier passed the descendant probe while the carrier was being ordered.
    #[serde(skip)]
    BindingProbeRetired,
    /// The selected arm requires a binding read at the same predecessor.
    #[serde(skip)]
    BindingUnread { binding: crate::erase::binding::BindingRef, carrier: Key },
    /// Ordering control: retry the selected binding at a new predecessor after the outstanding decision settles.
    #[serde(skip)]
    BindingParked,
    /// A new wrapping generation is below this protection's inclusive floor at commit.
    GenerationBelowFloor { mutation: usize, protection: [u8; 32], generation: u64, floor: crate::generation_floor::GenerationFloor },
    #[serde(skip)]
    HistoryRegressed { head: Head },
    EvidenceUnavailable,
    /// The stored rows of `table` contradict each other or do not decode. The same request finds the same rows, so a retry does
    /// not help. The writer answers it as a fault of the server that applied nothing.
    #[serde(skip)]
    StoredContradiction { table: TableName },
    #[serde(skip)]
    ProtectedRowUnreadable,
    /// The witness or the held answer of `guard` can't be judged. `answer_floor` is the lowest position whose answers can
    /// still be held, where the answer is older than that.
    #[serde(skip)]
    InvalidReadWitness { guard: usize, answer_floor: Option<Version> },
    #[serde(skip)]
    ErasedAggregateField,
    /// The predicate of a guard compares a column with an operand of another kind. The detail names the guard, the column
    /// and both kinds.
    #[serde(skip)]
    InvalidPredicate { detail: String },
    At { site: SubmitSite, cause: Box<Self> },
    /// An embedded public submission must wait for an earlier public reservation.
    #[serde(skip)]
    ReservationDeferred { until: Timestamp },
    /// A write would take a declared total above its bound's maximum (SHARD-v2 R59, R45): judged at the commit, only after every
    /// other owner's headroom was folded back at one cut, and only for a writer cleared for the bound (one the bound is above owes
    /// the spend as debt instead, and is never refused on fit). It names the bound and carries the one fit/full bit, nothing of the
    /// total ([`Capacity`]).
    CapacityExceeded(Box<Capacity>),
    Unauthorized,
    #[serde(skip)]
    Unsupported { feature: Cow<'static, str> },
    /// Not an answer: the judge needs the bound rows at these storage keys, which the predecessor has not read. The resolver reads
    /// them and judges again at the same cut, so the outcome is the serial one (SHARD-v2 R59).
    #[serde(skip)]
    BoundUnread { keys: Vec<(TableName, Vec<u8>)> },
    /// The selected erase needs the predecessor slices at these exact generated `rtdb.held` keys.
    #[serde(skip)]
    HoldDestinationsUnread(BTreeSet<Vec<u8>>),
    /// More than one holder of the submitted unique index tuple would survive ordering.
    Duplicate {
        table: TableName,
        index: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mutation: Option<usize>,
    },
    /// The writer cannot observe the domain of an ordered constraint or condition.
    #[serde(skip)]
    ConstraintAboveWriter,
    /// The judge needs this exact signed-prefix count at the same predecessor.
    #[serde(skip)]
    UniqueUnread(BTreeSet<UniqueRead>),
    /// The reached scoped condition needs these exact predecessor rows.
    #[serde(skip)]
    ScopedHoldersUnread(BTreeSet<ScopedHolderRead>),
    /// The reached scoped condition must be prepared again from fresh exact holder evidence.
    #[serde(skip)]
    ScopedEvidenceMoved,
    /// The selected arm's predecessor guard evidence is needed before the decision can settle.
    #[serde(skip)]
    ArmObservationsUnread(Branch),
    /// An embedded wakeup was refused before its rows or receipt were published.
    #[serde(skip)]
    Wakeup(Box<rtdb_value::error::Anomaly>),
    Fence(crate::fence::FenceRefusal),
    #[serde(skip)]
    IncarnationChanged,
    #[serde(skip)]
    UnitIdTooShort,
    /// No version that the erase `mutation` closes carries a unit of its hold that stands ([`HeldUnit::Stands`]). Nothing is
    /// written or closed. The units are named by their places in the ascending order of [`Hold::on`], at most the first
    /// [`MAX_UNFOUND`] of them.
    #[serde(skip)]
    HoldUnfound { mutation: usize, places: Vec<u32> },
}

impl Refusal {
    pub fn at(self, site: SubmitSite) -> Self {
        if matches!(self, Self::UniqueUnread(_) | Self::ScopedHoldersUnread(_) | Self::ArmObservationsUnread(_) | Self::HoldDestinationsUnread(_)) { return self; }
        match self {
            Self::At { .. } | Self::ProtectedRowUnreadable | Self::StoredContradiction { .. } | Self::BoundUnread { .. } => self,
            cause => Self::At { site, cause: Box::new(cause) },
        }
    }

    pub fn site_and_cause(&self) -> (Option<SubmitSite>, &Self) {
        match self {
            Self::At { site, cause } => (Some(*site), cause),
            cause => (None, cause),
        }
    }

    /// Attribution for a denial in an ordered submit frame.
    pub fn bound_denial(&self) -> Option<(Branch, &CapacityDisclosure)> {
        let (site, cause) = self.site_and_cause();
        let kind = match site? {
            SubmitSite::Primary => submit_step::SiteKind::Primary,
            SubmitSite::Alternative => submit_step::SiteKind::Alternative,
            SubmitSite::Condition => submit_step::SiteKind::Condition,
        };
        let branch = match submit_step::denial_branch(kind)? {
            submit_step::ArmKind::Primary => Branch::Primary,
            submit_step::ArmKind::Alternative => Branch::Alternative,
        };
        match cause {
            Self::CapacityExceeded(capacity) => capacity.disclosure.as_ref().map(|disclosure| (branch, disclosure)),
            _ => None,
        }
    }
}

/// What a capacity refusal says (SHARD-v2 R59, R45): the bound's identity, which the refused write itself supplied (the table it
/// writes, the bounded total's index, the values of the bound's scope columns), and the one fit/full bit, present only for a writer
/// whose clearance dominates the bound's domain. A writer the bound is above is never refused on fit: its spend is owed as debt.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Capacity {
    /// The identity-free form carries no information about the bound or its occupants.
    pub disclosure: Option<CapacityDisclosure>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CapacityDisclosure {
    pub table: TableName,
    /// The bounded total's index.
    pub index: String,
    /// The values of the bound's `scope` columns in their declared order: the scope group the bound is held at.
    pub scope: Vec<TypedValue>,
    /// The fit/full bit (R45): `true` when the bound has no room for any positive spend, `false` when it has room, only less than
    /// the write asked for.
    pub full: bool,
    #[serde(default)]
    pub contributors: BoundContributors,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_crossing: Option<BoundCrossing>,
    /// The decided bound has no leased headroom: it takes charges at its parent, or it has no account yet.
    #[serde(default)]
    pub exact_bound: bool,
}

/// The first mutation whose signed prefix exceeds the available headroom of the refused group.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct BoundCrossing {
    pub site: SubmitSite,
    pub mutation_index: u32,
    pub headroom: u64,
}

/// Zero-based sources of the refused debit, in the selected mutation arm and the successful condition's add group.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct BoundContributors {
    pub mutations: BTreeSet<u32>,
    pub condition_adds: BTreeSet<u32>,
}

impl Capacity {
    /// The refusal of a spend of the bound `table`.`index` at `scope`, carrying the fit/full bit only where `cleared`.
    pub fn refused(table: TableName, index: String, scope: Vec<TypedValue>, cleared: bool, full: bool) -> Refusal {
        Self::with_contributors(table, index, scope, cleared, full, BoundContributors::default(), None, false)
    }

    pub(crate) fn with_contributors(
        table: TableName, index: String, scope: Vec<TypedValue>, cleared: bool, full: bool, contributors: BoundContributors,
        first_crossing: Option<BoundCrossing>, exact_bound: bool,
    ) -> Refusal {
        Refusal::CapacityExceeded(Box::new(Self {
            disclosure: cleared.then_some(CapacityDisclosure { table, index, scope, full, contributors, first_crossing, exact_bound }),
        }))
    }
}

/// The effect of one bounded add of the selected arm or of a successful condition.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AddResult {
    /// Zero-based index into the operations of the selected arm or the adds of the condition, as named by the receipt.
    pub mutation_ordinal: u32,
    pub effective_delta: i64,
}

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erasure;
pub use erasure::{erasure_at, erasure_bytes, erasure_id, erasure_of};

#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Recorded {
    Applied {
        head: Head,
        branch: Branch,
        batch_digest: Digest,
        adds: Vec<AddResult>,
        condition_adds: Vec<AddResult>,
        row_deadlines: Vec<RowDeadlineEdited>,
        cancelled: Vec<RowDeadlineCancelled>,
        erasures: Vec<[u8; 16]>,
        fit_denials: Vec<BoundGroup>,
        fences: Vec<crate::fence::FenceState>,
    },
    Refused {
        head: Head,
        cause: Refusal,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RetainedReceipt<R> {
    Comparable {
        fingerprint: Digest,
        recorded: R,
    },
    Redacted {
        position: Version,
    },
    Expired,
}

/// A stored version's time and transaction version, followed by its ordinal within that commit.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct VersionAt {
    pub system_from: Timestamp,
    pub version: u64,
    pub ordinal: u64,
}

impl From<VersionAt> for VersionName {
    fn from(at: VersionAt) -> Self { Self { time: at.system_from.0, version: at.version, ordinal: at.ordinal } }
}

/// The ends that the stored versions of one row have, for an erase of some of them. The `expires` table has one entry for each
/// end, whichever versions had it, and the entry names the row's key.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowEnds {
    /// Of the versions that the erase can name. One without an end is not listed.
    pub held: Vec<Ending>,
    /// Those of `held` that a version has which the erase can not name, a superseded one too.
    pub kept: BTreeSet<i64>,
    pub spans: RowSpans,
}

/// The spans that the stored versions of one row have ([`crate::model::SPAN`]), each by the digest that its `units` entry
/// begins with. The entry names the row's key, as that of an end does.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowSpans {
    /// Of the versions that the erase can name. One without a span is not listed.
    pub held: Vec<(VersionAt, [u8; 32])>,
    /// Those of `held` that a version has which the erase can not name.
    pub kept: BTreeSet<[u8; 32]>,
}

impl RowSpans {
    /// The spans whose entries go when `erased` go, where `put` are the spans that the same batch gives the row. Numbered in
    /// their order they go by the rule of the ends ([`ends_taken`]).
    pub fn taken(&self, erased: impl IntoIterator<Item = VersionAt>, put: impl IntoIterator<Item = [u8; 32]>) -> BTreeSet<[u8; 32]> {
        if self.held.is_empty() { return BTreeSet::new(); }
        let spans: BTreeSet<[u8; 32]> = self.held.iter().map(|(_, span)| *span).collect();
        let numbers: BTreeMap<[u8; 32], i64> = spans.into_iter().zip(0..).collect();
        let held: Vec<Ending> = self.held.iter()
            .filter_map(|(version, span)| Some(Ending { name: (*version).into(), at: *numbers.get(span)? })).collect();
        let kept: Vec<i64> = self.kept.iter().copied().chain(put).filter_map(|span| numbers.get(&span).copied()).collect();
        let erased: Vec<VersionName> = erased.into_iter().map(VersionName::from).collect();
        let taken = ends_taken(&held, &kept, &erased);
        numbers.into_iter().filter(|(_, number)| taken.contains(number)).map(|(span, _)| span).collect()
    }
}

impl RowEnds {
    /// The ends whose entries go when `erased` go, where `put` are the ends that the same batch gives the row
    /// ([`ends_taken`]).
    pub fn taken(&self, erased: impl IntoIterator<Item = VersionAt>, put: impl IntoIterator<Item = i64>) -> BTreeSet<i64> {
        if self.held.is_empty() { return BTreeSet::new(); }
        let erased: Vec<VersionName> = erased.into_iter().map(VersionName::from).collect();
        let kept: Vec<i64> = self.kept.iter().copied().chain(put).collect();
        ends_taken(&self.held, &kept, &erased).into_iter().collect()
    }
}

/// One stored version of a typed row that carries an erased unit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnitVersion {
    pub table: TableName,
    /// The storage key of the row it is a version of.
    pub key: Vec<u8>,
    pub version: VersionAt,
    pub units: BTreeSet<Vec<u8>>,
    /// The image a put stored. A delete has none, and a put of a dropped table or an earlier generation shows none: a hold
    /// copies that one from its captured evidence.
    pub row: Option<Row>,
    /// The position that wrote the version.
    pub origin: u64,
}

/// A version reached by the family mask outside the issuer's current rows.
#[derive(Clone, Debug)]
pub struct FamilyHoldVersion {
    pub source: UnitVersion,
    /// The writer of this version, which stays the same when its image is inherited.
    pub database: DatabaseId,
    pub label_column: Option<String>,
    /// Whether its held copy already lies at its owner below the decision (§2.10-H.15.7): a pre-copy committed it.
    pub presence: CopyPresence,
}

/// Where a held version's copy stands at the decision that holds it (§2.10-H.15.7). A pre-copied version is still judged (its
/// label), and its copy is written once: by the pre-copy, never again inline.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CopyPresence {
    /// Its copy rides in the decision.
    #[default]
    Absent,
    /// A pre-copy committed its copy below the decision.
    Present,
    /// A pre-copy committed its copy below the decision, and the version is also one of the issuer's own current versions,
    /// whose local copy the decision therefore does not write either.
    PresentLocal,
}

/// Changes at a guard's places after its basis, including whole-table changes (restore or schema).
/// For this guard, an identical image already recorded at an earlier or equal in-window position
/// also witnesses its subsequent removal. Never reuse that summary for a different basis.
#[derive(Clone, Debug, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TableChanges {
    pub images: Vec<(Version, Row)>,
    /// A selected address and valid slice whose image an ordered erase removed.
    pub redacted: Option<Version>,
    pub wholesale: Option<Version>,
    /// The versions that were live at the basis's time and carry an expiry, with every one that both the basis and the
    /// predecessor show: each that the guard's predicate matches and that has expired by the commit's time went absent
    /// without a write. One that only the basis shows is an image of its change.
    pub expiring: Vec<Row>,
}

impl TableChanges {
    /// An overwrite removes the original slice and can create two new slices.
    /// Filters may inspect either endpoint, even when the payload stays the same.
    pub fn overwrite(&mut self, at: Version, before: Row, edit: crate::model::ValidTime) {
        let Some(edges) = before.valid.overwrite_edges(edit) else { return; };
        for valid in edges.into_iter().flatten() {
            self.images.push((at, Row { valid, ..before.clone() }));
        }
        self.images.push((at, before));
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeError {
    /// The changes after the basis can no longer be told, and never will be. A guard at `floor` or after it is judged.
    Retired { floor: Version },
    /// The evidence could not be gathered. The same request may be answered later.
    Unavailable,
}

impl ChangeError {
    /// The history after `since` cannot tell what changed by `head`, the predecessor judged.
    pub fn untold(since: Version, head: Version) -> Self {
        match crate::judge::judge_step::newer_basis(since.0, head.0) {
            Some(basis) => Self::Retired { floor: Version(basis) },
            None => Self::Unavailable,
        }
    }
}

/// The immutable authorized view of one confirmed predecessor.
/// `changes` certifies complete coverage of `(after, head]` at the predicate's places or returns an error.
/// The receipt view applies retention at the last assigned batch time of this predecessor.
/// Its [`ErasedUnits`](crate::erase::ErasedUnits) port answers for every unit of each row the submission puts
/// and of each row it reads, as the erases ordered at or before the head closed them.
/// Its rows are the stored versions, whatever their `_expires`: the judge reads them only through its view at the
/// commit's time, which applies [`Row::live_at`](crate::model::Row::live_at) to every one.
pub trait Predecessor: crate::erase::ErasedUnits {
    /// A prefetched predecessor names the arm whose observations it loaded at this cut.
    fn arm_observations_loaded(&self, branch: Branch) -> bool;

    fn head(&self) -> Head;
    fn global_generation(&self, record: &GlobalRef) -> Option<Version>;
    /// Attributes a common guard at an owner that judged the complete submission order.
    fn global_guard_ordinal(&self, index: usize) -> Option<usize> { Some(index) }
    fn binding_time(&self) -> crate::erase::binding::BindingTime;
    fn binding_adoption(&self) -> Option<&crate::erase::binding::AdoptionEvidence>;
    fn unit_binding(&self, _binding: &crate::erase::binding::BindingRef, _carrier: &Key)
        -> Result<crate::erase::binding::BindingEvidence, Refusal>
    {
        Err(Refusal::EvidenceUnavailable)
    }
    fn generation_floor(&self, protection: &[u8; 32]) -> crate::generation_floor::GenerationFloor;
    fn label_column(&self, table: &TableName) -> Option<&str>;
    /// Check every live label the edit would displace, including a put's implicit point removal.
    fn require_series_labels(
        &self, _edit: &crate::instant::Edit, _admits: &dyn Fn(&crate::instant::Sample) -> bool,
    ) -> Result<(), Refusal> { Err(Refusal::EvidenceUnavailable) }
    fn receipt(&self, principal: &Digest, key: &RetryIdentity) -> Result<Option<RetainedReceipt<Recorded>>, Refusal>;
    /// The table's definition at the head; `None` for a table never defined or dropped.
    fn definition(&self, table: &TableName) -> Result<Option<&Defined>, Refusal>;
    /// The declared column keys from the ordered predecessor's active keyed enrollments.
    fn declared_wakeup_keys(&self, table: &TableName) -> &[crate::changes::DeclaredWakeupKey];
    /// The version of a row visible at the head, at the head's time in valid time.
    fn row(&self, table: &TableName, id: &[u8]) -> Result<Option<Row>, Refusal>;
    /// Every visible version of a row at the head, one per valid-time segment.
    fn versions(&self, table: &TableName, id: &[u8]) -> Result<Cow<'_, [Row]>, Refusal>;
    /// The columns that the versions of a row do not tell, because no reader decodes their cells. Only a row that nothing but an
    /// erase takes has any: its bounds that need such a column stay charged, since no group and no amount is guessed.
    fn unread_cells(&self, _table: &TableName, _key: &[u8]) -> Option<&BTreeSet<String>> { None }
    /// Physical identity of the predecessor event visible at `time`, even after its expiry.
    fn expiry_version(&self, table: &TableName, key: &[u8], time: i64) -> Result<rtdb_index::projection::VersionId, Refusal>;
    /// Live holders of one complete logical key prefix of a signed ordered index.
    fn unique_holders(&self, read: &UniqueRead) -> Result<u64, Refusal>;
    /// Live committed holder at this exact projection row key and instant.
    fn scoped_holder(&self, read: &ScopedHolderRead) -> Result<Option<(ScopedHolder, Row)>, Refusal>;
    /// Every version visible at the head that a guard's predicate may match, sought at the predicate's places alone.
    fn visible(&self, table: &TableName, predicate: &Predicate) -> Result<Vec<Cow<'_, Row>>, Refusal>;
    fn indexed_guard_selection(&self, predicate: &Predicate, since: Option<Version>) -> Result<&IndexedGuardSelection, IndexedGuardError>;
    /// What changed at the predicate's places after `after`, read from its table's change index.
    fn changes(&self, predicate: &Predicate, after: Version) -> Result<&TableChanges, ChangeError>;
    /// First conflicting commit or expiry for this authenticated derived read.
    fn witness_conflict(&self, sealed: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError>;
    fn answer_conflict(&self, sealed: &[u8], recipe: &[u8], time: Timestamp) -> Result<Option<Version>, WitnessError>;
    /// Every stored version, in every typed table, that carries one of the submission's erased units, sought through
    /// each table's unit index.
    fn unit_versions(&self) -> Result<&[UnitVersion], Refusal>;
    /// How many versions of a row that carry an erased unit [`Self::unit_versions`] leaves out. Only a store that
    /// [erases in parts](Self::erases_in_parts) leaves any out, and only of a row with more than one record names.
    fn unnamed_versions(&self, _table: &TableName, _key: &[u8]) -> usize { 0 }
    /// The ends of the versions of a row that [`Self::unit_versions`] names, and which of them another stored version has.
    fn row_ends(&self, table: &TableName, key: &[u8]) -> Result<RowEnds, Refusal>;
    /// Whether an erase of more versions than one record names may close its units and leave versions to later records
    /// ([`crate::erase::parts`]). Only a store that writes those records by itself answers true.
    fn erases_in_parts(&self) -> bool;
    /// Additional versions the selected erase must capture under a hold, from a complete family cut held through the decision.
    fn family_hold_versions(&self, units: &BTreeSet<Vec<u8>>) -> Result<Vec<FamilyHoldVersion>, Refusal>;
    /// A prefetched predecessor loads generated hold destinations before the judge reads their versions.
    fn require_hold_destinations(&self, keys: BTreeSet<Vec<u8>>) -> Result<(), Refusal>;
    /// Whether any ancestor can still accept writes, which prevents this database from issuing an erase.
    fn has_open_ancestor(&self) -> bool;
    /// Section coverage for a projection of the table's generation at the decision cut.
    fn coverage(&self, table: &TableName, identity: &[u8; 32]) -> Result<SectionCoverage, Refusal>;
    /// The row deadlines armed at the head (fired or not) on the row at storage key `key` of `table`, or with no key on
    /// every row of `table`, read for each row and table a branch may remove: the deadlines a removal cancels.
    fn row_deadlines(&self, table: &TableName, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>, Refusal>;
    /// Those of [`Self::row_deadlines`] on the row at `key` that ended before this batch by the clock alone, because the row
    /// showed an erased version since they were armed ([`rtdb_history::row_deadline::ended_slot::has_ended`]). An erase of
    /// `erased` that leaves the row without a version that stands ends them all: nothing would name its key afterwards.
    fn ended_deadlines(&self, table: &TableName, key: &[u8], erased: &[VersionAt]) -> Result<Vec<HeldDeadline>, Refusal>;
}

mod evidence;
pub use evidence::Evidence;

impl Evidence {
    /// Only the primary arm records its placements and ends the pins it replaces.
    /// A written alternative has its own effects but did not take the primary arm.
    pub fn applied_primary(&self) -> bool {
        matches!(self, Self::Applied { branch: Branch::Primary, .. })
    }

    /// Whether the kept receipt of an erasing `submit` tells its holder nothing but where it was applied. The receipt holds
    /// the request's fingerprint and the batch digest beside the retry key both are taken over, so whoever reads it can
    /// test guesses of anything else the request names: a guard's comparand, a written or deleted row, the other arm.
    /// So the request must be erases by unit and nothing else. Each erase's marker already keeps the digest of its unit.
    /// A cancelled deadline names an erased row.
    pub fn acknowledges_only(&self, submit: &Submit) -> bool {
        match self {
            Self::Applied { cancelled, .. } => page::tells_only_its_cut(
                submit.guards.len(), submit.alternative.is_some(), cancelled.len(), submit.ops.iter().all(|op| op.answers(Ask::Erase)),
            ),
            Self::Refused(_) | Self::Validated { .. } | Self::Unrecorded(_) => false,
        }
    }

    /// An unrecorded stale-order refusal leaves prior use of the key indeterminate.
    pub fn prior_use_unknown(&self) -> bool {
        matches!(self, Self::Unrecorded(refusal) if matches!(refusal.site_and_cause().1,
            Refusal::IncarnationChanged | Refusal::Fence(crate::fence::FenceRefusal::FencesUnenrolled { .. })))
    }

    /// The enclosing receipt supplies the original head, never the retry's
    /// current head. Applied evidence must agree before it can be projected.
    pub fn matches_recorded_head(&self, original: Head) -> bool { self.reply_cut(original).is_some() }

    /// The cut a reply names for this evidence, held by the record at `record` ([`reply_cut::named`]).
    fn reply_cut(&self, record: Head) -> Option<Head> {
        let stands = match self {
            Self::Applied { head, .. } => reply_cut::Stands::At(*head),
            Self::Refused(_) => reply_cut::Stands::Silent,
            Self::Validated { .. } | Self::Unrecorded(_) => reply_cut::Stands::Unrecorded,
        };
        reply_cut::named(stands, record, Head::eq)
    }

    /// The recorded outcome. A refused batch takes its cut from the enclosing receipt.
    pub fn recorded(&self, head: Head) -> Option<Recorded> {
        let head = self.reply_cut(head)?;
        match self {
            Self::Applied { head: _, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences } => Some(Recorded::Applied {
                head, branch: *branch, batch_digest: *batch_digest, adds: adds.clone(), row_deadlines: row_deadlines.clone(),
                condition_adds: condition_adds.clone(),
                cancelled: cancelled.clone(), erasures: erasures.clone(), fit_denials: fit_denials.clone(),
                fences: fences.clone(),
            }),
            Self::Refused(cause) => Some(Recorded::Refused { head, cause: cause.clone() }),
            Self::Validated { .. } | Self::Unrecorded(_) => None,
        }
    }
}

impl From<Recorded> for Evidence {
    fn from(recorded: Recorded) -> Self {
        match recorded {
            Recorded::Applied { head, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences } =>
                Self::Applied { head, branch, batch_digest, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, fences },
            Recorded::Refused { cause, .. } => Self::Refused(cause),
        }
    }
}

/// The transaction key a submission's receipt is recorded under: `H(principal ‖ retry_key)`, as the adapter erase scopes its
/// own, in the class and under the horizon of `retry_key` ([`RetryIdentity::receipt`]).
#[allow(clippy::expect_used, reason = "A receipt refuses only the zero digest. No input is known to give it, and one key must not stand for another.")]
pub fn receipt_key(principal: &Digest, retry_key: &RetryIdentity) -> RetryIdentity {
    retry_key.receipt(b"rtdb.adapter.v1.submit\0", principal).expect("SHA-256 digest is non-zero")
}

/// The digest an applied receipt names its batch by: SHA-256 of the submit frame its record carries.
pub fn batch_digest(frame: &[u8]) -> Digest {
    Sha256::digest(frame).into()
}

/// How a recorded definition stands to the table it defines.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Lineage {
    /// The table starts empty, every column with it.
    Fresh,
    /// The definition evolves the defined table and keeps its rows.
    /// `added` is the stored position of each column an earlier batch's define added; `adds` are the columns this
    /// batch's defines added, which the batch's own position records. `staged` are the indexes the table stages
    /// ([`Defined::staged`]), and `bounds` the generation of each bound the definition keeps ([`Defined::bounds`]).
    Evolves {
        added: BTreeMap<String, u64>, adds: BTreeSet<String>, staged: Vec<crate::model::StagedIndex>, bounds: BTreeMap<String, u64>,
    },
}

impl Lineage {
    pub fn evolves(&self) -> bool { matches!(self, Self::Evolves { .. }) }

    /// The defined table this lineage records for `def` at log position `position`.
    pub fn defined(&self, def: TableDef, position: u64, uncovered_fields: BTreeSet<String>) -> Defined {
        let mut defined = match self {
            Self::Fresh => Defined::fresh_at(def, position),
            Self::Evolves { added, adds, staged, bounds } => Defined {
                def,
                added: added.iter().map(|(name, at)| (name.clone(), *at)).chain(adds.iter().map(|name| (name.clone(), position))).collect(),
                staged: staged.clone(),
                bounds: bounds.clone(),
                uncovered_fields: BTreeSet::new(),
            },
        };
        defined.uncovered_fields = uncovered_fields;
        defined
    }
}

/// A predecessor event transferred from the signed expiry total into its carry.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct ExpiredEvent {
    pub key: Vec<u8>,
    pub version: rtdb_index::projection::VersionId,
    pub deadline: i64,
    pub group: Option<rtdb_index::kept_total::KeptGroup>,
}

/// One typed write a decided batch makes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum Write {
    InstantSeries(crate::instant::Edit),
    /// Records the definition, with the table's [`Lineage`].
    Define {
        #[serde(with = "crate::checkpoint::self_describing")]
        def: TableDef,
        #[serde(with = "crate::checkpoint::self_describing")]
        lineage: Lineage,
        visibility: Option<rtdb_value::scope::ScopeTagColumn>,
        uncovered_fields: BTreeSet<String>,
    },
    Drop(TableName),
    /// A whole row version, commit terms filled.
    Put { table: TableName, row: Row },
    /// Ends the row at storage key `key` over the indicated valid time. The removal depends on `units`.
    Delete { table: TableName, key: Vec<u8>, valid: DeleteValidTime, units: BTreeSet<Vec<u8>> },
    /// Ends the `expires` entries at `expiries` naming the row at storage key `key`, and touches no row: a sweep's
    /// ([`Mutation::SweepExpired`]), for a row it removes or a version no longer visible.
    EndExpiries { table: TableName, key: Vec<u8>, expiries: BTreeSet<i64> },
    /// The exact expired events whose signed entries this batch removes.
    FoldExpired { table: TableName, place: Vec<u8>, projection: Digest, events: BTreeSet<ExpiredEvent> },
    /// Erases exactly `versions` of the row at storage key `key`, the stored versions that carry an erased unit: each
    /// reads as a tombstone over its own valid-time slice from then on, and every other version of the row stays as it
    /// was. `units` are the erased units the row carried, whose unit index entries the erase ends. `ends_visible` is
    /// whether one of `versions` is the row's version visible at the batch's time, so that the row reads as absent then.
    /// `expiries` are the ends that no version left has ([`RowEnds::taken`]). Their `expires` entries name the row's key, so
    /// the erase takes them like those of its units. `spans` are the digests of the spans that no version left has
    /// ([`RowSpans::taken`]), whose entries go for the same reason.
    Erase {
        table: TableName, key: Vec<u8>, permit: [u8; 32], units: BTreeSet<Vec<u8>>, versions: Vec<VersionAt>, ends_visible: bool,
        expiries: BTreeSet<i64>, spans: BTreeSet<[u8; 32]>,
    },
    SetGlobal { key: Vec<u8>, value_digest: Digest },
}

/// The valid-time interval the delete covers at the delete's system time.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum DeleteValidTime {
    FromCommit,
    All,
    Interval(crate::model::ValidTime),
}

impl DeleteValidTime {
    /// What a delete of a row covers where its table has valid time or not.
    pub(crate) fn of(valid_time: bool) -> Self {
        match submit_step::delete_coverage(valid_time) {
            submit_step::DeleteCoverage::FromCommit => Self::FromCommit,
            submit_step::DeleteCoverage::All => Self::All,
        }
    }

    pub fn at(self, time: i64) -> crate::model::ValidTime {
        match self {
            Self::FromCommit => edit_time::deleted(true, time),
            Self::All => edit_time::deleted(false, time),
            Self::Interval(valid) => valid,
        }
    }
}

impl Write {
    /// The row the write makes visible or ends, if it names one.
    pub fn row_key(&self) -> Option<(&TableName, Vec<u8>)> {
        match self {
            Self::Put { table, row } => Some((table, row.key())),
            Self::Delete { table, key, .. } | Self::Erase { table, key, .. } => Some((table, key.clone())),
            Self::Define { .. } | Self::Drop(_) | Self::EndExpiries { .. } | Self::FoldExpired { .. } | Self::SetGlobal { .. } | Self::InstantSeries(_) => None,
        }
    }

    /// The address whose change a wakeup observes: the row that the write names, or the series that it edits.
    pub fn changed_address(&self) -> Option<(&TableName, Vec<u8>)> {
        match self {
            Self::InstantSeries(edit) => Some((&edit.table, edit.row_key())),
            write => write.row_key(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scoped_address_is_judged_by_shape_and_names_no_table_of_the_engine() {
        let address = |schema: &str, name: &str| ScopedUnique::awaiting(TableName::new(schema, name).unwrap(), "by_claim".into(), b"scope".to_vec());
        assert!(address("sys", "family_claim_handles").is_some());
        assert!(address("sys", "handles").is_some(), "a projection needs no naming convention");
        assert!(address("app", "family_claim_handles").is_some(), "a projection needs no schema of its own");
        assert!(address("rtdb", "held").is_none(), "the engine's own tables are no projection");
        assert!(ScopedUnique::awaiting(TableName::new("sys", "handles").unwrap(), String::new(), b"scope".to_vec()).is_none());
        assert!(ScopedUnique::awaiting(TableName::new("sys", "handles").unwrap(), "by_claim".into(), Vec::new()).is_none());
    }

    #[test]
    fn a_binding_and_an_erase_need_a_round_and_a_plain_write_does_not() {
        let table = TableName::new("app", "notes").unwrap();
        let row = PutRow {
            id: b"a".to_vec(), place: b"home".to_vec(), units: BTreeSet::new(), valid_from: None, valid_to: None, expires: None,
            columns: BTreeMap::new(), bound_debits: Default::default(),
        };
        assert!(!Mutation::Put { table: table.clone(), row: row.clone() }.needs_round());
        assert!(Mutation::PutBound { table, row, bindings: Vec::new() }.needs_round());
        assert!(Mutation::Erase(EraseUnits { units: BTreeSet::new(), permit: [0; 32], hold: None, requested_at: None }).needs_round());
    }

    #[test]
    fn a_deadline_edit_reads_unless_its_arm_writes_the_whole_row() {
        use rtdb_history::row_deadline::Edit;

        let table = TableName::new("app", "notes").unwrap();
        let put = |id: &[u8], valid_from| Mutation::Put { table: table.clone(), row: PutRow {
            id: id.to_vec(), place: b"home".to_vec(), units: BTreeSet::new(), valid_from, valid_to: None, expires: None,
            columns: BTreeMap::new(), bound_debits: Default::default(),
        } };
        let edit = |id: &[u8], edit| Mutation::RowDeadline(RowDeadlineEdit {
            address: RowDeadlineAddress {
                key: Key { table: table.table_ref(), bytes: row_key(b"home", id).into() }, role: "due".into(),
            },
            edit,
        });
        let event_id = uuid::Uuid::from_u128(1);
        let sets = [Edit::Set { at_micros: 5 }, Edit::SetAtCommit { plus_micros: 5 }, Edit::SetMinimum { at_micros: 5, plus_micros: 5 }];
        for set in sets {
            assert!(reads_rows(&[edit(b"a", set)]));
            assert!(reads_rows(&[put(b"b", None), edit(b"a", set)]));
            assert!(reads_rows(&[put(b"a", Some(Instant::At(9))), edit(b"a", set)]));
            assert!(!reads_rows(&[put(b"a", None), edit(b"a", set)]));
            assert!(!reads_rows(&[edit(b"a", set), put(b"a", None)]));
        }
        for named in [
            Edit::Move { event_id, at_micros: 5 }, Edit::MoveAtCommit { event_id, plus_micros: 5 }, Edit::Cancel { event_id },
        ] {
            assert!(reads_rows(&[put(b"a", None), edit(b"a", named)]));
        }
        assert!(!reads_rows(&[put(b"a", None)]));
    }

    #[test]
    fn deadline_slot_preview_uses_the_selected_receipt_and_keeps_the_exact_event_guard() {
        use rtdb_history::row_deadline::{Armed, Edit, Slot};
        use uuid::Uuid;

        let address = RowDeadlineAddress {
            key: Key { table: TableRef::new("public", "notes"), bytes: Bytes::from_static(b"row") },
            role: "due".into(),
        };
        let old_event = Uuid::from_u128(1);
        let armed = Armed { at_micros: 42, event_id: Uuid::from_u128(2) };
        let edit = RowDeadlineEdit {
            address: address.clone(), edit: Edit::MoveAtCommit { event_id: old_event, plus_micros: 2 },
        };
        let receipt = RowDeadlineEdited { mutation_ordinal: 0, address, armed: Some(armed), minimum_arm: None };
        let mut before = Slots::default();
        before.edit("due", Edit::Set { at_micros: 5 }, || old_event).unwrap();
        before.fire("due", old_event, 5).unwrap();

        let after = edit.preview_slots(before.clone(), &receipt).unwrap();
        assert_eq!(after.get("due"), Some(Slot::Armed(armed)));
        assert_eq!(edit.preview_slots(after, &receipt), Err(DeadlinePreviewError::Refused(SlotRefusal::StaleEvent)));
        let absolute = RowDeadlineEdit { edit: Edit::Move { event_id: old_event, at_micros: 41 }, ..edit };
        assert_eq!(absolute.preview_slots(before.clone(), &receipt), Err(DeadlinePreviewError::ReceiptMismatch));
        let unarmed = RowDeadlineEdited { armed: None, ..receipt };
        assert_eq!(absolute.preview_slots(before, &unarmed), Err(DeadlinePreviewError::Refused(SlotRefusal::StaleEvent)));
    }

    fn erase() -> Mutation { Mutation::Erase(EraseUnits { units: [b"subject".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None }) }

    fn delete() -> Mutation {
        Mutation::Delete { table: TableName { schema: "public".into(), name: "notes".into() }, place: b"p".to_vec(), id: b"a".to_vec(), units: BTreeSet::new() }
    }

    fn guarded(on_false: Vec<Mutation>) -> Alternative {
        let predicate = Predicate {
            table: TableName { schema: "public".into(), name: "notes".into() },
            places: [b"p".to_vec()].into(), families: BTreeSet::new(), valid: crate::filter::ValidSelect::All, filter: None,
        };
        Alternative { condition: Condition::Guards(AssertionGroup::new(vec![Guard::Absent { predicate }]).unwrap()), on_false }
    }

    fn adds(on_false: Vec<Mutation>) -> Alternative {
        let add = BoundedAdd {
            bound_debits: Default::default(),
            table: TableName { schema: "public".into(), name: "notes".into() },
            place: b"p".to_vec(), id: b"a".to_vec(), column: "n".into(), delta: 1, min: 0, max: 10, overflow: Overflow::Refuse,
            expires: None,
            units_on_create: BTreeSet::new(),
            bindings: Vec::new(),
        };
        Alternative { condition: Condition::Adds(BoundedAddGroup::new(vec![add]).unwrap()), on_false }
    }

    #[test]
    fn r97_admission_checks_erase_selectors_and_counter_creations() {
        use rtdb_value::error::{IncorrectKind, Kind};

        assert!(validate_unit_ids([&erase()], &[]).unwrap_err().is(&Kind::Incorrect(IncorrectKind::UnitIdTooShort)));
        let Condition::Adds(group) = adds(Vec::new()).condition else { unreachable!() };
        let mut add = group.adds()[0].clone();
        add.units_on_create.insert(vec![0; 7]);
        assert!(validate_unit_ids([], &[add.clone()]).is_err());
        assert!(validate_unit_ids([&Mutation::Add(add.clone())], &[]).is_err());
        add.units_on_create = [vec![0; 8]].into();
        assert!(validate_unit_ids([], &[add]).is_ok());
    }

    #[test]
    fn exact_generation_selectors_keep_distinct_closure_digests_and_raise_the_floor() {
        use rtdb_value::key_id::{GenerationUnit, KeyId};

        let previous = GenerationUnit { protection: [8; 32], generation: 1 };
        let next = GenerationUnit { generation: 2, ..previous };
        let submit = Submit {
            fence_lineage: None, blinding: None,
            database_id: [0; 32], retry_key: RetryIdentity::perpetual([1; 16]).unwrap(), guards: vec![], alternative: None, within: None,
            ops: vec![Mutation::Erase(EraseUnits {
                units: [previous.to_unit(), next.to_unit()].into(), permit: [7; 32], hold: None,
                requested_at: None,
            })],
        };
        let digests: BTreeSet<_> = submit.erased_units().iter().map(|unit| KeyId::of(unit)).collect();
        assert_eq!(digests.len(), 2);
        let floors = crate::generation_floor::GenerationFloors::of_arm(&submit.ops).purged();
        assert_eq!(floors.get(&previous.protection), Some(next.generation));
    }

    #[test]
    fn a_submit_erases_only_iff_it_has_an_operation_every_operation_of_either_branch_erases_and_its_condition_adds_nothing() {
        assert!(erases_only(&[erase()], None));
        assert!(erases_only(&[erase(), erase()], None));
        assert!(erases_only(&[erase()], Some(&guarded(vec![erase()]))));
        assert!(erases_only(&[], Some(&guarded(vec![erase()]))), "an erase-only alternative with no primary operation");
        assert!(!erases_only(&[], None), "no operation");
        assert!(!erases_only(&[], Some(&guarded(Vec::new()))), "no operation in either branch");
        assert!(!erases_only(&[erase(), delete()], None), "an erase beside a delete");
        assert!(!erases_only(&[delete()], None), "a delete");
        assert!(!erases_only(&[erase()], Some(&guarded(vec![delete()]))), "the alternative deletes");
        assert!(!erases_only(&[], Some(&guarded(vec![delete()]))), "an alternative that deletes, with no primary operation");
        assert!(!erases_only(&[erase()], Some(&adds(vec![erase()]))), "a condition that adds");
    }

    /// ix-placeset SHARD handoff (R43, R57 §3): the owners' parts of one indexed guard fold into one deduplicated destination set,
    /// an owner with no member adds none, and the registry evidence stays the deciding owner's.
    #[test]
    fn owner_parts_of_an_indexed_guard_union_their_destinations_once() {
        use crate::filter::{Filter, PlaceSetSelector, PlaceSetUnion, ValidSelect};

        let cut = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 3), system_time: Timestamp(30) };
        let guard = |destinations: &[&[u8]]| Predicate {
            table: TableName { schema: "public".into(), name: "notes".into() },
            places: BTreeSet::new(), families: BTreeSet::new(), valid: ValidSelect::All,
            filter: Some(Filter::PlaceSetUnion {
                union: PlaceSetUnion::new(destinations.iter().map(|place| PlaceSetSelector::ExactDestination(place.to_vec()))).unwrap(),
                residual: None,
            }),
        };
        let part = |destinations: &[&[u8]]| IndexedGuardBasis::capture(
            &guard(destinations), cut, 1, &ScopeFilter::Unrestricted,
            |_, _| unreachable!("an exact destination reads no registry"),
        ).unwrap();
        let mut deciding = part(&[b"a", b"b"]);
        let evidence = deciding.registry.cut();
        deciding.absorb(part(&[b"b", b"c"]));
        deciding.absorb(IndexedGuardBasis { data: None, ..part(&[b"z"]) });
        assert_eq!(deciding.data.as_ref().unwrap().places, BTreeSet::from([b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]));
        assert_eq!(deciding.registry.cut(), evidence);

        let mut empty = IndexedGuardBasis { data: None, ..part(&[b"z"]) };
        empty.absorb(part(&[b"c"]));
        assert_eq!(empty.data.unwrap().places, BTreeSet::from([b"c".to_vec()]), "an owner with no member takes the next owner's");
    }
}
