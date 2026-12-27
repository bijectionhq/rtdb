//! Resolves adapter submissions against one authenticated log predecessor.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use {rtdb_value::hash::Digest, rtdb_value::coord::Version};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind};
use rtdb_value::{labels::{DecisionSupport, DecisionVisibility, clearance::{Basis, basis}}, timestamp::Timestamp};
use crate::submit::{erasure_id, AddResult, Alternative, BoundedAdd, Branch, ChangeError, Condition, Guard, Head, Instant, Key, Lineage, Mutation, Predecessor, PutRow, Recorded, Refusal, HeldUnit, RetainedReceipt, RowDeadlineAddress, RowDeadlineCancelled, RowDeadlineEdit, RowDeadlineEdited, Submit, SubmitSite, Term, VersionAt, Write, DeleteValidTime, ExpiryEntry};
use crate::client_write::{self, Admitted};
use crate::generation_floor::{GenerationFloors, LiveGenerations};
use rtdb_index::{lifecycle::{Preparation, SectionCoverage, StageLease, stage_live_at}, total::Overflow};
use crate::submit::{edit_time::written, sorts::Ask};
use crate::submit::{ExpiredEvent, ScopedHolder, ScopedHolderRead, ScopedUnique, SubmitWork, UniqueCondition, UniqueRead, WitnessError};
use crate::held_losses::{LossKind, LossTally, MAX_UNFOUND};
use crate::query::tuple_expr::compare_values;
use crate::{erase::{hold_cover::covered, open_units::{Barred, open_in_ledger}, HELD_IMAGE, HOLD_ID, SOURCE_ID, held_attachments, held_image, hold_unit, valid_held_attachments}, filter::{Predicate, ValidSelect, places::each_pair}, model::{valid_time::{gap_at, kept_parts}, expiry_live_at, legal_hold_definition, ColumnType, Defined, IndexDef, Row, StagedIndex, TableDef, TableName, ValidTime, Value}};
use rtdb_value::{place::{row_key, split_key, with_row_key}, unit_digest::{GenerationUnit, is_held_preparation, is_held_source, is_held_unit}};
use sha2::{Digest as _, Sha256};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arm;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod bounded_add;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod conditional;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod evidence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod guard_reads;
mod fence;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_account;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unique;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unique_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod write_gate;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removals;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sweep_page;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replaced;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod told;
pub mod stage_rights;
pub use fence::judge_fence_claims;
mod bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod own_write;
pub use bounds::{StoredRows, goes_uncounted, settle_erased, stays_charged};

use arm::{AfterPass, Checked, Next, Pass, Reach, Together};
use guard_reads::{Claim, Places, reads, registry_at};
use own_write::{Ended, OwnTable};
use removals::{Names, Takes};
use replaced::{Edit, Standing, may_edit};
use told::Told;
use unique_read::{Counts, Named, counts};
use write_gate::Written;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod judge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w30_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w32_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod row_history;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staging;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod unchanged;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod woken;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOutcome {
    Writes {
        branch: Branch,
        writes: Vec<Write>,
        bindings: Vec<crate::erase::binding::CarrierBinding>,
        adds: Vec<AddResult>,
        condition_adds: Vec<AddResult>,
        row_deadlines: Vec<RowDeadlineEdited>,
        /// The row deadlines its removals cancelled, in the order of the removals.
        cancelled: Vec<RowDeadlineCancelled>,
        erasures: Vec<[u8; 16]>,
        /// What each erase took from the holds, by its operation. The transaction record keeps it beside the frame, and no
        /// answer to the commit names it.
        held_losses: BTreeMap<u32, crate::held_losses::HeldLosses>,
        /// How many versions its erases leave to later records ([`crate::erase::parts`]). The transaction record says so in an
        /// effect, and the frame does not repeat it.
        rows_owed: usize,
        /// How many of the copies in `held_losses` stand already, in records ahead of this one ([`crate::submit::CopyPresence`]).
        /// The transaction record says so in an effect.
        copies_ahead: u64,
        fit_denials: Vec<crate::submit::BoundGroup>,
    },
    Refused(Refusal),
}

#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreparedBatch {
    predecessor: Head,
    position: Version,
    time: Timestamp,
    observed: Timestamp,
    principal: Digest,
    retry_key: rtdb_value::retry_identity::RetryIdentity,
    fingerprint: Digest,
    outcome: BatchOutcome,
    reclaimed_bounds: Vec<Write>,
}

impl PreparedBatch {
    /// Native bound maintenance committed with a capacity refusal.
    pub fn reclaimed_bounds(&self) -> &[Write] { &self.reclaimed_bounds }
    fn rebind_binding_puts(writes: &mut [Write], position: Version) -> Option<()> {
        use crate::erase::binding;
        for write in writes {
            if let Write::Put { table, row } = write && binding::is_system_table(table) {
                let issued = i64::try_from(position.0).ok()?;
                *row.columns.get_mut(binding::ISSUED)? = Value::Int64(issued);
            }
        }
        Some(())
    }

    fn rebind_deadline_events(
        row_deadlines: &mut [RowDeadlineEdited],
        fingerprint: &Digest,
        time: Timestamp,
        position: Version,
    ) {
        for edit in row_deadlines {
            if let Some(armed) = &mut edit.armed {
                armed.event_id = deadline_event(fingerprint, time, position, edit.mutation_ordinal);
            }
        }
    }

    fn rebind_outcome_position(
        outcome: &mut BatchOutcome,
        fingerprint: &Digest,
        time: Timestamp,
        position: Version,
    ) -> Option<()> {
        let BatchOutcome::Writes { writes, row_deadlines, .. } = outcome else { return Some(()); };
        Self::rebind_binding_puts(writes, position)?;
        Self::rebind_deadline_events(row_deadlines, fingerprint, time, position);
        Some(())
    }

    /// Binds the decided batch to its reserved log position without changing the cut its guards observed.
    pub fn at_log_position(mut self, position: Version) -> Option<Self> {
        if !decision_step::log_position_advance_ok(position.0, self.position.0) { return None; }
        self.predecessor.cut.through = position.previous()?;
        self.position = position;
        Self::rebind_outcome_position(&mut self.outcome, &self.fingerprint, self.time, position)?;
        Some(self)
    }

    pub fn predecessor(&self) -> Head {
        self.predecessor
    }
    pub fn position(&self) -> Version {
        self.position
    }
    pub fn time(&self) -> Timestamp {
        self.time
    }
    pub fn observed(&self) -> Timestamp {
        self.observed
    }
    pub fn principal(&self) -> &Digest {
        &self.principal
    }
    pub fn retry_key(&self) -> &rtdb_value::retry_identity::RetryIdentity {
        &self.retry_key
    }
    pub fn fingerprint(&self) -> &Digest {
        &self.fingerprint
    }
    pub fn outcome(&self) -> &BatchOutcome {
        &self.outcome
    }
    pub fn into_outcome(self) -> BatchOutcome {
        self.outcome
    }
}

#[must_use]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Resolution {
    Replay(Recorded),
    Validated {
        head: Head,
        branch: Branch,
    },
    Append(PreparedBatch),
}

fn retired(index: usize) -> impl Fn(ChangeError) -> Refusal {
    move |error| match error {
        ChangeError::Retired { floor } => Refusal::BasisRetired { guard: index, floor },
        ChangeError::Unavailable => Refusal::EvidenceUnavailable,
    }
}

fn unjudged(guard: usize) -> impl Fn(WitnessError) -> Refusal {
    move |error| match error {
        WitnessError::Invalid => Refusal::InvalidReadWitness { guard, answer_floor: None },
        WitnessError::TooOld { answer_floor } => Refusal::InvalidReadWitness { guard, answer_floor: Some(answer_floor) },
        WitnessError::EvidenceUnavailable => Refusal::EvidenceUnavailable,
    }
}

/// The predecessor as a batch judges it, at its commit time: every row it answers is live then ([`Row::live_at`]), so
/// no guard, add base, condition or write of the batch sees a row expired at its commit, swept or not.
/// The judge reads the predecessor's rows through this view alone.
struct AtCommit<'v, V> {
    view: &'v V,
    visibility: &'v DecisionVisibility,
    work: Option<&'v SubmitWork>,
    generations: Option<LiveGenerations<'v>>,
    /// The batch's assigned history time.
    time: i64,
}

impl<'v, V: Predecessor> AtCommit<'v, V> {
    fn definition(&self, table: &TableName) -> Result<Option<&'v Defined>, Refusal> { self.view.definition(table) }

    fn require_visible(&self, table: &TableName, row: &Row) -> Result<(), Refusal> {
        self.require_label(self.view.label_column(table), row)
    }

    fn require_label(&self, column: Option<&str>, row: &Row) -> Result<(), Refusal> {
        let label = column.and_then(|column| row.visibility_label(column));
        self.visibility.require(column.is_some(), label).map_err(|_| Refusal::ProtectedRowUnreadable)
    }

    /// The row at storage key `key` live at the commit's time.
    fn row(&self, def: &TableDef, key: &[u8]) -> Result<Option<Row>, Refusal> {
        // Predecessor::row uses the head time, which can precede a valid-time boundary.
        let table = &def.table;
        let row = if def.valid_time() {
            self.stored_row(table, key)?
        } else {
            self.view.row(table, key)?
        };
        self.live_row(self.view.label_column(table), row)
    }

    fn live_row(&self, column: Option<&str>, stored: Option<Row>) -> Result<Option<Row>, Refusal> {
        let row = stored.filter(|row| row.live_at(self.time));
        if let Some(row) = &row { self.require_label(column, row)?; }
        Ok(row)
    }

    /// The valid time of a row made where no live slice holds the commit's time: the gap between the live `slices` on both
    /// sides. An expired slice is absent, so the new row covers it. A table without valid time has no other slice to keep.
    fn free_span<'r>(&self, def: &TableDef, slices: impl FnOnce() -> Result<Cow<'r, [Row]>, Refusal>) -> Result<ValidTime, Refusal> {
        if !def.valid_time() { return Ok(ValidTime::ALWAYS); }
        let live: Vec<ValidTime> = slices()?.iter().filter(|row| row.live_at(self.time)).map(|row| row.valid).collect();
        Ok(gap_at(&live, self.time))
    }

    fn slice(&self, rows: &[Row]) -> Option<Row> {
        rows.iter().find(|row| row.valid.contains(self.time)).cloned()
    }

    /// The original stored slice at ordering, even if its expiry has elapsed.
    fn stored_row(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        Ok(self.slice(&self.view.versions(table, key)?))
    }

    /// A governed field or procedure observes occupancy even when no live row supplies a label.
    fn clear_point(&self, column: &str, place: &[u8]) -> Result<(), Refusal> {
        if column == crate::model::PLACE {
            self.visibility.require(true, Some(place))
        } else {
            self.visibility.clear(true, DecisionSupport::Open)
        }.map_err(|_| Refusal::ProtectedRowUnreadable)
    }

    fn writes_label(&self, label: Option<&[u8]>) -> bool {
        write_gate::authorized(label, |label| self.visibility.admits_write_label(label))
    }

    fn require_write_label(&self, label: Option<&[u8]>) -> Result<(), Refusal> {
        self.writes_label(label).then_some(()).ok_or(Refusal::ProtectedRowUnreadable)
    }

    fn require_change(&self, written: Written<'_>) -> Result<(), Refusal> {
        write_gate::may_change(written, self.visibility.writes_every_label(), |label| self.visibility.admits_write_label(label))
            .then_some(()).ok_or(Refusal::ProtectedRowUnreadable)
    }

    /// The caller may write `row`, whose table is labelled by `column`.
    fn require_row_write(&self, column: Option<&str>, row: &Row) -> Result<(), Refusal> {
        self.require_change(column.map_or(Written::Open, |column| Written::Row(row.visibility_label(column))))
    }

    /// The caller may write every live version that `put` replaces: of the `stored` versions at its key, those that overlap
    /// its valid time. Where the place is the label, they all have the label of `put`, and are not read.
    fn require_replaced_writes(&self, column: Option<&str>, put: &Row, stored: impl FnOnce() -> Result<Vec<Row>, Refusal>) -> Result<(), Refusal> {
        if column.is_none_or(|column| column == crate::model::PLACE) || self.visibility.writes_every_label() { return Ok(()); }
        self.require_edit(column, Edit::OverLive(put.valid), &stored()?)
    }

    /// The caller may write every version that a removal over `ended` ends: of the `stored` versions at its key, those that
    /// overlap it.
    fn require_ended_writes(&self, column: Option<&str>, ended: ValidTime, stored: impl FnOnce() -> Result<Vec<Row>, Refusal>) -> Result<(), Refusal> {
        if column.is_none() || self.visibility.writes_every_label() { return Ok(()); }
        self.require_edit(column, Edit::OverEvery(ended), &stored()?)
    }

    /// The caller may write each of the `stored` versions that `edit` takes from.
    fn require_edit(&self, column: Option<&str>, edit: Edit, stored: &[Row]) -> Result<(), Refusal> {
        let held: Vec<Standing> = stored.iter().map(|row| Standing {
            valid: row.valid, live: row.live_at(self.time), writable: self.require_row_write(column, row).is_ok(),
        }).collect();
        may_edit(edit, &held).then_some(()).ok_or(Refusal::ProtectedRowUnreadable)
    }

    /// The caller may add to the counter at `place`. An add states no label, so a new counter has one only from its place.
    fn require_counter_write(&self, column: Option<&str>, place: &[u8], live: Option<&Row>) -> Result<(), Refusal> {
        self.require_change(column.map_or(Written::Open, |column| Written::Row(replaced::label(
            column == crate::model::PLACE, place, live.and_then(|row| row.visibility_label(column)),
        ))))
    }

    /// Where the place is the label, the caller may write at `place`. This is asked before any row is read.
    fn require_place_write(&self, column: Option<&str>, place: &[u8]) -> Result<(), Refusal> {
        if column == Some(crate::model::PLACE) { self.require_change(Written::Row(Some(place))) } else { Ok(()) }
    }

    /// Place, pinned id and valid time delimit the observation even when a predecessor supplies
    /// a whole place's change history. Only inspect the residual filter after visibility succeeds.
    fn guard_matcher<'a>(&'a self, predicate: &'a Predicate) -> impl Fn(&Row) -> Result<bool, Refusal> + 'a {
        let addresses = predicate.erased_addresses();
        move |row| {
            if !addresses.admits_row(row) {
                return Ok(false);
            }
            self.require_visible(&predicate.table, row)?;
            Ok(predicate.matches(row))
        }
    }

    /// Keep checking visibility after a match: an unreadable candidate refuses the whole decision.
    fn any_visible(&self, predicate: &Predicate, judged: &Predicate) -> Result<bool, Refusal> {
        let selected = self.guard_matcher(judged);
        judge_step::any_matches(&self.view.visible(&predicate.table, predicate)?, |row| Ok(row.live_at(self.time) && selected(row)?))
    }

    /// Clears a guard's predicate before any row it names is read (trust.allium `DecisionClearance`): a restricted
    /// table's rows are inspected only at places the caller reads by construction or at keys the submission writes
    /// with admitted labels. Any other support refuses here, whatever the table holds, and so does an indexed
    /// place set whose registry the caller cannot read wholesale.
    fn clear(&self, predicate: &Predicate, written: &WrittenKeys) -> Result<(), Refusal> {
        let refused = |_| Refusal::ProtectedRowUnreadable;
        let column = self.view.label_column(&predicate.table);
        let closed = predicate.closed_places();
        let writes = self.visibility.restricts_table(column.is_some())
            && closed.zip(predicate.pinned_ids()).is_some_and(|(places, ids)| written.covers(&predicate.table, places, &ids));
        let support = match (basis(writes, column == Some(crate::model::PLACE), closed.is_some()), closed) {
            (Basis::Written, _) => DecisionSupport::Written,
            (Basis::Labels, Some(places)) => DecisionSupport::Labels(places),
            (Basis::Labels | Basis::Open, _) => DecisionSupport::Open,
        };
        self.visibility.clear(column.is_some(), support).map_err(refused)?;
        for (_, membership) in predicate.memberships() {
            let registry = membership.registry;
            let column = self.view.label_column(&registry.table);
            let place = BTreeSet::from([registry.place.clone()]);
            let support = if column == Some(crate::model::PLACE) { DecisionSupport::Labels(&place) } else { DecisionSupport::Open };
            self.visibility.clear(column.is_some(), support).map_err(refused)?;
        }
        Ok(())
    }

    /// Whether the caller reads each row that `predicate` can select by the row's place alone. An erase takes the label of a row
    /// but not its place, so such a caller also hears of an erased row.
    fn reads_by_place(&self, predicate: &Predicate) -> bool {
        self.view.label_column(&predicate.table) == Some(crate::model::PLACE)
            && predicate.closed_places().is_some_and(|places| self.visibility.clear(true, DecisionSupport::Labels(places)).is_ok())
    }

    /// Whether the request itself establishes write authority at `place` of `table`: the label a put there carries, or
    /// the place of a table labelled by its place, is one the caller may write.
    fn authorizes_write(&self, table: &TableName, place: &[u8], put: Option<&PutRow>) -> bool {
        let Some(column) = self.view.label_column(table) else { return true };
        self.writes_label(replaced::label(column == crate::model::PLACE, place, put.and_then(|row| stated_label(row, column))))
    }
}

/// The label that a put states in `column`. A term that isn't a binary value states none.
fn stated_label<'a>(put: &'a PutRow, column: &str) -> Option<&'a [u8]> {
    match put.columns.get(column) {
        Some(Term::Value(Value::Binary(label))) => Some(label.as_slice()),
        _ => None,
    }
}

/// The keys the submission writes in any arm with a label the request itself admits, by table: the one support beyond
/// the caller's readable labels that a guard may disclose (trust.allium `DecisionClearance`).
/// Any arm suffices: a caller that may write a key can always name it in the arm a guard selects, so requiring every
/// arm would withhold nothing.
struct WrittenKeys(BTreeMap<TableName, BTreeSet<Vec<u8>>>);

impl WrittenKeys {
    fn of<V: Predecessor>(view: &AtCommit<'_, V>, submit: &Submit) -> Self {
        let mut keys = Self(BTreeMap::new());
        let mut write = |table: &TableName, place: &[u8], id: &[u8], put: Option<&PutRow>| {
            if view.authorizes_write(table, place, put) {
                keys.0.entry(table.clone()).or_default().insert(row_key(place, id));
            }
        };
        for op in submit.all_ops() {
            match op {
                Mutation::Put { table, row } | Mutation::PutBound { table, row, .. } => write(table, row.place.as_slice(), row.id.as_slice(), Some(row)),
                Mutation::Delete { table, place, id, .. } | Mutation::Retract { table, place, id, .. } => write(table, place.as_slice(), id.as_slice(), None),
                Mutation::Delta(d) => write(&d.table, d.place.as_slice(), d.id.as_slice(), None),
                Mutation::Add(add) => write(&add.table, add.place.as_slice(), add.id.as_slice(), None),
                _ => {}
            }
        }
        for add in submit.selected_adds(Branch::Primary) {
            write(&add.table, add.place.as_slice(), add.id.as_slice(), None);
        }
        keys
    }

    /// Whether the submission writes the key of every id of `ids` at every place of `places`.
    fn covers(&self, table: &TableName, places: &BTreeSet<Vec<u8>>, ids: &BTreeSet<Vec<u8>>) -> bool {
        self.0.get(table).is_some_and(|written| {
            let (places, ids): (Vec<_>, Vec<_>) = (places.iter().collect(), ids.iter().collect());
            each_pair(&places, &ids, |place, id| written.contains(&row_key(place, id)))
        })
    }
}

/// The first position in `(since, head]` that conflicts with `guard`, or `None` when it holds.
/// A row expired at the commit's time is absent to an `absent` guard, and one that expired since an `unchanged`
/// guard's basis conflicts with it at the head.
fn guard_conflict<V: Predecessor>(
    view: &AtCommit<'_, V>, head: Head, guard: &Guard, index: usize, written: &WrittenKeys,
) -> Result<Option<Version>, Refusal> {
    if let Some(work) = view.work { work.guard_checked(); }
    let mut guard_def = None;
    if let Some(predicate) = guard.predicate() {
        let def = &view.definition(&predicate.table)?.ok_or_else(|| Refusal::UnknownTable { table: predicate.table.clone() })?.def;
        // Escrow maintenance has no changes or places index, including on refused arms.
        if !decision_step::guard_table_admitted(def.instant_series(), crate::bound::is_bound_table(&predicate.table)) {
            return Err(Refusal::InvalidMutation { mutation: index });
        }
        if predicate.has_membership() { predicate.check_read(def) } else { predicate.check(def) }
            .map_err(|_| match predicate.mistyped_operand(def) {
                Some(operand) => Refusal::InvalidPredicate { detail: format!("Guard {index}: {operand}") },
                None => Refusal::InvalidMutation { mutation: index },
            })?;
        view.clear(predicate, written)?;
        guard_def = Some(def);
    }
    let indexed = |predicate: &Predicate, since| view.view.indexed_guard_selection(predicate, since).map_err(|error| match error {
        crate::submit::IndexedGuardError::InvalidPredicate => Refusal::InvalidMutation { mutation: index },
        crate::submit::IndexedGuardError::History(error) => retired(index)(error),
    });
    match guard {
        Guard::Absent { predicate } => {
            // Such a claim would always hold, whatever its caller meant to claim.
            if let Some(def) = guard_def && let Some(unmet) = predicate.unmet(def) {
                return Err(Refusal::InvalidPredicate { detail: format!("Guard {index}: {unmet}") });
            }
            let claim = Claim::Absent;
            let places = if predicate.has_membership() {
                Places::Registry(indexed(predicate, registry_at(claim).map(Version))?.data.as_ref())
            } else { Places::Own(predicate) };
            // The read clock belongs to the assertion even when its registry selected no places.
            if predicate.valid.before_present(view.time) { return Ok(Some(head.cut.through)); }
            let Some(asked) = reads(claim, predicate.valid.is_present(), places) else { return Ok(None); };
            let predicate = asked.of;
            let judged = predicate.with_valid(predicate.valid.at_commit(view.time));
            Ok(view.any_visible(predicate, &judged)?.then_some(head.cut.through))
        }
        Guard::Unchanged { predicate, since } => {
            let since = Version(*since);
            let predecessor = head.cut.through;
            if let Err(predecessor) = judge_step::check_unchanged_basis(predecessor.0, since.0) {
                return Err(Refusal::BasisAfterPredecessor { guard: index, predecessor: Version(predecessor) });
            }
            let claim = Claim::Unchanged { since: since.0 };
            let (places, registry_changed) = if predicate.has_membership() {
                let selection = indexed(predicate, registry_at(claim).map(Version))?;
                if !evidence::is_of_window(since.0, predecessor.0, selection.registry_changed.map(|at| at.0), None, None) {
                    return Err(Refusal::EvidenceUnavailable);
                }
                (Places::Registry(selection.data.as_ref()), selection.registry_changed)
            } else { (Places::Own(predicate), None) };
            // A present selection is judged through the commit's own instant: a changed version that holds anywhere
            // from the read's present to it, or a stored one that holds at only one of them.
            let Some(question) = unchanged::Question::at(predicate.valid.present(), view.time) else { return Ok(Some(predecessor)); };
            let Some(asked) = reads(claim, predicate.valid.is_present(), places) else { return Ok(registry_changed); };
            let read = asked.of;
            let after = asked.after.ok_or(Refusal::EvidenceUnavailable)?;
            let changes = view.view.changes(read, Version(after)).map_err(retired(index))?;
            let (wholesale, redacted) = (changes.wholesale.map(|at| at.0), changes.redacted.map(|at| at.0));
            if !evidence::is_of_window(since.0, predecessor.0, None, wholesale, redacted) {
                return Err(Refusal::EvidenceUnavailable);
            }
            let stored = if asked.standing { view.view.visible(&read.table, read)? } else { Vec::new() };
            let images: Vec<(u64, &Row)> = changes.images.iter().map(|(at, row)| (at.0, row)).collect();
            let expiring: Vec<&Row> = changes.expiring.iter().collect();
            let stored: Vec<&Row> = stored.iter().map(Cow::as_ref).collect();
            // The question asks the valid time, so the matcher asks every other term of the predicate.
            let every_time = read.with_valid(ValidSelect::All);
            let chosen = view.guard_matcher(&every_time);
            let conflict = unchanged::unchanged_conflict(
                &question,
                unchanged::Shown {
                    registry: registry_changed.map(|at| at.0),
                    wholesale,
                    redacted,
                    images: &images,
                    expiring: &expiring,
                    stored: &stored,
                },
                since.0, predecessor.0,
                |row| unchanged::Seen { from: row.valid.from, to: row.valid.to, expires: row.expires, admitted: read.valid.admits(&row.valid) },
                |row| chosen(row),
            ).map_err(|refused| refused.unwrap_or(Refusal::EvidenceUnavailable))?;
            if evidence::tells_of_an_erase(since.0, redacted) && !view.reads_by_place(read) {
                view.visibility.require(view.view.label_column(&read.table).is_some(), None)
                    .map_err(|_| Refusal::ProtectedRowUnreadable)?;
            }
            // The erased image can no longer show whether a row filter selected it, so a filtered guard conflicts too.
            Ok(conflict.map(Version))
        }
        Guard::Global { record, generation } => {
            if view.view.global_generation(record) != Some(*generation) {
                return Err(match view.view.global_guard_ordinal(index) {
                    Some(guard) => Refusal::GlobalChangedAt { guard },
                    None => Refusal::GlobalChanged,
                });
            }
            Ok(None)
        }
        Guard::Witnessed { sealed } => view.view.witness_conflict(sealed, Timestamp(view.time)).map_err(unjudged(index)),
        Guard::Answer { sealed, recipe } => view.view.answer_conflict(sealed, recipe, Timestamp(view.time)).map_err(unjudged(index)),
    }
}

fn int64_column(def: &TableDef, column: &str, mutation: usize) -> Result<(), Refusal> {
    let declared = def.column(column);
    let is_int64 = declared.is_some_and(|c| c.ty == ColumnType::Int64);
    match decision_step::int64_column_verdict(declared.is_some(), is_int64) {
        decision_step::ColumnTypeVerdict::Ok => Ok(()),
        decision_step::ColumnTypeVerdict::CounterType => Err(Refusal::CounterType { mutation }),
        decision_step::ColumnTypeVerdict::InvalidMutation => Err(Refusal::InvalidMutation { mutation }),
    }
}

fn counter_value(row: Option<&Row>, column: &str, mutation: usize) -> Result<i64, Refusal> {
    let (kind, val) = match row.and_then(|row| row.columns.get(column)) {
        None | Some(Value::Null) => (decision_step::CounterCellKind::MissingOrNull, 0),
        Some(Value::Int64(value)) => (decision_step::CounterCellKind::Int64, *value),
        Some(_) => (decision_step::CounterCellKind::Other, 0),
    };
    match decision_step::counter_value_verdict(kind, val) {
        decision_step::CounterValueVerdict::Value(v) => Ok(v),
        decision_step::CounterValueVerdict::WrongType => Err(Refusal::CounterType { mutation }),
    }
}

fn required_sum(before: i64, delta: i64, min: i64, max: i64, mutation: usize) -> Result<i64, Refusal> {
    bounded_add::checked(before, delta, min, max).ok_or(Refusal::CounterBound { mutation })
}

fn has_invalid_unit_len(units: &BTreeSet<Vec<u8>>) -> bool {
    units.iter().any(|unit| judge_w30_step::misses_unit_length(unit.len(), crate::model::MAX_KEY_BYTES))
}

/// An add's checks against its table: an `Int64` column, ordered bounds, and an expiry only in a table with a lifetime.
fn checked_add(def: &TableDef, add: &BoundedAdd, mutation: usize) -> Result<(), Refusal> {
    int64_column(def, &add.column, mutation)?;
    if add.min > add.max { return Err(Refusal::CounterBound { mutation }); }
    if add.expires.is_some() && !def.expires { return Err(Refusal::InvalidMutation { mutation }); }
    let verdict = decision_step::checked_add_verdict(
        def.instant_series(), add.min, add.max, add.expires.is_some(), def.expires,
        add.units_on_create.len(), crate::model::MAX_ROW_UNITS, has_invalid_unit_len(&add.units_on_create),
    );
    match verdict {
        decision_step::CheckedAddVerdict::Ok => Ok(()),
        decision_step::CheckedAddVerdict::CounterBound => Err(Refusal::CounterBound { mutation }),
        decision_step::CheckedAddVerdict::InvalidMutation => Err(Refusal::InvalidMutation { mutation }),
    }
}

/// The expiry of the row an add writes over `live`, the row live at the commit's time: a created row takes the add's,
/// and a live row keeps the later of its own and the add's, so an expiry only ever rises; no expiry is later than every
/// instant.
fn added_expiry(live: Option<&Row>, requested: Option<i64>) -> Option<i64> {
    judge_step::counter_expiry(live.map(|row| row.expires), requested)
}

/// The row that an add starts from where none is live, over `valid`.
fn created_row(add: &BoundedAdd, valid: ValidTime) -> Row {
    Row {
        id: add.id.clone(),
        place: add.place.clone(),
        units: add.units_on_create.clone(),
        valid,
        expires: None,
        columns: Default::default(),
    }
}

/// The row an add writes: `row`, live or created, with the column moved, expiring at `expires`.
fn added_row(mut row: Row, add: &BoundedAdd, next: i64, expires: Option<i64>) -> Row {
    row.expires = expires;
    row.columns.insert(add.column.clone(), Value::Int64(next));
    row
}

#[test]
fn updating_an_owned_counter_keeps_other_fields_and_live_units() {
    let add = BoundedAdd {
        table: TableName::new("app", "notes").unwrap(),
        place: b"p".to_vec(), id: b"a".to_vec(), column: "n".into(),
        delta: 1, min: 0, max: 10, overflow: Overflow::Refuse, expires: None,
        units_on_create: BTreeSet::new(), bindings: Vec::new(), bound_debits: Default::default(),
    };
    let mut row = added_row(created_row(&add, ValidTime::ALWAYS), &add, 1, Some(10));
    assert_eq!(added_expiry(None, Some(5)), Some(5));
    assert_eq!(added_expiry(Some(&row), Some(5)), Some(10));
    assert_eq!(added_expiry(Some(&row), None), Some(10));
    assert_eq!(added_expiry(Some(&row), Some(20)), Some(20));
    row.columns.insert("text".into(), Value::Utf8("kept".into()));
    row.units.insert(b"live".to_vec());
    let updated = added_row(row, &add, 2, Some(20));
    assert_eq!(updated.columns["n"], Value::Int64(2));
    assert_eq!(updated.columns["text"], Value::Utf8("kept".into()));
    assert_eq!(updated.units, BTreeSet::from([b"live".to_vec()]));
    assert_eq!(updated.expires, Some(20));
}

/// The writes of a `Condition::Adds`, or `None` when it is false: an add leaves its bounds, or would write a row already
/// expired at the commit's time. [`conditional::Adds`] decides that.
fn conditional_adds<V: Predecessor>(view: &AtCommit<'_, V>, group: &crate::submit::BoundedAddGroup) -> Result<Option<Vec<Write>>, Refusal> {
    use crate::procedure::Invocation;
    let live_plan = match &group.procedure {
        Some(Invocation::Recorded(_)) => return Err(Refusal::EvidenceUnavailable),
        Some(Invocation::Live { plan, amount, .. }) => Some((plan.as_ref(), *amount)),
        None => None,
    };
    let mut judged = conditional::Adds::new();
    let writes = judged_adds(view, group.adds(), live_plan.map(|(plan, _)| plan), &mut judged)?;
    Ok(held_writes(&judged, live_plan, writes))
}

/// The opening row of each cell and the write that holds its accumulated edits. The opening decides each distinct cell and its
/// expiry independently. Only the output image accumulates edits, so its index stands here instead of a clone.
type AddRows<'a> = BTreeMap<(&'a TableName, Vec<u8>), (Option<Row>, Option<usize>)>;

/// The definition and the label of the table of an add, for a caller that may write there.
fn admitted_add<'v, V: Predecessor>(
    view: &AtCommit<'v, V>, add: &BoundedAdd, planned: bool, mutation: usize,
) -> Result<(&'v TableDef, Option<&'v str>), Refusal> {
    if let Some(work) = view.work { work.mutation_checked(); }
    // A condition is judged before any binding is ordered, so its adds carry none.
    if !add.bindings.is_empty() { return Err(Refusal::InvalidMutation { mutation }); }
    let def = &view.definition(&add.table)?.ok_or_else(|| Refusal::UnknownTable { table: add.table.clone() })?.def;
    checked_add(def, add, mutation)?;
    let labelled = view.view.label_column(&add.table);
    view.require_place_write(labelled, &add.place)?;
    if planned && let Some(column) = labelled { view.clear_point(column, &add.place)?; }
    Ok((def, labelled))
}

fn opened_row<'r, 'a, V: Predecessor>(
    view: &AtCommit<'_, V>, rows: &'r mut AddRows<'a>, def: &TableDef, add: &'a BoundedAdd,
) -> Result<&'r mut (Option<Row>, Option<usize>), Refusal> {
    let key = row_key(&add.place, &add.id);
    Ok(match rows.entry((&add.table, key)) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => {
            let opening = view.row(def, &entry.key().1)?;
            entry.insert((opening, None))
        }
    })
}

/// A procedure shows what it read, so its caller may write the label of the opening, and no unit of it is closed.
fn require_planned_opening<V: Predecessor>(
    view: &AtCommit<'_, V>, labelled: Option<&str>, add: &BoundedAdd, live: Option<&Row>, mutation: usize,
) -> Result<(), Refusal> {
    if let Some(column) = labelled {
        view.require_write_label(judge_w32_step::governing_label(
            column == crate::model::PLACE, add.place.as_slice(), live.and_then(|row| row.visibility_label(column)),
        ))?;
    }
    if let Some(row) = live { unclosed(view.view, &BTreeSet::new(), &row.units, mutation)?; }
    Ok(())
}

/// The write of each cell whose adds all hold. `judged` records what every add met, also where an earlier one failed.
fn judged_adds<V: Predecessor>(
    view: &AtCommit<'_, V>, adds: &[BoundedAdd], plan: Option<&crate::procedure::Plan>, judged: &mut conditional::Adds,
) -> Result<Vec<Write>, Refusal> {
    let mut writes = Vec::with_capacity(adds.len());
    let mut rows = AddRows::new();
    for (mutation, add) in adds.iter().enumerate() {
        let (def, labelled) = admitted_add(view, add, plan.is_some(), mutation)?;
        let (opening, last) = opened_row(view, &mut rows, def, add)?;
        let live = opening.as_ref();
        view.require_counter_write(labelled, &add.place, live)?;
        if plan.is_some() { require_planned_opening(view, labelled, add, live, mutation)?; }
        let previous = counter_value(live, &add.column, mutation)?;
        let accepted = match plan {
            Some(plan) => plan.accepts_state(previous).ok_or(Refusal::CounterBound { mutation })?,
            None => true,
        };
        // A false cell cannot conceal unavailable evidence for a later cell. A live opening cannot expire by extension. A
        // missing opening must qualify independently, even when an earlier cell already created this output row.
        let Some(next) = judged.judge(conditional::CellAdd {
            previous, delta: add.delta, min: add.min, max: add.max, live: live.is_some(),
            unexpired: expiry_live_at(add.expires, view.time), accepted,
        }) else { continue };
        write_add(view, def, (add, next, mutation), live, last, &mut writes)?;
    }
    Ok(writes)
}

/// Writes the row of `add` at its count `next`, over what an earlier add of the condition wrote there or else over its opening.
fn write_add<V: Predecessor>(
    view: &AtCommit<'_, V>, def: &TableDef, (add, next, mutation): (&BoundedAdd, i64, usize), live: Option<&Row>,
    last: &mut Option<usize>, writes: &mut Vec<Write>,
) -> Result<(), Refusal> {
    let accumulated = match *last {
        None => None,
        Some(index) => {
            let Some(Write::Put { row, .. }) = writes.get(index) else { return Err(Refusal::EvidenceUnavailable) };
            Some(row)
        }
    };
    let base = conditional::base(live.is_some(), accumulated.map(|row| row.units == add.units_on_create))
        .ok_or(Refusal::InvalidMutation { mutation })?;
    let edited = match base {
        conditional::Base::Written => accumulated,
        conditional::Base::Opening => live,
        conditional::Base::Created => None,
    };
    let expires = added_expiry(edited, add.expires);
    let base = match edited {
        Some(row) => row.clone(),
        None => created_row(add, view.free_span(def, || view.view.versions(&add.table, &row_key(&add.place, &add.id)))?),
    };
    let row = added_row(base, add, next, expires);
    *last = Some(writes.len());
    writes.push(Write::Put { table: add.table.clone(), row });
    Ok(())
}

/// The writes of a condition whose adds hold, and which the guest of its procedure accepts.
fn held_writes(
    judged: &conditional::Adds, live_plan: Option<(&crate::procedure::Plan, i64)>, writes: Vec<Write>,
) -> Option<Vec<Write>> {
    let guest = live_plan.and_then(|(plan, amount)| plan.guest().map(|(vm, limits)| (vm, amount, limits)));
    let accepts = || guest.is_none_or(|(vm, amount, limits)| {
        let inputs: Vec<i64> = judged.cells().iter().map(|cell| cell.previous).collect();
        vm.accepts(&inputs, amount, limits)
    });
    (judged.hold() && accepts()).then_some(writes)
}

fn conditional_assertions<V: Predecessor>(
    view: &AtCommit<'_, V>, head: Head, assertions: &[Guard], first_index: usize, written: &WrittenKeys,
) -> Result<Option<Vec<Write>>, Refusal> {
    match require_guards(view, head, first_index, assertions, written) {
        Ok(()) => Ok(Some(vec![])),
        Err(Refusal::AssertFailed { .. }) => Ok(None),
        Err(refused) => Err(refused),
    }
}

fn classify_guard_result(
    result: Result<Option<Version>, Refusal>,
) -> Result<(judge_step::GuardCheck, bool), Refusal> {
    match result {
        Ok(None) => Ok((judge_step::GuardCheck::Passed, false)),
        Ok(Some(at)) => Ok((judge_step::GuardCheck::Conflict { at: at.0 }, false)),
        Err(Refusal::BasisAfterPredecessor { predecessor, .. }) => {
            Ok((judge_step::GuardCheck::BasisAfterPredecessor { predecessor: predecessor.0 }, true))
        }
        Err(Refusal::BasisRetired { floor, .. }) => {
            Ok((judge_step::GuardCheck::BasisRetired { floor: floor.0 }, true))
        }
        Err(Refusal::EvidenceUnavailable) => Ok((judge_step::GuardCheck::EvidenceUnavailable, true)),
        Err(other) => Err(other),
    }
}

fn require_guards<'guard, V: Predecessor>(
    view: &AtCommit<'_, V>, head: Head, first_index: usize, guards: impl IntoIterator<Item = &'guard Guard>,
    written: &WrittenKeys,
) -> Result<(), Refusal> {
    let guards = guards.into_iter();
    let mut checks = Vec::with_capacity(guards.size_hint().0);
    for (index, guard) in guards.enumerate() {
        let (check, stop) = classify_guard_result(guard_conflict(view, head, guard, first_index + index, written))?;
        checks.push(check);
        if stop { break; }
    }
    judge_step::fold_guards(&checks).map_err(|refusal| match refusal {
        judge_step::GuardRefusal::BasisAfterPredecessor { guard, predecessor } => {
            Refusal::BasisAfterPredecessor { guard: first_index + guard, predecessor: Version(predecessor) }
        }
        judge_step::GuardRefusal::BasisRetired { guard, floor } => Refusal::BasisRetired { guard: first_index + guard, floor: Version(floor) },
        judge_step::GuardRefusal::EvidenceUnavailable => Refusal::EvidenceUnavailable,
        judge_step::GuardRefusal::AssertFailed { guard, competitor } => Refusal::AssertFailed {
            guard: first_index + guard,
            competitor: Some(competitor),
        },
    })
}

fn require_arm_observations<V: Predecessor>(
    judged: &AtCommit<'_, V>, head: Head, submit: &Submit, outcome: &BatchOutcome,
) -> Result<(), Refusal> {
    let selected = match outcome {
        BatchOutcome::Writes { branch, .. } => *branch,
        BatchOutcome::Refused(cause) => match cause.site_and_cause().0 {
            Some(SubmitSite::Primary) => Branch::Primary,
            Some(SubmitSite::Alternative) => Branch::Alternative,
            _ => return Err(Refusal::EvidenceUnavailable),
        },
    };
    require_observed_arm(judged, head, submit, selected)
}

fn require_observed_arm<V: Predecessor>(
    judged: &AtCommit<'_, V>, head: Head, submit: &Submit, selected: Branch,
) -> Result<(), Refusal> {
    let mut observations = submit.arm_observations(selected).peekable();
    if observations.peek().is_some() {
        if !judged.view.arm_observations_loaded(selected) {
            return Err(Refusal::ArmObservationsUnread(selected));
        }
        let written = WrittenKeys::of(judged, submit);
        require_guards(judged, head, submit.observation_offset(selected), observations, &written)?;
    }
    Ok(())
}

// Only a primary candidate can carry successful condition writes.
// A sweep, a bound reclamation or a bound's seeding has already expanded its one operation into maintenance writes.
enum Candidate {
    Primary(Vec<Write>),
    Alternative,
    Sweep(Vec<Write>),
}

fn select_maintenance_writes<V: Predecessor>(view: &AtCommit<'_, V>, head: Head, submit: &Submit) -> Result<Option<Candidate>, Refusal> {
    if let Some(entries) = submit.sweep_entries() {
        return sweep_expired(view, entries).map(|w| Some(Candidate::Sweep(w)));
    }
    if let Some(rows) = submit.bound_reclaim() {
        return bounds::reclaim(view, rows).map(|w| Some(Candidate::Sweep(w)));
    }
    if let Some(page) = submit.bound_seed() {
        return bounds::seed(view, head, page).map(|w| Some(Candidate::Sweep(w)));
    }
    Ok(None)
}

fn selected<V: Predecessor>(view: &AtCommit<'_, V>, head: Head, submit: &Submit) -> Result<Candidate, Refusal> {
    let written = WrittenKeys::of(view, submit);
    require_guards(view, head, 0, &submit.guards, &written)?;
    if let Some(maintenance) = select_maintenance_writes(view, head, submit)? {
        return Ok(maintenance);
    }
    let Some(alternative) = &submit.alternative else {
        return Ok(Candidate::Primary(Vec::new()));
    };
    let conditional_writes = match &alternative.condition {
        Condition::Guards(group) => conditional_assertions(view, head, group.guards(), submit.guards.len(), &written)?,
        Condition::Adds(group) => conditional_adds(view, group).map_err(|cause| cause.at(SubmitSite::Condition))?,
        Condition::RequireUnique(_) | Condition::RequireUniqueAll(_) | Condition::AdmittedBoundFit(_) | Condition::ScopedUnique(_) => Some(Vec::new()),
    };
    Ok(match conditional_writes {
        Some(writes) => Candidate::Primary(writes),
        None => Candidate::Alternative,
    })
}

pub fn deadline_event(fingerprint: &Digest, time: Timestamp, position: Version, ordinal: u32) -> uuid::Uuid {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/row-deadline\0");
    digest.update(fingerprint);
    digest.update(time.0.to_be_bytes());
    digest.update(position.0.to_be_bytes());
    digest.update(ordinal.to_be_bytes());
    let bytes: Digest = digest.finalize().into();
    let mut event = [0; 16];
    event.copy_from_slice(&bytes[..16]);
    uuid::Builder::from_custom_bytes(event).into_uuid()
}

/// The ordinal by which the receipt of `edit` names its operation. Refused where the edit has no well-formed address.
fn deadline_ordinal(edit: &RowDeadlineEdit, ordinal: usize) -> Result<u32, Refusal> {
    use rtdb_history::row_deadline::{MAX_ROW_DEADLINE_KEY_BYTES, valid_role};
    if !decision_step::row_deadline_edit_valid(valid_role(&edit.address.role), edit.address.key.bytes.len(), MAX_ROW_DEADLINE_KEY_BYTES) {
        return Err(Refusal::RowDeadline { mutation: ordinal });
    }
    judge_w29_step::operation_ordinal(ordinal).ok_or(Refusal::RowDeadline { mutation: ordinal })
}

pub fn row_deadline_receipt(
    edit: &RowDeadlineEdit, ordinal: usize, fingerprint: &Digest, time: Timestamp, position: Version,
) -> Result<RowDeadlineEdited, Refusal> {
    use crate::submit::DeadlineMinimumArm;
    use rtdb_history::row_deadline::Edit;
    let mutation_ordinal = deadline_ordinal(edit, ordinal)?;
    let armed = settled_deadline(edit, ordinal, mutation_ordinal, fingerprint, time, position)?;
    let minimum_arm = match (edit.edit, armed) {
        (Edit::SetMinimum { at_micros, .. }, Some(armed)) => Some(if armed.at_micros == at_micros {
            DeadlineMinimumArm::Absolute
        } else {
            DeadlineMinimumArm::CommitRelative
        }),
        _ => None,
    };
    Ok(RowDeadlineEdited { mutation_ordinal, address: edit.address.clone(), armed, minimum_arm })
}

/// The deadline that `edit` leaves armed once its commit has a time. `None` where it cancels one.
fn settled_deadline(
    edit: &RowDeadlineEdit, ordinal: usize, mutation_ordinal: u32, fingerprint: &Digest, time: Timestamp, position: Version,
) -> Result<Option<rtdb_history::row_deadline::Armed>, Refusal> {
    use rtdb_history::row_deadline::{Armed, CommitTimeTerms, Edit, valid_time};
    let invalid = || Refusal::RowDeadline { mutation: ordinal };
    let relative_instant = |plus_micros| Instant::CommitTime { plus_micros }.at_commit(time);
    let slot_edit = edit.edit.resolve_relative(|terms| Some(match terms {
        CommitTimeTerms::Offset(plus_micros) => relative_instant(plus_micros),
        CommitTimeTerms::Minimum { at_micros, plus_micros } => at_micros.min(relative_instant(plus_micros)),
    })).ok_or_else(invalid)?;
    let armed = match slot_edit {
        Edit::Set { at_micros } | Edit::Move { at_micros, .. } if valid_time(at_micros) =>
            Some(Armed { at_micros, event_id: deadline_event(fingerprint, time, position, mutation_ordinal) }),
        Edit::Cancel { event_id } if !event_id.is_nil() => None,
        _ => return Err(invalid()),
    };
    if moves_unnamed(slot_edit) { return Err(invalid()); }
    Ok(armed)
}

/// Whether an edit moves a deadline without naming the event that it moves.
fn moves_unnamed(edit: rtdb_history::row_deadline::Edit) -> bool {
    judge_w29_step::moves_unnamed(match edit {
        rtdb_history::row_deadline::Edit::Move { event_id, .. } => Some(event_id.is_nil()),
        _ => None,
    })
}

#[derive(Clone, Copy)]
struct BatchIdentity<'a> {
    fingerprint: &'a Digest,
    time: Timestamp,
    position: Version,
}

impl BatchIdentity<'_> {
    /// The row a put writes, commit terms filled and validated against its table.
    fn row(&self, def: &TableDef, put: &PutRow, mutation: usize) -> Result<Row, Refusal> {
        let invalid = || Refusal::InvalidMutation { mutation };
        let valid = written(def.valid_time(), put.valid_from, put.valid_to, self.time).ok_or_else(invalid)?;
        let row = resolve_put(put, self.time, self.position, valid);
        row.conforms(def).map_err(|_| invalid())?;
        Ok(row)
    }

}

fn resolve_put(put: &PutRow, time: Timestamp, position: Version, valid: ValidTime) -> Row {
    let columns = put.columns.iter().map(|(name, term)| {
        let value = match term {
            Term::Value(value) => value.clone(),
            Term::CommitTime { plus_micros } => Value::Timestamp(Instant::CommitTime { plus_micros: *plus_micros }.at_commit(time)),
            Term::CommitPosition => Value::Int64(i64::try_from(position.0).unwrap_or(i64::MAX)),
        };
        (name.clone(), value)
    }).collect();
    Row {
        id: put.id.clone(),
        place: put.place.clone(),
        units: put.units.clone(),
        valid,
        expires: put.expires.map(|instant| instant.at_commit(time)),
        columns,
    }
}

/// The batch's view of definitions and rows: the predecessor at the commit's time overlaid with the batch's earlier
/// writes.
struct Overlay<'v, V> {
    view: &'v AtCommit<'v, V>,
    defs: BTreeMap<TableName, Option<TableDef>>,
    /// The indexes that each table of `defs` stages.
    staged: BTreeMap<TableName, Vec<StagedIndex>>,
    visibility: BTreeMap<TableName, String>,
    /// Tables this batch dropped or defined anew, which start empty.
    fresh: BTreeSet<TableName>,
    /// Tables this batch put a row version of.
    put: BTreeSet<TableName>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<Row>>,
    reaction_keys: BTreeMap<(TableName, Vec<u8>), Vec<Vec<u8>>>,
}

impl<'v, V: Predecessor> Overlay<'v, V> {
    fn new(view: &'v AtCommit<'v, V>) -> Self {
        Self { view, defs: BTreeMap::new(), staged: BTreeMap::new(), visibility: BTreeMap::new(), fresh: BTreeSet::new(), put: BTreeSet::new(),
            rows: BTreeMap::new(), reaction_keys: BTreeMap::new() }
    }

    fn guard_reaction_keys(&mut self, write: &Write) -> Result<(), Refusal> {
        let Write::Put { table, row } = write else { return Ok(()); };
        let keys = self.view.view.declared_reaction_keys(table);
        if keys.is_empty() { return Ok(()); }
        let label_column = self.label_column(table);
        self.view.require_label(label_column, row)?;
        let refused = |error| Refusal::Reaction(Box::new(error));
        let row_key = row.key();
        if let Some(first) = self.reaction_keys.get(&(table.clone(), row_key.clone())) {
            for (key, original) in keys.iter().zip(first) {
                if key.encode_row(row).map_err(refused)? != *original {
                    return Err(refused(key.changed()));
                }
            }
        } else {
            let previous = self.view.view.versions(table, &row_key)?;
            for prior in previous.iter() {
                self.view.require_visible(table, prior)?;
            }
            let values = keys.iter().map(|key| key.guard_put(previous.iter(), row)).collect::<rtdb_value::error::Result<_>>()
                .map_err(refused)?;
            self.reaction_keys.insert((table.clone(), row_key), values);
        }
        Ok(())
    }

    fn definition(&self, table: &TableName) -> Result<Option<TableDef>, Refusal> {
        match self.defs.get(table) {
            Some(def) => Ok(def.clone()),
            None => Ok(self.view.definition(table)?.map(|defined| defined.def.clone())),
        }
    }

    fn defined(&self, table: &TableName) -> Result<TableDef, Refusal> {
        self.definition(table)?.ok_or_else(|| Refusal::UnknownTable { table: table.clone() })
    }

    /// The row at storage key `key` live at the commit's time.
    fn row(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        let stored = self.stored(table, key)?;
        self.view.live_row(self.label_column(table), stored)
    }

    /// Refuses `row`, which `mutation` puts, where an index of its table searches by the direction of a vector that is zero.
    /// A staged index counts from its stage on: the sections of later writes are its own, and its build does not see them.
    fn searchable(&self, table: &TableName, def: &TableDef, row: &Row, mutation: usize) -> Result<(), Refusal> {
        let zero = |index: &IndexDef| index.undirected(|column| row.columns.get(column));
        let live = |staged: &[StagedIndex]| staged.iter()
            .any(|stage| stage_live_at(self.view.time, stage.expires_at_micros) && zero(&stage.index));
        let staged = match self.staged.get(table) {
            Some(staged) => live(staged),
            None => self.view.definition(table)?.is_some_and(|defined| live(&defined.staged)),
        };
        if decision_step::overlay_searchable_refuses(staged, def.indexes.iter().any(zero)) {
            return Err(Refusal::ZeroVector { mutation });
        }
        Ok(())
    }

    /// Refuses a definition with an index that searches by the direction of a zero vector, which this batch put into the table
    /// before or which a column has for the rows from before it. The build of an index stops at the rows of earlier batches.
    fn builds(&self, def: &TableDef, mutation: usize) -> Result<(), Refusal> {
        let filled = |column: &str| def.column(column).and_then(|column| column.backfill.as_ref());
        let zero = |index: &IndexDef| index.undirected(filled) || self.rows.iter().filter(|((table, _), _)| *table == def.table)
            .flat_map(|(_, rows)| rows).any(|row| index.undirected(|column| row.columns.get(column)));
        if def.indexes.iter().any(zero) { return Err(Refusal::ZeroVector { mutation }); }
        Ok(())
    }

    fn label_column(&self, table: &TableName) -> Option<&str> {
        self.visibility.get(table).map(String::as_str).or_else(|| self.view.view.label_column(table))
    }

    /// The row at storage key `key` as stored, live or expired.
    fn stored(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        Ok(self.view.slice(&self.slices(table, key)?))
    }

    fn slices(&self, table: &TableName, key: &[u8]) -> Result<Cow<'_, [Row]>, Refusal> {
        let cached = self.rows.get(&(table.clone(), key.to_vec()));
        match decision_step::overlay_table_slices_source(cached.is_some(), self.fresh.contains(table)) {
            decision_step::OverlaySliceSource::Overlay => Ok(Cow::Borrowed(cached.map_or(&[][..], Vec::as_slice))),
            decision_step::OverlaySliceSource::FreshEmpty => Ok(Cow::Borrowed(&[])),
            decision_step::OverlaySliceSource::Predecessor => self.view.view.versions(table, key),
        }
    }

    fn replace(&mut self, table: &TableName, key: Vec<u8>, valid: ValidTime, put: Option<Row>) -> Result<(), Refusal> {
        let slices = if !decision_step::overlay_replace_reads_prior(valid == ValidTime::ALWAYS) {
            Cow::Borrowed(&[][..])
        } else {
            self.slices(table, &key)?
        };
        let held: Vec<ValidTime> = slices.iter().map(|row| row.valid).collect();
        let mut kept: Vec<Row> = kept_parts(&held, valid).into_iter()
            .map(|(slice, valid)| Row { valid, ..slices[slice].clone() }).collect();
        kept.extend(put);
        self.rows.insert((table.clone(), key), kept);
        Ok(())
    }

    fn record_define(&mut self, def: &TableDef, lineage: &Lineage, visibility: Option<&rtdb_value::labels::Visibility>) {
        let table = def.table.clone();
        if let Some(visibility) = visibility {
            self.visibility.insert(table.clone(), visibility.column.clone());
        }
        if decision_step::overlay_define_clears_rows(lineage.evolves()) {
            self.rows.retain(|(name, _), _| *name != table);
            self.fresh.insert(table.clone());
            self.put.remove(&table);
        }
        self.staged.insert(table.clone(), match lineage {
            Lineage::Fresh => Vec::new(),
            Lineage::Evolves { staged, .. } => staged.clone(),
        });
        self.defs.insert(table, Some(def.clone()));
    }

    fn record_drop(&mut self, table: &TableName) {
        self.rows.retain(|(name, _), _| name != table);
        self.fresh.insert(table.clone());
        self.put.remove(table);
        self.staged.remove(table);
        self.defs.insert(table.clone(), None);
    }

    fn record(&mut self, write: &Write) -> Result<(), Refusal> {
        match write {
            Write::Define { def, lineage, visibility, .. } => self.record_define(def, lineage, visibility.as_ref()),
            Write::Drop(table) => self.record_drop(table),
            Write::Put { table, row } => {
                self.put.insert(table.clone());
                self.replace(table, row.key(), row.valid, Some(row.clone()))?;
            }
            Write::Delete { table, key, valid, .. } => self.replace(table, key.clone(), valid.at(self.view.time), None)?,
            Write::Erase { table, key, units, .. } => {
                let kept = self.slices(table, key)?.iter().filter(|row| row.units.is_disjoint(units)).cloned().collect();
                self.rows.insert((table.clone(), key.clone()), kept);
            }
            Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) => {}
        }
        Ok(())
    }
}

fn held_copy_columns(
    hold: &crate::submit::Hold,
    source: &crate::submit::UnitVersion,
    image: &Row,
) -> BTreeMap<String, Value> {
    let origin = match i64::try_from(source.origin) {
        Ok(value) => value,
        Err(_) => i64::MAX,
    };
    [
        (HOLD_ID.to_owned(), Value::Id(hold.id.clone())),
        ("source_table".to_owned(), Value::Utf8(source.table.to_string())),
        (SOURCE_ID.to_owned(), Value::Id(image.id.clone())),
        ("source_place".to_owned(), Value::Binary(image.place.clone())),
        ("origin".to_owned(), Value::Int64(origin)),
        (HELD_IMAGE.to_owned(), Value::Binary(held_image(image))),
    ]
    .into()
}

/// The `sys.held` copy of `image`, the put of one erased version under `hold`, keyed by the hold, the source row and the version.
/// `source_database` is the writer of a version that the family's evidence brings, and of every version that a preparation
/// copies ahead of the decision. A version of the issuer's own that the decision copies itself names none.
pub fn held_copy(
    hold: &crate::submit::Hold, source: &crate::submit::UnitVersion, image: &Row, closing: &BTreeSet<Vec<u8>>,
    source_database: Option<rtdb_value::coord::DatabaseId>,
) -> Row {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.typed.v2/held\0");
    for part in [hold.id.as_slice(), source.table.to_string().as_bytes(), &image.place, &image.id] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(image.valid.from.to_be_bytes());
    digest.update(source.version.system_from.0.to_be_bytes());
    digest.update(source.version.version.to_be_bytes());
    digest.update(source.version.ordinal.to_be_bytes());
    if let Some(database) = source_database {
        digest.update(database.0);
    }
    let id: Digest = digest.finalize().into();
    // A generation closed in this decision stays in the source image, while the hold takes custody of the copy.
    let mut units = held_attachments(&hold.id, image);
    units.retain(|unit| held_account::copy_carries(GenerationUnit::from_unit(unit).is_some(), closing.contains(unit)));
    Row {
        id: id.to_vec(),
        place: match &hold.at {
            crate::submit::HoldAt::Place(place) => place.clone(),
            crate::submit::HoldAt::Source => image.place.clone(),
        },
        units,
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: held_copy_columns(hold, source, image),
    }
}

/// The copy of one version that an erase under `hold` closes, or nothing where an erase named the held unit of one of
/// its units, in this batch or before it: that erase takes the version from every hold, so no later copy brings it back.
fn kept_copy(
    view: &impl Predecessor, hold: &crate::submit::Hold, source: &crate::submit::UnitVersion, image: &Row,
    closing: &BTreeSet<Vec<u8>>, source_database: Option<rtdb_value::coord::DatabaseId>,
) -> Result<Option<Row>, Refusal> {
    let copy = held_copy(hold, source, image, closing, source_database);
    let held: Vec<&Vec<u8>> = copy.units.iter().filter(|unit| is_held_unit(unit)).collect();
    let taken = match open_in_ledger(&held, |unit| if closing.contains(*unit) { Ok(true) } else { view.is_erased(unit) }) {
        Ok(()) => false,
        Err(Barred::Closed(_)) => true,
        Err(Barred::Unread(_)) => return Err(Refusal::EvidenceUnavailable),
    };
    Ok((!taken).then_some(copy))
}

/// A version that an erase under a hold closes, with its image. A hold copies images, and a delete has none.
#[derive(Clone, Copy)]
struct ClosedVersion<'a> {
    source: &'a crate::submit::UnitVersion,
    image: &'a Row,
    /// Its writer, where the family's evidence brings it.
    database: Option<rtdb_value::coord::DatabaseId>,
    /// Whether its copies stand already, in records ahead of the decision.
    ahead: bool,
}

/// Each unit that `hold` is on, in order, with whether a version of `closed` carries it.
fn held_on(hold: &crate::submit::Hold, closed: &[ClosedVersion<'_>]) -> Vec<held_account::HeldOn> {
    let carried: BTreeSet<&[u8]> = closed.iter().flat_map(|version| &version.image.units)
        .filter(|unit| hold.on.contains_key(*unit)).map(Vec::as_slice).collect();
    hold.on.iter().map(|(unit, held)| held_account::HeldOn {
        stands: *held == HeldUnit::Stands, carried: carried.contains(unit.as_slice()),
    }).collect()
}

fn stage_begun_records(
    committed: &Defined,
    target: &TableDef,
    indexes: &[&IndexDef],
    time: i64,
) -> Vec<staging::Begun> {
    let begun = || crate::bound::beginning(target, &committed.def).map(|(index, _)| index);
    indexes.iter().map(|index| {
        let named = |live: bool| committed.staged.iter()
            .position(|held| held.index.name == index.name && (!live || stage_live_at(time, held.expires_at_micros)));
        staging::Begun {
            stage: named(true).or_else(|| named(false)),
            count: index.bound().filter(|_| begun().any(|begun| begun.name == index.name)).map(|bound| staging::Count {
                // The rows are counted by their stored columns, so the define that adds the bound's columns comes first.
                lacks_column: bound.scope.iter().chain((!bound.sum.is_empty()).then_some(&bound.sum))
                    .any(|column| committed.def.column(column).is_none()),
                seeded: committed.seeded(&index.name, bound),
            }),
        }
    }).collect()
}

fn renew_staged_index(
    committed: &Defined,
    target: &TableDef,
    lease: &StageLease,
    indexes: &[&IndexDef],
    seeds: &[Option<u64>],
    at: usize,
) -> Result<StagedIndex, Refusal> {
    let (Some(index), Some(seed)) = (indexes.get(at), seeds.get(at)) else { return Err(Refusal::EvidenceUnavailable) };
    // A staged time order must retain the target's payload columns too,
    // including their pre-definition backfills.
    let projection = crate::index_projection::projection(target, index, &[]);
    let retained = projection.iter().flat_map(|p| p.filters.iter().map(String::as_str));
    let fields: BTreeSet<_> = index.fields().chain(retained).collect();
    let added_columns = target.columns.iter().filter(|column| {
        fields.contains(column.name.as_str()) && committed.def.column(&column.name).is_none()
    }).cloned().collect();
    Ok(StagedIndex {
        index: (*index).clone(), added_columns, target_expires: target.expires,
        owner: lease.owner.clone(), expires_at_micros: lease.expires_at_micros, seed: *seed,
    })
}

fn stage_stop_refusal(committed: &Defined, target: &TableDef, mutation: usize, stop: staging::StageStop) -> Refusal {
    match stop {
        staging::StageStop::Held { stage } => match committed.staged.get(stage) {
            Some(held) => Refusal::StageHeld { mutation, owner: held.owner.clone() },
            None => Refusal::EvidenceUnavailable,
        },
        staging::StageStop::LacksColumn => Refusal::IncompatibleDefinition { mutation, table: target.table.clone() },
    }
}

/// Updates the stage registry without changing the table's committed definition. [`staging::renewal`] decides what becomes of
/// each stage.
fn stage(
    committed: &Defined, target: &TableDef, lease: &StageLease, time: i64, position: Version, mutation: usize,
) -> Result<Write, Refusal> {
    let mut names = BTreeSet::new();
    // A bound begun on a maintained total stages no projection, only the count of its rows.
    let indexes: Vec<&IndexDef> = crate::index_projection::unmaintained(target, &committed.def).map(|(index, _)| index)
        .chain(crate::bound::beginning(target, &committed.def).map(|(index, _)| index))
        .filter(|index| names.insert(&index.name)).collect();
    let held: Vec<_> = committed.staged.iter().map(|held| staging::HeldStage {
        own: held.owner == lease.owner, live: stage_live_at(time, held.expires_at_micros),
    }).collect();
    let records = stage_begun_records(committed, target, &indexes, time);
    // Preparing exactly the active definition withdraws this owner's work.
    // Define would also terminate unrelated preparations on this table.
    let plan = staging::renewal(target == &committed.def, &held, &records, position.0)
        .map_err(|(_, stop)| stage_stop_refusal(committed, target, mutation, stop))?;
    let mut staged = Vec::with_capacity(plan.fates.len() + plan.added.len());
    for (held, fate) in committed.staged.iter().zip(&plan.fates) {
        match fate {
            staging::Fate::Stays => staged.push(held.clone()),
            staging::Fate::Withdrawn => {}
            staging::Fate::Renewed(at) => staged.push(renew_staged_index(committed, target, lease, &indexes, &plan.seeds, *at)?),
        }
    }
    for at in &plan.added { staged.push(renew_staged_index(committed, target, lease, &indexes, &plan.seeds, *at)?); }
    let lineage = Lineage::Evolves { added: committed.added.clone(), adds: BTreeSet::new(), staged, bounds: committed.bounds.clone() };
    Ok(Write::Define { def: committed.def.clone(), lineage, visibility: None, uncovered_fields: committed.uncovered_fields.clone() })
}

/// Schema operations are unique across the submission's mutation arms.
fn unique_schema_ops(submit: &Submit) -> Result<(), Refusal> {
    let mut tables = BTreeSet::new();
    for branch in [Branch::Primary, Branch::Alternative] {
        let Some(ops) = submit.selected_ops(branch) else { continue };
        for (mutation, op) in ops.iter().enumerate() {
            let table = match op {
                Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } | Mutation::PrepareIndex { def, .. } => &def.table,
                _ => continue,
            };
            match decision_step::unique_schema_table_fresh(!tables.insert(table), submit.alternative.is_some()) {
                decision_step::SchemaOpVerdict::Admit => {}
                decision_step::SchemaOpVerdict::RefusePlain => return Err(Refusal::InvalidMutation { mutation }),
                decision_step::SchemaOpVerdict::RefuseAtBranch => return Err(Refusal::InvalidMutation { mutation }.at(branch.into())),
            }
        }
    }
    Ok(())
}

impl OwnTable {
    fn bound_table_named(name: &str) -> Option<Self> {
        match name {
            crate::bound::PARENTS => Some(Self::Parents),
            crate::bound::BLOCKS => Some(Self::Blocks),
            crate::bound::TIMES => Some(Self::Times),
            crate::bound::ENDS => Some(Self::Ends),
            crate::bound::SEEDS => Some(Self::Seeds),
            _ => None,
        }
    }

    fn binding_table_named(name: &str) -> Option<Self> {
        match name {
            crate::erase::binding::LIVE => Some(Self::LiveBindings),
            crate::erase::binding::ATTACHMENTS => Some(Self::Attachments),
            _ => None,
        }
    }

    /// The own table that `table` names, if any.
    pub(crate) fn named(table: &TableName) -> Option<Self> {
        let found = Self::bound_table_named(table.name.as_str()).or_else(|| Self::binding_table_named(table.name.as_str()));
        if decision_step::own_table_of_sys_name(table.schema == "sys", found.is_some()) { found } else { None }
    }

    fn table(self) -> TableName {
        match self {
            Self::Parents => crate::bound::bounds_table().table,
            Self::Blocks => crate::bound::bound_blocks_table().table,
            Self::Times => crate::bound::bound_times_table().table,
            Self::Ends => crate::bound::bound_ends_table().table,
            Self::Seeds => crate::bound::bound_seeds_table().table,
            Self::LiveBindings => crate::erase::binding::table(),
            Self::Attachments => crate::erase::binding::attachment_table(),
        }
    }
}

impl From<crate::bound::LedgerPut> for Write {
    fn from(put: crate::bound::LedgerPut) -> Self {
        let (table, row) = put.into_parts();
        Self::Put { table: table.table(), row }
    }
}

/// What the judge writes for a binding that an operation names. The check of the record compares each with the same binding.
impl crate::erase::binding::BindingRef {
    fn put_live(&self, unit: crate::erase::binding::BoundUnit, issued: i64) -> Write {
        Write::Put { table: OwnTable::LiveBindings.table(), row: self.live_row(unit, issued) }
    }

    fn put_attachment(&self, descendant: rtdb_value::coord::DatabaseId, issued: i64) -> Write {
        Write::Put { table: OwnTable::Attachments.table(), row: self.attachment_row(descendant, issued) }
    }

    /// The end of the attachment whose place this binding takes.
    fn end_attachment(&self) -> Write { Ended::Attachment.write(OwnTable::Attachments.table(), self.attachment_key()) }
}

impl Ended {
    /// The end of the row at `key` over all valid time, which leaves no older version of it to show or to keep. It names no
    /// unit, because no removal by a client asks for it.
    fn write(self, table: TableName, key: Vec<u8>) -> Write {
        Write::Delete { table, key, valid: DeleteValidTime::All, units: BTreeSet::new() }
    }
}

/// Records `write` in the overlay and appends it. The index entries it derives are the staged write's, derived where it
/// is staged ([`crate::index_projection`]), never written.
fn append<V: Predecessor>(overlay: &mut Overlay<'_, V>, writes: &mut Vec<Write>, write: Write) -> Result<(), Refusal> {
    overlay.guard_reaction_keys(&write)?;
    overlay.record(&write)?;
    writes.push(write);
    Ok(())
}

/// The row deadlines a batch's removals cancel (NoDeadlineOutlivesItsRow): each deadline armed at the predecessor on a
/// row the batch deletes, whose visible version it erases, or whose table it drops, reported once, at the first removal
/// of its row. A batch's removals take effect before its own deadline edits, so what it arms itself stands, and a
/// deadline armed on a row absent at the commit is refused ([`Refusal::RowAbsent`]).
///
/// A write that leaves the row in place names the deadlines of it that had ended before the batch
/// ([`Predecessor::ended_deadlines`]). It takes the evidence away, since a slice that it hides can be compacted.
struct Cancellations {
    commit_time: i64,
    /// Each row stands with its table, and each deadline with its row and its role.
    told: Told<TableName, (TableName, Vec<u8>), (TableName, Vec<u8>, String)>,
    cancelled: Vec<RowDeadlineCancelled>,
}

impl Cancellations {
    fn at(commit_time: i64) -> Self { Self { commit_time, told: Told::new(), cancelled: Vec::new() } }

    fn classify_write<'w>(&self, write: &'w Write) -> Option<(&'w TableName, Cow<'w, [u8]>, Takes, &'w [VersionAt])> {
        Some(match write {
            Write::Delete { table, key, valid, .. } if !valid.at(self.commit_time).contains(self.commit_time) =>
                (table, Cow::Borrowed(key.as_slice()), Takes::Evidence, &[][..]),
            Write::Delete { table, key, .. } | Write::Erase { table, key, ends_visible: true, .. } =>
                (table, Cow::Borrowed(key.as_slice()), Takes::Row, &[][..]),
            Write::Drop(table) => (table, Cow::Borrowed(&[][..]), Takes::Table, &[][..]),
            Write::Erase { table, key, versions, ends_visible: false, .. } =>
                (table, Cow::Borrowed(key.as_slice()), Takes::Evidence, versions.as_slice()),
            Write::Put { table, row } => (table, Cow::Owned(row.key()), Takes::Evidence, &[][..]),
            Write::Define { .. } | Write::EndExpiries { .. } | Write::FoldExpired { .. } | Write::SetGlobal { .. } | Write::InstantSeries(_) => {
                return None;
            }
        })
    }

    /// Records what `write`, of operation `mutation`, removes. [`Told::note`] says which deadlines are new.
    fn removes(&mut self, view: &impl Predecessor, mutation: u32, write: &Write) -> Result<(), Refusal> {
        let Some((table, key, takes, erased)) = self.classify_write(write) else { return Ok(()); };
        let row = (table.clone(), key.into_owned());
        let names = self.told.asks(takes, table, &row);
        let found = match names {
            Names::Nothing => return Ok(()),
            Names::Row => view.row_deadlines(table, Some(&row.1))?,
            Names::Table => view.row_deadlines(table, None)?,
            Names::Ended => view.ended_deadlines(table, &row.1, erased)?,
        };
        let deadlines = found.iter().map(|held| {
            ((table.clone(), held.row_key.clone()), (table.clone(), held.row_key.clone(), held.role.clone()))
        }).collect();
        let told = self.told.note(names, table.clone(), row, deadlines);
        self.cancelled.extend(found.into_iter().zip(told).filter(|(_, told)| *told).map(|(held, _)| RowDeadlineCancelled {
            mutation_ordinal: mutation,
            address: RowDeadlineAddress { key: Key { table: table.table_ref(), bytes: held.row_key.into() }, role: held.role },
            armed: held.armed,
        }));
        Ok(())
    }
}

/// Admits the units a removal carries, whether or not it finds a row: the answer must not tell a caller which.
/// Refuses `Erased` for a unit this batch closes, or that an earlier erase closed, exactly as a put does.
fn admit_removal(
    view: &impl Predecessor, raised: &GenerationFloors, generations: Option<crate::generation_floor::LiveGenerations<'_>>,
    closing: &BTreeSet<Vec<u8>>, units: &BTreeSet<Vec<u8>>, mutation: usize,
) -> Result<(), Refusal> {
    let bad = units.iter().any(|unit| unit.is_empty() || unit.len() > crate::model::MAX_KEY_BYTES || is_held_preparation(unit));
    if !decision_step::removal_units_valid(crate::model::admitted_row_units(units), bad) {
        return Err(Refusal::InvalidMutation { mutation });
    }
    raised.require(|protection: &[u8; 32]| view.generation_floor(protection), generations, units, mutation)?;
    unclosed(view, closing, units, mutation)
}

/// Refuses `Erased` for a unit this batch closes in either order, or that an earlier erase closed.
fn unclosed(view: &impl Predecessor, closing: &BTreeSet<Vec<u8>>, units: &BTreeSet<Vec<u8>>, mutation: usize) -> Result<(), Refusal> {
    use crate::erase::open_units::{Barred, open_units};

    let units: Vec<&Vec<u8>> = units.iter().collect();
    open_units(&units, |unit| closing.contains(*unit), |unit| view.is_erased(unit)).map_err(|barred| match barred {
        Barred::Closed(unit) => Refusal::Erased { mutation, unit: unit.to_vec() },
        // A refusal is part of the recorded answer, which has no place for the cause of a read that failed.
        Barred::Unread(_) => Refusal::EvidenceUnavailable,
    })
}

/// Admits the stored attachments of each put, including puts produced by adds and by capture into a hold.
/// Refuses `Erased` for a unit this batch closes in either order, or that an earlier erase closed.
fn unerased(view: &impl Predecessor, closing: &BTreeSet<Vec<u8>>, write: &Write, mutation: usize) -> Result<(), Refusal> {
    let Write::Put { table, row } = write else { return Ok(()) };
    let admitted = if table.is_legal_hold() { valid_held_attachments(row) } else { !row.units.iter().any(|unit| is_held_unit(unit) || is_held_preparation(unit) || is_held_source(unit)) };
    if !admitted { return Err(Refusal::InvalidMutation { mutation }); }
    unclosed(view, closing, &row.units, mutation)
}

/// Refuses a put of a row without a label, null or empty, into a table that a visibility column governs. Every arm that
/// writes a row comes here: a counter that an add creates states only its place. A row stored without a label stays
/// readable to an unrestricted reader, and can be deleted, erased, or replaced by a row with one.
fn labelled(overlay: &Overlay<'_, impl Predecessor>, write: &Write, mutation: usize) -> Result<(), Refusal> {
    let Write::Put { table, row } = write else { return Ok(()) };
    match overlay.label_column(table) {
        Some(column) if row.visibility_label(column).is_none_or(<[u8]>::is_empty) => Err(Refusal::InvalidMutation { mutation }),
        _ => Ok(()),
    }
}

/// The pass over an arm, and the tables whose edits it takes where it does not take them all.
struct Materialization<'a> {
    pass: Pass,
    tables: Option<&'a BTreeSet<&'a TableName>>,
}

impl Materialization<'_> {
    fn whole(pass: Pass) -> Self { Self { pass, tables: None } }
}

/// Which rows an operation can change, for a pass that judges conditions over `tables` alone.
fn reach(op: &Mutation, tables: &BTreeSet<&TableName>) -> Reach {
    let table = match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. }
        | Mutation::DefineWithCoverage { def, .. } | Mutation::PrepareIndex { def, .. } => &def.table,
        Mutation::DropTable { table, .. } | Mutation::Put { table, .. }
        | Mutation::PutBound { table, .. } | Mutation::Delete { table, .. }
        | Mutation::Retract { table, .. } => table,
        Mutation::InstantSeries(edit) => &edit.table,
        Mutation::Delta(d) => &d.table,
        Mutation::Add(add) => &add.table,
        Mutation::Erase(_) | Mutation::RequireUnique(_) => return Reach::Any,
        Mutation::ExpireIndexStage(_) | Mutation::RowDeadline(_) | Mutation::Reaction(_)
        | Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) | Mutation::Fence(_) | Mutation::SetGlobal { .. }
        | Mutation::AddOwnerCounter(_) | Mutation::SettleOwnerCounter(_) | Mutation::Observe(_) => return Reach::None,
    };
    Reach::Table { scoped: tables.contains(table) }
}

fn judge_arm<V: Predecessor>(
    judged: &AtCommit<'_, V>, submit: &Submit, candidate: Candidate,
    identity: BatchIdentity<'_>, reclaims: &mut bounds::Reclaims,
) -> Result<BatchOutcome, Refusal> {
    let (branch, initial, ops) = match candidate {
        Candidate::Primary(writes) => (Branch::Primary, writes, submit.ops.as_slice()),
        Candidate::Alternative => (Branch::Alternative, Vec::new(),
            submit.selected_ops(Branch::Alternative).ok_or(Refusal::EvidenceUnavailable)?),
        Candidate::Sweep(writes) => (Branch::Primary, writes, &[][..]),
    };
    let selected = if branch == Branch::Primary && let Some(scope) = submit.scoped_unique() {
        let mut tables = ops.iter().filter_map(|op| match op {
            Mutation::RequireUnique(condition) => Some(&condition.table),
            _ => None,
        }).collect::<BTreeSet<_>>();
        let mut pass = Pass::MandatoryLocal;
        loop {
            let binds = pass == Pass::ScopedPrimary;
            let outcome = materialize(judged, submit, branch, initial.clone(), ops, identity, reclaims, !binds,
                Materialization { pass, tables: (!binds).then_some(&tables) });
            let outcome = match outcome { Ok(outcome) => outcome, Err(cause) => break Err(cause) };
            pass = match (arm::after_pass(pass, outcome.is_some(), scope.held().is_some()), outcome) {
                (AfterPass::Take, Some(outcome)) => break Ok(outcome),
                (AfterPass::Go(next), _) => next,
                (AfterPass::Moved, _) => {
                    require_observed_arm(judged, judged.view.head(), submit, Branch::Primary)?;
                    break Err(Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition));
                }
                (AfterPass::Take | AfterPass::Impossible, _) => break Err(Refusal::EvidenceUnavailable),
            };
            tables.insert(scope.table());
        }
    } else {
        // Only a mandatory local pass or a scoped candidate stops without a decision.
        let finish = |outcome: Option<BatchOutcome>| match arm::after_pass(Pass::Ordinary, outcome.is_some(), false) {
            AfterPass::Take => outcome.ok_or(Refusal::EvidenceUnavailable),
            _ => Err(Refusal::EvidenceUnavailable),
        };
        let defer_bindings = arm::binds_later(branch == Branch::Primary, submit.alternative.is_some(),
            submit.fit_condition().is_some() || !submit.unique_conditions().is_empty(),
            ops.iter().any(|op| !op.binding_refs().is_empty()));
        let conditions = defer_bindings.then(|| initial.clone());
        let selected = materialize(judged, submit, branch, initial, ops, identity, reclaims, defer_bindings,
            Materialization::whole(Pass::Ordinary)).and_then(finish);
        match (conditions, selected) {
            (Some(initial), Ok(BatchOutcome::Writes { branch: Branch::Primary, .. })) =>
                materialize(judged, submit, branch, initial, ops, identity, reclaims, false,
                    Materialization::whole(Pass::Ordinary)).and_then(finish),
            (_, outcome) => outcome,
        }
    };
    selected.map_err(|cause| match cause {
        Refusal::DescendantBindingUnread { bindings, .. } => Refusal::DescendantBindingUnread { bindings, branch },
        Refusal::BindingUnread { .. } | Refusal::BindingParked | Refusal::AssertFailed { .. }
        | Refusal::BasisAfterPredecessor { .. } | Refusal::BasisRetired { .. } => cause,
        _ if submit.alternative.is_some() => cause.at(branch.into()),
        _ => cause,
    })
}

/// The evidence that a descendant still holds the unit `binding` adopts or attaches. `None` where it names no descendant.
fn adoption_witness(
    view: &impl Predecessor, binding: &crate::erase::binding::BindingRef, mutation: usize, binding_ref_index: usize,
) -> Result<Option<crate::erase::binding::AdoptionWitness>, Refusal> {
    use crate::erase::binding::AdoptionRefusal;

    let Some(descendant) = binding.intent.descendant() else { return Ok(None) };
    view.binding_adoption().ok_or(Refusal::EvidenceUnavailable)?
        .witness(binding, binding.intent.unit(), descendant).map(Some).map_err(|refusal| match refusal {
            AdoptionRefusal::InvalidDescendant => Refusal::InvalidMutation { mutation },
            AdoptionRefusal::Unavailable | AdoptionRefusal::Freezing => Refusal::EvidenceUnavailable,
            AdoptionRefusal::Closed => Refusal::BindingClosed { mutation, binding_ref_index, binding_ref: binding.clone() },
            AdoptionRefusal::Retired => Refusal::BindingProbeRetired,
            AdoptionRefusal::ProbeRequired => Refusal::DescendantBindingUnread {
                bindings: vec![binding.clone()], branch: Branch::Primary,
            },
        })
}

/// Refuses an arm that binds a unit which is closed, or which nothing shows open, before the arm is denied for another reason.
///
/// A denial keeps the arm, or names a scope of it, or passes it over for the alternative. A unit written on a row is judged
/// first, and so is one a binding names. A retired closure leaves only the proposal's date and the descendant's evidence to
/// tell a closed unit by, so both are asked. An existing unit has neither: it is open only while it is the live one, so a
/// conflict refuses it. For the other intents a conflict says nothing of the unit, and is left to the pass that binds.
fn require_open_bindings<V: Predecessor>(
    judged: &AtCommit<'_, V>, ops: &[Mutation], closing: &BTreeSet<Vec<u8>>,
) -> Result<(), Refusal> {
    use crate::erase::binding::{self, BindingIntent, Opened};

    let view = judged.view;
    let table = binding::table();
    let mut issued = BTreeMap::new();
    for (mutation, op) in ops.iter().enumerate() {
        let Some(carrier) = binding_carrier(op) else { continue };
        let invalid = || Refusal::InvalidMutation { mutation };
        if !reads_bindings(judged, &table)? { return Err(invalid()); }
        for (binding_ref_index, binding) in op.binding_refs().iter().enumerate() {
            let closed = || Refusal::BindingClosed { mutation, binding_ref_index, binding_ref: binding.clone() };
            if !judge_w29_step::place_fits(binding.place.len(), crate::model::MAX_KEY_BYTES) { return Err(invalid()); }
            let unit = binding.intent.unit();
            if matches!(binding.intent, BindingIntent::Propose(_)) && !view.binding_time().admits_proposal(unit) {
                return Err(Refusal::BindingProposalExpired { mutation, binding_ref_index });
            }
            let adopted = adoption_witness(view, binding, mutation, binding_ref_index)?.is_some();
            let intent = if adopted { BindingIntent::Propose(unit) } else { binding.intent };
            if closing.contains(&unit.bytes()) { return Err(closed()); }
            let key = binding.key();
            let decided = view.unit_binding(binding, &carrier)?.decide(intent, issued.get(&key).copied());
            match binding::opened(binding.intent, decided) {
                Opened::Open => {}
                Opened::Issues(created) => { issued.entry(key).or_insert(created); }
                Opened::Conflict { current } =>
                    return Err(Refusal::BindingConflict { mutation, current, binding_ref_index, binding_ref: binding.clone() }),
                Opened::Parked => return Err(Refusal::BindingParked),
                Opened::Closed => return Err(closed()),
                Opened::WrongCell => return Err(invalid()),
            }
        }
    }
    Ok(())
}

/// The row to which an operation binds units.
fn binding_carrier(op: &Mutation) -> Option<Key> {
    let (carrier, row) = match op {
        Mutation::PutBound { table, row, .. } => (table, row_key(&row.place, &row.id)),
        Mutation::Add(add) if !add.bindings.is_empty() => (&add.table, row_key(&add.place, &add.id)),
        _ => return None,
    };
    Some(Key { table: carrier.table_ref(), bytes: row.into() })
}

/// Whether the predecessor holds the live bindings in the table that this code reads.
fn reads_bindings<V: Predecessor>(judged: &AtCommit<'_, V>, table: &TableName) -> Result<bool, Refusal> {
    let defined = judged.definition(table)?.is_some_and(|defined| defined.def == crate::erase::binding::definition());
    Ok(judge_w29_step::reads_bindings(defined, judged.view.label_column(table) == Some(crate::model::PLACE)))
}

/// Binds a carrier's units. What a point takes and what the write changes there are the proved steps of
/// `erase::binding::verdict`.
#[allow(clippy::too_many_arguments)]
fn bind_carrier(
    overlay: &Overlay<'_, impl Predecessor>,
    carrier_table: &TableName,
    bindings: &[crate::erase::binding::BindingRef],
    issued: &mut BTreeMap<Vec<u8>, crate::erase::binding::BoundUnit>,
    closing: &BTreeSet<Vec<u8>>,
    carrier: &mut Row,
    emitted: &mut Vec<Write>,
    verdicts: &mut Vec<crate::erase::binding::CarrierBinding>,
    mutation: usize,
    position: Version,
) -> Result<(), Refusal> {
    use crate::erase::binding::{
        self, AttachmentTable, BindingIntent, BindingRefusal, CarrierBindingVerdict, LineageAttach, PointWrite,
    };
    let invalid = || Refusal::InvalidMutation { mutation };
    if !judge_w30_step::bindings_admitted(bindings.len(), crate::model::MAX_ROW_UNITS) { return Err(invalid()); }
    let table = binding::table();
    if overlay.view.definition(&table)?.is_none_or(|defined| defined.def != binding::definition())
        || overlay.label_column(&table) != Some(crate::model::PLACE)
    {
        return Err(invalid());
    }
    let carrier_key = Key { table: carrier_table.table_ref(), bytes: carrier.key().into() };
    let binding_time = overlay.view.view.binding_time();
    let attachments = binding::attachment_table();
    for (binding_ref_index, binding) in bindings.iter().enumerate() {
        if !judge_w29_step::place_fits(binding.place.len(), crate::model::MAX_KEY_BYTES) {
            return Err(invalid());
        }
        if let BindingIntent::Propose(unit) = binding.intent
            && !binding_time.admits_proposal(unit)
        {
            return Err(Refusal::BindingProposalExpired { mutation, binding_ref_index });
        }
    }
    for (binding_ref_index, binding) in bindings.iter().enumerate() {
        let closed = || Refusal::BindingClosed {
            mutation,
            binding_ref_index,
            binding_ref: binding.clone(),
        };
        let descendant = binding.intent.descendant();
        let unit = binding.intent.unit();
        let witness = adoption_witness(overlay.view.view, binding, mutation, binding_ref_index)?;
        let intent = if witness.is_some() { BindingIntent::Propose(unit) } else { binding.intent };
        let evidence = overlay.view.view.unit_binding(binding, &carrier_key)?;
        let key = binding.key();
        let decision = evidence.decide(intent, issued.get(&key).copied()).map_err(|refusal| match refusal {
            BindingRefusal::Closed => closed(),
            BindingRefusal::Conflict { current } => Refusal::BindingConflict {
                mutation,
                current,
                binding_ref_index,
                binding_ref: binding.clone(),
            },
            BindingRefusal::WrongCell => invalid(),
            BindingRefusal::Park => Refusal::BindingParked,
        })?;
        let unit = decision.unit();
        let bytes = unit.bytes();
        if closing.contains(&bytes) { return Err(closed()); }
        let point = evidence.point().ok_or(Refusal::EvidenceUnavailable)?;
        let mut attached = false;
        if binding::asks_attachment(binding.intent, decision) {
            let table = match overlay.view.definition(&attachments)? {
                None => AttachmentTable::Absent,
                Some(defined) if defined.def == binding::attachment_definition()
                    && overlay.label_column(&attachments) == Some(crate::model::PLACE) => AttachmentTable::Exact,
                Some(_) => AttachmentTable::Other,
            };
            if binding::reads_attachment(binding.intent, table).ok_or_else(invalid)? {
                let key = binding.attachment_key();
                let row = emitted.iter().rev().find_map(|write| match write {
                    Write::Put { table, row } if *table == attachments && row.key() == key => Some(Some(row.clone())),
                    Write::Delete { table, key: deleted, .. } if *table == attachments && *deleted == key => Some(None),
                    _ => None,
                }).map_or_else(|| overlay.stored(&attachments, &key), Ok)?;
                if let Some(row) = &row {
                    let same_unit = binding::stored_unit(std::slice::from_ref(row), overlay.view.time, None)
                        .map_err(|_| Refusal::EvidenceUnavailable)? == Some(unit);
                    let same_subject = row.columns.get(binding::SUBJECT) == Some(&Value::Binary(binding.subject.to_vec()));
                    let descendant = match row.columns.get(binding::DESCENDANT) {
                        Some(Value::Binary(id)) => Some(id.len()),
                        _ => None,
                    };
                    if !judge_w30_step::attachment_agrees(same_unit, same_subject, descendant) {
                        return Err(invalid());
                    }
                }
                attached = row.is_some();
            }
        }
        // Every creation is dated by the clock of its decision.
        let write = binding::point_write(binding.intent, decision, attached, binding_time.admits_create(unit)).ok_or_else(invalid)?;
        let issued_at = || i64::try_from(position.0).map_err(|_| invalid());
        match (write, descendant) {
            (PointWrite::Nothing, _) => {}
            (PointWrite::Attach, Some(descendant)) => emitted.push(binding.put_attachment(descendant, issued_at()?)),
            (PointWrite::Attach, None) => return Err(invalid()),
            (PointWrite::Bind { ends_attachment }, _) => {
                let issued_at = issued_at()?;
                issued.insert(key, unit);
                emitted.push(binding.put_live(unit, issued_at));
                if ends_attachment { emitted.push(binding.end_attachment()); }
            }
        }
        let verdict = match binding.intent {
            BindingIntent::Attach { descendant, .. } =>
                CarrierBindingVerdict::LineageAttach(LineageAttach { unit, descendant, witness: witness.ok_or_else(invalid)? }),
            _ => CarrierBindingVerdict::Binding { decision, adopted_from: descendant },
        };
        carrier.units.insert(bytes);
        verdicts.push(binding::CarrierBinding { carrier: carrier_key.clone(), point, verdict });
    }
    if !crate::model::admitted_row_units(&carrier.units) { return Err(invalid()); }
    Ok(())
}

/// The stored versions that carry an erased unit, by unit. A batch can hold many erases, and each reads only its own versions.
#[derive(Default)]
struct ErasedVersions<'v> {
    by_unit: Option<BTreeMap<&'v [u8], Vec<usize>>>,
}

impl<'v> ErasedVersions<'v> {
    /// The versions that carry one of `units`, in the order in which `view` holds them.
    fn carrying(&mut self, view: &'v impl Predecessor, units: &BTreeSet<Vec<u8>>) -> Result<Vec<&'v crate::submit::UnitVersion>, Refusal> {
        let versions = view.unit_versions()?;
        let by_unit = self.by_unit.get_or_insert_with(|| {
            let mut by_unit = BTreeMap::<_, Vec<_>>::new();
            for (at, version) in versions.iter().enumerate() {
                for unit in &version.units { by_unit.entry(unit.as_slice()).or_default().push(at); }
            }
            by_unit
        });
        let found: BTreeSet<usize> = units.iter().filter_map(|unit| by_unit.get(unit.as_slice())).flatten().copied().collect();
        Ok(found.into_iter().filter_map(|at| versions.get(at)).collect())
    }
}

/// What the erases of a batch already name of each row. An erase that names a version again under the same units writes nothing
/// for it: the versions are those of the predecessor, and no write of the batch can carry a unit that one of its erases closes.
#[derive(Default)]
struct NamedErased {
    rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)>,
}

impl NamedErased {
    /// Names `versions` and `units` of the row, and answers whether one of either is new.
    fn adds(&mut self, table: &TableName, key: &[u8], versions: &BTreeSet<VersionAt>, units: &BTreeSet<Vec<u8>>) -> bool {
        let (named, under) = self.rows.entry((table.clone(), key.to_vec())).or_default();
        let before = (named.len(), under.len());
        named.extend(versions);
        under.extend(units.iter().cloned());
        before != (named.len(), under.len())
    }
}

fn collect_put_expiries(writes: &[Write]) -> BTreeMap<(TableName, Vec<u8>), BTreeSet<i64>> {
    let mut put = BTreeMap::<(TableName, Vec<u8>), BTreeSet<i64>>::new();
    for write in writes {
        if let Write::Put { table, row } = write && let Some(at) = row.expires {
            put.entry((table.clone(), row.key())).or_default().insert(at);
        }
    }
    put
}

/// Says for each erase of the batch which `expires` entries of its row go: the ends that no version has once every erase of the
/// batch is applied, and every put of it. The last erase that takes a version with an end names it, and only that one does.
fn take_ends(view: &impl Predecessor, writes: &mut [Write]) -> Result<(), Refusal> {
    if !writes.iter().any(|write| matches!(write, Write::Erase { .. })) { return Ok(()); }
    let put = collect_put_expiries(writes);
    let mut rows = BTreeMap::<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<i64>)>::new();
    for write in writes {
        let Write::Erase { table, key, versions, expiries, .. } = write else { continue };
        let row = (table.clone(), key.clone());
        let ends = view.row_ends(table, key)?;
        let given = put.get(&row).into_iter().flatten().copied();
        let (erased, taken) = rows.entry(row).or_default();
        erased.extend(versions.iter().copied());
        *expiries = ends.taken(erased.iter().copied(), given).difference(taken).copied().collect();
        taken.extend(expiries.iter().copied());
    }
    Ok(())
}

fn materialize<'v, V: Predecessor>(
    judged: &'v AtCommit<'v, V>, submit: &Submit, branch: Branch, initial: Vec<Write>, ops: &[Mutation],
    identity: BatchIdentity<'_>, reclaims: &mut bounds::Reclaims, defer_bindings: bool, materialization: Materialization<'_>,
) -> Result<Option<BatchOutcome>, Refusal> {
    let condition = submit.selected_adds(branch);
    let view = judged.view;
    if ops.iter().flat_map(Mutation::binding_refs)
        .any(|binding| !judged.writes_label(Some(&binding.place)))
    {
        return Err(Refusal::ProtectedRowUnreadable);
    }
    let mut overlay = Overlay::new(judged);
    let mut series = BTreeMap::new();
    let closing: BTreeSet<Vec<u8>> = ops.iter().filter_map(|op| match op {
        Mutation::Erase(erase) => Some(erase.units.iter().cloned()),
        _ => None,
    }).flatten().collect();
    if defer_bindings { require_open_bindings(judged, ops, &closing)?; }
    let raised = GenerationFloors::of_arm(ops);
    let predecessor_floor = |protection: &[u8; 32]| view.generation_floor(protection);
    let mut cancellations = Cancellations::at(identity.time.0);
    let mut writes = Vec::with_capacity(initial.len());
    for (mutation, write) in initial.into_iter().enumerate() {
        if let Write::Put { table, row } = &write && !table.is_legal_hold() {
            raised.require(predecessor_floor, judged.generations, &row.units, mutation).map_err(|refusal| {
                if condition.is_empty() { refusal } else { refusal.at(SubmitSite::Condition) }
            })?;
        }
        unerased(view, &closing, &write, mutation).map_err(|cause| {
            if condition.is_empty() { cause } else { cause.at(SubmitSite::Condition) }
        })?;
        // A sweep page is one operation. Conditional adds contribute only puts.
        cancellations.removes(view, 0, &write)?;
        labelled(&overlay, &write, mutation).map_err(|cause| if condition.is_empty() { cause } else { cause.at(SubmitSite::Condition) })?;
        append(&mut overlay, &mut writes, write)?;
    }
    let mut mutation_starts = Vec::with_capacity(ops.len());
    let mut adds = Vec::new();
    let mut row_deadlines = Vec::new();
    let mut erasures = Vec::new();
    let mut tallies = BTreeMap::new();
    // The held copies whose standing version an erase of this batch ended: the erase and the hold of each.
    let mut ended_copies = BTreeMap::new();
    // Two erases of one batch under one hold can reach one version. Its copy counts for the first of them.
    let mut held_keys = BTreeSet::new();
    let mut erased = ErasedVersions::default();
    let mut named = NamedErased::default();
    let mut copies_ahead = 0;
    let mut issued_bindings = BTreeMap::new();
    let mut binding_verdicts = Vec::new();
    for (mutation, op) in ops.iter().enumerate() {
        mutation_starts.push((op, writes.len()));
        let reach = materialization.tables.map_or(Reach::Any, |tables| reach(op, tables));
        if !arm::takes(materialization.tables.is_none(), reach) { continue; }
        if let Some(work) = judged.work && !matches!(op, Mutation::Observe(_)) { work.mutation_checked(); }
        let ordinal = u32::try_from(mutation).map_err(|_| Refusal::InvalidMutation { mutation })?;
        let mut emitted = Vec::new();
        match op {
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } | Mutation::PrepareIndex { def, .. } => {
                judged.require_change(Written::EveryRow)?;
                let visibility = match op {
                    Mutation::DefineGoverned { visibility, .. } => Some(visibility.clone()),
                    Mutation::DefineWithCoverage { visibility, .. } => visibility.clone(),
                    _ => None,
                };
                let invalid = || Refusal::InvalidMutation { mutation };
                let incompatible = || Refusal::IncompatibleDefinition { mutation, table: def.table.clone() };
                if let Some(system_def) = crate::erase::binding::system_definition(&def.table) && (*def != system_def
                    || visibility.as_ref().is_none_or(|visibility| visibility.column != crate::model::PLACE)
                    || matches!(op, Mutation::PrepareIndex { .. } | Mutation::DefineWithCoverage { .. }))
                { return Err(invalid()); }
                let label = visibility.as_ref().map(|visibility| visibility.column.as_str())
                    .or_else(|| overlay.label_column(&def.table));
                if !judge_w32_step::series_label_admitted(
                    def.instant_series(), label.map(|name| matches!(name, crate::model::PLACE | "label")),
                ) {
                    return Err(invalid());
                }
                if let Some(column) = label && column != crate::model::PLACE
                    && !judge_w32_step::column_label_admitted(
                        def.column(column).is_some_and(|declared| declared.ty == ColumnType::Binary),
                        def.indexes.iter().any(|index| matches!(index.kind,
                            crate::model::IndexKind::Total { on_expire: crate::model::OnExpire::Fold, .. })),
                        def.indexes.iter().any(|index| matches!(&index.kind,
                            crate::model::IndexKind::Total { keeps_erased: true, group_by, sums, .. }
                                if !group_by.is_empty() || !sums.is_empty())),
                    )
                {
                    return Err(invalid());
                }
                for key in view.declared_reaction_keys(&def.table) {
                    if !crate::changes::DeclaredReactionKey::bind(def, key.column()).is_ok_and(|bound| bound == *key) {
                        return Err(Refusal::Reaction(Box::new(key.changed())));
                    }
                }
                // The only earlier schema operation on this table can be a drop.
                let committed = if overlay.fresh.contains(&def.table) { None } else { view.definition(&def.table)? };
                let uncovered_fields = match (op, committed) {
                    (Mutation::DefineWithCoverage { uncovered_fields, .. }, Some(current))
                        if uncovered_fields != &current.uncovered_fields => return Err(incompatible()),
                    (Mutation::DefineWithCoverage { uncovered_fields, .. }, _) => uncovered_fields.clone(),
                    (_, Some(current)) => current.uncovered_fields.clone(),
                    (_, None) => BTreeSet::new(),
                };
                if uncovered_fields.iter().any(|field| def.column(field).is_none()) { return Err(invalid()); }
                if crate::index_projection::reads_erased_field(def, &uncovered_fields) { return Err(Refusal::ErasedAggregateField); }
                def.validate().map_err(|_| invalid())?;
                overlay.builds(def, mutation)?;
                match (op, committed) {
                    (Mutation::PrepareIndex { lease, .. }, committed) => {
                        if !lease.valid_at(identity.time.0) { return Err(invalid()); }
                        let committed = committed.ok_or_else(|| Refusal::UnknownTable { table: def.table.clone() })?;
                        let target = def.evolution(&committed.def).map_err(|_| incompatible())?;
                        emitted.push(stage(committed, &target, lease, identity.time.0, identity.position, mutation)?);
                    }
                    (_, Some(committed)) => {
                        let current = &committed.def;
                        // Retained series changes are scoped by the visibility fixed at registration.
                        if current.instant_series() && label != overlay.label_column(&def.table) { return Err(incompatible()); }
                        let next = def.evolution(current).map_err(|_| incompatible())?;
                        for (index, projection) in crate::index_projection::unmaintained(&next, current) {
                            let coverage = view.coverage(&def.table, &projection)?;
                            let live = committed.live_staged(identity.time.0).any(|stage| {
                                stage.index.name == index.name && crate::index_projection::staged_projections(current, stage)
                                    .any(|held| held.identity() == projection)
                            });
                            let preparation = if live {
                                Preparation::MatchingLiveStage
                            } else {
                                Preparation::TypedEvolutionWithoutStage
                            };
                            if !preparation.allows_activation(coverage) {
                                return Err(Refusal::IndexBuilding { mutation, coverage });
                            }
                        }
                        let relabels = visibility.as_ref()
                            .is_some_and(|visibility| overlay.label_column(&def.table) != Some(visibility.column.as_str()));
                        if judge_w32_step::redefines(next != *current, !committed.staged.is_empty(), relabels) {
                            let adds: BTreeSet<String> = next.columns.iter()
                                .filter(|column| current.column(&column.name).is_none()).map(|column| column.name.clone()).collect();
                            // The put and the column addition would have the same written position.
                            if judge_w32_step::adds_behind_put(adds.len(), overlay.put.contains(&def.table)) { return Err(incompatible()); }
                            let mut bounds = committed.kept_bounds(&next);
                            // A bound is enforced only over a ledger that counts every stored row.
                            for (index, bound) in crate::bound::beginning(&next, current) {
                                let seeded = match committed.seeded(&index.name, bound) {
                                    Some(generation) if bounds::seed_row(judged, &def.table, &index.name, generation)?.whole => generation,
                                    _ => return Err(Refusal::IndexBuilding { mutation, coverage: SectionCoverage { held: 0, missing: 1, owners: 1 } }),
                                };
                                bounds.insert(index.name.clone(), seeded);
                            }
                            let lineage = Lineage::Evolves { added: committed.added.clone(), adds, staged: Vec::new(), bounds };
                            emitted.push(Write::Define { def: next, lineage, visibility, uncovered_fields });
                        }
                    }
                    (_, None) => emitted.push(Write::Define { def: def.clone(), lineage: Lineage::Fresh, visibility, uncovered_fields }),
                }
            }
            Mutation::InstantSeries(edit) => {
                let def = overlay.defined(&edit.table)?;
                let invalid = || Refusal::InvalidMutation { mutation };
                if !def.instant_series() || edit.names_no_series() { return Err(invalid()); }
                let edit = edit.at_commit(identity.time.0).ok_or_else(invalid)?;
                let column = overlay.label_column(&edit.table);
                if judge_w32_step::series_label_strays(column == Some(crate::model::PLACE), edit.label == edit.place) { return Err(invalid()); }
                judged.require_write_label(Some(&edit.label))?;
                match column {
                    Some(crate::model::PLACE) => {}
                    None => view.require_series_labels(&edit, &|row| judged.writes_label(Some(&row.label)))?,
                    Some(_) => {
                        // Only subscribers to this edit's label see its removal. A change of label
                        // needs an explicit removal on the old label before the new put.
                        let key = (edit.table.clone(), edit.place.clone(), edit.series_id.clone());
                        let prior = series.entry(key).or_insert_with(crate::instant::Reduction::default);
                        if prior.displaces_other_label(&edit) { return Err(Refusal::ProtectedRowUnreadable); }
                        view.require_series_labels(&edit, &|row| prior.masks(row.at_micros) || row.label == edit.label)?;
                        prior.push(&edit.op);
                    }
                }
                if let crate::instant::Op::Put(row) = &edit.op {
                    if judge_w32_step::undeclared_end(def.expires, row.expires_micros) { return Err(invalid()); }
                    if judge_w32_step::born_over(row.expires_micros, identity.time.0) { return Err(Refusal::Expired { mutation }); }
                    admit_removal(view, &raised, judged.generations, &closing, &row.units, mutation)?;
                }
                emitted.push(Write::InstantSeries(edit));
            }
            Mutation::DropTable { table, .. } => {
                if overlay.defined(table)?.instant_series() { return Err(Refusal::InvalidMutation { mutation }); }
                judged.require_change(Written::EveryRow)?;
                if let Some(key) = view.declared_reaction_keys(table).first() {
                    return Err(Refusal::Reaction(Box::new(key.changed())));
                }
                // The new generation begins at this position, so a row put before the drop would be a row of the next table.
                if overlay.put.contains(table) { return Err(Refusal::InvalidMutation { mutation }); }
                emitted.push(Write::Drop(table.clone()));
            }
            Mutation::Put { table, row } | Mutation::PutBound { table, row, .. } => {
                let def = overlay.defined(table)?;
                if def.instant_series() { return Err(Refusal::InvalidMutation { mutation }); }
                let row = identity.row(&def, row, mutation)?;
                if !row.live_at(identity.time.0) { return Err(Refusal::Expired { mutation }); }
                let column = overlay.label_column(table);
                judged.require_row_write(column, &row)?;
                judged.require_replaced_writes(column, &row, || Ok(overlay.slices(table, &row.key())?.into_owned()))?;
                overlay.searchable(table, &def, &row, mutation)?;
                let mut row = row;
                if let Mutation::PutBound { bindings, .. } = op && !defer_bindings {
                    bind_carrier(&overlay, table, bindings, &mut issued_bindings, &closing, &mut row, &mut emitted, &mut binding_verdicts, mutation, identity.position)?;
                }
                emitted.push(Write::Put { table: table.clone(), row });
            }
            Mutation::Delete { table, place, id, units } => {
                let def = overlay.defined(table)?;
                if def.instant_series() { return Err(Refusal::InvalidMutation { mutation }); }
                let column = overlay.label_column(table);
                judged.require_place_write(column, place)?;
                let key = row_key(place, id);
                let valid = DeleteValidTime::of(def.valid_time());
                let stands = overlay.row(table, &key)?.is_some();
                if stands { judged.require_ended_writes(column, valid.at(identity.time.0), || Ok(overlay.slices(table, &key)?.into_owned()))?; }
                // Whoever may not delete the row hears nothing of its units.
                admit_removal(view, &raised, judged.generations, &closing, units, mutation)?;
                if stands {
                    emitted.push(Write::Delete { table: table.clone(), key, valid, units: units.clone() });
                }
            }
            Mutation::Retract { table, place, id, from, to, units } => {
                let def = overlay.defined(table)?;
                let invalid = || Refusal::InvalidMutation { mutation };
                if !decision_step::retract_args_valid(
                    def.instant_series(), def.valid_time(), place.len(), id.len(), crate::model::MAX_KEY_BYTES,
                ) {
                    return Err(invalid());
                }
                let valid = Instant::retract_interval(*from, *to, identity.time).ok_or_else(invalid)?;
                let column = overlay.label_column(table);
                judged.require_place_write(column, place)?;
                let key = row_key(place, id);
                let mut intervals = BTreeSet::new();
                for row in overlay.slices(table, &key)?.iter()
                    .filter(|row| row.live_at(identity.time.0))
                {
                    if let Some(overlap) = row.valid.intersection(valid) {
                        judged.require_label(overlay.label_column(table), row)?;
                        judged.require_row_write(column, row)?;
                        intervals.insert(overlap);
                    }
                }
                admit_removal(view, &raised, judged.generations, &closing, units, mutation)?;
                emitted.extend(intervals.into_iter().map(|valid| Write::Delete {
                    table: table.clone(), key: key.clone(), valid: DeleteValidTime::Interval(valid), units: units.clone(),
                }));
            }
            Mutation::Delta(d) => {
                let def = overlay.defined(&d.table)?;
                if def.instant_series()
                    || d.place.is_empty() || d.place.len() > crate::model::MAX_KEY_BYTES
                    || d.id.is_empty() || d.id.len() > crate::model::MAX_KEY_BYTES
                {
                    return Err(Refusal::InvalidMutation { mutation });
                }
                int64_column(&def, &d.column, mutation)?;
                let governed = overlay.label_column(&d.table);
                if let Some(column) = governed {
                    judged.clear_point(column, &d.place)?;
                    judged.require_place_write(governed, &d.place)?;
                }
                let mut row = with_row_key(&d.place, &d.id, |key| overlay.row(&d.table, key))?
                    .ok_or(Refusal::CounterBound { mutation })?;
                judged.require_row_write(governed, &row)?;
                unclosed(view, &closing, &row.units, mutation)?;
                let Some(Value::Int64(value)) = row.columns.get_mut(&d.column) else {
                    return Err(Refusal::CounterType { mutation });
                };
                *value = required_sum(*value, d.delta, d.min_bound.unwrap_or(i64::MIN), d.max_bound.unwrap_or(i64::MAX), mutation)?;
                emitted.push(Write::Put { table: d.table.clone(), row });
            }
            Mutation::Add(add) => {
                let def = overlay.defined(&add.table)?;
                checked_add(&def, add, mutation)?;
                let column = overlay.label_column(&add.table);
                judged.require_place_write(column, &add.place)?;
                let current = with_row_key(&add.place, &add.id, |key| overlay.row(&add.table, key))?;
                judged.require_counter_write(column, &add.place, current.as_ref())?;
                let expires = added_expiry(current.as_ref(), add.expires);
                if !expiry_live_at(expires, identity.time.0) { return Err(Refusal::Expired { mutation }); }
                let before = counter_value(current.as_ref(), &add.column, mutation)?;
                let (next, delta) = match add.overflow {
                    Overflow::Refuse => (required_sum(before, add.delta, add.min, add.max, mutation)?, add.delta),
                    Overflow::Clamp => bounded_add::clamped(before, add.delta, add.min, add.max),
                };
                adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: delta });
                let carrier_changed = current.as_ref().is_none_or(|row| row.expires != expires);
                if !bounded_add::counter_put(before, next, carrier_changed, !add.bindings.is_empty()) {
                    continue;
                }
                let bind = !add.bindings.is_empty() && !defer_bindings;
                let prior_units = current.as_ref().filter(|_| bind).map(|row| row.units.clone());
                let base = match current {
                    Some(row) => row,
                    None => created_row(add, judged.free_span(&def, || overlay.slices(&add.table, &row_key(&add.place, &add.id)))?),
                };
                let mut row = added_row(base, add, next, expires);
                // An add's bindings are judged on every add, as a bound put's are on every put. A created counter
                // carries their units. A live counter keeps its own, which must already include each of them.
                if bind {
                    bind_carrier(&overlay, &add.table, &add.bindings, &mut issued_bindings, &closing, &mut row, &mut emitted, &mut binding_verdicts, mutation, identity.position)?;
                    if prior_units.is_some_and(|units| units != row.units) {
                        return Err(Refusal::InvalidMutation { mutation });
                    }
                }
                // A bound add always writes its carrier, as a bound put does, so its binding premises name a put.
                emitted.push(Write::Put { table: add.table.clone(), row });
            }
            Mutation::Erase(erase) => {
                // An erase is issued at the root of its fork family, whence its ledger entry reaches every descendant.
                if view.has_open_ancestor() || !crate::erase::names_its_held_units(erase)
                    || erase.requested_at.is_some_and(|requested| requested > identity.time)
                    || erase.hold.as_ref().is_some_and(|hold| !crate::erase::names_what_it_is_on(hold))
                {
                    return Err(Refusal::InvalidMutation { mutation });
                }
                let family = erase.hold.as_ref().map(|_| view.family_hold_versions(&erase.units)).transpose()?;
                // §2.10-H.15.7: an issuer version a pre-copy already copied below this decision is not copied again here.
                let precopied: BTreeSet<(TableName, Vec<u8>, VersionAt)> = family.iter().flatten()
                    .filter(|version| version.presence == crate::submit::CopyPresence::PresentLocal)
                    .map(|version| (version.source.table.clone(), version.source.key.clone(), version.source.version)).collect();
                let mut losses = LossTally::default();
                // The versions with an image that this erase closes, where it has a hold: the issuer's own and then the family's.
                let mut closed: Vec<ClosedVersion> = Vec::new();
                // Exactly the versions that carry an erased unit are erased, each as a tombstone over its own valid-time
                // slice; every other version of their rows stays as it was, history included.
                let mut rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
                // A delete among them stays a delete: closing what it depended on never uncovers what it removed.
                for source in erased.carrying(view, &erase.units)? {
                    // A hold copies images, and a delete has none.
                    if erase.hold.is_some() && let Some(image) = &source.row && !source.table.is_legal_hold() && !crate::erase::binding::is_system_table(&source.table) {
                        judged.require_visible(&source.table, image)?;
                        if !precopied.contains(&(source.table.clone(), source.key.clone(), source.version)) {
                            closed.push(ClosedVersion { source, image, database: None, ahead: false });
                        }
                    }
                    // A lift ends its own hold's copies, which is no loss of the hold.
                    if source.table.is_legal_hold() && let Some(Value::Id(hold)) = source.row.as_ref().and_then(|copy| copy.columns.get(HOLD_ID))
                        && !closing.contains(&hold_unit(hold))
                        && overlay.stored(&source.table, &source.key)?.is_some_and(|standing| !standing.units.is_disjoint(&erase.units))
                    {
                        ended_copies.entry((source.table.clone(), source.key.clone())).or_insert((ordinal, hold.clone()));
                    }
                    let (versions, units) = rows.entry((source.table.clone(), source.key.clone())).or_default();
                    versions.insert(source.version);
                    units.extend(source.units.intersection(&erase.units).cloned());
                }
                for version in family.iter().flatten() {
                    let source = &version.source;
                    if crate::erase::binding::is_system_table(&source.table) { continue; }
                    let Some(image) = &source.row else { continue; };
                    judged.require_label(version.label_column.as_deref(), image)?;
                    closed.push(ClosedVersion {
                        source, image, database: Some(version.database), ahead: version.presence != crate::submit::CopyPresence::Absent,
                    });
                }
                if let Some(hold) = &erase.hold {
                    let unfound = held_account::met(&held_on(hold, &closed), MAX_UNFOUND)
                        .map_err(|places| Refusal::HoldUnfound { mutation, places })?;
                    losses.unfound(unfound);
                    // A copy that stands already counts here, and only if this decision would have made it. The register of the
                    // preparation compares the count, so no copy stands that an erase before this one should have taken.
                    let covered = covered(&closed, |version| hold.covers(&version.source.table, version.image));
                    losses.outside((closed.len() - covered.len()) as u64);
                    let mut versions = Vec::with_capacity(covered.len());
                    let mut found = Vec::with_capacity(covered.len());
                    for ClosedVersion { source, image, database, ahead } in covered {
                        let copy = kept_copy(view, hold, source, image, &closing, database)?;
                        versions.push(held_account::Covered {
                            taken: copy.is_none(), ahead,
                            repeated: copy.as_ref().is_some_and(|copy| !held_keys.insert(copy.key())),
                        });
                        found.push(copy);
                    }
                    let account = held_account::account(&versions);
                    losses.copied(account.puts.len() as u64 + account.ahead);
                    copies_ahead += account.ahead;
                    for _ in 0..account.lost { losses.add(LossKind::NotCopied, &hold.id); }
                    let copies = account.puts.iter().map(|at| found.get_mut(*at).and_then(Option::take).ok_or(Refusal::EvidenceUnavailable))
                        .collect::<Result<Vec<Row>, _>>()?;
                    if !copies.is_empty() {
                        view.require_hold_destinations(copies.iter().map(Row::key).collect())?;
                        let table = legal_hold_definition().table;
                        emitted.extend(copies.into_iter().map(|row| Write::Put { table: table.clone(), row }));
                    }
                }
                for ((table, key), (versions, units)) in rows {
                    let current = overlay.stored(&table, &key)?;
                    if !crate::erase::binding::is_system_table(&table) && let Some(row) = &current {
                        judged.require_visible(&table, row)?;
                    }
                    if !named.adds(&table, &key, &versions, &units) { continue; }
                    let ends_visible = current.as_ref().is_some_and(|row| !row.units.is_disjoint(&erase.units));
                    emitted.push(Write::Erase {
                        table, key, permit: erase.permit, units, versions: versions.into_iter().collect(), ends_visible,
                        expiries: BTreeSet::new(),
                    });
                }
                erasures.push(erasure_id(identity.position, ordinal));
                tallies.insert(ordinal, losses);
            }
            Mutation::RowDeadline(edit) => {
                row_deadlines.push(row_deadline_receipt(edit, mutation, identity.fingerprint, identity.time, identity.position)?);
            }
            Mutation::Reaction(reaction) => {
                reaction.check().map_err(|_| Refusal::InvalidMutation { mutation })?;
                if let crate::submit::reaction::ReactionMutation::Enroll(interest) = reaction
                    && let Some(keyed) = interest.keyed()
                {
                    let definition = overlay.defined(&interest.table)?;
                    if definition.instant_series() {
                        return Err(Refusal::Reaction(Box::new(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                            "A keyed reaction cannot follow an instant series, whose edits have no row address"))));
                    }
                    if let crate::changes::KeySelector::DeclaredColumn(column) = keyed.key() {
                        crate::changes::DeclaredReactionKey::bind(&definition, column)
                            .map_err(|error| Refusal::Reaction(Box::new(error)))?;
                    }
                }
            }
            Mutation::ExpireIndexStage(expiry) => {
                if stage_live_at(identity.time.0, expiry.expires_at_micros) {
                    return Err(Refusal::OutsideWindow(crate::submit::WindowSide::Early));
                }
                let Some(current) = view.definition(&expiry.table)? else { continue; };
                let Some(held) = current.staged.iter().find(|stage| stage.index.name == expiry.name) else { continue; };
                if &held.expiry(&expiry.table).map_err(|_| Refusal::EvidenceUnavailable)? != expiry { continue; }
                let staged = current.staged.iter().filter(|stage| stage.index.name != expiry.name).cloned().collect();
                emitted.push(Write::Define {
                    def: current.def.clone(),
                    lineage: Lineage::Evolves { added: current.added.clone(), adds: BTreeSet::new(), staged, bounds: current.bounds.clone() },
                    visibility: None,
                    uncovered_fields: current.uncovered_fields.clone(),
                });
            }
            Mutation::AddOwnerCounter(add) => {
                if !decision_step::owner_counter_add_valid(add.valid(), identity.time.0, add.key.window_end_micros) {
                    return Err(Refusal::InvalidMutation { mutation });
                }
            }
            Mutation::SettleOwnerCounter(settlement) => {
                if !decision_step::owner_counter_settle_valid(settlement.valid(), submit.ops.len(), submit.alternative.is_some()) {
                    return Err(Refusal::InvalidMutation { mutation });
                }
            }
            Mutation::SetGlobal { key, value_digest } => {
                if !decision_step::set_global_key_valid(key.len(), crate::model::MAX_KEY_BYTES) {
                    return Err(Refusal::InvalidMutation { mutation });
                }
                emitted.push(Write::SetGlobal { key: key.clone(), value_digest: *value_digest });
            }
            Mutation::RequireUnique(_) | Mutation::Observe(_) | Mutation::Fence(_) => {}
            Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) =>
                return Err(Refusal::InvalidMutation { mutation }),
        }
        emitted.iter().try_for_each(|write| labelled(&overlay, write, mutation))?;
        for write in emitted {
            // Held images carry the original generations as exact purge attachments.
            if let Write::Put { table, row } = &write && !table.is_legal_hold() {
                raised.require(predecessor_floor, judged.generations, &row.units, mutation)?;
            }
            unerased(view, &closing, &write, mutation)?;
            cancellations.removes(view, ordinal, &write)?;
            append(&mut overlay, &mut writes, write)?;
        }
    }
    let mut changed_holders = ChangedHolders::of(&overlay);
    let mandatory = ops.iter().enumerate().filter_map(|(mutation, op)| match op {
        Mutation::RequireUnique(condition) => Some((condition, mutation)),
        _ => None,
    });
    // The first mandatory condition that lacks evidence asks for that of every condition up to one that is refused.
    let unique = UniqueChecks::of(&mut changed_holders, mandatory, |check| matches!(check, Checked::Duplicate | Checked::Refused));
    match arm::mandatory(&unique.checks) {
        Together::Hold => {}
        Together::Unread => return Err(Refusal::UniqueUnread(unique.unread)),
        Together::Duplicate | Together::Refused => return Err(unique.cause.unwrap_or(Refusal::EvidenceUnavailable)),
    }
    if materialization.pass == Pass::MandatoryLocal { return Ok(None); }
    if branch == Branch::Primary
        && let Some(Alternative { condition, .. }) = &submit.alternative
    {
        if let Condition::ScopedUnique(scope) = condition {
            let head = view.head();
            let (cut, tuples) = scope.held().ok_or_else(|| Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition))?;
            let fits = scoped_unique_fits(&overlay, scope, cut, tuples).map_err(|cause| cause.at(SubmitSite::Condition))?;
            match arm::after_scope(materialization.pass, fits) {
                Next::Primary => {}
                Next::Again => {
                    require_observed_arm(judged, head, submit, Branch::Primary)?;
                    return Ok(None);
                }
                Next::Alternative => {
                    require_observed_arm(judged, head, submit, Branch::Alternative)?;
                    return judge_arm(judged, submit, Candidate::Alternative, identity, reclaims).map(Some);
                }
                Next::Moved => return Err(Refusal::ScopedEvidenceMoved.at(SubmitSite::Condition)),
            }
        }
        let tuples = condition.unique_conditions().iter().map(|tuple| (tuple, 0));
        let unique = UniqueChecks::of(&mut changed_holders, tuples, |check| check == Checked::Refused);
        match arm::chosen(&unique.checks) {
            Together::Hold => {}
            Together::Unread => return Err(Refusal::UniqueUnread(unique.unread)),
            Together::Duplicate => return judge_arm(judged, submit, Candidate::Alternative, identity, reclaims).map(Some),
            Together::Refused => return Err(unique.cause.unwrap_or(Refusal::EvidenceUnavailable).at(SubmitSite::Condition)),
        }
    }
    // A deadline ends its row when it is due, so an edit of one asks what a delete of that row asks. It is judged on the
    // versions that the batch leaves.
    for edit in &row_deadlines {
        let key = &edit.address.key;
        let Some(table) = key.typed_table() else { continue };
        let column = overlay.label_column(&table);
        judged.require_place_write(column, split_key(&key.bytes).map_or(&[][..], |(place, _)| place))?;
        let ended = DeleteValidTime::FromCommit.at(identity.time.0);
        judged.require_ended_writes(column, ended, || Ok(overlay.slices(&table, &key.bytes)?.into_owned()))?;
    }
    // A deadline is armed only on a row present at the commit: live at its time in the batch's own overlay, so a row the
    // batch puts or adds to counts and one it removes, or one expired then, does not (NoDeadlineOutlivesItsRow).
    for edit in row_deadlines.iter().filter(|edit| edit.armed.is_some()) {
        let key = &edit.address.key;
        let present = match TableName::new(&key.table.schema, &key.table.table) {
            Some(table) => overlay.row(&table, &key.bytes)?.is_some(),
            None => false,
        };
        if !present { return Err(Refusal::RowAbsent { mutation: edit.mutation_ordinal as usize }); }
    }
    take_ends(view, &mut writes)?;
    // Every operation was judged with the erased rows gone. Where the record cannot name them all, later ones name those that
    // nothing else here changes. They also settle what those rows were charged, so a bound still counts them here.
    let mut cancelled = cancellations.cancelled;
    let left = if view.erases_in_parts() && !erasures.is_empty() {
        crate::erase::parts::leave(
            &mut writes, mutation_starts.iter_mut().map(|(_, start)| start), crate::erase::parts::ERASE_PART_BYTES,
            |table, key| view.unnamed_versions(table, key),
        )
    } else {
        None
    };
    // A row named here is named whole, or this record would leave versions that no later one is owed for.
    if writes.iter().any(|write| matches!(write, Write::Erase { table, key, .. } if view.unnamed_versions(table, key) != 0)) {
        return Err(Refusal::EvidenceUnavailable);
    }
    if let Some(left) = &left {
        let dropped: BTreeSet<_> = overlay.fresh.iter().map(TableName::table_ref).collect();
        cancelled.retain(|ended| dropped.contains(&ended.address.key.table)
            || !left.contains(&ended.address.key.table, &ended.address.key.bytes));
    }
    // A copy of which the batch leaves a version standing is no loss of its hold.
    for ((table, key), (ordinal, hold)) in &ended_copies {
        if overlay.stored(table, key)?.is_none() && let Some(losses) = tallies.get_mut(ordinal) { losses.add(LossKind::Removed, hold); }
    }
    let held_losses = tallies.into_iter().map(|(ordinal, losses)| (ordinal, losses.finish())).collect();
    // Maintenance writes have no submitted ordinal.
    let arm_end = writes.len();
    let folded = folded_expiry(judged, &overlay, &writes)?;
    writes.extend(folded);
    // An ended bound keeps its rows, which no later declaration reads.
    let ended = bounds::ended(judged, &overlay, &writes)?;
    writes.extend(ended);
    // Judge the affected totals at the commit and append their bound rows with the batch.
    let ordered = bounds::OrderedWrites {
        writes: writes.get(..arm_end).ok_or(Refusal::EvidenceUnavailable)?, mutation_starts: &mutation_starts, condition, branch, position: identity.position,
        seed: submit.bound_seed(),
        removes_for_good: submit.sweep_entries().is_some() || ops.iter().any(|op| op.answers(Ask::Erase)),
    };
    let fit = submit.fit_condition().filter(|_| branch == Branch::Primary);
    let bounded = match bounds::spend(judged, &ordered, fit, reclaims) {
        Ok(bounds::Spend::DoesNotFit(failed)) => {
            let mut outcome = judge_arm(judged, submit, Candidate::Alternative, identity, reclaims)?;
            if let BatchOutcome::Writes { fit_denials, .. } = &mut outcome {
                *fit_denials = failed;
            }
            return Ok(Some(outcome));
        }
        Ok(bounds::Spend::Writes(bounded)) => bounded,
        Ok(bounds::Spend::Refused(cause)) => return Ok(Some(BatchOutcome::Refused(cause.at(branch.into())))),
        Err(cause) => return Err(cause),
    };
    writes.extend(bounded);
    // OrderedWrites::plan matched each successful condition add to one initial put.
    // These adds refuse overflow, so every selected delta is the requested delta.
    let mut condition_adds = Vec::with_capacity(condition.len());
    for (mutation, add) in condition.iter().enumerate() {
        let ordinal = u32::try_from(mutation).map_err(|_| Refusal::InvalidMutation { mutation })?;
        condition_adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: add.delta });
    }
    Ok(Some(BatchOutcome::Writes {
        branch, writes, bindings: binding_verdicts, adds, condition_adds, row_deadlines,
        cancelled, erasures, held_losses, rows_owed: left.map_or(0, |left| left.versions), copies_ahead, fit_denials: Vec::new(),
    }))
}

/// One value for each column of a unique index at one place, asked at the time of a commit.
struct UniqueTuple<'a> {
    columns: &'a [String],
    place: &'a [u8],
    values: &'a [Value],
    time: i64,
}

impl<'a> UniqueTuple<'a> {
    /// The tuple, where each value is one that its column can store.
    fn admitted(def: &TableDef, columns: &'a [String], place: &'a [u8], values: &'a [Value], time: i64) -> Option<Self> {
        let stored = |name: &String, value: &Value| def.column(name)
            .is_some_and(|column| column.ty.admits(value) || value.is_null() && column.nullable);
        decision_step::unique_tuple_admitted(
            columns.len(), values.len(), columns.iter().zip(values).all(|(name, value)| stored(name, value)),
        ).then_some(Self { columns, place, values, time })
    }

    /// Values tie here where their keys are one, so a row holds the tuple exactly where its entry lies under the
    /// tuple's prefix.
    fn held_by(&self, row: &Row) -> bool {
        let all_eq = self.columns.iter().zip(self.values)
            .all(|(column, value)| compare_values(match row.columns.get(column) { Some(v) => v, None => &Value::Null }, value).is_eq());
        decision_step::unique_tuple_held(row.valid.contains(self.time), row.live_at(self.time), row.place == self.place, all_eq)
    }
}

/// The keys that a batch changed, by the tuple that each held or holds. A batch can ask many unique conditions, and each reads
/// only the keys of its own tuple. It borrows the overlay, so no later write of the batch can escape it.
struct ChangedHolders<'o, 'v, V> {
    overlay: &'o Overlay<'v, V>,
    /// By the table and the columns of an index, then by tuple: whether a key held it before the batch, and whether it holds
    /// it after, in the order of the keys.
    by_index: BTreeMap<(TableName, Vec<String>), BTreeMap<Vec<u8>, Vec<(bool, bool)>>>,
}

impl<'o, 'v, V: Predecessor> ChangedHolders<'o, 'v, V> {
    fn of(overlay: &'o Overlay<'v, V>) -> Self { Self { overlay, by_index: BTreeMap::new() } }

    /// The changed keys of `table` that held or hold the tuple whose ordered key is `prefix`.
    fn of_tuple(&mut self, table: &TableName, columns: &[String], prefix: &[u8]) -> Result<&[(bool, bool)], Refusal> {
        use std::collections::btree_map::Entry;

        let by_tuple = match self.by_index.entry((table.clone(), columns.to_vec())) {
            Entry::Occupied(read) => read.into_mut(),
            Entry::Vacant(unread) => unread.insert(changed_by_tuple(self.overlay, table, columns)?),
        };
        Ok(by_tuple.get(prefix).map_or(&[][..], Vec::as_slice))
    }
}

/// What the unique conditions of an arm answered, up to the first answer that ends the reading.
#[derive(Default)]
struct UniqueChecks {
    checks: Vec<Checked>,
    unread: BTreeSet<UniqueRead>,
    /// Of the answer that ended it.
    cause: Option<Refusal>,
}

impl UniqueChecks {
    fn of<'c, V: Predecessor>(
        changed: &mut ChangedHolders<'_, '_, V>, conditions: impl IntoIterator<Item = (&'c UniqueCondition, usize)>,
        ends: impl Fn(Checked) -> bool,
    ) -> Self {
        let mut told = Self::default();
        for (condition, mutation) in conditions {
            let (check, cause) = match check_unique(changed, condition, mutation) {
                Ok(()) => (Checked::Holds, None),
                Err(Refusal::UniqueUnread(reads)) => {
                    told.unread.extend(reads);
                    (Checked::Unread, None)
                }
                Err(cause @ Refusal::Duplicate { .. }) => (Checked::Duplicate, Some(cause)),
                Err(cause) => (Checked::Refused, Some(cause)),
            };
            told.checks.push(check);
            if ends(check) {
                told.cause = cause;
                break;
            }
        }
        told
    }
}

fn held_tuple_keys(rows: &[Row], time: i64, columns: &[String]) -> BTreeSet<Vec<u8>> {
    rows.iter().filter(|row| row.valid.contains(time) && row.live_at(time)).filter_map(|row| {
        crate::seek::ordered_tuple_key(&row.place, columns.iter().map(|column| match row.columns.get(column) {
            Some(value) => value,
            None => &Value::Null,
        }))
    }).collect()
}

fn changed_by_tuple<V: Predecessor>(
    overlay: &Overlay<'_, V>, table: &TableName, columns: &[String],
) -> Result<BTreeMap<Vec<u8>, Vec<(bool, bool)>>, Refusal> {
    let time = overlay.view.time;
    let fresh = overlay.fresh.contains(table);
    let held = |rows: &[Row]| held_tuple_keys(rows, time, columns);
    let mut by_tuple = BTreeMap::<_, Vec<_>>::new();
    for ((_, key), after) in overlay.rows.range((table.clone(), Vec::new())..).take_while(|((name, _), _)| name == table) {
        let before = if fresh { BTreeSet::new() } else { held(&overlay.view.view.versions(table, key)?) };
        let after = held(after);
        for tuple in before.union(&after) {
            by_tuple.entry(tuple.clone()).or_default().push((before.contains(tuple), after.contains(tuple)));
        }
    }
    Ok(by_tuple)
}

fn resolve_unique_index<V: Predecessor>(
    overlay: &Overlay<'_, V>,
    table: &TableName,
    def: &TableDef,
    index_name: &str,
    mutation: usize,
) -> Result<(IndexDef, rtdb_value::hash::Digest, bool), Refusal> {
    use crate::{index_projection, model::IndexKind};
    let invalid = || Refusal::InvalidMutation { mutation };
    let time = overlay.view.time;
    let ordered = |index: &IndexDef| matches!(index.kind, IndexKind::Ordered { .. });
    let active = def.index(index_name).map(|index| Named { index, ordered: ordered(index) });
    let staged = overlay.view.definition(table)?
        .and_then(|committed| committed.live_staged(time).find(|stage| stage.index.name == *index_name))
        .map(|stage| Named { index: stage, ordered: ordered(&stage.index) });
    match counts(active, overlay.defs.contains_key(table), staged).ok_or_else(invalid)? {
        Counts::Active(active) => {
            let projection = index_projection::projection(def, active, &[]).ok_or_else(invalid)?.identity();
            Ok((active.clone(), projection, index_projection::ordered_slices(def)))
        }
        Counts::Staged(staged) => {
            let projection = index_projection::staged_projections(def, staged).next().ok_or_else(invalid)?.identity();
            let coverage = overlay.view.view.coverage(table, &projection)?;
            if !Preparation::MatchingLiveStage.allows_activation(coverage) {
                return Err(Refusal::IndexBuilding { mutation, coverage });
            }
            Ok((staged.index.clone(), projection, index_projection::staged_slices(def, staged)))
        }
    }
}

fn stated_unique_label<'a>(
    label_column: Option<&str>,
    columns: &[String],
    place: &'a [u8],
    values: &'a [Value],
) -> Option<&'a [u8]> {
    let stated = columns.iter().zip(values).find_map(|(column, value)| match value {
        Value::Binary(bytes) if Some(column.as_str()) == label_column && !bytes.is_empty() => Some(bytes.as_slice()),
        _ => None,
    });
    replaced::label(label_column == Some(crate::model::PLACE), place, stated)
}

fn check_unique<V: Predecessor>(changed: &mut ChangedHolders<'_, '_, V>, condition: &UniqueCondition, mutation: usize) -> Result<(), Refusal> {
    use crate::model::{IndexKind, MAX_KEY_BYTES};

    let overlay = changed.overlay;
    let UniqueCondition { table, index, place, values } = condition;
    let invalid = || Refusal::InvalidMutation { mutation };
    let def = overlay.defined(table)?;
    let time = overlay.view.time;
    let (index, projection, sliced) = resolve_unique_index(overlay, table, &def, index, mutation)?;
    let IndexKind::Ordered { columns } = &index.kind else { return Err(invalid()); };
    if place.is_empty() || place.len() > MAX_KEY_BYTES { return Err(invalid()); }
    UniqueTuple::admitted(&def, columns, place, values, time).ok_or_else(invalid)?;
    let prefix = crate::seek::ordered_tuple_key(place, values).ok_or_else(invalid)?;
    let label_column = overlay.label_column(table);
    let label = stated_unique_label(label_column, columns, place, values);
    overlay.view.visibility.require(label_column.is_some(), label).map_err(|_| Refusal::ConstraintAboveWriter)?;
    let count = if overlay.fresh.contains(table) { 0 } else {
        overlay.view.view.unique_holders(&UniqueRead { table: table.clone(), projection, prefix: prefix.clone(), time: Timestamp(time), sliced })?
    };
    let once = evidence::holds_once(count, changed.of_tuple(table, columns, &prefix)?).ok_or(Refusal::EvidenceUnavailable)?;
    if !once { return Err(Refusal::Duplicate {
        table: table.clone(), index: index.name.clone(), mutation: Some(mutation),
    }); }
    Ok(())
}

fn collect_scoped_additions<'a>(
    changed: &BTreeMap<&'a [u8], &'a Vec<Row>>,
    scope_place: &[u8],
    columns: &[String],
    time: i64,
) -> Result<BTreeMap<Vec<u8>, BTreeMap<&'a [u8], Digest>>, Refusal> {
    let invalid = || Refusal::InvalidMutation { mutation: 0 };
    let mut additions = BTreeMap::<_, BTreeMap<&'a [u8], Digest>>::new();
    for after in changed.values() {
        if let Some(row) = after.iter().find(|row| row.valid.contains(time) && row.live_at(time) && row.place.as_slice() == scope_place) {
            let values: Vec<_> = columns.iter().map(|column| match row.columns.get(column) {
                Some(v) => v.clone(),
                None => Value::Null,
            }).collect();
            let prefix = crate::seek::ordered_tuple_key(scope_place, &values).ok_or_else(invalid)?;
            additions.entry(prefix).or_default().insert(row.id.as_slice(), ScopedHolder::row_custody(row));
        }
    }
    Ok(additions)
}

fn check_one_scoped_holder<'a, V: Predecessor>(
    predecessor: &V,
    table: &TableName,
    scope_place: &[u8],
    time: i64,
    wanted: &UniqueTuple<'_>,
    held: &'a ScopedHolder,
    changed: &BTreeMap<&[u8], &Vec<Row>>,
    final_holders: &mut BTreeMap<&'a [u8], Digest>,
    unread_holders: &mut BTreeSet<ScopedHolderRead>,
) -> Result<(), Refusal> {
    let key = row_key(scope_place, &held.id);
    let read = ScopedHolderRead { table: table.clone(), key: key.clone(), time: Timestamp(time) };
    match predecessor.scoped_holder(&read) {
        Ok(found) => {
            let valid = matches!(found, Some((stamp, row)) if stamp == *held && wanted.held_by(&row));
            match decision_step::scoped_holder_decision(valid, changed.contains_key(key.as_slice())) {
                decision_step::ScopedHolderAction::Moved => return Err(Refusal::ScopedEvidenceMoved),
                decision_step::ScopedHolderAction::KeepHolder => { final_holders.insert(held.id.as_slice(), held.custody); }
                decision_step::ScopedHolderAction::DropChanged => {}
            }
        }
        Err(Refusal::ScopedHoldersUnread(reads)) => unread_holders.extend(reads),
        Err(cause) => return Err(cause),
    }
    Ok(())
}

fn check_scoped_holders<'a, V: Predecessor>(
    predecessor: &V,
    table: &TableName,
    scope_place: &[u8],
    time: i64,
    wanted: &UniqueTuple<'_>,
    holders: &'a [ScopedHolder],
    changed: &BTreeMap<&[u8], &Vec<Row>>,
    final_holders: &mut BTreeMap<&'a [u8], Digest>,
    unread_holders: &mut BTreeSet<ScopedHolderRead>,
) -> Result<(), Refusal> {
    for held in holders {
        check_one_scoped_holder(predecessor, table, scope_place, time, wanted, held, changed, final_holders, unread_holders)?;
    }
    Ok(())
}

fn check_scoped_tuple<'a, V: Predecessor>(
    predecessor: &V,
    def: &TableDef,
    columns: &[String],
    projection: Digest,
    scope: &ScopedUnique,
    time: i64,
    tuple: &'a crate::submit::ScopedTuple,
    changed: &BTreeMap<&[u8], &Vec<Row>>,
    additions: &BTreeMap<Vec<u8>, BTreeMap<&'a [u8], Digest>>,
    unread_counts: &mut BTreeSet<UniqueRead>,
    unread_holders: &mut BTreeSet<ScopedHolderRead>,
) -> Result<(bool, bool), Refusal> {
    let invalid = || Refusal::InvalidMutation { mutation: 0 };
    let wanted = UniqueTuple::admitted(def, columns, scope.scope(), &tuple.values, time).ok_or_else(invalid)?;
    let prefix = crate::seek::ordered_tuple_key(scope.scope(), &tuple.values).ok_or_else(invalid)?;
    let read = UniqueRead { table: scope.table().clone(), projection, prefix: prefix.clone(), time: Timestamp(time), sliced: crate::index_projection::ordered_slices(def) };
    match predecessor.unique_holders(&read) {
        Ok(count) if count == tuple.holders.len() as u64 => {}
        Ok(_) => return Err(Refusal::ScopedEvidenceMoved),
        Err(Refusal::UniqueUnread(reads)) => { unread_counts.extend(reads); return Ok((true, true)); }
        Err(cause) => return Err(cause),
    }
    let mut final_holders = match additions.get(&prefix) { Some(map) => map.clone(), None => BTreeMap::new() };
    check_scoped_holders(predecessor, scope.table(), scope.scope(), time, &wanted, &tuple.holders, changed, &mut final_holders, unread_holders)?;
    let evidence_matches = final_holders.iter().map(|(id, custody)| (*id, *custody))
        .eq(tuple.final_holders.iter().map(|holder| (holder.id.as_slice(), holder.custody)));
    Ok((evidence_matches, final_holders.len() <= 1))
}

fn precheck_scoped_unique<V: Predecessor>(
    overlay: &Overlay<'_, V>,
    scope: &ScopedUnique,
    held: rtdb_value::coord::LogCut,
) -> Result<(TableDef, Vec<String>, Digest), Refusal> {
    use crate::{index_projection, model::{IndexKind, PLACE}};
    let table = scope.table();
    let invalid = || Refusal::InvalidMutation { mutation: 0 };
    overlay.view.visibility.require(true, Some(scope.scope())).map_err(|_| Refusal::ConstraintAboveWriter)?;
    let predecessor = overlay.view.view;
    let cut_moved = held.order(predecessor.head().cut).is_none_or(std::cmp::Ordering::is_gt);
    let def_gen_moved = predecessor.global_generation(&crate::submit::GlobalRef::Definition(table.clone()))
        .is_none_or(|generation| generation > held.through);
    match decision_step::scoped_unique_cut_valid(overlay.defs.contains_key(table), cut_moved, def_gen_moved, overlay.label_column(table) == Some(PLACE)) {
        decision_step::ScopedPrecheck::Ok => {}
        decision_step::ScopedPrecheck::InvalidMutation => return Err(invalid()),
        decision_step::ScopedPrecheck::EvidenceMoved => return Err(Refusal::ScopedEvidenceMoved),
    }
    let def = overlay.defined(table)?;
    let index = def.index(scope.index()).ok_or_else(invalid)?;
    let IndexKind::Ordered { columns } = &index.kind else { return Err(invalid()); };
    let projection = index_projection::projection(&def, index, &[]).ok_or_else(invalid)?.identity();
    let columns = columns.clone();
    Ok((def, columns, projection))
}

/// The signed count establishes completeness, including the empty set.
/// Held holder stamps and row images establish identity, live eligibility and custody at the assigned instant.
fn scoped_unique_fits<V: Predecessor>(
    overlay: &Overlay<'_, V>, scope: &ScopedUnique, held: rtdb_value::coord::LogCut, tuples: &[crate::submit::ScopedTuple],
) -> Result<bool, Refusal> {
    let table = scope.table();
    let (def, columns, projection) = precheck_scoped_unique(overlay, scope, held)?;
    let time = overlay.view.time;
    let changed: BTreeMap<_, _> = overlay.rows.range((table.clone(), Vec::new())..)
        .take_while(|((name, _), _)| name == table)
        .map(|((_, key), after)| (key.as_slice(), after)).collect();
    let additions = collect_scoped_additions(&changed, scope.scope(), &columns, time)?;
    let (mut unread_counts, mut unread_holders) = (BTreeSet::new(), BTreeSet::new());
    let (mut evidence_matches, mut fits) = (true, true);
    for tuple in tuples {
        let (matched, tuple_fits) = check_scoped_tuple(
            overlay.view.view, &def, &columns, projection, scope, time, tuple, &changed, &additions,
            &mut unread_counts, &mut unread_holders,
        )?;
        evidence_matches &= matched;
        fits &= tuple_fits;
    }
    match decision_step::scoped_final_outcome(!unread_counts.is_empty(), !unread_holders.is_empty(), evidence_matches, fits) {
        decision_step::ScopedFinalVerdict::UnreadCounts => Err(Refusal::UniqueUnread(unread_counts)),
        decision_step::ScopedFinalVerdict::UnreadHolders => Err(Refusal::ScopedHoldersUnread(unread_holders)),
        decision_step::ScopedFinalVerdict::EvidenceMoved => Err(Refusal::ScopedEvidenceMoved),
        decision_step::ScopedFinalVerdict::Fits(fits) => Ok(fits),
    }
}

fn collect_folded_ended_rows<'w, V: Predecessor>(
    overlay: &Overlay<'_, V>,
    writes: &'w [Write],
) -> BTreeSet<(&'w TableName, Vec<u8>)> {
    let mut ended = BTreeSet::new();
    for write in writes {
        let (kind, ends_visible, pair) = match write {
            Write::Put { table, row } => (decision_step::FoldWriteKind::Put, true, Some((table, row.key()))),
            Write::Delete { table, key, .. } => (decision_step::FoldWriteKind::Delete, true, Some((table, key.clone()))),
            Write::Erase { table, key, ends_visible, .. } => (decision_step::FoldWriteKind::Erase, *ends_visible, Some((table, key.clone()))),
            _ => (decision_step::FoldWriteKind::Other, false, None),
        };
        if let Some((table, key)) = pair
            && decision_step::folded_expiry_write_included(kind, ends_visible, overlay.fresh.contains(table))
        {
            ended.insert((table, key));
        }
    }
    ended
}

/// The definition of `table` and the totals that its expired rows leave, where the row at `key` tells all its cells.
fn fold_targets<'v, V: Predecessor>(
    view: &AtCommit<'v, V>, table: &TableName, key: &[u8],
) -> Result<Option<(&'v Defined, Vec<Digest>)>, Refusal> {
    let Some(defined) = view.definition(table)? else { return Ok(None); };
    if !defined.def.expires { return Ok(None); }
    let mut targets = crate::index_projection::expiry_fold_projections(defined, view.time).peekable();
    if targets.peek().is_none() { return Ok(None); }
    // An erased row that does not tell a cell carries nothing into a total, as no group of it is guessed.
    if view.view.unread_cells(table, key).is_some() { return Ok(None); }
    Ok(Some((defined, targets.collect())))
}

/// The expired events that one batch carries, by table, place and projection.
type ExpiryFolds = BTreeMap<(TableName, Vec<u8>, Digest), BTreeSet<ExpiredEvent>>;

/// One carry for every original expired event ended in the batch, aggregated by place and projection.
fn folded_expiry<V: Predecessor>(view: &AtCommit<'_, V>, overlay: &Overlay<'_, V>, writes: &[Write]) -> Result<Vec<Write>, Refusal> {
    let mut folds = ExpiryFolds::new();
    for (table, key) in collect_folded_ended_rows(overlay, writes) {
        let Some((defined, targets)) = fold_targets(view, table, &key)? else { continue; };
        let Some(row) = view.stored_row(table, &key)? else { continue; };
        let Some(deadline) = removals::expired_at(row.expires, view.time) else { continue; };
        let event = ExpiredEvent { version: view.view.expiry_version(table, &key, view.time)?, deadline, key, group: None };
        fold_event(&mut folds, defined, &targets, view.time, table, &row, &event)?;
    }
    Ok(folds.into_iter().map(|((table, place, projection), events)| Write::FoldExpired { table, place, projection, events }).collect())
}

/// Carries `event` into each of `targets`, under the group that its row had there.
fn fold_event(
    folds: &mut ExpiryFolds, defined: &Defined, targets: &[Digest], time: i64, table: &TableName, row: &Row, event: &ExpiredEvent,
) -> Result<(), Refusal> {
    let image = crate::index_projection::Image { row: row.clone(), version: event.version };
    for projection in targets {
        let group = crate::index_projection::expiry_group(defined, *projection, time, &image)
            .map_err(|_| Refusal::ErasedAggregateField)?;
        folds.entry((table.clone(), row.place.clone(), *projection)).or_default().insert(ExpiredEvent { group, ..event.clone() });
    }
    Ok(())
}

fn sweep_expired_group<V: Predecessor>(
    view: &AtCommit<'_, V>,
    table: &TableName,
    key: &Vec<u8>,
    group: &[ExpiryEntry],
    writes: &mut Vec<Write>,
) -> Result<(), Refusal> {
    if !view.definition(table)?.is_some_and(|defined| defined.def.expires) {
        return Ok(());
    }
    let versions = view.view.versions(table, key)?;
    let mut visible: Vec<Option<i64>> = versions.iter().map(|row| row.expires).collect();
    let removes = crate::seek::swept(&visible, view.time);
    if removes {
        writes.push(Ended::Swept.write(table.clone(), key.clone()));
        visible.clear();
    }
    let expiries: BTreeSet<_> = group.iter().map(|entry| entry.expires)
        .filter(|expires| crate::seek::unneeded(*expires, &visible))
        .collect();
    if !expiries.is_empty() {
        writes.push(Write::EndExpiries { table: table.clone(), key: key.clone(), expiries });
    }
    Ok(())
}

/// Decides the writer's page of candidates at its assigned time over the stored versions.
fn sweep_expired<V: Predecessor>(view: &AtCommit<'_, V>, entries: &[ExpiryEntry]) -> Result<Vec<Write>, Refusal> {
    let deadlines: Vec<i64> = entries.iter().map(|entry| entry.expires).collect();
    if !removals::all_due(&deadlines, view.time) {
        return Err(Refusal::OutsideWindow(crate::submit::WindowSide::Early));
    }
    let mut writes = Vec::new();
    let rows: Vec<(&TableName, &[u8])> = entries.iter().map(|entry| (&entry.table, entry.key.as_slice())).collect();
    for (start, end) in sweep_page::runs(&rows) {
        let Some(group @ [ExpiryEntry { table, key, .. }, ..]) = entries.get(start..end) else { continue };
        sweep_expired_group(view, table, key, group, &mut writes)?;
    }
    Ok(writes)
}

/// Passive judge for one `Submit` at one ordered predecessor (Pass A §2).
///
/// Order: assign the supplied history time, test
/// `submit.within`, then test guards, bounds and alternative selection. Holds
/// no state across calls.
#[derive(Clone, Copy, Debug, Default)]
pub struct SubmitJudge;

impl SubmitJudge {
    /// Judge one submission against `view`, taking the assigned witnessed time from `assign_time`.
    pub fn judge_at(
        view: &impl Predecessor,
        visibility: &DecisionVisibility,
        principal: Digest,
        submit: &Submit,
        observed: Timestamp,
        fingerprint: impl Fn(&Submit) -> Result<Digest, Refusal>,
        assign_time: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
    ) -> Result<Resolution, Refusal> {
        Self::judge_at_reporting(view, visibility, principal, submit, observed, fingerprint, assign_time, None)
    }

    /// Judge the same request while reporting work on this attempt, including any refusal.
    pub fn judge_at_reporting(
        view: &impl Predecessor,
        visibility: &DecisionVisibility,
        principal: Digest,
        submit: &Submit,
        observed: Timestamp,
        fingerprint: impl Fn(&Submit) -> Result<Digest, Refusal>,
        assign_time: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
        work: Option<&SubmitWork>,
    ) -> Result<Resolution, Refusal> {
        Self::judge_at_with_fences(view, visibility, client_write::admit(principal, submit)?, observed, fingerprint, assign_time, None, work, None, || Ok(()))
    }

    /// Classifies the scoped slot using the canonical request fingerprint when it is comparable.
    pub fn compare_receipt<R>(
        retained: Option<RetainedReceipt<R>>, work: Option<&SubmitWork>, fingerprint: impl FnOnce() -> Result<Digest, Refusal>,
    ) -> Result<Option<R>, Refusal> {
        if let Some(work) = work { work.receipt_checked(); }
        Self::classify_receipt(retained, fingerprint)
    }

    fn classify_receipt<R>(
        retained: Option<RetainedReceipt<R>>, fingerprint: impl FnOnce() -> Result<Digest, Refusal>,
    ) -> Result<Option<R>, Refusal> {
        let receipt_state = match retained {
            None => judge_step::ReceiptState::Absent,
            Some(RetainedReceipt::Redacted { position }) => { judge_step::ReceiptState::Redacted { position: position.0 } }
            Some(RetainedReceipt::Expired) => judge_step::ReceiptState::Expired,
            Some(RetainedReceipt::Comparable { fingerprint: original, recorded, }) => judge_step::ReceiptState::Comparable {
                retained: Some(original),
                requested: fingerprint()?,
                recorded,
            },
        };
        match judge_step::decide_receipt(receipt_state) {
            judge_step::ReceiptStep::Proceed => Ok(None),
            judge_step::ReceiptStep::Replay(recorded) => Ok(Some(recorded)),
            judge_step::ReceiptStep::RetryUnverifiable { position } => {
                Err(Refusal::RetryUnverifiable { position: Version(position) })
            }
            judge_step::ReceiptStep::KeyExpired => Err(Refusal::KeyExpired),
            judge_step::ReceiptStep::KeyConflict => Err(Refusal::KeyConflict),
        }
    }

    /// Judge an admitted submission: the common fence claims come before either arm's row guards and mutations.
    /// A hosted grant can assign a position beyond the next local predecessor position.
    pub fn judge_at_with_fences(
        view: &impl Predecessor,
        visibility: &DecisionVisibility,
        admitted: Admitted<'_>,
        observed: Timestamp,
        fingerprint: impl Fn(&Submit) -> Result<Digest, Refusal>,
        assign_time: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
        granted_position: Option<Version>,
        work: Option<&SubmitWork>,
        generations: Option<LiveGenerations<'_>>,
        fences: impl FnOnce() -> Result<(), crate::fence::FenceRefusal>,
    ) -> Result<Resolution, Refusal> {
        let (principal, submit) = (admitted.principal(), admitted.submit());
        let head = view.head();
        if submit.database_id != head.cut.log.bytes() {
            return Err(Refusal::HistoryRegressed { head });
        }
        submit.validate_unit_ids().map_err(|_| Refusal::UnitIdTooShort)?;
        if submit.alternative.as_ref().is_some_and(|arm| matches!(&arm.condition,
            crate::submit::Condition::Guards(group) if group.guards().iter().any(|guard| matches!(guard, Guard::Global { .. }))
        )) {
            return Err(Refusal::InvalidMutation { mutation: 0 });
        }
        unique_schema_ops(submit)?;
        if let Some(recorded) = Self::compare_receipt(view.receipt(&principal, &submit.retry_key)?, work, || fingerprint(submit))? {
            return Ok(Resolution::Replay(recorded));
        }
        if let Some(Alternative { condition: Condition::Adds(group), on_false }) = &submit.alternative
            && let Some(invocation) = &group.procedure
        {
            match decision_step::procedure_submit_admitted(
                matches!(invocation, crate::procedure::Invocation::Recorded(_)),
                submit.ops.is_empty(),
                submit.guards.is_empty(),
                on_false.is_empty(),
                submit.fence_lineage.is_some(),
            ) {
                decision_step::ProcedureGate::Admit => {}
                decision_step::ProcedureGate::EvidenceUnavailable => return Err(Refusal::EvidenceUnavailable),
                decision_step::ProcedureGate::InvalidMutation => return Err(Refusal::InvalidMutation { mutation: 0 }),
            }
        }
        crate::bound::require_fit_authority(submit, visibility.bound_authority())?;
        let position = judge_step::next_position(head.cut.through.0, head.time.map(|time| time.0))
            .map(Version)
            .ok_or(Refusal::EvidenceUnavailable)?;
        let granted = granted_position.unwrap_or(position);
        if granted < position {
            return Err(Refusal::EvidenceUnavailable);
        }
        let position = granted;
        let previous = head.time.map(|time| time.0);
        let time = assign_time(previous)?;
        let fingerprint = fingerprint(submit)?;
        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(
            submit
                .within
                .map(crate::submit::HistoryWindow::bounds),
            time.0,
        ) {
            return Ok(Resolution::Append(PreparedBatch {
                predecessor: head,
                position,
                time,
                observed,
                principal,
                retry_key: submit.retry_key.clone(),
                fingerprint,
                outcome: BatchOutcome::Refused(Refusal::OutsideWindow(side)),
                reclaimed_bounds: Vec::new(),
            }));
        }
        if let Err(cause) = fences() {
            let refusal = Refusal::Fence(cause);
            return Ok(Resolution::Append(PreparedBatch {
                predecessor: head, position, time, observed, principal,
                retry_key: submit.retry_key.clone(), fingerprint,
                outcome: BatchOutcome::Refused(refusal),
                reclaimed_bounds: Vec::new(),
            }));
        }
        // Every row the batch's guards, adds, condition and writes read is judged live or expired at its own time.
        let judged = AtCommit { view, visibility, work, generations, time: time.0 };
        let candidate = selected(&judged, head, submit)?;
        crate::bound::require_admitted_fit(submit, view)?;
        // Uniqueness and fit can discard the candidate. Only the settled arm
        // contributes metadata. Registered denials always consume the retry key.
            let identity = BatchIdentity { fingerprint: &fingerprint, time, position };
        let mut reclaims = bounds::Reclaims::default();
        let outcome = judge_arm(&judged, submit, candidate, identity, &mut reclaims)?;
        require_arm_observations(&judged, head, submit, &outcome)?;
        if let BatchOutcome::Writes { branch, writes, adds, row_deadlines, cancelled, erasures, fit_denials, .. } = &outcome
            && submit.procedure_digest().is_none()
            && writes.is_empty() && adds.is_empty() && row_deadlines.is_empty() && cancelled.is_empty() && erasures.is_empty() && fit_denials.is_empty()
            && submit.selected_ops(*branch).ok_or(Refusal::EvidenceUnavailable)?.iter().all(|op| !op.answers(Ask::Append))
        {
            return Ok(Resolution::Validated { head, branch: *branch });
        }
        let reclaimed_bounds = if matches!(outcome, BatchOutcome::Refused(_)) {
            reclaims.writes().cloned().collect()
        } else {
            Vec::new()
        };
        Ok(Resolution::Append(PreparedBatch {
            predecessor: head,
            position,
            time,
            observed,
            principal,
            retry_key: submit.retry_key.clone(),
            fingerprint,
            outcome,
            reclaimed_bounds,
        }))
    }
}
