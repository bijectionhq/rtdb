//! Resolves adapter submissions against one authenticated log predecessor.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use {rtdb_value::hash::Digest, rtdb_value::coord::Version};
use {rtdb_domain::scope::{DecisionSupport, DecisionScope, support::{Basis, basis}}, rtdb_value::timestamp::Timestamp};
use crate::submit::{erasure_id, AddResult, ChangeError, Guard, Head, Instant, Key, Lineage, Mutation, Predecessor, PutRow, Recorded, Refusal, HeldUnit, RetainedReceipt, RowDeadlineAddress, RowDeadlineCancelled, RowDeadlineEdit, RowDeadlineEdited, Submit, Term, VersionAt, Write, DeleteValidTime, ExpiryEntry};
use crate::client_write::{self, Admitted};
use crate::generation_floor::{GenerationFloors, LiveGenerations};
use rtdb_index::{lifecycle::{Preparation, SectionCoverage, StageLease, stage_live_at}};
use crate::submit::{edit_time::written, interest::InterestEdit, sorts::Ask};
use crate::submit::{ExpiredEvent, SubmitWork, UniqueCondition, UniqueRead, WitnessError};
use crate::{
    erase::{hold_cover::covered, open_units::{Barred, open_in_ledger}, SOURCE_ID, held_attachments, held_image, valid_held_attachments},
    filter::{Predicate, ValidSelect, places::each_pair},
    model::{valid_time::kept_parts, retention_hold_definition, ColumnType, Defined, IndexDef, Row, StagedIndex, TableDef, TableName, ValidTime, Value},
};
use rtdb_domain::{typed_tables::{HELD_IMAGE, HOLD_ID}};
use rtdb_value::{place::{row_key, split_key, with_row_key}, key_id::{GenerationUnit, is_held_preparation, is_held_source, is_held_unit}};
use sha2::{Digest as _, Sha256};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arm;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod atomic_add;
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

use arm::{Checked, Together};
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mutation_policy;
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

        writes: Vec<Write>,
        bindings: Vec<crate::erase::binding::CarrierBinding>,
        adds: Vec<AddResult>,
        row_deadlines: Vec<RowDeadlineEdited>,
        /// The row deadlines its removals cancelled, in the order of the removals.
        cancelled: Vec<RowDeadlineCancelled>,
        erasures: Vec<[u8; 16]>,
        /// How many copies its erases made in `rtdb.held`. The transaction record keeps it beside the frame, and no answer to
        /// the commit names it.
        retained_copies: u64,
        /// How many versions its erases leave to later records ([`crate::erase::parts`]). The transaction record says so in an
        /// effect, and the frame does not repeat it.
        rows_owed: usize,
        /// How many of the copies in `retained_copies` stand already, in records ahead of this one ([`crate::submit::CopyPresence`]).
        /// The transaction record says so in an effect.
        copies_ahead: u64,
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
    retry_key: rtdb_domain::retry_identity::RetryIdentity,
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
    pub fn retry_key(&self) -> &rtdb_domain::retry_identity::RetryIdentity {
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
    visibility: &'v DecisionScope,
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
        let label = column.and_then(|column| row.scope_label(column));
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
        self.require_change(column.map_or(Written::Open, |column| Written::Row(row.scope_label(column))))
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


    /// Where the place is the label, the caller may write at `place`. This is asked before any row is read.
    fn require_place_write(&self, column: Option<&str>, place: &[u8]) -> Result<(), Refusal> {
        if column == Some(crate::model::PLACE) { self.require_change(Written::Row(Some(place))) } else { Ok(()) }
    }

    /// Place, pinned id and valid time delimit the observation even when a predecessor supplies
    /// a whole place's change history. Only inspect the residual filter after visibility succeeds.
    fn guard_matcher<'a>(&'a self, predicate: &'a Predicate) -> impl Fn(&Row) -> Result<bool, Refusal> + 'a {
        let addresses = predicate.erased_addresses();
        let tests = crate::filter::SpatialTests::new(predicate);
        move |row| {
            if !addresses.admits_row(row) {
                return Ok(false);
            }
            self.require_visible(&predicate.table, row)?;
            let tests = tests.as_ref().map_err(|detail| Refusal::InvalidPredicate { detail: detail.clone() })?;
            tests.check(row).map_err(|error| {
                if error.code.is(&crate::errors::STORED_GEOMETRY) {
                    Refusal::StoredContradiction { table: predicate.table.clone() }
                } else {
                    Refusal::EvidenceUnavailable
                }
            })
        }
    }

    /// Keep checking visibility after a match: an unreadable candidate refuses the whole decision.
    fn any_visible(&self, predicate: &Predicate, judged: &Predicate) -> Result<bool, Refusal> {
        let selected = self.guard_matcher(judged);
        judge_step::any_matches(&self.view.visible(&predicate.table, predicate)?, |row| Ok(row.live_at(self.time) && selected(row)?))
    }

    /// Clears a guard's predicate before any row it names is read (trust.allium `DecisionScopeSupport`): a restricted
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
/// the caller's readable labels that a guard may disclose (trust.allium `DecisionScopeSupport`).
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
                Mutation::AtomicAdd(d) => write(&d.table, d.place.as_slice(), d.id.as_slice(), None),
                _ => {}
            }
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

fn required_sum(before: i64, delta: i64, min: i64, max: i64, mutation: usize) -> Result<i64, Refusal> {
    atomic_add::checked(before, delta, min, max).ok_or(Refusal::CounterBound { mutation })
}

fn has_invalid_unit_len(units: &BTreeSet<Vec<u8>>) -> bool {
    units.iter().any(|unit| judge_w30_step::misses_unit_length(unit.len(), crate::model::MAX_KEY_BYTES))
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

fn select_maintenance_writes<V: Predecessor>(view: &AtCommit<'_, V>, head: Head, submit: &Submit) -> Result<Option<Vec<Write>>, Refusal> {
    if let Some(entries) = submit.sweep_entries() {
        return sweep_expired(view, entries).map(Some);
    }
    if let Some(rows) = submit.bound_reclaim() {
        return bounds::reclaim(view, rows).map(Some);
    }
    if let Some(page) = submit.bound_seed() {
        return bounds::seed(view, head, page).map(Some);
    }
    Ok(None)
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
}

impl<'v, V: Predecessor> Overlay<'v, V> {
    fn new(view: &'v AtCommit<'v, V>) -> Self {
        Self { view, defs: BTreeMap::new(), staged: BTreeMap::new(), visibility: BTreeMap::new(), fresh: BTreeSet::new(), put: BTreeSet::new(),
            rows: BTreeMap::new() }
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

    fn record_define(&mut self, def: &TableDef, lineage: &Lineage, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>) {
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

/// The `rtdb.held` copy of `image`, the put of one erased version under `hold`, keyed by the hold, the source row and the version.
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

/// Schema operations are unique across the submission.
fn unique_schema_ops(submit: &Submit) -> Result<(), Refusal> {
    let mut tables = BTreeSet::new();
    for (mutation, op) in submit.ops.iter().enumerate() {
        let table = match op {
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } | Mutation::PrepareIndex { def, .. } => &def.table,
            _ => continue,
        };
        if !tables.insert(table) { return Err(Refusal::InvalidMutation { mutation }); }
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
        if decision_step::own_table_of_name(table.schema == crate::model::OWN, found.is_some()) { found } else { None }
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
    let admitted = if table.is_retention_hold() { valid_held_attachments(row) } else { !row.units.iter().any(|unit| is_held_unit(unit) || is_held_preparation(unit) || is_held_source(unit)) };
    if !admitted { return Err(Refusal::InvalidMutation { mutation }); }
    unclosed(view, closing, &row.units, mutation)
}

/// Refuses a put of a row without a label, null or empty, into a table that a visibility column governs. Every arm that
/// writes a row comes here: a counter that an add creates states only its place. A row stored without a label stays
/// readable to an unrestricted reader, and can be deleted, erased, or replaced by a row with one.
fn labelled(overlay: &Overlay<'_, impl Predecessor>, write: &Write, mutation: usize) -> Result<(), Refusal> {
    let Write::Put { table, row } = write else { return Ok(()) };
    match overlay.label_column(table) {
        Some(column) if row.scope_label(column).is_none_or(<[u8]>::is_empty) => Err(Refusal::InvalidMutation { mutation }),
        _ => Ok(()),
    }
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
                bindings: vec![binding.clone()],
            },
        })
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

/// The ends that the puts of the batch give each row.
fn collect_put_ends(writes: &[Write]) -> BTreeMap<(TableName, Vec<u8>), BTreeSet<i64>> {
    let mut put = BTreeMap::<(TableName, Vec<u8>), BTreeSet<i64>>::new();
    for write in writes {
        let Write::Put { table, row } = write else { continue };
        let Some(expires) = row.expires else { continue };
        put.entry((table.clone(), row.key())).or_default().insert(expires);
    }
    put
}

/// Says for each erase of the batch which `expires` entries of its row go: the ends that no version has once every erase of the
/// batch is applied, and every put of it. The last erase that takes a version with an end names it, and only that one does.
fn take_ends(view: &impl Predecessor, writes: &mut [Write]) -> Result<(), Refusal> {
    if !writes.iter().any(|write| matches!(write, Write::Erase { .. })) { return Ok(()); }
    let put = collect_put_ends(writes);
    let mut rows = BTreeMap::<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<i64>)>::new();
    for write in writes {
        let Write::Erase { table, key, versions, expiries, .. } = write else { continue };
        let row = (table.clone(), key.clone());
        let ends = view.row_ends(table, key)?;
        let given = put.get(&row);
        let (erased, taken) = rows.entry(row).or_default();
        erased.extend(versions.iter().copied());
        *expiries = ends.taken(erased.iter().copied(), given.into_iter().flatten().copied()).difference(taken).copied().collect();
        taken.extend(expiries.iter().copied());
    }
    Ok(())
}

fn materialize<'v, V: Predecessor>(
    judged: &'v AtCommit<'v, V>, submit: &Submit, initial: Vec<Write>, ops: &[Mutation],
    identity: BatchIdentity<'_>, reclaims: &mut bounds::Reclaims,
) -> Result<BatchOutcome, Refusal> {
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
    let raised = GenerationFloors::of_arm(ops);
    let predecessor_floor = |protection: &[u8; 32]| view.generation_floor(protection);
    let mut cancellations = Cancellations::at(identity.time.0);
    let mut writes = Vec::with_capacity(initial.len());
    for (mutation, write) in initial.into_iter().enumerate() {
        if let Write::Put { table, row } = &write && !table.is_retention_hold() {
            raised.require(predecessor_floor, judged.generations, &row.units, mutation)?;
        }
        unerased(view, &closing, &write, mutation)?;
        cancellations.removes(view, 0, &write)?;
        labelled(&overlay, &write, mutation)?;
        append(&mut overlay, &mut writes, write)?;
    }
    let mut mutation_starts = Vec::with_capacity(ops.len());
    let mut adds = Vec::new();
    let mut row_deadlines = Vec::new();
    let mut erasures = Vec::new();
    let mut retained_copies = 0;
    // Two erases of one batch under one hold can reach one version. Its copy counts for the first of them.
    let mut held_keys = BTreeSet::new();
    let mut erased = ErasedVersions::default();
    let mut named = NamedErased::default();
    let mut copies_ahead = 0;
    let mut issued_bindings = BTreeMap::new();
    let mut binding_verdicts = Vec::new();
    for (mutation, op) in ops.iter().enumerate() {
        mutation_starts.push((op, writes.len()));
        if let Some(work) = judged.work { work.mutation_checked(); }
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
                if let Some(system_def) = crate::erase::binding::system_definition(&def.table)
                    && !mutation_policy::system_definition(
                        *def == system_def, visibility.as_ref().is_some_and(|visibility| visibility.column == crate::model::PLACE),
                        matches!(op, Mutation::PrepareIndex { .. } | Mutation::DefineWithCoverage { .. }),
                    )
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
                if mutation_policy::invalid_series_edit(def.instant_series(), edit.names_no_series()) { return Err(invalid()); }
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
                if let Mutation::PutBound { bindings, .. } = op {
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
            Mutation::AtomicAdd(d) => {
                let def = overlay.defined(&d.table)?;
                if mutation_policy::invalid_delta_address(
                    def.instant_series(), d.place.len(), d.id.len(), crate::model::MAX_KEY_BYTES,
                )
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
                *value = required_sum(*value, d.delta, d.min.unwrap_or(i64::MIN), d.max.unwrap_or(i64::MAX), mutation)?;
                emitted.push(Write::Put { table: d.table.clone(), row });
                adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: d.delta });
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
                // The versions with an image that this erase closes, where it has a hold: the issuer's own and then the family's.
                let mut closed: Vec<ClosedVersion> = Vec::new();
                // Exactly the versions that carry an erased unit are erased, each as a tombstone over its own valid-time
                // slice; every other version of their rows stays as it was, history included.
                let mut rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
                // A delete among them stays a delete: closing what it depended on never uncovers what it removed.
                for source in erased.carrying(view, &erase.units)? {
                    // A hold copies images, and a delete has none.
                    if erase.hold.is_some() && let Some(image) = &source.row && mutation_policy::copyable_image(
                        source.table.is_retention_hold(), crate::erase::binding::is_system_table(&source.table),
                    ) {
                        judged.require_visible(&source.table, image)?;
                        if !precopied.contains(&(source.table.clone(), source.key.clone(), source.version)) {
                            closed.push(ClosedVersion { source, image, database: None, ahead: false });
                        }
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
                    held_account::met(&held_on(hold, &closed), crate::submit::MAX_UNFOUND)
                        .map_err(|places| Refusal::HoldUnfound { mutation, places })?;
                    // A copy that stands already counts here, and only if this decision would have made it. The register of the
                    // preparation compares the count, so no copy stands that an erase before this one should have taken.
                    let covered = covered(&closed, |version| hold.covers(&version.source.table, version.image));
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
                    retained_copies += account.puts.len() as u64 + account.ahead;
                    copies_ahead += account.ahead;
                    let copies = account.puts.iter().map(|at| found.get_mut(*at).and_then(Option::take).ok_or(Refusal::EvidenceUnavailable))
                        .collect::<Result<Vec<Row>, _>>()?;
                    if !copies.is_empty() {
                        view.require_hold_destinations(copies.iter().map(Row::key).collect())?;
                        let table = retention_hold_definition().table;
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
            }
            Mutation::RowDeadline(edit) => {
                row_deadlines.push(row_deadline_receipt(edit, mutation, identity.fingerprint, identity.time, identity.position)?);
            }
            Mutation::Interest(edit) => {
                edit.check().map_err(|_| Refusal::InvalidMutation { mutation })?;
                if let InterestEdit::Declare(interest) = edit { overlay.defined(&interest.table)?; }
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
                if !decision_step::owner_counter_settle_valid(settlement.valid(), submit.ops.len()) {
                    return Err(Refusal::InvalidMutation { mutation });
                }
            }
            Mutation::SetGlobal { key, value_digest } => {
                if !decision_step::set_global_key_valid(key.len(), crate::model::MAX_KEY_BYTES) {
                    return Err(Refusal::InvalidMutation { mutation });
                }
                emitted.push(Write::SetGlobal { key: key.clone(), value_digest: *value_digest });
            }
            Mutation::RequireUnique(_) | Mutation::Fence(_) => {}
            Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) =>
                return Err(Refusal::InvalidMutation { mutation }),
        }
        emitted.iter().try_for_each(|write| labelled(&overlay, write, mutation))?;
        for write in emitted {
            // Held images carry the original generations as exact purge attachments.
            if let Write::Put { table, row } = &write && !table.is_retention_hold() {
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
    // versions that the batch leaves. An interest arms a deadline, so its edit asks the same.
    let interests: Vec<_> = ops.iter().enumerate()
        .filter_map(|(mutation, op)| match op { Mutation::Interest(edit) => Some((mutation, edit)), _ => None }).collect();
    for address in row_deadlines.iter().map(|edit| &edit.address).chain(interests.iter().map(|(_, edit)| edit.deadline())) {
        let key = &address.key;
        let Some(table) = key.typed_table() else { continue };
        let column = overlay.label_column(&table);
        judged.require_place_write(column, split_key(&key.bytes).map_or(&[][..], |(place, _)| place))?;
        let ended = DeleteValidTime::FromCommit.at(identity.time.0);
        judged.require_ended_writes(column, ended, || Ok(overlay.slices(&table, &key.bytes)?.into_owned()))?;
    }
    // A deadline is armed only on a row present at the commit: live at its time in the batch's own overlay, so a row the
    // batch puts or adds to counts and one it removes, or one expired then, does not (NoDeadlineOutlivesItsRow).
    let armed = row_deadlines.iter().filter(|edit| edit.armed.is_some()).map(|edit| (edit.mutation_ordinal as usize, &edit.address));
    let declared = interests.iter().filter_map(|(mutation, edit)| match edit {
        InterestEdit::Declare(interest) => Some((*mutation, &interest.deadline)),
        InterestEdit::Withdraw { .. } => None,
    });
    for (mutation, address) in armed.chain(declared) {
        let key = &address.key;
        let present = match TableName::new(&key.table.schema, &key.table.table) {
            Some(table) => overlay.row(&table, &key.bytes)?.is_some(),
            None => false,
        };
        if !present { return Err(Refusal::RowAbsent { mutation }); }
    }
    take_ends(view, &mut writes)?;
    // Every operation was judged with the erased rows gone. Where the record cannot name them all, later ones name those that
    // nothing else here changes. They also settle what those rows were charged, so a bound still counts them here.
    let mut cancelled = cancellations.cancelled;
    let left = if mutation_policy::splits_erase(view.erases_in_parts(), erasures.len()) {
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
    // Maintenance writes have no submitted ordinal.
    let arm_end = writes.len();
    let folded = folded_expiry(judged, &overlay, &writes)?;
    writes.extend(folded);
    // An ended bound keeps its rows, which no later declaration reads.
    let ended = bounds::ended(judged, &overlay, &writes)?;
    writes.extend(ended);
    // Judge the affected totals at the commit and append their bound rows with the batch.
    let ordered = bounds::OrderedWrites {
        writes: writes.get(..arm_end).ok_or(Refusal::EvidenceUnavailable)?, mutation_starts: &mutation_starts, position: identity.position,
        seed: submit.bound_seed(),
        removes_for_good: submit.sweep_entries().is_some() || ops.iter().any(|op| op.answers(Ask::Erase)),
    };
    let bounded = match bounds::spend(judged, &ordered, reclaims) {
        Ok(bounds::Spend::Writes(bounded)) => bounded,
        Ok(bounds::Spend::Refused(cause)) => return Ok(BatchOutcome::Refused(cause)),
        Err(cause) => return Err(cause),
    };
    writes.extend(bounded);
    Ok(BatchOutcome::Writes {
        writes, bindings: binding_verdicts, adds, row_deadlines,
        cancelled, erasures, retained_copies, rows_owed: left.map_or(0, |left| left.versions), copies_ahead,
    })
}

/// Whether `values` name one tuple of `columns`, where each value is one that its column can store.
fn admits_tuple(def: &TableDef, columns: &[String], values: &[Value]) -> bool {
    let stored = |name: &String, value: &Value| def.column(name)
        .is_some_and(|column| crate::bound::scope_value_admitted(column.ty.admits(value), column.nullable, value.is_null()));
    decision_step::unique_tuple_admitted(
        columns.len(), values.len(), columns.iter().zip(values).all(|(name, value)| stored(name, value)),
    )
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
    if !admits_tuple(&def, columns, values) { return Err(invalid()); }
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
/// `submit.within`, then test guards and bounds. Holds
/// no state across calls.
#[derive(Clone, Copy, Debug, Default)]
pub struct SubmitJudge;

impl SubmitJudge {
    /// Judge one submission against `view`, taking the assigned witnessed time from `assign_time`.
    pub fn judge_at(
        view: &impl Predecessor,
        visibility: &DecisionScope,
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
        visibility: &DecisionScope,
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

    /// Judge an admitted submission: the common fence claims come before the row guards and mutations.
    /// A hosted grant can assign a position beyond the next local predecessor position.
    pub fn judge_at_with_fences(
        view: &impl Predecessor,
        visibility: &DecisionScope,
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
        unique_schema_ops(submit)?;
        if let Some(recorded) = Self::compare_receipt(view.receipt(&principal, &submit.retry_key)?, work, || fingerprint(submit))? {
            return Ok(Resolution::Replay(recorded));
        }
        let position = judge_step::next_position(head.cut.through.0, head.time.map(|time| time.0))
            .map(Version)
            .ok_or(Refusal::EvidenceUnavailable)?;
        let granted = granted_position.unwrap_or(position);
        if mutation_policy::regresses_position(granted.0, position.0) {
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
        let judged = AtCommit { view, visibility, work, generations, time: time.0 };
        require_guards(&judged, head, 0, &submit.guards, &WrittenKeys::of(&judged, submit))?;
        let (initial, ops) = match select_maintenance_writes(&judged, head, submit)? {
            Some(writes) => (writes, &[][..]),
            None => (Vec::new(), submit.ops.as_slice()),
        };
        let identity = BatchIdentity { fingerprint: &fingerprint, time, position };
        let mut reclaims = bounds::Reclaims::default();
        let outcome = materialize(&judged, submit, initial, ops, identity, &mut reclaims)?;
        if let BatchOutcome::Writes { writes, adds, row_deadlines, cancelled, erasures, .. } = &outcome
            && mutation_policy::may_validate_without_append(
                writes.len(), adds.len(), row_deadlines.len(), cancelled.len(), erasures.len(),
            )
            && submit.ops.iter().all(|op| !op.answers(Ask::Append))
        {
            return Ok(Resolution::Validated { head });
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
