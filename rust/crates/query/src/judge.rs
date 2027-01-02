//! Resolves adapter submissions against one authenticated log predecessor.

use rtdb_schema::model::ColumnRules;
use rtdb_read::filter::{Predicate, ValidSelect};
use rtdb_read::summary_witness::aggregate_prefix::typed_value;
use rtdb_bounds::bound::own_write::Ended;
use rtdb_submit::{
    submit::{
        window_step, BatchOutcome, edit_time::written, erasure_id, sorts::Ask, AddResult, ChangeError, DeleteValidTime,
        ExpiredEvent, ExpiryEntry, Guard, Head, Instant, Key, Lineage, Mutation, PutRow, Recorded, Refusal,
        RetainedReceipt, Submit, Term,
        UniqueCondition, UniqueRead, VersionAt, WitnessError, Write,
    },
};
use rtdb_schema::model::{
        valid_time::kept_parts, ColumnType, Defined, IndexDef, Row, StagedIndex, TableDef,
        TableName, ValidTime, Value,
    };
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use {rtdb_storage_encoding::hash::Digest, rtdb_storage_encoding::coord::Version};
use {rtdb_domain::scope::{DecisionSupport, DecisionScope}, rtdb_value::timestamp::Timestamp};
use crate::submit::Predecessor;
use crate::client_write::{self, Admitted};
use rtdb_index::lifecycle::SectionCoverage;
use crate::submit::SubmitWork;
use crate::erase::{open_units::{open_in_ledger, Barred}};
use rtdb_storage_encoding::row_key::{row_key, split_key, with_row_key};
use rtdb_storage_encoding::index_key::split_ordered_field;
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unique;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unique_read;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removals;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sweep_page;
mod bounds;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod judge_step;
pub use bounds::{StoredRows, goes_uncounted, settle_erased, stays_charged};

use arm::{Checked, Together};
use guard_reads::{Claim, Places, reads, registry_at};
use unique_read::{Counts, Named, counts};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w30_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w32_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_w50_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mutation_policy;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod row_history;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod unchanged;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod woken;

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
    /// Binds the decided batch to its reserved log position without changing the cut its guards observed.
    pub fn at_log_position(mut self, position: Version) -> Option<Self> {
        if !decision_step::log_position_advance_ok(position.0, self.position.0) { return None; }
        self.predecessor.cut.through = position.previous()?;
        self.position = position;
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
    /// The batch's assigned history time.
    time: i64,
}

impl<'v, V: Predecessor> AtCommit<'v, V> {
    fn definition(&self, table: &TableName) -> Result<Option<&'v Defined>, Refusal> { self.view.definition(table) }

    fn require_read(&self) -> Result<(), Refusal> {
        self.visibility.require_read().map_err(|_| Refusal::ProtectedRowUnreadable)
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
        self.live_row(row)
    }

    fn live_row(&self, stored: Option<Row>) -> Result<Option<Row>, Refusal> {
        let row = stored.filter(|row| row.live_at(self.time));
        if row.is_some() { self.require_read()?; }
        Ok(row)
    }

    fn slice(&self, rows: &[Row]) -> Option<Row> {
        rows.iter().find(|row| row.valid.contains(self.time)).cloned()
    }

    /// The original stored slice at ordering, even if its expiry has elapsed.
    fn stored_row(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        Ok(self.slice(&self.view.versions(table, key)?))
    }

    fn require_write(&self) -> Result<(), Refusal> {
        self.visibility.may_write().then_some(()).ok_or(Refusal::ProtectedRowUnreadable)
    }

    /// Place, pinned id and valid time delimit the observation even when a predecessor supplies
    /// a whole place's change history. Only inspect the residual filter after visibility succeeds.
    fn guard_matcher<'a>(&'a self, predicate: &'a Predicate) -> impl Fn(&Row) -> Result<bool, Refusal> + 'a {
        let addresses = predicate.erased_addresses();
        let tests = rtdb_read::filter::SpatialTests::new(predicate);
        move |row| {
            if !addresses.admits_row(row) {
                return Ok(false);
            }
            self.require_read()?;
            let tests = tests.as_ref().map_err(|detail| Refusal::InvalidPredicate { detail: detail.clone() })?;
            tests.check(row).map_err(|error| {
                if error.code.is(&rtdb_schema::errors::STORED_GEOMETRY) {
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

    fn clear(&self, predicate: &Predicate, written: &WrittenKeys) -> Result<(), Refusal> {
        if self.visibility.clear(DecisionSupport::Open).is_err() {
            let writes = predicate.closed_partitions().zip(predicate.pinned_ids())
                .is_some_and(|(places, ids)| written.covers(&predicate.table, places, &ids));
            let support = if writes { DecisionSupport::Written } else { DecisionSupport::Open };
            self.visibility.clear(support).map_err(|_| Refusal::ProtectedRowUnreadable)?;
        }
        for _ in predicate.memberships() { self.require_read()?; }
        Ok(())
    }
}

/// Keys supplied by the submission itself, in any arm.
struct WrittenKeys(BTreeMap<TableName, BTreeSet<Vec<u8>>>);

impl WrittenKeys {
    fn of<V: Predecessor>(view: &AtCommit<'_, V>, submit: &Submit) -> Self {
        let mut keys = Self(BTreeMap::new());
        if view.visibility.clear(DecisionSupport::Open).is_ok() || !view.visibility.may_write() { return keys; }
        let mut write = |table: &TableName, key: &rtdb_schema::model::PrimaryKey| {
            keys.0.entry(table.clone()).or_default().insert(key.encoded());
        };
        for op in submit.all_ops() {
            match op {
                Mutation::Put { table, row } => write(table, &row.key),
                Mutation::Delete { table, key, .. } | Mutation::Retract { table, key, .. } => write(table, key),
                Mutation::AtomicAdd(d) => write(&d.table, &d.key),
                _ => {}
            }
        }
        keys
    }

    /// Whether the submission writes the key of every id of `ids` at every place of `places`.
    fn covers(&self, table: &TableName, places: &BTreeSet<Vec<u8>>, ids: &BTreeSet<Vec<u8>>) -> bool {
        self.0.get(table).is_some_and(|written| {
            places.iter().all(|place| {
                ids.iter().all(|id| with_row_key(place, id, |key| written.contains(key)))
            })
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
    match guard {
        Guard::Absent { predicate } => {
            let def = check_guard(view, predicate, index, written)?;
            absence_conflict(view, head, predicate, index, def)
        }
        Guard::Unchanged { predicate, since } => {
            check_guard(view, predicate, index, written)?;
            unchanged_guard(view, head, predicate, index, Version(*since))
        }
        Guard::Global { record, generation } => global_guard(view, index, record, *generation),
        Guard::Witnessed { sealed } => view.view.witness_conflict(sealed, Timestamp(view.time)).map_err(unjudged(index)),
        Guard::Query(dependency) => view.view.answer_conflict(dependency, Timestamp(view.time)).map_err(unjudged(index)),
    }
}

fn global_guard<V: Predecessor>(
    view: &AtCommit<'_, V>, index: usize, record: &rtdb_submit::submit::GlobalRef, generation: Version,
) -> Result<Option<Version>, Refusal> {
    if !guard_reads::generation_holds(view.view.global_generation(record).map(|at| at.0), generation.0) {
        return Err(match view.view.global_guard_ordinal(index) {
            Some(guard) => Refusal::GlobalChangedAt { guard },
            None => Refusal::GlobalChanged,
        });
    }
    Ok(None)
}

fn check_guard<'v, V: Predecessor>(
    view: &AtCommit<'v, V>, predicate: &Predicate, index: usize, written: &WrittenKeys,
) -> Result<&'v TableDef, Refusal> {
    let def = &view.definition(&predicate.table)?.ok_or_else(|| Refusal::UnknownTable { table: predicate.table.clone() })?.def;
    // Escrow maintenance has no changes or places index, including on refused arms.
    if !decision_step::guard_table_admitted(def.instant_series(), rtdb_bounds::bound::is_bound_table(&predicate.table)) {
        return Err(Refusal::InvalidMutation { mutation: index });
    }
    if predicate.has_membership() { predicate.check_read(def) } else { predicate.check(def) }
        .map_err(|_| match predicate.mistyped_operand(def) {
            Some(operand) => Refusal::InvalidPredicate { detail: format!("Guard {index}: {operand}") },
            None => Refusal::InvalidMutation { mutation: index },
        })?;
    view.clear(predicate, written)?;
    Ok(def)
}

fn indexed_guard<'v, V: Predecessor>(
    view: &AtCommit<'v, V>, predicate: &Predicate, since: Option<Version>, index: usize,
) -> Result<&'v rtdb_submit::submit::IndexedGuardSelection, Refusal> {
    view.view.indexed_guard_selection(predicate, since).map_err(|error| match error {
        rtdb_submit::submit::IndexedGuardError::InvalidPredicate => Refusal::InvalidMutation { mutation: index },
        rtdb_submit::submit::IndexedGuardError::History(error) => retired(index)(error),
    })
}

fn absence_conflict<V: Predecessor>(
    view: &AtCommit<'_, V>, head: Head, predicate: &Predicate, index: usize, def: &TableDef,
) -> Result<Option<Version>, Refusal> {
    // Such a claim would always hold, whatever its caller meant to claim.
    if let Some(unmet) = predicate.unmet(def) {
        return Err(Refusal::InvalidPredicate { detail: format!("Guard {index}: {unmet}") });
    }
    let claim = Claim::Absent;
    let places = if predicate.has_membership() {
        Places::Registry(indexed_guard(view, predicate, registry_at(claim).map(Version), index)?.data.as_ref())
    } else { Places::Own(predicate) };
    // The read clock belongs to the assertion even when its registry selected no places.
    if predicate.valid.before_present(view.time) { return Ok(Some(head.cut.through)); }
    let Some(asked) = reads(claim, predicate.valid.is_present(), places) else { return Ok(None); };
    let predicate = asked.of;
    let judged = predicate.with_valid(predicate.valid.at_commit(view.time));
    Ok(view.any_visible(predicate, &judged)?.then_some(head.cut.through))
}

fn unchanged_guard<V: Predecessor>(
    view: &AtCommit<'_, V>, head: Head, predicate: &Predicate, index: usize, since: Version,
) -> Result<Option<Version>, Refusal> {
    let predecessor = head.cut.through;
    if let Err(predecessor) = judge_step::check_unchanged_basis(predecessor.0, since.0) {
        return Err(Refusal::BasisAfterPredecessor { guard: index, predecessor: Version(predecessor) });
    }
    let claim = Claim::Unchanged { since: since.0 };
    let (places, registry_changed) = if predicate.has_membership() {
        let selection = indexed_guard(view, predicate, registry_at(claim).map(Version), index)?;
        if !evidence::is_of_window(since.0, predecessor.0, selection.registry_changed.map(|at| at.0), None, None) {
            return Err(Refusal::EvidenceUnavailable);
        }
        (Places::Registry(selection.data.as_ref()), selection.registry_changed)
    } else { (Places::Own(predicate), None) };
    // A present selection is judged through the commit's own instant: a changed version that holds anywhere
    // from the read's present to it, or a stored one that holds at only one of them.
    let Some(question) = unchanged::Question::at(predicate.valid.present(), view.time) else { return Ok(Some(predecessor)); };
    let Some(asked) = reads(claim, predicate.valid.is_present(), places) else { return Ok(registry_changed); };
    judge_changes(view, index, asked, question, since, predecessor, registry_changed)
}

fn judge_changes<V: Predecessor>(
    view: &AtCommit<'_, V>, index: usize, asked: guard_reads::Reads<'_, Predicate>, question: unchanged::Question,
    since: Version, predecessor: Version, registry_changed: Option<Version>,
) -> Result<Option<Version>, Refusal> {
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
    ).map_err(|refused| match refused { Some(reason) => reason, None => Refusal::EvidenceUnavailable })?;
    if evidence::tells_of_an_erase(since.0, redacted) {
        view.visibility.require_read()
            .map_err(|_| Refusal::ProtectedRowUnreadable)?;
    }
    // The erased image can no longer show whether a row filter selected it, so a filtered guard conflicts too.
    Ok(conflict.map(Version))
}

fn int64_column(def: &TableDef, column: &str, mutation: usize) -> Result<(), Refusal> {
    let primary_key = def.primary_key.iter().any(|name| name == column);
    let declared_int64 = def.column(column).map(|c| c.ty == ColumnType::Int64);
    match decision_step::int64_column_verdict(primary_key, declared_int64) {
        decision_step::ColumnTypeVerdict::Ok => Ok(()),
        decision_step::ColumnTypeVerdict::CounterType => Err(Refusal::CounterType { mutation }),
        decision_step::ColumnTypeVerdict::InvalidMutation => Err(Refusal::InvalidMutation { mutation }),
    }
}

#[test]
fn atomic_add_rejects_each_key_column_before_checking_its_type() {
    use rtdb_schema::model::ColumnDef;

    let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: false, backfill: None };
    let def = TableDef {
        table: TableName::new("app", "counts").unwrap(),
        columns: vec![
            column("region", ColumnType::Utf8), column("id", ColumnType::Int64),
            column("name", ColumnType::Utf8), column("total", ColumnType::Int64),
        ],
        primary_key: vec!["region".into(), "id".into()],
        indexes: Vec::new(), valid_mode: false.into(), expires: false, partition_by: None,
    };
    for name in ["region", "id", "missing"] {
        assert_eq!(int64_column(&def, name, 7), Err(Refusal::InvalidMutation { mutation: 7 }));
    }
    assert_eq!(int64_column(&def, "name", 7), Err(Refusal::CounterType { mutation: 7 }));
    assert_eq!(int64_column(&def, "total", 7), Ok(()));
}

fn required_sum(before: i64, delta: i64, min: i64, max: i64, mutation: usize) -> Result<i64, Refusal> {
    atomic_add::checked(before, delta, min, max).ok_or(Refusal::CounterBound { mutation })
}

fn has_invalid_unit_len(units: &BTreeSet<Vec<u8>>) -> bool {
    units.iter().any(|unit| judge_w30_step::misses_unit_length(unit.len(), rtdb_schema::model::MAX_KEY_BYTES))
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
    let mut columns = BTreeMap::new();
    for (name, term) in &put.columns {
        let value = match term {
            Term::Value(value) => value.clone(),
            Term::CommitTime { plus_micros } => Value::Timestamp(Instant::CommitTime { plus_micros: *plus_micros }.at_commit(time)),
            Term::CommitPosition => Value::Int64(i64::try_from(position.0).unwrap_or(i64::MAX)),
        };
        columns.insert(name.clone(), value);
    }
    Row {
        key: put.key.clone(),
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
    /// Whether row writes need to be recorded in `rows` / `put` for later ops or checks in the same batch.
    track_rows: bool,
}

impl<'v, V: Predecessor> Overlay<'v, V> {
    fn new(view: &'v AtCommit<'v, V>, track_rows: bool) -> Self {
        Self { view, defs: BTreeMap::new(), staged: BTreeMap::new(), visibility: BTreeMap::new(), fresh: BTreeSet::new(), put: BTreeSet::new(),
            rows: BTreeMap::new(), track_rows }
    }

    fn definition(&self, table: &TableName) -> Result<Option<&TableDef>, Refusal> {
        match self.defs.get(table) {
            Some(def) => Ok(def.as_ref()),
            None => Ok(self.view.definition(table)?.map(|defined| &defined.def)),
        }
    }

    fn defined(&self, table: &TableName) -> Result<&TableDef, Refusal> {
        self.definition(table)?.ok_or_else(|| Refusal::UnknownTable { table: table.clone() })
    }

    /// The row at storage key `key` live at the commit's time.
    fn row(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        let stored = self.stored(table, key)?;
        self.view.live_row(stored)
    }

    /// Refuses `row`, which `mutation` puts, where an index of its table searches by the direction of a vector that is zero.
    /// A staged index counts from its stage on: the sections of later writes are its own, and its build does not see them.
    fn searchable(&self, table: &TableName, def: &TableDef, row: &Row, mutation: usize) -> Result<(), Refusal> {
        let zero = |index: &IndexDef| index.undirected(|column| row.columns.get(column));
        let live = |staged: &[StagedIndex]| staged.iter()
            .any(|stage| zero(&stage.index));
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
                if self.track_rows {
                    self.put.insert(table.clone());
                    self.replace(table, row.key(), row.valid, Some(row.clone()))?;
                }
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

/// Publish column changes and retain the ordered index declarations until the
/// writer can prove coverage of every new projection and bound generation.
fn declare_indexes(
    committed: &Defined, next: &mut TableDef, position: Version, time: i64, digest: [u8; 32],
) -> Result<Vec<StagedIndex>, Refusal> {
    let pending: BTreeSet<String> = rtdb_typed_index::index_projection::unmaintained(next, &committed.def)
        .map(|(index, _)| index.name.clone())
        .chain(rtdb_schema::model::beginning(next, &committed.def).map(|(index, _)| index.name.clone()))
        .collect();
    let mut staged = Vec::new();
    let mut active = Vec::new();
    for (ordinal, index) in next.indexes.drain(..).enumerate() {
        if !pending.contains(&index.name) {
            active.push(index);
            continue;
        }
        let previous = committed.def.index(&index.name);
        if let Some(previous) = previous { active.push(previous.clone()); }
        if let Some(held) = committed.staged.iter().find(|held| {
            judge_w50_step::reuse_stage(held.definition_digest == digest, held.index == index, held.ordinal, ordinal)
        }) {
            staged.push(held.clone());
            continue;
        }
        let seed = index.bound().filter(|_| previous.and_then(IndexDef::bound).is_none())
            .map(|bound| judge_w50_step::generation(committed.seeded(&index.name, bound), position.0));
        staged.push(StagedIndex {
            index, ordinal: u32::try_from(ordinal).map_err(|_| Refusal::EvidenceUnavailable)?,
            added_columns: Vec::new(), target_expires: next.expires, definition_digest: digest,
            declared_at_micros: time, declared_position: position.0, seed,
        });
    }
    next.indexes = active;
    Ok(staged)
}

/// Schema operations are unique across the submission.
fn unique_schema_ops(submit: &Submit) -> Result<(), Refusal> {
    let mut tables = BTreeSet::new();
    for (mutation, op) in submit.ops.iter().enumerate() {
        let table = match op {
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => &def.table,
            _ => continue,
        };
        if !tables.insert(table) { return Err(Refusal::InvalidMutation { mutation }); }
    }
    Ok(())
}

/// Which row writes in a batch must be recorded into [`Overlay::rows`] for subsequent operations.
struct RowTracking<'a> {
    /// Record every row write (e.g. `RequireUnique` or non-empty `initial` maintenance writes).
    all: bool,
    /// Last ordinal that reads whole tables (`Erase` or `Define*` with a vector index).
    last_broad_reader: Option<usize>,
    /// Last ordinal that reads a specific row key (`Delete`, `Retract`, or `AtomicAdd`).
    last_key_reader: Option<usize>,
    /// Last ordinal that reads `overlay.put` (`Define*` or `ActivateIndexStage`).
    last_put_reader: Option<usize>,
    /// Batch operations, used to test whether a later key reader targets a given `(table, key)`.
    ops: &'a [Mutation],
}

impl<'a> RowTracking<'a> {
    fn for_batch(initial_nonempty: bool, ops: &'a [Mutation]) -> Self {
        use rtdb_schema::model::IndexKind;
        let mut all = initial_nonempty;
        let mut last_broad_reader = None;
        let mut last_key_reader = None;
        let mut last_put_reader = None;
        for (i, op) in ops.iter().enumerate() {
            match op {
                Mutation::RequireUnique(_) => all = true,
                Mutation::Erase(_) => last_broad_reader = Some(i),
                Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => {
                    last_put_reader = Some(i);
                    if def.indexes.iter().any(|idx| matches!(idx.kind, IndexKind::Vector { .. })) {
                        last_broad_reader = Some(i);
                    }
                }
                Mutation::ActivateIndexStage(_) | Mutation::DropTable { .. } => last_put_reader = Some(i),
                Mutation::Delete { .. } | Mutation::Retract { .. } | Mutation::AtomicAdd(_) => {
                    last_key_reader = Some(i);
                }
                _ => {}
            }
        }
        Self { all, last_broad_reader, last_key_reader, last_put_reader, ops }
    }

    fn needs_put_flag(&self, ordinal: usize) -> bool {
        self.all || self.last_put_reader.is_some_and(|last| ordinal < last)
    }

    fn needs_put_row(&self, ordinal: usize, table: &TableName, key: &rtdb_schema::model::PrimaryKey) -> bool {
        if self.all || self.last_broad_reader.is_some_and(|last| ordinal < last) {
            return true;
        }
        let Some(last) = self.last_key_reader.filter(|&last| ordinal < last) else {
            return false;
        };
        let tail = self.ops.get(ordinal + 1..=last).unwrap_or(&[]);
        tail.iter().any(|op| match op {
            Mutation::Delete { table: t, key: k, .. }
            | Mutation::Retract { table: t, key: k, .. }
            | Mutation::AtomicAdd(rtdb_submit::submit::AtomicAdd { table: t, key: k, .. }) => {
                t == table && k.prefix == key.prefix && k.suffix == key.suffix
            }
            _ => false,
        })
    }

    fn needs_delete_row(&self, ordinal: usize, table: &TableName, encoded_key: &[u8]) -> bool {
        if self.all || self.last_broad_reader.is_some_and(|last| ordinal < last) {
            return true;
        }
        let Some(last) = self.last_key_reader.filter(|&last| ordinal < last) else {
            return false;
        };
        let tail = self.ops.get(ordinal + 1..=last).unwrap_or(&[]);
        tail.iter().any(|op| match op {
            Mutation::Delete { table: t, key: k, .. }
            | Mutation::Retract { table: t, key: k, .. }
            | Mutation::AtomicAdd(rtdb_submit::submit::AtomicAdd { table: t, key: k, .. }) => {
                t == table && with_row_key(&k.prefix, &k.suffix, |k_bytes| k_bytes == encoded_key)
            }
            _ => false,
        })
    }
}

/// Records `write` in the overlay at `ordinal` when a subsequent op may observe it, and appends it.
fn append_at<V: Predecessor>(
    overlay: &mut Overlay<'_, V>, tracking: &RowTracking<'_>, ordinal: usize, writes: &mut Vec<Write>, write: Write,
) -> Result<(), Refusal> {
    match &write {
        Write::Put { table, row } => {
            if tracking.needs_put_flag(ordinal) {
                overlay.put.insert(table.clone());
            }
            if tracking.needs_put_row(ordinal, table, &row.key) {
                overlay.replace(table, row.key(), row.valid, Some(row.clone()))?;
            }
        }
        Write::Delete { table, key, valid, .. } => {
            if tracking.needs_delete_row(ordinal, table, key) {
                overlay.replace(table, key.clone(), valid.at(overlay.view.time), None)?;
            }
        }
        _ => overlay.record(&write)?,
    }
    writes.push(write);
    Ok(())
}

/// Records `write` in the overlay and appends it. The index entries it derives are the staged write's, derived where it
/// is staged ([`crate::index_projection`]), never written.
fn append<V: Predecessor>(overlay: &mut Overlay<'_, V>, writes: &mut Vec<Write>, write: Write) -> Result<(), Refusal> {
    overlay.record(&write)?;
    writes.push(write);
    Ok(())
}

/// Admits the units a removal carries, whether or not it finds a row: the answer must not tell a caller which.
/// Refuses `Erased` for a unit this batch closes, or that an earlier erase closed, exactly as a put does.
fn admit_removal(
    view: &impl Predecessor,
    closing: &BTreeSet<Vec<u8>>, units: &BTreeSet<Vec<u8>>, mutation: usize,
) -> Result<(), Refusal> {
    let bad = units.iter().any(|unit| unit.is_empty() || unit.len() > rtdb_schema::model::MAX_KEY_BYTES);
    if !decision_step::removal_units_valid(rtdb_schema::model::admitted_row_units(units), bad) {
        return Err(Refusal::InvalidMutation { mutation });
    }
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

/// Admits the stored attachments of each put, including puts produced by adds.
/// Refuses `Erased` for a unit this batch closes in either order, or that an earlier erase closed.
fn unerased(view: &impl Predecessor, closing: &BTreeSet<Vec<u8>>, write: &Write, mutation: usize) -> Result<(), Refusal> {
    let Write::Put { row, .. } = write else { return Ok(()) };
    unclosed(view, closing, &row.units, mutation)
}

/// Refuses a put of a row without a label, null or empty, into a table that a visibility column governs. Every arm that
/// writes a row comes here: a new counter can supply a label only through its key. A row stored without a label stays
/// readable to an unrestricted reader, and can be deleted, erased, or replaced by a row with one.
/// A series edit does not come here: `rtdb_series::instant::Edit` admits no empty label into any table.
fn labelled(overlay: &Overlay<'_, impl Predecessor>, write: &Write, mutation: usize) -> Result<(), Refusal> {
    let Write::Put { table, row } = write else { return Ok(()) };
    match overlay.label_column(table) {
        Some(column) if row.scope_label(column).is_none_or(<[u8]>::is_empty) => Err(Refusal::InvalidMutation { mutation }),
        _ => Ok(()),
    }
}

/// The stored versions that carry an erased unit, by unit. A batch can hold many erases, and each reads only its own versions.
#[derive(Default)]
struct ErasedVersions<'v> {
    by_unit: Option<BTreeMap<&'v [u8], Vec<usize>>>,
}

impl<'v> ErasedVersions<'v> {
    /// The versions that carry one of `units`, in the order in which `view` holds them.
    fn carrying(&mut self, view: &'v impl Predecessor, units: &BTreeSet<Vec<u8>>) -> Result<Vec<&'v rtdb_submit::submit::UnitVersion>, Refusal> {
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

type SeriesEdits = BTreeMap<(TableName, Vec<u8>, Vec<u8>), rtdb_series::instant::Reduction>;

/// Evidence accumulated across operations, in submitted order.
#[derive(Default)]
struct BatchEffects<'v> {
    series: SeriesEdits,
    erased: ErasedVersions<'v>,
    named: NamedErased,
    adds: Vec<AddResult>,
    erasures: Vec<[u8; 16]>,
}

/// A read-only view of the batch immediately before this mutation.
struct MutationAt<'a, 'v, V> {
    overlay: &'a Overlay<'v, V>,
    closing: &'a BTreeSet<Vec<u8>>,
    identity: BatchIdentity<'a>,
    ordinal: u32,
}

fn check_definition_label(def: &TableDef, label: Option<&str>, mutation: usize) -> Result<(), Refusal> {
    let invalid = || Refusal::InvalidMutation { mutation };
    if !judge_w32_step::series_label_admitted(
        def.instant_series(), label.map(|name| matches!(name, rtdb_schema::model::KEY_PREFIX | "label")),
    ) {
        return Err(invalid());
    }
    if let Some(column) = label && column != rtdb_schema::model::KEY_PREFIX
        && !accepts_column_label(def, column)
    {
        return Err(invalid());
    }
    Ok(())
}

fn accepts_column_label(def: &TableDef, column: &str) -> bool {
    judge_w32_step::column_label_admitted(
        def.column(column).is_some_and(|declared| declared.ty == ColumnType::Binary),
        def.indexes.iter().any(|index| matches!(index.kind,
            rtdb_schema::model::IndexKind::Total { on_expire: rtdb_schema::model::OnExpire::Fold, .. })),
        def.indexes.iter().any(|index| matches!(&index.kind,
            rtdb_schema::model::IndexKind::Total { keeps_erased: true, group_by, sums, .. }
                if !group_by.is_empty() || !sums.is_empty())),
    )
}

fn definition_coverage(
    op: &Mutation, committed: Option<&Defined>, def: &TableDef, mutation: usize,
) -> Result<BTreeSet<String>, Refusal> {
    let invalid = || Refusal::InvalidMutation { mutation };
    let incompatible = || Refusal::IncompatibleDefinition { mutation, table: def.table.clone() };
    let uncovered_fields = match (op, committed) {
        (Mutation::DefineWithCoverage { uncovered_fields, .. }, Some(current))
            if uncovered_fields != &current.uncovered_fields => return Err(incompatible()),
        (Mutation::DefineWithCoverage { uncovered_fields, .. }, _) => uncovered_fields.clone(),
        (_, Some(current)) => current.uncovered_fields.clone(),
        (_, None) => BTreeSet::new(),
    };
    if uncovered_fields.iter().any(|field| def.column(field).is_none()) { return Err(invalid()); }
    if rtdb_typed_index::index_projection::reads_erased_field(def, &uncovered_fields) { return Err(Refusal::ErasedAggregateField); }
    Ok(uncovered_fields)
}

impl<'v, V: Predecessor> MutationAt<'_, 'v, V> {
    fn emit_definition(&self, op: &Mutation, def: &TableDef, emitted: &mut Vec<Write>) -> Result<(), Refusal> {
        let overlay = self.overlay;
        let mutation = self.ordinal as usize;
        overlay.view.require_write()?;
        let visibility = match op {
            Mutation::DefineGoverned { visibility, .. } => Some(visibility.clone()),
            Mutation::DefineWithCoverage { visibility, .. } => visibility.clone(),
            _ => None,
        };
        let proposed = visibility.as_ref().map(|visibility| visibility.column.as_str());
        let label = proposed.or_else(|| overlay.label_column(&def.table));
        check_definition_label(def, label, mutation)?;
        // The only earlier schema operation on this table can be a drop.
        let committed = if overlay.fresh.contains(&def.table) { None } else { overlay.view.definition(&def.table)? };
        let uncovered_fields = definition_coverage(op, committed, def, mutation)?;
        def.validate().map_err(|_| Refusal::InvalidMutation { mutation })?;
        overlay.builds(def, mutation)?;
        if let Some(committed) = committed {
            if let Some((def, lineage)) = self.evolved_definition(def, committed, label, proposed)? {
                emitted.push(Write::Define { def, lineage, visibility, uncovered_fields });
            }
        } else {
            emitted.push(Write::Define { def: def.clone(), lineage: Lineage::Fresh, visibility, uncovered_fields });
        }
        Ok(())
    }

    fn evolved_definition(
        &self, def: &TableDef, committed: &Defined, label: Option<&str>, proposed: Option<&str>,
    ) -> Result<Option<(TableDef, Lineage)>, Refusal> {
        let overlay = self.overlay;
        let identity = self.identity;
        let mutation = self.ordinal as usize;
        let invalid = || Refusal::InvalidMutation { mutation };
        let incompatible = || Refusal::IncompatibleDefinition { mutation, table: def.table.clone() };
        let current = &committed.def;
        // Retained series changes are scoped by the visibility fixed at registration.
        if current.instant_series() && label != overlay.label_column(&def.table) { return Err(incompatible()); }
        let mut next = def.evolution(current).map_err(|_| incompatible())?;
        let digest = def.digest().map_err(|_| invalid())?;
        let staged = declare_indexes(committed, &mut next, identity.position, identity.time.0, digest)?;
        let relabels = proposed.is_some_and(|name| overlay.label_column(&def.table) != Some(name));
        if !judge_w32_step::redefines(next != *current, staged != committed.staged, relabels) {
            return Ok(None);
        }
        let adds: BTreeSet<String> = next.columns.iter()
            .filter(|column| current.column(&column.name).is_none()).map(|column| column.name.clone()).collect();
        // The put and the column addition would have the same written position.
        if judge_w32_step::adds_behind_put(adds.len(), overlay.put.contains(&def.table)) { return Err(incompatible()); }
        let bounds = committed.kept_bounds(&next);
        let lineage = Lineage::Evolves { added: committed.added.clone(), adds, staged, bounds };
        Ok(Some((next, lineage)))
    }

    fn emit_series(
        &self, edit: &rtdb_series::instant::Edit, series: &mut SeriesEdits, emitted: &mut Vec<Write>,
    ) -> Result<(), Refusal> {
        let overlay = self.overlay;
        let identity = self.identity;
        let mutation = self.ordinal as usize;
        let def = overlay.defined(&edit.table)?;
        let invalid = || Refusal::InvalidMutation { mutation };
        if mutation_policy::invalid_series_edit(def.instant_series(), edit.names_no_series()) { return Err(invalid()); }
        let edit = edit.at_commit(identity.time.0).ok_or_else(invalid)?;
        let column = overlay.label_column(&edit.table);
        if judge_w32_step::series_label_strays(column == Some(rtdb_schema::model::KEY_PREFIX), edit.label == edit.place) { return Err(invalid()); }
        self.check_series_labels(column, &edit, series)?;
        if let rtdb_series::instant::Op::Put(row) = &edit.op {
            if judge_w32_step::undeclared_end(def.expires, row.expires_micros) { return Err(invalid()); }
            if judge_w32_step::born_over(row.expires_micros, identity.time.0) { return Err(Refusal::Expired { mutation }); }
            admit_removal(overlay.view.view, self.closing, &row.units, mutation)?;
        }
        emitted.push(Write::InstantSeries(edit));
        Ok(())
    }

    fn check_series_labels(
        &self, column: Option<&str>, edit: &rtdb_series::instant::Edit, series: &mut SeriesEdits,
    ) -> Result<(), Refusal> {
        let judged = self.overlay.view;
        let view = judged.view;
        judged.require_write()?;
        match column {
            Some(rtdb_schema::model::KEY_PREFIX) | None => {}
            Some(_) => {
                let key = (edit.table.clone(), edit.place.clone(), edit.series_id.clone());
                let prior = series.entry(key).or_default();
                if prior.displaces_other_label(edit) { return Err(Refusal::ProtectedRowUnreadable); }
                view.require_series_labels(edit, &|row| prior.masks(row.at_micros) || row.label == edit.label)?;
                prior.push(&edit.op);
            }
        }
        Ok(())
    }

    fn emit_drop(&self, table: &TableName, emitted: &mut Vec<Write>) -> Result<(), Refusal> {
        let overlay = self.overlay;
        let mutation = self.ordinal as usize;
        if overlay.defined(table)?.instant_series() { return Err(Refusal::InvalidMutation { mutation }); }
        overlay.view.require_write()?;
        // The new generation begins at this position, so a row put before the drop would be a row of the next table.
        if overlay.put.contains(table) { return Err(Refusal::InvalidMutation { mutation }); }
        emitted.push(Write::Drop(table.clone()));
        Ok(())
    }

    fn emit_delete(
        &self, table: &TableName, place: &[u8], id: &[u8], units: &BTreeSet<Vec<u8>>, emitted: &mut Vec<Write>,
    ) -> Result<(), Refusal> {
        let overlay = self.overlay;
        let judged = overlay.view;
        let mutation = self.ordinal as usize;
        let def = overlay.defined(table)?;
        if def.instant_series() { return Err(Refusal::InvalidMutation { mutation }); }
        judged.require_write()?;
        let key = row_key(place, id);
        let valid = DeleteValidTime::of(def.valid_time());
        let span = valid.at(self.identity.time.0);
        let stands = overlay.slices(table, &key)?.iter()
            .any(|row| row.live_at(self.identity.time.0) && row.valid.intersection(span).is_some());
        if stands { judged.require_read()?; }
        admit_removal(judged.view, self.closing, units, mutation)?;
        if stands {
            emitted.push(Write::Delete { table: table.clone(), key, valid, units: units.clone() });
        }
        Ok(())
    }

    fn check_retract_address(&self, table: &TableName, place: &[u8], id: &[u8]) -> Result<(), Refusal> {
        let def = self.overlay.defined(table)?;
        if !decision_step::retract_args_valid(
            def.instant_series(), def.valid_time(), place.len(), id.len(), rtdb_schema::model::MAX_KEY_BYTES,
        ) {
            return Err(Refusal::InvalidMutation { mutation: self.ordinal as usize });
        }
        Ok(())
    }

    fn emit_removal(&self, op: &Mutation, emitted: &mut Vec<Write>) -> Result<(), Refusal> {
        let overlay = self.overlay;
        let judged = overlay.view;
        let identity = self.identity;
        let mutation = self.ordinal as usize;
        match op {
            Mutation::Delete { table, key, units } => self.emit_delete(table, &key.prefix, &key.suffix, units, emitted)?,
            Mutation::Retract { table, key, from, to, units } => {
                let (place, id) = (&key.prefix, &key.suffix);
                self.check_retract_address(table, place, id)?;
                let invalid = || Refusal::InvalidMutation { mutation };
                let valid = Instant::retract_interval(*from, *to, identity.time).ok_or_else(invalid)?;
                judged.require_write()?;
                let key = row_key(place, id);
                let mut intervals = BTreeSet::new();
                for row in overlay.slices(table, &key)?.iter()
                    .filter(|row| row.live_at(identity.time.0))
                {
                    if let Some(overlap) = row.valid.intersection(valid) {
                        judged.require_read()?;
                        intervals.insert(overlap);
                    }
                }
                admit_removal(judged.view, self.closing, units, mutation)?;
                emitted.extend(intervals.into_iter().map(|valid| Write::Delete {
                    table: table.clone(), key: key.clone(), valid: DeleteValidTime::Interval(valid), units: units.clone(),
                }));
            }
            // Unique conditions against the final overlay.
            _ => {}
        }
        Ok(())
    }

    fn new_counter_validity(
        &self, def: &TableDef, d: &rtdb_submit::submit::AtomicAdd,
    ) -> Result<ValidTime, Refusal> {
        let mut valid = written(def.valid_time(), None, None, self.identity.time)
            .ok_or(Refusal::InvalidMutation { mutation: self.ordinal as usize })?;
        if def.valid_time() {
            let at = self.overlay.view.time;
            let slices = self.overlay.slices(&d.table, &d.key.encoded())?;
            for slice in slices.iter().filter(|row| row.live_at(at)) {
                valid = valid.beside(slice.valid, at);
            }
        }
        Ok(valid)
    }

    fn counter_row(&self, d: &rtdb_submit::submit::AtomicAdd) -> Result<Row, Refusal> {
        let overlay = self.overlay;
        let judged = overlay.view;
        let mutation = self.ordinal as usize;
        let def = overlay.defined(&d.table)?;
        if mutation_policy::invalid_delta_address(
            def.instant_series(), d.key.prefix.len(), d.key.suffix.len(), rtdb_schema::model::MAX_KEY_BYTES,
        )
        {
            return Err(Refusal::InvalidMutation { mutation });
        }
        int64_column(&def, &d.column, mutation)?;
        judged.require_write()?;
        judged.require_read()?;
        let row = with_row_key(&d.key.prefix, &d.key.suffix, |key| overlay.row(&d.table, key))?;
        if let Some(row) = row { return Ok(row); }

        // Only the result of the checked addition enters the overlay. No old fields or attachments survive expiry.
        let invalid = || Refusal::InvalidMutation { mutation };
        let mut columns = BTreeMap::from([(d.column.clone(), Value::Int64(0))]);
        if def.primary_key != ["_id"] {
            let (first, rest) = def.primary_key.split_first().ok_or_else(invalid)?;
            let (field, _) = split_ordered_field(&d.key.prefix).ok_or_else(invalid)?;
            columns.insert(first.clone(), typed_value(field));
            let mut suffix = d.key.suffix.as_slice();
            for name in rest {
                let (field, tail) = split_ordered_field(suffix).ok_or_else(invalid)?;
                columns.insert(name.clone(), typed_value(field));
                suffix = tail;
            }
        }
        let valid = self.new_counter_validity(&def, d)?;
        let row = Row { key: d.key.clone(), units: BTreeSet::new(), valid, expires: None, columns };
        // Conformance re-encodes the entire address, including the single-column suffix, and requires every non-null field.
        row.conforms(&def).map_err(|_| invalid())?;
        Ok(row)
    }

    fn emit_row(&self, op: &Mutation, adds: &mut Vec<AddResult>, emitted: &mut Vec<Write>) -> Result<(), Refusal> {
        let overlay = self.overlay;
        let judged = overlay.view;
        let identity = self.identity;
        let ordinal = self.ordinal;
        let mutation = ordinal as usize;
        match op {
            Mutation::Put { table, row } => {
                let def = overlay.defined(table)?;
                if def.instant_series() { return Err(Refusal::InvalidMutation { mutation }); }
                let row = identity.row(&def, row, mutation)?;
                if !row.live_at(identity.time.0) { return Err(Refusal::Expired { mutation }); }
                judged.require_write()?;
                overlay.searchable(table, &def, &row, mutation)?;
                emitted.push(Write::Put { table: table.clone(), row });
            }
            Mutation::AtomicAdd(d) => {
                let mut row = self.counter_row(d)?;
                let (min, max) = judge_w50_step::delta_limits(d.min, d.max);
                unclosed(judged.view, self.closing, &row.units, mutation)?;
                let Some(Value::Int64(value)) = row.columns.get_mut(&d.column) else {
                    return Err(Refusal::CounterType { mutation });
                };
                *value = required_sum(*value, d.delta, min, max, mutation)?;
                emitted.push(Write::Put { table: d.table.clone(), row });
                adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: d.delta });
            }
            _ => self.emit_removal(op, emitted)?,
        }
        Ok(())
    }

    fn emit_erase(
        &self, erase: &rtdb_submit::submit::EraseScope, effects: &mut BatchEffects<'v>, emitted: &mut Vec<Write>,
    ) -> Result<(), Refusal> {
        let overlay = self.overlay;
        let judged = overlay.view;
        let view = judged.view;
        let BatchEffects { erased, named, erasures, .. } = effects;
        // An erase is issued at the root of its fork family, whence its ledger entry reaches every descendant.
        if !judge_w50_step::erase_allowed(view.has_open_ancestor(), erase.scope_keys.len()) {
            return Err(Refusal::InvalidMutation { mutation: self.ordinal as usize });
        }
        // Exactly the versions that carry an erased unit are erased, each as a tombstone over its own valid-time
        // slice; every other version of their rows stays as it was, history included.
        let mut rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
        // A delete among them stays a delete: closing what it depended on never uncovers what it removed.
        for source in erased.carrying(view, &erase.scope_keys)? {
            let (versions, units) = rows.entry((source.table.clone(), source.key.clone())).or_default();
            versions.insert(source.version);
            units.extend(source.units.intersection(&erase.scope_keys).cloned());
        }
        for ((table, key), (versions, units)) in rows {
            let current = overlay.stored(&table, &key)?;
            if let Some(row) = &current {
                judged.require_read()?;
            }
            if !named.adds(&table, &key, &versions, &units) { continue; }
            let ends_visible = current.as_ref().is_some_and(|row| !row.units.is_disjoint(&erase.scope_keys));
            emitted.push(Write::Erase {
                table, key, units, versions: versions.into_iter().collect(), ends_visible,
                expiries: BTreeSet::new(),
            });
        }
        erasures.push(erasure_id(self.identity.position, self.ordinal));
        Ok(())
    }

    fn emit_activation(
        &self, expiry: &rtdb_domain::typed_tables::IndexActivation, emitted: &mut Vec<Write>,
    ) -> Result<(), Refusal> {
        let judged = self.overlay.view;
        let view = judged.view;
        let Some(current) = view.definition(&expiry.table)? else { return Ok(()); };
        let Some(held) = current.staged.first() else { return Ok(()); };
        if &held.activation(&expiry.table).map_err(|_| Refusal::EvidenceUnavailable)? != expiry { return Ok(()); }
        let bounds = activation_bounds(judged, current, &expiry.table)?;
        let def = current.activated_definition().ok_or(Refusal::EvidenceUnavailable)?;
        emitted.push(Write::Define {
            def,
            lineage: Lineage::Evolves { added: current.added.clone(), adds: BTreeSet::new(), staged: Vec::new(), bounds },
            visibility: None,
            uncovered_fields: current.uncovered_fields.clone(),
        });
        Ok(())
    }

    fn emit(
        &self, op: &Mutation, effects: &mut BatchEffects<'v>, emitted: &mut Vec<Write>,
    ) -> Result<(), Refusal> {
        match op {
            Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } =>
                self.emit_definition(op, def, emitted),
            Mutation::InstantSeries(edit) => self.emit_series(edit, &mut effects.series, emitted),
            Mutation::DropTable { table, .. } => self.emit_drop(table, emitted),
            Mutation::Erase(erase) => self.emit_erase(erase, effects, emitted),
            Mutation::ActivateIndexStage(expiry) => self.emit_activation(expiry, emitted),
            _ => self.emit_row(op, &mut effects.adds, emitted),
        }
    }
}

fn activation_bounds<V: Predecessor>(
    judged: &AtCommit<'_, V>, current: &Defined, table: &TableName,
) -> Result<BTreeMap<String, u64>, Refusal> {
    let view = judged.view;
    let mut bounds = current.bounds.clone();
    for stage in &current.staged {
        for projection in rtdb_typed_index::index_projection::staged_projections(&current.def, stage) {
            if !view.coverage(table, &projection.identity())?.complete() {
                return Err(Refusal::OutsideWindow(rtdb_submit::submit::WindowSide::Early));
            }
        }
        if let Some(seed) = stage.seed {
            if !bounds::seed_row(judged, table, &stage.index.name, seed)?.whole {
                return Err(Refusal::OutsideWindow(rtdb_submit::submit::WindowSide::Early));
            }
            bounds.insert(stage.index.name.clone(), seed);
        }
    }
    Ok(bounds)
}

fn emit_request<'v, V: Predecessor>(
    at: &MutationAt<'_, 'v, V>, op: &Mutation, submit: &Submit, effects: &mut BatchEffects<'v>, emitted: &mut Vec<Write>,
) -> Result<(), Refusal> {
    let mutation = at.ordinal as usize;
    let valid = match op {
        Mutation::AddOwnerCounter(add) =>
            decision_step::owner_counter_add_valid(add.valid(), at.identity.time.0, add.key.window_end_micros),
        Mutation::SettleOwnerCounter(settlement) =>
            decision_step::owner_counter_settle_valid(settlement.valid(), submit.ops.len()),
        Mutation::SetGlobal { key, value_digest } => {
            if !decision_step::set_global_key_valid(key.len(), rtdb_schema::model::MAX_KEY_BYTES) {
                return Err(Refusal::InvalidMutation { mutation });
            }
            emitted.push(Write::SetGlobal { key: key.clone(), value_digest: *value_digest });
            true
        }
        Mutation::SweepExpired(_) | Mutation::ReclaimBounds(_) | Mutation::SeedBound(_) => false,
        Mutation::Define(_) | Mutation::DefineGoverned { .. } | Mutation::DefineWithCoverage { .. }
        | Mutation::InstantSeries(_) | Mutation::DropTable { .. } | Mutation::Erase(_) | Mutation::ActivateIndexStage(_)
        | Mutation::Put { .. } | Mutation::AtomicAdd(_) | Mutation::Delete { .. } | Mutation::Retract { .. }
        | Mutation::RequireUnique(_) => return at.emit(op, effects, emitted),
    };
    if !valid { return Err(Refusal::InvalidMutation { mutation }); }
    Ok(())
}

fn closing_units(ops: &[Mutation]) -> BTreeSet<Vec<u8>> {
    ops.iter().filter_map(|op| match op {
        Mutation::Erase(erase) => Some(erase.scope_keys.iter().cloned()),
        _ => None,
    }).flatten().collect()
}

fn initial_writes<V: Predecessor>(
    overlay: &mut Overlay<'_, V>, closing: &BTreeSet<Vec<u8>>, initial: Vec<Write>, extra_ops: usize,
) -> Result<Vec<Write>, Refusal> {
    let mut writes = Vec::with_capacity(initial.len().saturating_add(extra_ops));
    for (mutation, write) in initial.into_iter().enumerate() {
        unerased(overlay.view.view, closing, &write, mutation)?;
        labelled(overlay, &write, mutation)?;
        append(overlay, &mut writes, write)?;
    }
    Ok(writes)
}

fn materialize<'v, V: Predecessor>(
    judged: &'v AtCommit<'v, V>, submit: &Submit, initial: Vec<Write>, ops: &[Mutation],
    identity: BatchIdentity<'_>, reclaims: &mut bounds::Reclaims,
) -> Result<BatchOutcome, Refusal> {
    let view = judged.view;
    let tracking = RowTracking::for_batch(!initial.is_empty(), ops);
    let mut overlay = Overlay::new(judged, tracking.all);
    let closing = closing_units(ops);
    let mut writes = initial_writes(&mut overlay, &closing, initial, ops.len())?;
    let mut effects = BatchEffects::default();
    let mut mutation_starts = Vec::with_capacity(ops.len());
    let mut emitted = Vec::with_capacity(usize::from(!ops.is_empty()));
    for (mutation, op) in ops.iter().enumerate() {
        mutation_starts.push((op, writes.len()));
        if let Some(work) = judged.work { work.mutation_checked(); }
        let ordinal = u32::try_from(mutation).map_err(|_| Refusal::InvalidMutation { mutation })?;
        emitted.clear();
        let at = MutationAt { overlay: &overlay, closing: &closing, identity, ordinal };
        emit_request(&at, op, submit, &mut effects, &mut emitted)?;
        emitted.iter().try_for_each(|write| labelled(&overlay, write, mutation))?;
        for write in emitted.drain(..) {
            unerased(view, &closing, &write, mutation)?;
            append_at(&mut overlay, &tracking, mutation, &mut writes, write)?;
        }
    }
    check_mandatory(&overlay, ops)?;
    take_ends(view, &mut writes)?;
    let rows_owed = defer_erases(view, &mut writes, &mut mutation_starts, effects.erasures.len())?;
    finish_batch(overlay, submit, ops, identity.position, writes, mutation_starts, effects, rows_owed, reclaims)
}

fn check_mandatory<V: Predecessor>(overlay: &Overlay<'_, V>, ops: &[Mutation]) -> Result<(), Refusal> {
    let mut changed_holders = ChangedHolders::of(overlay);
    let mandatory = ops.iter().enumerate().filter_map(|(mutation, op)| match op {
        Mutation::RequireUnique(condition) => Some((condition, mutation)),
        _ => None,
    });
    // The first mandatory condition that lacks evidence asks for that of every condition up to one that is refused.
    let unique = UniqueChecks::of(&mut changed_holders, mandatory, |check| matches!(check, Checked::Duplicate | Checked::Refused));
    match arm::mandatory(&unique.checks) {
        Together::Hold => Ok(()),
        Together::Unread => Err(Refusal::UniqueUnread(unique.unread)),
        Together::Duplicate | Together::Refused => Err(unique.cause.unwrap_or(Refusal::EvidenceUnavailable)),
    }
}

fn defer_erases(
    view: &impl Predecessor, writes: &mut Vec<Write>, mutation_starts: &mut [(&Mutation, usize)], erasures: usize,
) -> Result<usize, Refusal> {
    // Every operation was judged with the erased rows gone. Where the record cannot name them all, later ones name those that
    // nothing else here changes. They also settle what those rows were charged, so a bound still counts them here.
    let left = if mutation_policy::splits_erase(view.erases_in_parts(), erasures) {
        crate::erase::parts::leave(
            writes, mutation_starts.iter_mut().map(|(_, start)| start), crate::erase::parts::ERASE_PART_BYTES,
            |table, key| view.unnamed_versions(table, key),
        )
    } else {
        None
    };
    // A row named here is named whole, or this record would leave versions that no later one is owed for.
    if writes.iter().any(|write| matches!(write, Write::Erase { table, key, .. } if view.unnamed_versions(table, key) != 0)) {
        return Err(Refusal::EvidenceUnavailable);
    }
    Ok(left.map_or(0, |left| left.versions))
}

fn finish_batch<V: Predecessor>(
    overlay: Overlay<'_, V>, submit: &Submit, ops: &[Mutation], position: Version,
    mut writes: Vec<Write>, mutation_starts: Vec<(&Mutation, usize)>, effects: BatchEffects<'_>,
    rows_owed: usize, reclaims: &mut bounds::Reclaims,
) -> Result<BatchOutcome, Refusal> {
    let judged = overlay.view;
    let BatchEffects { adds, erasures, .. } = effects;
    // Maintenance writes have no submitted ordinal.
    let arm_end = writes.len();
    let folded = folded_expiry(judged, &overlay, &writes)?;
    writes.extend(folded);
    // An ended bound keeps its rows, which no later declaration reads.
    let ended = bounds::ended(judged, &overlay, &writes)?;
    writes.extend(ended);
    // Judge the affected totals at the commit and append their bound rows with the batch.
    let ordered = bounds::OrderedWrites {
        writes: writes.get(..arm_end).ok_or(Refusal::EvidenceUnavailable)?, mutation_starts: &mutation_starts, position,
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
        writes, adds, erasures, rows_owed,
    })
}

/// Whether `values` name one tuple of `columns`, where each value is one that its column can store.
fn admits_tuple(def: &TableDef, columns: &[String], values: &[Value]) -> bool {
    let stored = |name: &String, value: &Value| def.column(name)
        .is_some_and(|column| rtdb_bounds::bound::bound_step::scope_value_admitted(column.ty.admits(value), column.nullable, value.is_null()));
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
        rtdb_read::filter::ordered_key::ordered_tuple_key(&row.key.prefix, columns.iter().map(|column| match row.columns.get(column) {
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
) -> Result<(IndexDef, rtdb_storage_encoding::hash::Digest, bool), Refusal> {
    use rtdb_typed_index::index_projection;
    use rtdb_schema::model::IndexKind;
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
            if !coverage.complete() {
                return Err(Refusal::IndexBuilding { mutation, coverage });
            }
            Ok((staged.index.clone(), projection, index_projection::staged_slices(def, staged)))
        }
    }
}

fn check_unique<V: Predecessor>(changed: &mut ChangedHolders<'_, '_, V>, condition: &UniqueCondition, mutation: usize) -> Result<(), Refusal> {
    use rtdb_schema::model::{IndexKind, MAX_KEY_BYTES};

    let overlay = changed.overlay;
    let UniqueCondition { table, index, partition_key: place, values } = condition;
    let invalid = || Refusal::InvalidMutation { mutation };
    let def = overlay.defined(table)?;
    let time = overlay.view.time;
    let (index, projection, sliced) = resolve_unique_index(overlay, table, &def, index, mutation)?;
    let IndexKind::Ordered { columns } = &index.kind else { return Err(invalid()); };
    if place.is_empty() || place.len() > MAX_KEY_BYTES { return Err(invalid()); }
    if !admits_tuple(&def, columns, values) { return Err(invalid()); }
    let prefix = rtdb_read::filter::ordered_key::ordered_tuple_key(place, values).ok_or_else(invalid)?;
    overlay.view.visibility.require_read().map_err(|_| Refusal::ConstraintAboveWriter)?;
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
    let mut targets = rtdb_typed_index::index_projection::expiry_fold_projections(defined, view.time).peekable();
    if targets.peek().is_none() { return Ok(None); }
    // An erased row that does not tell a cell carries nothing into a total, as no group of it is guessed.
    if view.view.unread_cells(table, key).is_some() { return Ok(None); }
    Ok(Some((defined, targets.collect())))
}

/// The expired events that one batch carries, by table, place and projection.
type ExpiryFolds = BTreeMap<(TableName, Vec<u8>, Digest), BTreeSet<ExpiredEvent>>;

/// One carry for every original expired event ended in the batch, aggregated by place and projection.
fn folded_expiry<V: Predecessor>(view: &AtCommit<'_, V>, overlay: &Overlay<'_, V>, writes: &[Write]) -> Result<Vec<Write>, Refusal> {
    let mut last_checked: Option<&TableName> = None;
    let mut any_expires = false;
    for write in writes {
        let table = match write {
            Write::Put { table, .. } | Write::Delete { table, .. } => table,
            Write::Erase { table, ends_visible: true, .. } => table,
            _ => continue,
        };
        if last_checked == Some(table) || overlay.fresh.contains(table) {
            continue;
        }
        if view.definition(table)?.is_some_and(|defined| defined.def.expires) {
            any_expires = true;
            break;
        }
        last_checked = Some(table);
    }
    if !any_expires {
        return Ok(Vec::new());
    }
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
    let image = rtdb_typed_index::index_projection::Image { row: row.clone(), version: event.version };
    for projection in targets {
        let group = rtdb_typed_index::index_projection::expiry_group(defined, *projection, time, &image)
            .map_err(|_| Refusal::ErasedAggregateField)?;
        folds.entry((table.clone(), row.key.prefix.clone(), *projection)).or_default().insert(ExpiredEvent { group, ..event.clone() });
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
    let removes = rtdb_typed_index::seek::row_postings::swept(&visible, view.time);
    if removes {
        writes.push(Write::delete_ended(Ended::Swept, table.clone(), key.clone()));
        visible.clear();
    }
    let expiries: BTreeSet<_> = group.iter().map(|entry| entry.expires)
        .filter(|expires| rtdb_typed_index::seek::row_postings::unneeded(*expires, &visible))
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
        return Err(Refusal::OutsideWindow(rtdb_submit::submit::WindowSide::Early));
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
        Self::judge_admitted(view, visibility, client_write::admit(principal, submit)?, observed, fingerprint, assign_time, None, work)
    }

    /// Classifies the scoped slot using the canonical request fingerprint when it is comparable.
    pub fn compare_receipt<R>(
        retained: Option<RetainedReceipt<R>>, work: Option<&SubmitWork>, fingerprint: impl FnOnce() -> Result<Digest, Refusal>,
    ) -> Result<Option<R>, Refusal> {
        if let Some(work) = work { work.receipt_checked(); }
        Self::classify_receipt(retained, fingerprint)
    }

    fn receipt_state<R>(
        retained: Option<RetainedReceipt<R>>, fingerprint: impl FnOnce() -> Result<Digest, Refusal>,
    ) -> Result<judge_step::ReceiptState<R>, Refusal> {
        Ok(match retained {
            None => judge_step::ReceiptState::Absent,
            Some(RetainedReceipt::Redacted { position }) => judge_step::ReceiptState::Redacted { position: position.0 },
            Some(RetainedReceipt::Expired) => judge_step::ReceiptState::Expired,
            Some(RetainedReceipt::Comparable { fingerprint: original, recorded }) => judge_step::ReceiptState::Comparable {
                retained: Some(original),
                requested: fingerprint()?,
                recorded,
            },
        })
    }

    fn classify_receipt<R>(
        retained: Option<RetainedReceipt<R>>, fingerprint: impl FnOnce() -> Result<Digest, Refusal>,
    ) -> Result<Option<R>, Refusal> {
        use judge_step::ReceiptStep;
        match judge_step::decide_receipt(Self::receipt_state(retained, fingerprint)?) {
            ReceiptStep::Proceed => Ok(None),
            ReceiptStep::Replay(recorded) => Ok(Some(recorded)),
            ReceiptStep::RetryUnverifiable { position } => Err(Refusal::RetryUnverifiable { position: Version(position) }),
            ReceiptStep::KeyExpired => Err(Refusal::KeyExpired),
            ReceiptStep::KeyConflict => Err(Refusal::KeyConflict),
        }
    }

    fn check_header(head: Head, submit: &Submit) -> Result<(), Refusal> {
        if !matches!(rtdb_scalar::lex::compare(&submit.database_id, &head.cut.log.bytes()), std::cmp::Ordering::Equal) {
            return Err(Refusal::HistoryRegressed { head });
        }
        unique_schema_ops(submit)?;
        Ok(())
    }

    fn assigned_position(head: Head, granted_position: Option<Version>) -> Result<Version, Refusal> {
        let position = judge_step::next_position(head.cut.through.0, head.time.map(|time| time.0))
            .map(Version)
            .ok_or(Refusal::EvidenceUnavailable)?;
        let granted = granted_position.unwrap_or(position);
        if mutation_policy::regresses_position(granted.0, position.0) {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(granted)
    }

    fn check_window(
        submit: &Submit, time: Timestamp,
    ) -> Result<(), Refusal> {
        if let window_step::WindowDecision::Outside(side) = window_step::judge_within(
            submit
                .within
                .map(rtdb_submit::submit::HistoryWindow::bounds),
            time.0,
        ) {
            return Err(Refusal::OutsideWindow(side));
        }
        Ok(())
    }

    fn guarded_outcome<'v, V: Predecessor>(
        judged: &'v AtCommit<'v, V>, head: Head, submit: &Submit, identity: BatchIdentity<'_>, reclaims: &mut bounds::Reclaims,
    ) -> Result<BatchOutcome, Refusal> {
        require_guards(judged, head, 0, &submit.guards, &WrittenKeys::of(judged, submit))?;
        let (initial, ops) = match select_maintenance_writes(judged, head, submit)? {
            Some(writes) => (writes, &[][..]),
            None => (Vec::new(), submit.ops.as_slice()),
        };
        materialize(judged, submit, initial, ops, identity, reclaims)
    }

    fn publication(outcome: &BatchOutcome, submit: &Submit) -> mutation_policy::Publication {
        let empty = match outcome {
            BatchOutcome::Refused(_) => None,
            BatchOutcome::Writes { writes, adds, erasures, .. } =>
                Some(mutation_policy::may_validate_without_append(writes.len(), adds.len(), erasures.len())),
        };
        let record = empty == Some(true) && submit.ops.iter().any(|op| op.answers(Ask::Append));
        mutation_policy::publication(empty, record)
    }

    /// Judge an admitted submission against its ordered predecessor.
    /// A hosted grant can assign a position beyond the next local predecessor position.
    pub fn judge_admitted(
        view: &impl Predecessor,
        visibility: &DecisionScope,
        admitted: Admitted<'_>,
        observed: Timestamp,
        fingerprint: impl Fn(&Submit) -> Result<Digest, Refusal>,
        assign_time: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
        granted_position: Option<Version>,
        work: Option<&SubmitWork>,
    ) -> Result<Resolution, Refusal> {
        let (principal, submit) = (admitted.principal(), admitted.submit());
        let head = view.head();
        Self::check_header(head, submit)?;
        if let Some(recorded) = Self::compare_receipt(view.receipt(&principal, &submit.retry_key)?, work, || fingerprint(submit))? {
            return Ok(Resolution::Replay(recorded));
        }
        let position = Self::assigned_position(head, granted_position)?;
        let previous = head.time.map(|time| time.0);
        let time = assign_time(previous)?;
        let fingerprint = fingerprint(submit)?;
        let identity = BatchIdentity { fingerprint: &fingerprint, time, position };
        let judged = AtCommit { view, visibility, work, time: time.0 };
        let mut reclaims = bounds::Reclaims::default();
        let outcome = match Self::check_window(submit, time) {
            Err(refusal) => BatchOutcome::Refused(refusal),
            Ok(()) => Self::guarded_outcome(&judged, head, submit, identity, &mut reclaims)?,
        };
        use mutation_policy::Publication;
        let reclaimed_bounds = match Self::publication(&outcome, submit) {
            Publication::Validate => return Ok(Resolution::Validated { head }),
            Publication::Append => Vec::new(),
            Publication::AppendRefusal => reclaims.writes().cloned().collect(),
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
