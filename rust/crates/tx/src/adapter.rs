//! Resolves adapter submissions against one authenticated log predecessor.

use std::collections::{BTreeMap, BTreeSet};

use {rtdb_budget::kernel::Digest, rtdb_value::coord::Version};
use rtdb_value::timestamp::Timestamp;
use crate::adapter_request::{erasure_id, AddResult, BoundedAdd, Branch, ChangeError, Condition, Guard, Head, Instant, Lineage, Mutation, Overflow, Predecessor, PutRow, Recorded, Refusal, RetainedReceipt, RowDeadlineEdit, RowDeadlineEdited, Submit, Term, VersionAt, Write};
use crate::adapter_request::{IndexWrite, UnitVersion};
use crate::typed::{cells, index, model::{held_table, hold_unit, ColumnType, Row, TableDef, TableName, ValidTime, Value}};
use rtdb_format::place::row_key;
use sha2::{Digest as _, Sha256};

use crate::{
    system_time::TimeRefusal,
    time::{self, SystemTime},
};

mod bounded_add;
mod frame;
pub mod judge_step;
pub use frame::SubmitFrame;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchOutcome {
    Writes { branch: Branch, writes: Vec<Write>, adds: Vec<AddResult>, row_deadlines: Vec<RowDeadlineEdited>, erasures: Vec<[u8; 16]> },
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
    retry_key: Vec<u8>,
    fingerprint: Digest,
    outcome: BatchOutcome,
}

impl PreparedBatch {
    /// Binds the decided batch to its reserved log position without changing the cut its guards observed.
    pub(crate) fn at_log_position(mut self, position: Version) -> Option<Self> {
        if position < self.position { return None; }
        self.predecessor.cut.through = Version(position.0 - 1);
        self.position = position;
        if let BatchOutcome::Writes { row_deadlines, .. } = &mut self.outcome {
            for edit in row_deadlines {
                if let Some(armed) = &mut edit.armed {
                    armed.event_id = deadline_event(&self.fingerprint, self.time, position, edit.mutation_ordinal);
                }
            }
        }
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
    pub fn retry_key(&self) -> &[u8] {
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

impl From<TimeRefusal> for Refusal {
    fn from(refusal: TimeRefusal) -> Self {
        match refusal {
            TimeRefusal::NotAfterPredecessor { predecessor } => Self::NotAfterPredecessor {
                predecessor: Timestamp(predecessor),
            },
            TimeRefusal::LeadsTooFar => Self::LeadsTooFar,
            TimeRefusal::Exhausted => Self::ClockExhausted,
        }
    }
}

fn retired(index: usize) -> impl Fn(ChangeError) -> Refusal {
    move |error| match error {
        ChangeError::Retired { floor } => Refusal::BasisRetired { guard: index, floor },
        ChangeError::Unavailable => Refusal::EvidenceUnavailable,
    }
}

/// The first position in `(since, head]` that conflicts with `guard`, or `None` when it holds.
fn guard_conflict(view: &impl Predecessor, head: Head, guard: &Guard, index: usize) -> Result<Option<Version>, Refusal> {
    let predicate = guard.predicate();
    let def = &view.definition(&predicate.table)?.ok_or(Refusal::UnknownTable)?.def;
    predicate.check(def).map_err(|_| Refusal::InvalidMutation { mutation: index })?;
    match guard {
        Guard::Absent { predicate } => {
            let visible = view.visible(&predicate.table, predicate)?;
            Ok(visible.iter().any(|row| predicate.matches(row)).then_some(head.cut.through))
        }
        Guard::Unchanged { predicate, since } => {
            let since = Version(*since);
            let predecessor = head.cut.through;
            if let Err(predecessor) = judge_step::check_unchanged_basis(predecessor.0, since.0) {
                return Err(Refusal::BasisAfterPredecessor { guard: index, predecessor: Version(predecessor) });
            }
            let changes = view.changes(predicate, since).map_err(retired(index))?;
            if changes.images.iter().any(|(at, _)| *at > predecessor) || changes.wholesale.is_some_and(|at| at > predecessor) {
                return Err(Refusal::EvidenceUnavailable);
            }
            Ok(changes
                .images
                .iter()
                .filter(|(at, row)| since < *at && predicate.matches(row))
                .map(|(at, _)| *at)
                .chain(changes.wholesale.filter(|at| since < *at))
                .min())
        }
    }
}

fn int64_column(def: &TableDef, column: &str, mutation: usize) -> Result<(), Refusal> {
    match def.column(column) {
        Some(declared) if declared.ty == ColumnType::Int64 => Ok(()),
        Some(_) => Err(Refusal::CounterType { mutation }),
        None => Err(Refusal::InvalidMutation { mutation }),
    }
}

fn counter_value(row: Option<&Row>, column: &str, mutation: usize) -> Result<i64, Refusal> {
    match row.and_then(|row| row.columns.get(column)) {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Int64(value)) => Ok(*value),
        Some(_) => Err(Refusal::CounterType { mutation }),
    }
}

fn effective_delta(current: i64, requested: i64, min: i64, max: i64) -> i64 {
    let current = i128::from(current);
    let requested = i128::from(requested);
    let delta = if requested > 0 {
        requested.min((i128::from(max) - current).max(0))
    } else {
        requested.max((i128::from(min) - current).min(0))
    };
    delta as i64
}

/// The row an add writes: the current row with the column moved, or a fresh row at the add's place.
fn added_row(current: Option<&Row>, add: &BoundedAdd, next: i64) -> Row {
    let mut row = current.cloned().unwrap_or_else(|| Row {
        id: add.id.clone(),
        place: add.place.clone(),
        units: Default::default(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: Default::default(),
    });
    row.columns.insert(add.column.clone(), Value::Int64(next));
    row
}

fn conditional_adds(view: &impl Predecessor, adds: &[BoundedAdd]) -> Result<Option<Vec<Write>>, Refusal> {
    let mut writes = Vec::with_capacity(adds.len());
    for (mutation, add) in adds.iter().enumerate() {
        let def = &view.definition(&add.table)?.ok_or(Refusal::UnknownTable)?.def;
        int64_column(def, &add.column, mutation)?;
        if add.min > add.max { return Err(Refusal::CounterBound { mutation }); }
        let current = view.row(&add.table, &row_key(&add.place, &add.id))?;
        let previous = counter_value(current, &add.column, mutation)?;
        let Some(next) = bounded_add::checked(previous, add.delta, add.min, add.max) else { return Ok(None) };
        writes.push(Write::Put { table: add.table.clone(), row: added_row(current, add, next) });
    }
    Ok(Some(writes))
}

fn conditional_assertions(view: &impl Predecessor, head: Head, assertions: &[Guard], first_index: usize) -> Result<Option<Vec<Write>>, Refusal> {
    let mut passed = true;
    for (offset, assertion) in assertions.iter().enumerate() {
        passed &= guard_conflict(view, head, assertion, first_index + offset)?.is_none();
    }
    Ok(passed.then(Vec::new))
}

fn selected<'a>(view: &impl Predecessor, head: Head, submit: &'a Submit) -> Result<(Branch, Vec<Write>, &'a [Mutation]), Refusal> {
    let mut checks = Vec::with_capacity(submit.guards.len());
    for (index, guard) in submit.guards.iter().enumerate() {
        match guard_conflict(view, head, guard, index) {
            Ok(None) => checks.push(judge_step::GuardCheck::Passed),
            Ok(Some(at)) => checks.push(judge_step::GuardCheck::Conflict { at: at.0 }),
            Err(Refusal::BasisAfterPredecessor { predecessor, .. }) => {
                checks.push(judge_step::GuardCheck::BasisAfterPredecessor { predecessor: predecessor.0 });
                break;
            }
            Err(Refusal::BasisRetired { floor, .. }) => {
                checks.push(judge_step::GuardCheck::BasisRetired { floor: floor.0 });
                break;
            }
            Err(Refusal::EvidenceUnavailable) => {
                checks.push(judge_step::GuardCheck::EvidenceUnavailable);
                break;
            }
            Err(other) => return Err(other),
        }
    }
    judge_step::fold_guards(&checks).map_err(|refusal| match refusal {
        judge_step::GuardRefusal::BasisAfterPredecessor { guard, predecessor } => {
            Refusal::BasisAfterPredecessor { guard, predecessor: Version(predecessor) }
        }
        judge_step::GuardRefusal::BasisRetired { guard, floor } => Refusal::BasisRetired { guard, floor: Version(floor) },
        judge_step::GuardRefusal::EvidenceUnavailable => Refusal::EvidenceUnavailable,
        judge_step::GuardRefusal::AssertFailed { guard } => Refusal::AssertFailed { guard },
    })?;
    let Some(alternative) = &submit.alternative else {
        return Ok((Branch::Primary, Vec::new(), &submit.ops));
    };
    let conditional_writes = match &alternative.condition {
        Condition::Guards(group) => conditional_assertions(view, head, group.guards(), submit.guards.len())?,
        Condition::Adds(group) => conditional_adds(view, group.adds())?,
    };
    Ok(match conditional_writes {
        Some(writes) => (Branch::Primary, writes, &submit.ops),
        None => (Branch::Alternative, Vec::new(), &alternative.on_false),
    })
}

pub(crate) fn deadline_event(fingerprint: &Digest, time: Timestamp, position: Version, ordinal: u32) -> uuid::Uuid {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1/row-deadline\0");
    digest.update(fingerprint);
    digest.update(time.0.to_be_bytes());
    digest.update(position.0.to_be_bytes());
    digest.update(ordinal.to_be_bytes());
    let bytes: Digest = digest.finalize().into();
    uuid::Builder::from_custom_bytes(bytes[..16].try_into().expect("a SHA-256 digest has sixteen bytes")).into_uuid()
}

pub(crate) fn row_deadline_receipt(
    edit: &RowDeadlineEdit, ordinal: usize, fingerprint: &Digest, time: Timestamp, position: Version,
) -> Result<RowDeadlineEdited, Refusal> {
    use rtdb_log::deadline::{row::{Armed, Edit, valid_time}, valid_role};
    let invalid = || Refusal::RowDeadline { mutation: ordinal };
    if !valid_role(&edit.address.role) || edit.address.key.bytes.len() > 4096 { return Err(invalid()); }
    let mutation_ordinal = u32::try_from(ordinal).map_err(|_| invalid())?;
    let armed = match edit.edit {
        Edit::Set { at_micros } | Edit::Move { at_micros, .. } if valid_time(at_micros) =>
            Some(Armed { at_micros, event_id: deadline_event(fingerprint, time, position, mutation_ordinal) }),
        Edit::Cancel { event_id } if !event_id.is_nil() => None,
        _ => return Err(invalid()),
    };
    if matches!(edit.edit, Edit::Move { event_id, .. } if event_id.is_nil()) { return Err(invalid()); }
    Ok(RowDeadlineEdited { mutation_ordinal, address: edit.address.clone(), armed })
}

struct BatchIdentity<'a> {
    fingerprint: &'a Digest,
    time: Timestamp,
    position: Version,
}

impl BatchIdentity<'_> {
    fn instant(&self, instant: Instant) -> i64 {
        match instant {
            Instant::At(micros) => micros,
            Instant::CommitTime { plus_micros } => self.time.0.saturating_add(plus_micros),
        }
    }

    fn term(&self, term: &Term) -> Value {
        match term {
            Term::Value(value) => value.clone(),
            Term::CommitTime { plus_micros } => Value::Timestamp(self.time.0.saturating_add(*plus_micros)),
            Term::CommitPosition => Value::Int64(i64::try_from(self.position.0).unwrap_or(i64::MAX)),
        }
    }

    /// The row a put writes, commit terms filled and validated against its table.
    fn row(&self, def: &TableDef, put: &PutRow, mutation: usize) -> Result<Row, Refusal> {
        let invalid = || Refusal::InvalidMutation { mutation };
        let valid = if def.valid_time {
            let from = put.valid_from.map_or(self.time.0, |instant| self.instant(instant));
            ValidTime::new(from, put.valid_to.map(|instant| self.instant(instant))).ok_or_else(invalid)?
        } else if put.valid_from.is_none() && put.valid_to.is_none() {
            ValidTime::ALWAYS
        } else {
            return Err(invalid());
        };
        let row = Row {
            id: put.id.clone(),
            place: put.place.clone(),
            units: put.units.clone(),
            valid,
            expires: put.expires.map(|instant| self.instant(instant)),
            columns: put.columns.iter().map(|(name, term)| (name.clone(), self.term(term))).collect(),
        };
        row.conforms(def).map_err(|_| invalid())?;
        Ok(row)
    }
}

/// The batch's view of definitions and rows: the predecessor overlaid with the batch's earlier writes.
struct Overlay<'v, V> {
    view: &'v V,
    defs: BTreeMap<TableName, Option<(TableDef, Lineage)>>,
    /// Tables this batch dropped or defined anew, which start empty.
    fresh: BTreeSet<TableName>,
    /// Tables this batch put a row version of.
    put: BTreeSet<TableName>,
    rows: BTreeMap<(TableName, Vec<u8>), Option<Row>>,
}

impl<'v, V: Predecessor> Overlay<'v, V> {
    /// The table's definition and lineage: a table the predecessor defines evolves from its stored definition.
    fn lineage(&self, table: &TableName) -> Result<Option<(TableDef, Lineage)>, Refusal> {
        match self.defs.get(table) {
            Some(def) => Ok(def.clone()),
            None => Ok(self.view.definition(table)?.map(|defined| {
                (defined.def.clone(), Lineage::Evolves { added: defined.added.clone(), adds: BTreeSet::new() })
            })),
        }
    }

    fn definition(&self, table: &TableName) -> Result<Option<TableDef>, Refusal> {
        Ok(self.lineage(table)?.map(|(def, _)| def))
    }

    fn defined(&self, table: &TableName) -> Result<TableDef, Refusal> { self.definition(table)?.ok_or(Refusal::UnknownTable) }

    /// The visible row at storage key `key`.
    fn row(&self, table: &TableName, key: &[u8]) -> Result<Option<Row>, Refusal> {
        if self.fresh.contains(table) && !self.rows.contains_key(&(table.clone(), key.to_vec())) {
            // A table defined anew or dropped in this batch starts empty.
            return Ok(None);
        }
        match self.rows.get(&(table.clone(), key.to_vec())) {
            Some(row) => Ok(row.clone()),
            None => Ok(self.view.row(table, key)?.cloned()),
        }
    }

    fn record(&mut self, write: &Write) {
        match write {
            Write::Define { def, lineage } => {
                let table = def.table.clone();
                if !lineage.evolves() {
                    self.rows.retain(|(name, _), _| *name != table);
                    self.fresh.insert(table.clone());
                    self.put.remove(&table);
                }
                self.defs.insert(table, Some((def.clone(), lineage.clone())));
            }
            Write::Drop(table) => {
                self.rows.retain(|(name, _), _| name != table);
                self.fresh.insert(table.clone());
                self.put.remove(table);
                self.defs.insert(table.clone(), None);
            }
            Write::Put { table, row } => {
                self.put.insert(table.clone());
                self.rows.insert((table.clone(), row.key()), Some(row.clone()));
            }
            Write::Delete { table, key } => { self.rows.insert((table.clone(), key.clone()), None); }
            Write::Erase { table, key, ends_visible: true, .. } => { self.rows.insert((table.clone(), key.clone()), None); }
            Write::Erase { .. } => {}
            Write::Index(_) => {}
        }
    }
}

/// The `sys.held` copy of one erased version under `hold`, keyed by the hold, the source row and the version.
fn held_copy(hold: &crate::adapter_request::Hold, source: &crate::adapter_request::UnitVersion) -> Row {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.typed.v1/held\0");
    for part in [hold.id.as_slice(), source.table.to_string().as_bytes(), &source.row.id] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    digest.update(source.version.system_from.0.to_be_bytes());
    digest.update(source.version.ordinal.to_be_bytes());
    let id: Digest = digest.finalize().into();
    Row {
        id: id.to_vec(),
        place: hold.place.clone(),
        units: [hold_unit(&hold.id)].into(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: [
            ("hold".to_owned(), Value::Id(hold.id.clone())),
            ("source_table".to_owned(), Value::Utf8(source.table.to_string())),
            ("source_id".to_owned(), Value::Id(source.row.id.clone())),
            ("source_place".to_owned(), Value::Binary(source.row.place.clone())),
            ("origin".to_owned(), Value::Int64(i64::try_from(source.origin).unwrap_or(i64::MAX))),
            ("image".to_owned(), Value::Binary(cells::held_image(&source.row))),
        ]
        .into(),
    }
}

/// The entries a put writes in its table's declared ordered indexes under `def`, the table's definition then.
fn index_puts(def: Option<&TableDef>, write: &Write) -> Vec<Write> {
    let (Some(def), Write::Put { table, row }) = (def, write) else { return Vec::new() };
    index::ordered_indexes(def).filter_map(|(name, columns)| {
        let key = index::ordered_entry(columns, row)?;
        Some(Write::Index(IndexWrite::Put { table: table.clone(), index: name.to_owned(), key, row: row.key() }))
    }).collect()
}

/// The entries an erase by `units` of the row at `key` erases from its table's declared ordered indexes: those the puts
/// of its versions carrying an erased unit wrote.
fn index_erases(
    def: Option<&TableDef>, versions: &[UnitVersion], table: &TableName, key: &[u8], units: &BTreeSet<Vec<u8>>, permit: [u8; 32],
) -> Vec<Write> {
    let Some(def) = def else { return Vec::new() };
    let mut entries = BTreeSet::new();
    for version in versions.iter().filter(|version| version.table == *table && version.row.key() == key && version.row.in_units(units)) {
        for (name, columns) in index::ordered_indexes(def) {
            entries.extend(index::ordered_entry(columns, &version.row).map(|entry| (name.to_owned(), entry)));
        }
    }
    entries.into_iter().map(|(index, key)| Write::Index(IndexWrite::Erase { table: table.clone(), index, key, permit })).collect()
}

/// The declared ordered indexes of `current` that `next` no longer declares alike, which drop with their entries; every
/// one where the table itself drops.
fn index_drops(current: &TableDef, next: Option<&TableDef>) -> Vec<Write> {
    index::ordered_indexes(current)
        .filter(|(name, _)| next.and_then(|next| next.index(name)) != current.index(name))
        .map(|(name, _)| Write::Index(IndexWrite::Drop { table: current.table.clone(), index: name.to_owned() }))
        .collect()
}

/// Records `write` in the overlay and appends it, then the ordered index entries a put writes beside it.
fn append<V: Predecessor>(overlay: &mut Overlay<'_, V>, writes: &mut Vec<Write>, write: Write) -> Result<(), Refusal> {
    overlay.record(&write);
    let def = match &write {
        Write::Put { table, .. } => overlay.definition(table)?,
        _ => None,
    };
    let entries = index_puts(def.as_ref(), &write);
    writes.push(write);
    writes.extend(entries);
    Ok(())
}

/// Refuses `Erased` for a put of operation `mutation` that carries a unit this batch's own erases close, in either
/// order, or one an erase ordered at or before the predecessor closed ([`crate::erased_units`]).
fn unerased(view: &impl Predecessor, closing: &BTreeSet<Vec<u8>>, write: &Write, mutation: usize) -> Result<(), Refusal> {
    let Write::Put { row, .. } = write else { return Ok(()) };
    if let Some(unit) = row.units.intersection(closing).next() {
        return Err(Refusal::Erased { mutation, unit: unit.clone() });
    }
    crate::erased_units::check_units(view, row.units.iter().map(Vec::as_slice)).map_err(|error| match error.erased_unit() {
        Some(unit) => Refusal::Erased { mutation, unit: unit.to_vec() },
        None => Refusal::EvidenceUnavailable,
    })
}

fn materialize(view: &impl Predecessor, branch: Branch, initial: Vec<Write>, ops: &[Mutation], identity: BatchIdentity<'_>) -> Result<BatchOutcome, Refusal> {
    let mut overlay = Overlay { view, defs: BTreeMap::new(), fresh: BTreeSet::new(), put: BTreeSet::new(), rows: BTreeMap::new() };
    let closing: BTreeSet<Vec<u8>> = ops.iter().filter_map(|op| match op {
        Mutation::Erase(erase) => Some(erase.units.iter().cloned()),
        _ => None,
    }).flatten().collect();
    let mut writes = Vec::with_capacity(initial.len());
    for (mutation, write) in initial.into_iter().enumerate() {
        unerased(view, &closing, &write, mutation)?;
        append(&mut overlay, &mut writes, write)?;
    }
    let mut adds = Vec::new();
    let mut row_deadlines = Vec::new();
    let mut erasures = Vec::new();
    for (mutation, op) in ops.iter().enumerate() {
        let ordinal = u32::try_from(mutation).map_err(|_| Refusal::InvalidMutation { mutation })?;
        let mut emitted = Vec::new();
        match op {
            Mutation::Define(def) => {
                // Guests define `app` tables and the kernel its own `sys` tables; the built-in `sys.held` is never redefined.
                if def.table == held_table().table { return Err(Refusal::InvalidMutation { mutation }); }
                def.validate().map_err(|_| Refusal::InvalidMutation { mutation })?;
                match overlay.lineage(&def.table)? {
                    Some((current, lineage)) => {
                        let next = def.evolution(&current).map_err(|_| Refusal::IncompatibleDefinition { mutation })?;
                        if next != current {
                            let adds: BTreeSet<String> = next.columns.iter()
                                .filter(|column| current.column(&column.name).is_none()).map(|column| column.name.clone()).collect();
                            // Every version a batch writes carries the batch's one position, so a column this batch adds
                            // cannot tell the versions it put before the define from those it puts after.
                            if !adds.is_empty() && overlay.put.contains(&def.table) {
                                return Err(Refusal::IncompatibleDefinition { mutation });
                            }
                            let lineage = match lineage {
                                Lineage::Fresh => Lineage::Evolves { added: BTreeMap::new(), adds },
                                Lineage::Evolves { added, adds: earlier } => Lineage::Evolves { added, adds: earlier.into_iter().chain(adds).collect() },
                            };
                            emitted.extend(index_drops(&current, Some(&next)));
                            emitted.push(Write::Define { def: next, lineage });
                        }
                    }
                    None => emitted.push(Write::Define { def: def.clone(), lineage: Lineage::Fresh }),
                }
            }
            Mutation::DropTable { table, .. } => {
                let current = overlay.defined(table)?;
                if *table == held_table().table { return Err(Refusal::InvalidMutation { mutation }); }
                emitted.extend(index_drops(&current, None));
                emitted.push(Write::Drop(table.clone()));
            }
            Mutation::Put { table, row } => {
                let def = overlay.defined(table)?;
                emitted.push(Write::Put { table: table.clone(), row: identity.row(&def, row, mutation)? });
            }
            Mutation::Delete { table, place, id } => {
                overlay.defined(table)?;
                let key = row_key(place, id);
                if overlay.row(table, &key)?.is_some() {
                    emitted.push(Write::Delete { table: table.clone(), key });
                }
            }
            Mutation::Add(add) => {
                let def = overlay.defined(&add.table)?;
                int64_column(&def, &add.column, mutation)?;
                if add.min > add.max { return Err(Refusal::CounterBound { mutation }); }
                let current = overlay.row(&add.table, &row_key(&add.place, &add.id))?;
                let before = counter_value(current.as_ref(), &add.column, mutation)?;
                let delta = match add.overflow {
                    Overflow::Refuse => {
                        bounded_add::checked(before, add.delta, add.min, add.max).ok_or(Refusal::CounterBound { mutation })?;
                        add.delta
                    }
                    Overflow::Clamp => effective_delta(before, add.delta, add.min, add.max),
                };
                adds.push(AddResult { mutation_ordinal: ordinal, effective_delta: delta });
                if delta != 0 || current.is_none() {
                    emitted.push(Write::Put { table: add.table.clone(), row: added_row(current.as_ref(), add, before + delta) });
                }
            }
            Mutation::Erase(erase) => {
                // An erase is issued at the root of its fork family, whence its ledger entry reaches every descendant.
                if !view.family_root() { return Err(Refusal::InvalidMutation { mutation }); }
                // Exactly the versions that carry an erased unit are erased, each as a tombstone over its own valid-time
                // slice; every other version of their rows stays as it was, history included.
                let mut rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
                for source in view.unit_versions()?.iter().filter(|version| version.row.in_units(&erase.units)) {
                    if let Some(hold) = &erase.hold {
                        emitted.push(Write::Put { table: held_table().table, row: held_copy(hold, source) });
                    }
                    let (versions, units) = rows.entry((source.table.clone(), source.row.key())).or_default();
                    versions.insert(source.version);
                    units.extend(source.row.units.intersection(&erase.units).cloned());
                }
                for ((table, key), (versions, units)) in rows {
                    let ends_visible = overlay.row(&table, &key)?.is_some_and(|row| row.in_units(&erase.units));
                    emitted.extend(index_erases(overlay.definition(&table)?.as_ref(), view.unit_versions()?, &table, &key, &erase.units, erase.permit));
                    emitted.push(Write::Erase {
                        table, key, permit: erase.permit, units, versions: versions.into_iter().collect(), ends_visible,
                    });
                }
                erasures.push(erasure_id(identity.position, ordinal));
            }
            Mutation::RowDeadline(edit) => {
                row_deadlines.push(row_deadline_receipt(edit, mutation, identity.fingerprint, identity.time, identity.position)?);
            }
        }
        for write in emitted {
            unerased(view, &closing, &write, mutation)?;
            append(&mut overlay, &mut writes, write)?;
        }
    }
    for edit in row_deadlines.iter().filter(|edit| edit.armed.is_some()) {
        let key = &edit.address.key;
        let present = match TableName::new(&key.table.schema, &key.table.table) {
            Some(table) => overlay.row(&table, &key.bytes)?.is_some(),
            None => false,
        };
        if !present { return Err(Refusal::RowDeadline { mutation: edit.mutation_ordinal as usize }); }
    }
    Ok(BatchOutcome::Writes { branch, writes, adds, row_deadlines, erasures })
}

/// SHA-256 of the submission's `rtdb.tx.Submit` message, which has one encoding, under its domain tag.
pub(crate) fn fingerprint(submit: &Submit) -> Result<Digest, Refusal> {
    use prost::Message as _;
    let mut digest = Sha256::new();
    digest.update(b"rtdb.data.v1/submit\0");
    digest.update(crate::family::typed::submit(submit).encode_to_vec());
    Ok(digest.finalize().into())
}

/// Passive judge for one `Submit` at one ordered predecessor (Pass A §2).
///
/// Order: assign witnessed history time through `rtdb_tx::time::assign`, test
/// `submit.within`, then test guards, bounds and alternative selection. Holds
/// no state across calls.
#[derive(Clone, Copy, Debug, Default)]
pub struct SubmitJudge;

impl SubmitJudge {
    /// Judge one submission against `view` using a keeper-witnessed sample.
    pub fn judge(
        view: &impl Predecessor,
        principal: Digest,
        submit: &Submit,
        witnessed: &rtdb_log::Witnessed,
    ) -> Result<Resolution, Refusal> {
        let observed = witnessed.upper();
        Self::judge_at(view, principal, submit, observed, |previous| {
            let previous = previous
                .map(|micros| SystemTime::from_persisted(Timestamp(micros)))
                .transpose()
                .map_err(|_| Refusal::ClockExhausted)?;
            time::assign(previous, witnessed)
                .map(SystemTime::into_persisted)
                .map_err(|_| Refusal::ClockExhausted)
        })
    }

    /// Judge one submission against `view`, taking the assigned witnessed time from `assign_time`.
    pub fn judge_at(
        view: &impl Predecessor,
        principal: Digest,
        submit: &Submit,
        observed: Timestamp,
        assign_time: impl FnOnce(Option<i64>) -> Result<Timestamp, Refusal>,
    ) -> Result<Resolution, Refusal> {
        let head = view.head();
        if submit.database_id != head.cut.database_id.0 {
            return Err(Refusal::HistoryRegressed { head });
        }
        if !(16..=64).contains(&submit.retry_key.len()) {
            return Err(Refusal::InvalidKey);
        }
        let receipt_state = match view.receipt(&principal, &submit.retry_key)? {
            None => judge_step::ReceiptState::Absent,
            Some(RetainedReceipt::Redacted { position }) => {
                judge_step::ReceiptState::Redacted { position: position.0 }
            }
            Some(RetainedReceipt::Expired) => judge_step::ReceiptState::Expired,
            Some(RetainedReceipt::Comparable {
                fingerprint: original,
                recorded,
            }) => judge_step::ReceiptState::Comparable {
                fingerprint_matches: original == fingerprint(submit)?,
                recorded,
            },
        };
        match judge_step::decide_receipt(receipt_state) {
            judge_step::ReceiptStep::Proceed => {}
            judge_step::ReceiptStep::Replay(recorded) => return Ok(Resolution::Replay(recorded)),
            judge_step::ReceiptStep::RetryUnverifiable { position } => {
                return Err(Refusal::RetryUnverifiable {
                    position: Version(position),
                });
            }
            judge_step::ReceiptStep::KeyExpired => return Err(Refusal::KeyExpired),
            judge_step::ReceiptStep::KeyConflict => return Err(Refusal::KeyConflict),
        }
        let position = judge_step::next_position(head.cut.through.0, head.time.map(|time| time.0))
            .map(Version)
            .ok_or(Refusal::EvidenceUnavailable)?;
        let previous = head.time.map(|time| time.0);
        let time = assign_time(previous)?;
        let fingerprint = fingerprint(submit)?;
        if let judge_step::WindowDecision::Outside(side) = judge_step::judge_within(
            submit
                .within
                .map(crate::adapter_request::HistoryWindow::bounds),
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
                outcome: BatchOutcome::Refused(Refusal::OutsideWindow(side.into())),
            }));
        }
        let (branch, writes, ops) = selected(view, head, submit)?;
        if writes.is_empty() && ops.is_empty() {
            return Ok(Resolution::Validated { head, branch });
        }
        let outcome = materialize(
            view,
            branch,
            writes,
            ops,
            BatchIdentity {
                fingerprint: &fingerprint,
                time,
                position,
            },
        )?;
        Ok(Resolution::Append(PreparedBatch {
            predecessor: head,
            position,
            time,
            observed,
            principal,
            retry_key: submit.retry_key.clone(),
            fingerprint,
            outcome,
        }))
    }
}

#[cfg(test)]
mod tests;
