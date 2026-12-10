//! The index entries typed rows derive (wave 46 I1, round-27 E1; `dev/architecture/index.md`).
//!
//! Each maintained index of a typed table is a [`Projection`]. A staged write derives, for every index of every
//! typed table it writes, the signed entries of its events ([`derive_write`]).
//! An event retracts the entries it supersedes and asserts the resulting slices.
//! The versions a write starts from are read from the row's history at the write's basis
//! ([`RowHistories`]): the leader reads them in the decision's read set, a follower and a replay prefetch them for the
//! entry they apply, so nothing derived is logged.
//!
//! A version an erase by unit named exactly is read as a delete over its own slice, as every read takes it: its entries
//! were asserted when it was put and are hidden by the erase from then on, never retracted.
//! A version written before its table's generation belongs to an earlier table, whose entries a reader never reads.

use std::collections::BTreeMap;

pub use rtdb_fold_core::index::projection::VersionId;
use rtdb_fold_core::{
    erasure::{LineageErasures, Slot},
    index::{projection::{FlatRouting, Kind, Ordered, Projection, RowImage, VectorRouting},
        section::{IndexRead, ScanDirection, Section, SectionKey, Sign, SignedEntry, ValidSlice}},
};
use std::sync::Arc;

use rtdb_fold_persisted::{
    head::HeadState,
    index::{IndexDelta, Maintained, Projections, SectionDerivation},
    live::StagedWrite,
    snapshot::Snapshot,
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_keys::tokens::TokenPayload;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::{
    coord::TimedCut,
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    index_key::{FieldValue, OrderedField, split_ordered_field, split_ordered_place},
    labels::RowAccess,
    time::Interval,
    value::Value as Stored,
};
use sha2::{Digest, Sha256};

use super::{cells, routers::{CommittedRouter, committed_routers, router_generations_table, router_models_table}, model::{ColumnDef, ColumnType, Defined, F64, ID, IndexDef, IndexKind, Row, TableDef, TableName, Value}};

/// The projection the typed store maintains for a declared or staged index.
pub fn projection(def: &TableDef, index: &IndexDef, added: &[ColumnDef]) -> Option<Projection> {
    let field = |name: &str| def.column(name).or_else(|| added.iter().find(|column| column.name == name));
    let (kind, filters, sums) = match &index.kind {
        IndexKind::Ordered { columns } => {
            let columns = columns.clone();
            let ordered = if ordered_slices(def) { Ordered::SlicedRows { columns } } else { Ordered::Rows { columns } };
            (Kind::Ordered(ordered), Vec::new(), Vec::new())
        }
        IndexKind::Total { group_by, sums } => (Kind::Ordered(Ordered::Total { group_by: group_by.clone() }), Vec::new(), sums.clone()),
        IndexKind::Text { column, analyzer, filter_fields } =>
            (Kind::Text { column: column.clone(), analyzer: analyzer.0 }, filter_fields.clone(), Vec::new()),
        IndexKind::Vector { column, filter_fields, model, .. } => {
            let ColumnType::Vector { dims } = &field(column)?.ty else { return None };
            (Kind::Vector { column: column.clone(), dimensions: *dims, model: model.clone() }, filter_fields.clone(), Vec::new())
        }
        IndexKind::Spatial { column, .. } =>
            (Kind::Spatial { column: column.clone() }, Vec::new(), Vec::new()),
    };
    let backfills: Vec<_> = index.fields().filter_map(|name| {
        let value = field(name)?.backfill.as_ref()?;
        (*value != Value::Null).then_some((name, value))
    }).collect();
    let backfills = (!backfills.is_empty()).then(|| {
        let canonical = bincode::serialize(&backfills).expect("a typed backfill has a fixed serialization");
        Sha256::new_with_prefix(b"rtdb.index.v1/typed-backfills\0").chain_update(canonical).finalize().into()
    });
    Some(Projection { kind, filters, partitions: Vec::new(), sums, backfills })
}

pub fn ordered_slices(def: &TableDef) -> bool { def.valid_time || def.expires }

/// Every maintained index of `def`, by name, with its section key under the table's `generation`.
pub fn section_keys(def: &TableDef, generation: u64) -> impl Iterator<Item = (&str, Projection, SectionKey)> + '_ {
    let table = def.table.table_ref();
    def.indexes.iter().filter_map(move |index| {
        let projection = projection(def, index, &[])?;
        let key = SectionKey { table: table.clone(), identity: projection.identity(), generation };
        Some((index.name.as_str(), projection, key))
    })
}

/// Every index `defined` maintains, by name, with its section key under the table's `generation`: those its definition
/// declares, which reads seek, then those it stages (wave 46 I5), whose sections the writer derives from the stage on and
/// maintenance backfills before a define makes them read; one entry per projection.
pub fn maintained_keys(defined: &Defined, generation: u64) -> impl Iterator<Item = (&str, Projection, &[ColumnDef], SectionKey)> + '_ {
    let table = defined.def.table.table_ref();
    let mut seen = std::collections::BTreeSet::new();
    defined.def.indexes.iter().map(|index| (index, &[][..]))
        .chain(defined.staged.iter().map(|stage| (&stage.index, stage.added_columns.as_slice())))
        .filter_map(move |(index, added)| {
            let projection = projection(&defined.def, index, added)?;
            let key = SectionKey { table: table.clone(), identity: projection.identity(), generation };
            seen.insert(key.identity).then_some((index.name.as_str(), projection, added, key))
        })
}

/// The section key `def`'s index `name` is read under at `generation`, where the typed store maintains it.
pub fn section_key(def: &TableDef, name: &str, generation: u64) -> Option<SectionKey> {
    section_keys(def, generation).find(|(index, ..)| *index == name).map(|(.., key)| key)
}

/// The storage key of the row an ordered index entry over `arity` columns names: its place, then after the values, its
/// ordered id.
pub fn entry_row(entry: &[u8], arity: usize) -> Option<Vec<u8>> {
    let (place, mut rest) = rtdb_value::index_key::split_ordered_place(entry)?;
    for _ in 0..arity {
        rest = rtdb_value::index_key::skip_ordered_field(rest)?;
    }
    let (id, trailing) = rtdb_value::index_key::split_ordered_place(rest)?;
    (trailing.is_empty() && !id.is_empty()).then(|| rtdb_value::place::row_key(&place, &id))
}

pub(super) fn ordered_value(key: &[u8]) -> Option<(Value, &[u8])> {
    let (field, rest) = split_ordered_field(key)?;
    let value = match field {
        OrderedField::Null => Value::Null,
        OrderedField::Bool(value) => Value::Bool(value),
        OrderedField::Int64(value) => Value::Int64(value),
        OrderedField::Float64(value) => Value::Float64(F64(value)),
        OrderedField::Utf8(value) => Value::Utf8(value),
        OrderedField::Binary(value) => Value::Binary(value),
        OrderedField::Timestamp(value) => Value::Timestamp(value),
        OrderedField::Id(value) => Value::Id(value),
    };
    Some((value, rest))
}

/// The conjuncts that can be checked using an entry's id and covered filter fields.
pub(super) struct CoveredFilter<'a> {
    fields: &'a [String],
    terms: Vec<&'a super::filter::Filter>,
}

impl<'a> CoveredFilter<'a> {
    pub(super) fn new(fields: &'a [String], filter: Option<&'a super::filter::Filter>) -> Self {
        use super::filter::{Column, Filter};
        let terms = match filter {
            Some(Filter::And(terms)) => terms.as_slice(),
            Some(filter) => std::slice::from_ref(filter),
            None => &[],
        };
        let covered = |column: &Column| match column {
            Column::Id => true,
            Column::Field(name) => fields.contains(name),
            _ => false,
        };
        Self { fields, terms: terms.iter().filter(|term| term.references_only(&covered)).collect() }
    }

    pub(super) fn matches_row(&self, row: &Row) -> bool {
        self.terms.iter().all(|term| term.matches(row))
    }

    pub(super) fn matches(&self, id: &[u8], mut payload: &[u8]) -> Option<bool> {
        use super::filter::Column;
        if self.terms.is_empty() { return Some(true); }
        let mut values = BTreeMap::new();
        for field in self.fields {
            let (value, rest) = ordered_value(payload)?;
            values.insert(field.as_str(), value);
            payload = rest;
        }
        if !payload.is_empty() { return None; }
        let read = |column: &Column| match column {
            Column::Id => Value::Id(id.to_vec()),
            Column::Field(name) => values[name.as_str()].clone(),
            _ => unreachable!("a covered predicate reads only the id and indexed fields"),
        };
        Some(self.terms.iter().all(|term| term.matches_columns(&read)))
    }
}

/// The ordered entry key before its version and valid-time suffix.
pub fn sliced_entry_key(entry: &[u8]) -> Option<&[u8]> {
    let (key, _) = ValidSlice::split(entry)?;
    key.get(..key.len().checked_sub(VersionId::ENCODED)?)
}

/// Streams distinct logical keys with a live version in the selected window, in index order.
pub fn ordered_keys<'section, 'read>(
    read: &'read IndexRead<'section>, range: &rtdb_value::index_key::KeyRange, direction: ScanDirection,
    temporal: Option<(super::filter::ValidSelect, i64)>,
) -> impl Iterator<Item = &'section [u8]> + use<'section, 'read> {
    let plain = temporal.is_none().then(|| read.entries(range, direction));
    let sliced = temporal.map(|(valid, now)| read.entries_valid(range, direction, valid.section_window(), now));
    let mut previous = None;
    plain.into_iter().flatten().map(|entry| entry.key.as_slice())
        .chain(sliced.into_iter().flatten().map(|entry| sliced_entry_key(&entry.key).unwrap_or(&entry.key)))
        .filter(move |key| previous.replace(*key) != Some(*key))
}

/// Where a write's derivation reads the versions it starts from.
pub trait RowHistories {
    /// Every event of the entity `iid` of `table` at the write's basis, newest first.
    fn history(&self, table: &TableRef, iid: Iid) -> Result<Vec<StoredEvent>>;

    /// Each row of a catalog table at the write's basis, its events newest first.
    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<Vec<StoredEvent>>>;
}

/// A follower's or a replay's prefetch of the reads a record derives its entries from
/// ([`crate::transact::TransactState::index_reads`]): a history it does not hold refuses `rtdb/read-set-miss`.
impl RowHistories for rtdb_fold_persisted::persisted::ReadSet {
    fn history(&self, table: &TableRef, iid: Iid) -> Result<Vec<StoredEvent>> { Ok(self.point(table, iid)?.to_vec()) }

    fn catalog_rows(&self, table: &TableRef) -> Result<Vec<Vec<StoredEvent>>> {
        Ok(self.range(table, &[], &[])?.iter().map(|(_, events)| events.clone()).collect())
    }
}

/// The version a stored put holds, as an index reads it.
struct Image {
    row: Row,
    version: VersionId,
}

struct IndexImage<'a> {
    image: &'a Image,
    added: &'a [ColumnDef],
}

impl RowImage for IndexImage<'_> {
    fn place(&self) -> &[u8] { &self.image.row.place }
    fn id(&self) -> &[u8] { &self.image.row.id }
    fn version(&self) -> VersionId { self.image.version }
    fn field(&self, column: &str) -> FieldValue<'_> {
        self.image.row.columns.get(column)
            .or_else(|| self.added.iter().find(|added| added.name == column)?.backfill.as_ref())
            .map_or(FieldValue::Null, |value| value.field())
    }
}

/// A version whose entries are asserted: what is left of its valid time.
struct Asserted {
    image: Image,
    remaining: Vec<(i64, i64)>,
}

pub fn version_of(event: &StoredEvent) -> VersionId {
    VersionId { iid: event.iid.0, system_from: event.system_from.0, ordinal: event.header().ordinal() }
}

fn span(valid: &Interval) -> (i64, i64) { (valid.lower().0, valid.upper().0) }

/// What is left of `remaining` outside `[lo, hi)`.
fn outside(remaining: &[(i64, i64)], (lo, hi): (i64, i64)) -> Vec<(i64, i64)> {
    remaining.iter().flat_map(|&(start, end)| {
        [(start, end.min(lo)), (start.max(hi), end)].into_iter().filter(|(from, to)| from < to)
    }).collect()
}

struct IndexTarget<'a> {
    projection: Projection,
    added: &'a [ColumnDef],
    router: Option<&'a CommittedRouter>,
    key: SectionKey,
}

fn index_targets<'a>(defined: &'a Defined, generation: u64) -> impl Iterator<Item = IndexTarget<'a>> + 'a {
    maintained_keys(defined, generation).map(|(_, projection, added, key)| IndexTarget { projection, added, router: None, key })
}

fn router_target<'a>(defined: &'a Defined, router: &'a CommittedRouter) -> Result<Option<IndexTarget<'a>>> {
    let scope = &router.generation.id().scope;
    if defined.def.table.table_ref() != scope.table { return Ok(None); }
    let Some((_, projection, added, _)) = maintained_keys(defined, scope.table_generation)
        .find(|(.., key)| key.identity == scope.projection) else { return Ok(None) };
    if !matches!(projection.kind, Kind::Vector { dimensions, .. } if usize::from(dimensions) == router.model.dimensions()) {
        return Err(super::routers::invalid_router_record());
    }
    Ok(Some(IndexTarget { projection, added, router: Some(router), key: router.key.clone() }))
}

/// One version's entries for the valid-time slices that an event asserts or ends.
fn signed(
    target: &IndexTarget<'_>, stamp: (u64, i64), image: &Image, sign: Sign, slices: &[(i64, i64)], whole: bool,
    entries: &mut Vec<SignedEntry>,
) {
    let projected = IndexImage { image, added: target.added };
    let learned;
    let routing: &dyn VectorRouting = if let Some(router) = target.router {
        if image.row.place != router.generation.id().scope.place { return; }
        learned = router.model.for_generation(router.generation.id().staged_at.0);
        &learned
    } else {
        &FlatRouting
    };
    let projection = &target.projection;
    if carries_valid_slices(projection) {
        let derived = projection.derive(&projected, routing);
        for &(from, to) in slices {
            if from >= to { continue; }
            entries.extend(derived.entries.iter().map(|(key, payload, summary)| {
                let mut key = key.clone();
                image.version.encode(&mut key);
                ValidSlice { from, to }.append(&mut key);
                let mut payload = payload.clone();
                payload.extend_from_slice(&image.row.expires.unwrap_or(i64::MAX).to_be_bytes());
                SignedEntry {
                    key, version: image.version, at: stamp.0, time: stamp.1, sign, payload, summary: summary.clone(),
                }
            }));
        }
    } else if whole {
        let (before, after) = match sign {
            Sign::Minus => (Some(&projected as &dyn RowImage), None),
            Sign::Plus => (None, Some(&projected as &dyn RowImage)),
        };
        entries.extend(projection.delta(stamp, before, after, routing));
    }
}

fn carries_valid_slices(projection: &Projection) -> bool {
    matches!(projection.kind, Kind::Text { .. } | Kind::Vector { .. } | Kind::Spatial { .. }) || whole_slices(projection)
}

fn whole_slices(projection: &Projection) -> bool {
    matches!(projection.kind, Kind::Ordered(Ordered::Total { .. } | Ordered::SlicedRows { .. }))
}

/// Apply an event over the same timeline for write, history replay and file repair.
fn derive_event(
    held: &mut Vec<Asserted>, event: &StoredEvent, put: Option<Image>, stamp: Option<(u64, i64)>,
    indexes: &[IndexTarget<'_>], delta: &mut IndexDelta,
) {
    let replaced = if matches!(event.operation, StoredOperation::Erase) { (i64::MIN, i64::MAX) } else { span(&event.valid_time) };
    for mut version in std::mem::take(held) {
        let previous = std::mem::take(&mut version.remaining);
        version.remaining = outside(&previous, replaced);
        if let Some(stamp) = stamp {
            let ended: Vec<_> = previous.iter().map(|&(from, to)| (from.max(replaced.0), to.min(replaced.1)))
                .filter(|(from, to)| from < to).collect();
            if !ended.is_empty() {
                for target in indexes {
                    let entries = delta.entry(target.key.clone()).or_default();
                    if whole_slices(&target.projection) {
                        let replaced_slices: Vec<_> = previous.iter().copied()
                            .filter(|&(from, to)| from < replaced.1 && to > replaced.0).collect();
                        let fragments = outside(&replaced_slices, replaced);
                        signed(target, stamp, &version.image, Sign::Minus, &replaced_slices, true, entries);
                        signed(target, stamp, &version.image, Sign::Plus, &fragments, true, entries);
                    } else {
                        signed(target, stamp, &version.image, Sign::Minus, &ended, version.remaining.is_empty(), entries);
                    }
                }
            }
        }
        if !version.remaining.is_empty() { held.push(version); }
    }
    if let Some(image) = put {
        let remaining = vec![span(&event.valid_time)];
        if let Some(stamp) = stamp {
            for target in indexes {
                signed(target, stamp, &image, Sign::Plus, &remaining, true, delta.entry(target.key.clone()).or_default());
            }
        }
        held.push(Asserted { image, remaining });
    }
}

/// The image of a stored put of `defined`'s table.
fn image(defined: &Defined, event: &StoredEvent, cells: &rtdb_value::ordered::StructFields<Stored>) -> Result<Image> {
    let Some(Stored::Binary(key)) = cells.get(ID) else {
        return Err(Anomaly::from_code(crate::errors::STORED_ROW, format!("A row of {} has no binary _id", defined.def.table)));
    };
    Ok(Image { row: cells::row(defined, key, event.valid_time, cells)?, version: version_of(event) })
}

/// The versions of one row whose entries are asserted at the head of `history` (newest first), as every read takes it:
/// a version hidden by the lineage's erase ledgers is gone and one named exactly is a delete over its own slice, a put
/// before the table's `generation` belongs to an earlier table, and nothing before an erase stays.
fn asserted(
    defined: &Defined, table: &TableRef, generation: u64, history: &[StoredEvent], erasures: &LineageErasures,
) -> Result<Vec<Asserted>> {
    let mut covered: Vec<(i64, i64)> = Vec::new();
    let mut asserted = Vec::new();
    for event in history {
        let slot = erasures.slot(table, event.iid, event.system_from, event.header().ordinal());
        if !matches!(event.operation, StoredOperation::Erase) && slot == Some(Slot::Erased) { continue; }
        let stored = match &event.operation {
            StoredOperation::Put(stored) if generation > 0 && cells::written_position(stored).is_none_or(|at| at < generation) => continue,
            StoredOperation::Put(stored) if slot.is_none() => Some(stored),
            StoredOperation::Put(_) | StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => break,
        };
        let (lo, hi) = span(&event.valid_time);
        if let Some(stored) = stored {
            let remaining = cells::uncovered(&covered, lo, hi);
            if !remaining.is_empty() {
                asserted.push(Asserted { image: image(defined, event, stored)?, remaining });
            }
        }
        cells::cover(&mut covered, lo, hi);
    }
    Ok(asserted)
}

/// The typed definitions at the write's basis, with those the write itself puts or deletes in the registry.
fn definitions(write: &StagedWrite, histories: &dyn RowHistories) -> Result<BTreeMap<TableName, Defined>> {
    let mut definitions = BTreeMap::new();
    let mut named: BTreeMap<Iid, TableName> = BTreeMap::new();
    for events in histories.catalog_rows(&cells::definitions())? {
        if let Some(event) = events.first() && let StoredOperation::Put(stored) = &event.operation {
            let defined = cells::decode_definition(stored)?;
            named.insert(event.iid, defined.def.table.clone());
            definitions.insert(defined.def.table.clone(), defined);
        }
    }
    let Some(batch) = write.tables().get(&cells::definitions()).and_then(|registry| registry.batch()) else { return Ok(definitions) };
    for row in 0..batch.len() {
        let event = batch.view().read_event(row)?;
        match &event.operation {
            StoredOperation::Put(stored) => {
                let defined = cells::decode_definition(stored)?;
                named.insert(event.iid, defined.def.table.clone());
                definitions.insert(defined.def.table.clone(), defined);
            }
            StoredOperation::Delete | StoredOperation::Erase | StoredOperation::Redacted => {
                if let Some(table) = named.remove(&event.iid) { definitions.remove(&table); }
            }
        }
    }
    Ok(definitions)
}

/// The signed entries `write`, committed at position `at`, derives for every index of every typed table it writes,
/// keyed by section under each table's generation (`generation`). Each table's events apply in their order over the
/// versions `histories` holds at the write's basis.
pub fn derive_write(
    write: &StagedWrite, at: u64, generation: impl Fn(&TableRef) -> u64, histories: &dyn RowHistories,
    snapshot: &Snapshot,
) -> Result<IndexDelta> {
    let typed: Vec<&TableRef> = write.tables().keys().filter(|table| TableName::new(&table.schema, &table.table).is_some()).collect();
    if typed.is_empty() { return Ok(IndexDelta::new()); }
    let definitions = definitions(write, histories)?;
    let router_tables = [router_generations_table(), router_models_table()];
    let routers = if snapshot.contains_table(&router_tables[0]) {
        committed_routers(&histories.catalog_rows(&router_tables[0])?, &histories.catalog_rows(&router_tables[1])?, snapshot)?
    } else { Vec::new() };
    let erasures = snapshot.lineage_erasures();
    let time = write.tx_key().system_time.0;
    let mut delta = IndexDelta::new();
    for table in typed {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        let Some(defined) = definitions.get(&name) else { continue };
        let generation = generation(table);
        let mut indexes: Vec<_> = index_targets(defined, generation).collect();
        for router in routers.iter().filter(|router| router.key.generation == generation && router.key.table == *table) {
            indexes.extend(router_target(defined, router)?);
        }
        if indexes.is_empty() { continue; }
        for target in &indexes { delta.entry(target.key.clone()).or_default(); }
        let Some(batch) = write.tables().get(table).and_then(|written| written.batch()) else { continue };
        let mut rows: BTreeMap<Iid, Vec<Asserted>> = BTreeMap::new();
        for row in 0..batch.len() {
            let event = batch.view().read_event(row)?;
            if !rows.contains_key(&event.iid) {
                let history = histories.history(table, event.iid)?;
                rows.insert(event.iid, asserted(defined, table, generation, &history, erasures)?);
            }
            let held = rows.get_mut(&event.iid).unwrap_or_else(|| unreachable!("inserted above"));
            let put = match &event.operation {
                StoredOperation::Put(stored) => Some(image(defined, &event, stored)?),
                _ => None,
            };
            derive_event(held, &event, put, Some((at, time)), &indexes, &mut delta);
        }
    }
    Ok(delta)
}

/// Every event `live` holds, in its batches' order.
pub fn live_events(live: &rtdb_fold_persisted::live::LiveTable) -> Result<Vec<StoredEvent>> {
    let mut events = Vec::new();
    for batch in live.batches() {
        for row in 0..batch.len() {
            events.push(batch.view().read_event(row)?);
        }
    }
    Ok(events)
}

/// The typed definitions the definition registry's `events` hold: the newest event of each registry row, where it is a
/// put.
pub fn registry_definitions(events: Vec<StoredEvent>) -> Result<BTreeMap<TableName, Defined>> {
    let mut newest: BTreeMap<Iid, StoredEvent> = BTreeMap::new();
    for event in events {
        let order = |event: &StoredEvent| (event.system_from, event.header().ordinal());
        if newest.get(&event.iid).is_none_or(|held| order(held) < order(&event)) {
            newest.insert(event.iid, event);
        }
    }
    let mut definitions = BTreeMap::new();
    for event in newest.into_values() {
        if let StoredOperation::Put(stored) = &event.operation {
            let defined = cells::decode_definition(stored)?;
            definitions.insert(defined.def.table.clone(), defined);
        }
    }
    Ok(definitions)
}

/// The entries of one segment's rows alone (`events`, each committed at its own position and system time, applied in
/// commit order), as a filtered fork's birth file holds them: every put asserts its version and every later event of
/// its row retracts what it leaves with no visible valid time.
pub fn derive_rows(defined: &Defined, generation: u64, events: Vec<StoredEvent>) -> Result<BTreeMap<SectionKey, Vec<SignedEntry>>> {
    let indexes: Vec<_> = index_targets(defined, generation).collect();
    derive_events(defined, generation, &indexes, events, |_| true)
}

/// Reconstruct both signs of each retained commit from the same derivation as apply.
/// The caller supplies complete changed-row histories and reports wholesale
/// invalidations before deriving them. Visibility is applied to an entry's
/// source version even when an invisible replacement caused its retraction.
pub fn witness_commits(
    defined: &Defined, generation: u64, events: Vec<StoredEvent>, after: TimedCut,
    valid: super::filter::ValidSelect, access: RowAccess<'_>, label_column: Option<&str>, footprint: &super::witness::DerivedFootprint,
) -> Result<BTreeMap<u64, IndexDelta>> {
    let window = valid.section_window();
    let committed = |event: &StoredEvent| event.system_from > after.system_time;
    if events.iter().filter(|event| committed(event)).any(|event| {
        event.position.is_none_or(|position| u64::try_from(position.transaction.0)
            .map_or(true, |at| at <= after.basis.position()))
    }) {
        return Err(rtdb_keys::tokens::DerivedReadToken::invalid());
    }
    let sections: std::collections::BTreeSet<_> = footprint.sections().collect();
    let indexes: Vec<_> = index_targets(defined, generation).filter(|target| sections.contains(&target.key)).collect();
    let admitted: std::collections::BTreeSet<_> = events.iter().filter_map(|event| {
        let StoredOperation::Put(stored) = &event.operation else { return None };
        access.admits_cell(label_column.and_then(|column| stored.get(column))).then(|| version_of(event))
    }).collect();
    let delta = derive_events(defined, generation, &indexes, events, committed)?;
    let mut commits = BTreeMap::<u64, IndexDelta>::new();
    for target in indexes {
        let sliced = carries_valid_slices(&target.projection);
        for entry in delta.get(&target.key).into_iter().flatten().filter(|entry| admitted.contains(&entry.version)) {
            if sliced && (!ValidSlice::split(&entry.key).is_some_and(|(_, slice)| slice.from < window.to && window.from < slice.to)
                || entry.payload.last_chunk::<8>().is_some_and(|expiry| i64::from_be_bytes(*expiry) <= after.system_time.0))
            {
                continue;
            }
            commits.entry(entry.at).or_default().entry(target.key.clone()).or_default().push(entry.clone());
        }
    }
    Ok(commits)
}

/// One version's contributions absent at its expiry. For a witness, the
/// signed keys and statistics matter and no source identity leaves the judge.
pub fn witness_expiry(defined: &Defined, generation: u64, row: Row, at: u64, time: i64) -> IndexDelta {
    let slice = (row.valid.from, row.valid.to.unwrap_or(i64::MAX));
    let image = Image { row, version: VersionId { iid: [0; 16], system_from: time, ordinal: 0 } };
    index_targets(defined, generation).map(|target| {
        let mut entries = Vec::new();
        signed(&target, (at, time), &image, Sign::Minus, &[slice], true, &mut entries);
        (target.key, entries)
    }).collect()
}

/// The entries the events of one file (`file`) wrote for the index `projection` keyed `key`, given each of their rows'
/// retained history (`histories`, newest first, the file's own events included): every event of a row applies in commit
/// order over the versions before it, and only those the file holds emit their entries, so the file's section is
/// derived again exactly as the writer derived it at apply (round-27 E1 repair, `dev/architecture/index.md`).
fn derive_file(
    defined: &Defined, target: IndexTarget<'_>,
    file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>,
) -> Result<Vec<SignedEntry>> {
    let held: std::collections::BTreeSet<(Iid, i64, u64)> = file.iter()
        .map(|event| (event.iid, event.system_from.0, event.header().ordinal())).collect();
    let events: Vec<StoredEvent> = histories.values().flatten().cloned().collect();
    let key = target.key.clone();
    let mut derived = derive_events(defined, key.generation, &[target], events, |event| {
        held.contains(&(event.iid, event.system_from.0, event.header().ordinal()))
    })?;
    Ok(derived.remove(&key).unwrap_or_default())
}

/// The entries `events` (in any order; applied in commit order per row) derive for `indexes`, emitting those of the
/// events `emit` admits.
fn derive_events(
    defined: &Defined, generation: u64, indexes: &[IndexTarget<'_>], mut events: Vec<StoredEvent>,
    emit: impl Fn(&StoredEvent) -> bool,
) -> Result<BTreeMap<SectionKey, Vec<SignedEntry>>> {
    events.sort_by_key(|event| (event.system_from, event.header().ordinal()));
    let mut delta: BTreeMap<SectionKey, Vec<SignedEntry>> = indexes.iter().map(|target| (target.key.clone(), Vec::new())).collect();
    if indexes.is_empty() { return Ok(delta); }
    let mut rows: BTreeMap<Iid, Vec<Asserted>> = BTreeMap::new();
    for event in events {
        let at = event.position.map_or(0, |position| u64::try_from(position.transaction.0).unwrap_or(0));
        let time = event.system_from.0;
        let held = rows.entry(event.iid).or_default();
        let put = match &event.operation {
            StoredOperation::Put(stored) if generation == 0 || cells::written_position(stored).is_some_and(|written| written >= generation) => {
                Some(image(defined, &event, stored)?)
            }
            _ => None,
        };
        derive_event(held, &event, put, emit(&event).then_some((at, time)), indexes, &mut delta);
    }
    Ok(delta)
}

/// The typed store's [`SectionDerivation`] over the tables `definitions` defines at the read: what derives a file's
/// section of one of their indexes again where its stored one is missing or damaged, or where a staged
/// generation has none yet.
pub struct TypedDerivation {
    pub definitions: BTreeMap<TableName, Defined>,
}

impl SectionDerivation for TypedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let name = TableName::new(&key.table.schema, &key.table.table).ok_or_else(missing)?;
        let defined = self.definitions.get(&name).ok_or_else(missing)?;
        let target = index_targets(defined, key.generation).find(|held| held.key == *key).ok_or_else(missing)?;
        derive_file(defined, target, file, histories).map(Section::new)
    }
}

/// The generation models are held with the definition at the cut for repair and backfill.
pub struct RoutedDerivation {
    pub base: TypedDerivation,
    pub routers: Vec<CommittedRouter>,
}

impl SectionDerivation for RoutedDerivation {
    fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>) -> Result<Section> {
        let Some(router) = self.routers.iter().find(|router| router.key == *key) else {
            return self.base.derive(key, file, histories);
        };
        let missing = || rtdb_fold_persisted::index::section_missing(&key.table);
        let name = TableName::new(&key.table.schema, &key.table.table).ok_or_else(missing)?;
        let defined = self.base.definitions.get(&name).ok_or_else(missing)?;
        let target = router_target(defined, router)?.ok_or_else(missing)?;
        derive_file(defined, target, file, histories).map(Section::new)
    }
}

/// The bytes one read of the definition registry may hold.
const REGISTRY_READ_BYTES: u64 = 64 << 20;

/// The typed store's [`Projections`]: at a head, the definitions the registry holds, and the key of every index they
/// maintain under each table's generation there.
pub struct TypedProjections;

#[async_trait::async_trait]
impl Projections for TypedProjections {
    async fn maintained(&self, head: &HeadState, storage: &Arc<BufferPool>) -> Result<Maintained> {
        use crate::transact::db_writer::whole_table;
        let router_tables = [router_generations_table(), router_models_table()];
        let mut keys = std::collections::BTreeSet::from([whole_table(&cells::definitions())]);
        let routed = head.snapshot().contains_table(&router_tables[0]);
        if routed { keys.extend(router_tables.iter().map(whole_table)); }
        let reads = rtdb_fold_persisted::persisted::read_with_limit(head, storage, &keys, head.cut(), REGISTRY_READ_BYTES).await?;
        let definitions = registry_definitions(reads.catalog_rows(&cells::definitions())?.into_iter().flatten().collect())?;
        let routers = if routed {
            committed_routers(&reads.catalog_rows(&router_tables[0])?, &reads.catalog_rows(&router_tables[1])?, head.snapshot())?
        } else { Vec::new() };
        let time = head.cut().system_time;
        let mut keys: Vec<_> = definitions.values().flat_map(|defined| {
            let table = defined.def.table.table_ref();
            let generation = head.meta.definition_at(&table, time).map_or(0, |definition| definition.generation);
            maintained_keys(defined, generation).map(|(.., key)| key).collect::<Vec<_>>()
        }).collect();
        for router in &routers {
            let scope = &router.generation.id().scope;
            let Some(name) = TableName::new(&scope.table.schema, &scope.table.table) else { continue };
            let Some(defined) = definitions.get(&name) else { continue };
            if head.meta.definition_at(&scope.table, time).is_some_and(|definition| definition.generation == scope.table_generation)
                && router_target(defined, router)?.is_some()
            {
                keys.push(router.key.clone());
            }
        }
        Ok(Maintained { keys, derivation: Box::new(RoutedDerivation { base: TypedDerivation { definitions }, routers }) })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::index::section::{EraseMask, IndexRead, Section};
    use rtdb_value::{position::TxId, time::EventPosition, timestamp::Timestamp};

    use super::*;
    use crate::typed::{index::ordered_prefix, model::{ColumnDef, ColumnType, IndexDef, ValidTime, Value}};

    fn parts() -> Defined {
        Defined::fresh(TableDef {
            table: TableName::new("app", "parts").unwrap(),
            columns: vec![ColumnDef { name: "part".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "by_part".to_owned(), kind: IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
            valid_time: false,
            expires: false,
        })
    }

    fn row(id: &[u8], part: &[u8]) -> Row {
        Row {
            id: id.to_vec(), place: b"home".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: [("part".to_owned(), Value::Binary(part.to_vec()))].into(),
        }
    }

    fn event(iid: u8, at: i64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }), origin: None, entity_key: None,
            iid: Iid([iid; 16]), system_from: Timestamp(at * 10), commit_position: 0, valid_time: Interval::ALL, operation,
            recency: None,
        }
    }

    fn put(iid: u8, at: i64, version: &Row) -> StoredEvent {
        let mut stored = cells::cells(version).unwrap();
        stored.insert(ID.to_owned(), Stored::Binary(version.key()));
        event(iid, at, StoredOperation::Put(stored))
    }

    fn hits(sections: &[Section], cut: u64, part: &[u8]) -> Vec<Vec<u8>> {
        let mask = EraseMask::default();
        let range = ordered_prefix(b"home", &[Value::Binary(part.to_vec())]).unwrap();
        IndexRead::new(sections, cut, &mask).scan(&range).into_iter()
            .map(|entry| entry_row(&entry.key, 1).unwrap()).collect()
    }

    #[test]
    fn a_row_s_versions_assert_their_entries_and_each_retracts_the_one_it_ends() {
        let defined = parts();
        let (first, second) = (row(b"r", b"a"), row(b"r", b"b"));
        let events = vec![put(1, 2, &second), put(1, 1, &first), put(2, 3, &row(b"s", b"a")), event(2, 4, StoredOperation::Delete)];
        let derived = derive_rows(&defined, 0, events).unwrap();
        let (key, entries) = derived.into_iter().next().unwrap();
        assert_eq!(key, section_key(&defined.def, "by_part", 0).unwrap());
        let sections = [Section::new(entries)];
        assert_eq!(hits(&sections, 1, b"a"), [first.key()]);
        assert!(hits(&sections, 2, b"a").is_empty(), "the second version retracts the first's entry");
        assert_eq!(hits(&sections, 2, b"b"), [second.key()]);
        assert_eq!(hits(&sections, 3, b"a"), [row(b"s", b"a").key()]);
        assert!(hits(&sections, 4, b"a").is_empty(), "a delete retracts the entry of the version it ends");
    }

    #[test]
    fn a_file_s_section_derived_again_from_its_rows_and_their_histories_equals_the_one_written_at_apply() {
        let defined = parts();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let (first, second, other) = (row(b"r", b"a"), row(b"r", b"b"), row(b"s", b"a"));
        let older = vec![put(1, 1, &first), put(2, 3, &other)];
        let newer = vec![put(1, 2, &second), event(2, 4, StoredOperation::Delete)];
        let written = derive_rows(&defined, 0, [older.clone(), newer.clone()].concat()).unwrap().remove(&key).unwrap();
        let mut histories: BTreeMap<Iid, Vec<StoredEvent>> = BTreeMap::new();
        for event in [older.clone(), newer.clone()].concat() { histories.entry(event.iid).or_default().insert(0, event); }
        let derivation = TypedDerivation { definitions: BTreeMap::from([(defined.def.table.clone(), defined.clone())]) };
        let parts = [derivation.derive(&key, &older, &histories).unwrap(), derivation.derive(&key, &newer, &histories).unwrap()];
        assert_eq!(Section::new(parts.iter().flat_map(|part| part.entries().to_vec()).collect()), Section::new(written.clone()));
        assert!(parts[1].entries().iter().any(|entry| entry.sign == rtdb_fold_core::index::section::Sign::Minus),
            "the newer file retracts the versions its events end, though they lie in the older file");
        for cut in 1..=4 {
            assert_eq!(hits(&parts, cut, b"a"), hits(&[Section::new(written.clone())], cut, b"a"));
        }
        let unknown = SectionKey { identity: [9; 32], ..key };
        assert!(derivation.derive(&unknown, &older, &histories).is_err(), "a key naming no index of the table derives nothing");
    }

    #[test]
    fn the_ordered_and_text_projections_are_maintained_with_distinct_keys() {
        let mut defined = parts();
        defined.def.indexes.push(IndexDef {
            name: "by_text".to_owned(),
            kind: IndexKind::Text { column: "part".to_owned(), analyzer: Default::default(), filter_fields: Vec::new() },
        });
        assert_eq!(section_keys(&defined.def, 7).map(|(name, ..)| name).collect::<Vec<_>>(), ["by_part", "by_text"]);
        assert_ne!(section_key(&defined.def, "by_text", 7), section_key(&defined.def, "by_part", 7));
        assert_eq!(section_key(&defined.def, "by_part", 7).unwrap().generation, 7);
    }

    #[test]
    fn total_retractions_preserve_the_valid_fragments_and_respect_expiry_and_erase() {
        use crate::typed::{filter::ValidSelect, query::Answer, total};

        let mut defined = parts();
        defined.def.valid_time = true;
        defined.def.expires = true;
        defined.def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Total { group_by: vec!["part".into()], sums: vec!["amount".into()] };
        let mut original = row(b"a", b"one");
        original.columns.insert("amount".into(), Value::Int64(7));
        let mut overwrite = original.clone();
        overwrite.columns.insert("amount".into(), Value::Int64(11));
        overwrite.expires = Some(25);
        let mut before = put(1, 1, &original);
        before.valid_time = Interval::from_micros(0, 30).unwrap();
        let mut after = put(1, 2, &overwrite);
        after.valid_time = Interval::from_micros(10, 20).unwrap();
        let erased = EraseMask::new([version_of(&before)]);
        let mask = EraseMask::default();
        let entries = derive_rows(&defined, 0, vec![before, after]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let ranges = [ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()];
        let total = |cut, valid, now, mask| total::answer::<()>(&IndexRead::new(&sections, cut, mask), &ranges, valid, now, 1).unwrap();
        assert_eq!(total(1, ValidSelect::All, 10, &mask), Answer::Total { count: 1, sums: vec![7] });
        assert_eq!(total(2, ValidSelect::All, 20, &mask), Answer::Total { count: 3, sums: vec![25] });
        assert_eq!(total(2, ValidSelect::At(15), 20, &mask), Answer::Total { count: 1, sums: vec![11] });
        assert_eq!(total(2, ValidSelect::All, 25, &mask), Answer::Total { count: 2, sums: vec![14] });
        assert_eq!(total(2, ValidSelect::All, 20, &erased), Answer::Total { count: 1, sums: vec![11] });
    }

    #[test]
    fn text_retractions_respect_valid_slices_expiry_and_erase_masks() {
        use crate::typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::{Document, TextRead}};

        let mut defined = parts();
        let analyzer = TextAnalyzer::try_from("english_stop".to_owned()).unwrap();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() };
        defined.def.valid_time = true;
        defined.def.expires = true;
        let mut original = row(b"a", b"");
        original.columns.insert("part".to_owned(), Value::Utf8("The foxes run".to_owned()));
        let mut update = original.clone();
        update.columns.insert("part".to_owned(), Value::Utf8("Owls wait".to_owned()));
        update.expires = Some(25);
        let older = put(1, 1, &original);
        let mut newer = put(1, 2, &update);
        newer.valid_time = Interval::from_micros(10, 20).unwrap();
        let entries = derive_rows(&defined, 0, vec![newer, older.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let places = [b"home".to_vec()].into();
        let staged = Staged::default();
        let hits = |cut, valid, now, query, mask: &EraseMask| {
            let text = TextRead::new(analyzer, query, &ValidSelect::At(valid), now).unwrap();
            text.rank(&[(&text.ranges(&places), IndexRead::new(&sections, cut, mask))], &staged, staged.additions(now), "part").unwrap().hits
        };
        let unmasked = EraseMask::default();
        assert!(matches!(hits(1, 15, 20, "FOX", &unmasked)[0].document, Document::Stored { version, partition: 0 } if version == version_of(&older)));
        assert!(hits(2, 15, 20, "fox", &unmasked).is_empty());
        assert_eq!(hits(2, 5, 20, "fox", &unmasked).len(), 1);
        assert_eq!(hits(2, 15, 24, "owl", &unmasked).len(), 1);
        assert!(hits(2, 15, 25, "owl", &unmasked).is_empty());
        assert!(hits(2, 5, 25, "fox", &EraseMask::new([version_of(&older)])).is_empty());
    }

    #[test]
    fn text_combines_partition_statistics_before_ranking_any_postings() {
        use crate::typed::{filter::{Column, Compare, Filter, ValidSelect}, model::TextAnalyzer, query::Staged, text::{Document, TextRead}};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        let fields = vec!["part".to_owned()];
        let uncovered = IndexDef {
            name: "by_part".to_owned(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: Vec::new() },
        };
        let covered = IndexDef {
            name: uncovered.name.clone(), kind: IndexKind::Text { column: "part".to_owned(), analyzer, filter_fields: fields.clone() },
        };
        assert_ne!(projection(&defined.def, &uncovered, &[]).unwrap().identity(), projection(&defined.def, &covered, &[]).unwrap().identity());
        defined.def.indexes[0] = covered;
        let doc = |iid, id: &[u8], place: &[u8], text: &str| {
            let mut document = row(id, b"");
            document.place = place.to_vec();
            document.columns.insert("part".to_owned(), Value::Utf8(text.to_owned()));
            put(iid, 1, &document)
        };
        let left = doc(1, b"a", b"left", "fox");
        let right = doc(2, b"b", b"right", "fox owl");
        let corpus = doc(3, b"c", b"right", "owl owl owl");
        let derive = |events| {
            let entries = derive_rows(&defined, 0, events).unwrap().into_values().next().unwrap();
            Section::new(entries)
        };
        let left_sections = [derive(vec![left.clone()])];
        let right_sections = [derive(vec![right.clone(), corpus.clone(), event(3, 2, StoredOperation::Delete)])];
        let joined = [left_sections[0].clone(), right_sections[0].clone()];
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let left_places = [b"left".to_vec()].into();
        let right_places = [b"right".to_vec()].into();
        let both_places = [b"left".to_vec(), b"right".to_vec()].into();
        let both_ranges = text.ranges(&both_places);
        let staged = Staged::default();
        let mask = EraseMask::default();
        for cut in [1, 2] {
            use crate::typed::ranked_sections::RankedSectionsAtPlace;

            let left_source = RankedSectionsAtPlace { place: b"left", sections: IndexRead::new(&left_sections, cut, &mask) };
            let right_source = RankedSectionsAtPlace { place: b"right", sections: IndexRead::new(&right_sections, cut, &mask) };
            let left_statistics = text.statistics(&left_source, &staged);
            let right_statistics = text.statistics(&right_source, &staged);
            assert_eq!(left_statistics.documents, 1);
            assert_eq!(right_statistics.documents, if cut == 1 { 2 } else { 1 });
            assert_eq!(right_statistics.frequencies, [1]);
            let statistics = text.combine_statistics([left_statistics, right_statistics], staged.additions(10), "part");
            let mut scored = text.score(&left_source, &statistics, &staged, 0).unwrap();
            scored.extend(text.score(&right_source, &statistics, &staged, 1).unwrap());
            let hits = text.finish(statistics, scored).hits;
            let single = text.rank(&[(&both_ranges, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10), "part").unwrap().hits;
            assert!(matches!(hits[0].document, Document::Stored { version, partition: 0 } if version == version_of(&left)));
            assert!(matches!(hits[1].document, Document::Stored { version, partition: 1 } if version == version_of(&right)));
            assert_eq!(hits.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>(),
                single.iter().map(|hit| (&hit.id, &hit.place, hit.score)).collect::<Vec<_>>());
            let (n, avg) = if cut == 1 { (3.0_f64, 2.0) } else { (2.0, 1.5) };
            let expected = (1.0 + (n - 2.0 + 0.5) / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / avg));
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
            let filter = Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Utf8("fox".into()) };
            let filtered = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap().with_filter(&fields, Some(&filter))
                .rank(&[(&both_ranges, IndexRead::new(&joined, cut, &mask))], &staged, staged.additions(10), "part").unwrap().hits;
            assert_eq!(filtered.len(), 1);
            assert!(matches!(filtered[0].document, Document::Stored { version, .. } if version == version_of(&left)));
            assert_eq!(filtered[0].score, hits[0].score);
        }
        let admitted = [version_of(&right)].into();
        for valid in [ValidSelect::All, ValidSelect::At(0)] {
            let text = TextRead::new(analyzer, "fox", &valid, 10).unwrap();
            let hits = text.rank(&[
                (&text.ranges(&left_places), IndexRead::new(&left_sections, 1, &mask)),
                (&text.ranges(&right_places), IndexRead::new(&right_sections, 1, &mask).with_admitted_versions(Some(&admitted))),
            ], &staged, staged.additions(10), "part").unwrap().hits;
            let expected = (1.0_f64 + 0.5 / 2.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 1.5));
            assert_eq!(hits.len(), 2);
            assert!((hits[0].score.0 - expected).abs() < 1e-12);
        }
    }

    #[test]
    fn learned_router_sections_share_signed_replay_and_repair_at_one_place() {
        use rtdb_fold_core::index::{generation::{RouterGeneration, RouterScope, router_section_identity}, router::RouterModel};
        use rtdb_value::coord::Version;
        use crate::typed::model::F32;

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None };
        let projection = section_key(&defined.def, "by_part", 0).unwrap();
        let scope = RouterScope {
            table: projection.table.clone(), projection: projection.identity, table_generation: 0, place: b"home".to_vec(),
        };
        let training: Vec<_> = (0..512).map(|row| [1.0, row as f32 - 256.0]).collect();
        let model = RouterModel::train(2, &training.iter().map(|point| point.as_slice()).collect::<Vec<_>>()).unwrap().unwrap();
        let key = SectionKey { identity: router_section_identity(Iid([4; 16])), ..projection };
        let router = CommittedRouter { generation: RouterGeneration::staged(scope, Version(8)), model, key: key.clone() };
        let vector = |id, place: &[u8], side| {
            let mut row = row(id, b"");
            row.place = place.to_vec();
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(side)]));
            row
        };
        let old = put(1, 1, &vector(b"a", b"home", -40.0));
        let new = put(1, 2, &vector(b"a", b"home", 40.0));
        let elsewhere = put(2, 1, &vector(b"b", b"annex", 50.0));
        let target = router_target(&defined, &router).unwrap().unwrap();
        let events = vec![new.clone(), old.clone(), elsewhere.clone()];
        let signed = derive_events(&defined, 0, &[target], events.clone(), |_| true).unwrap();
        assert_eq!(signed[&key].len(), 3);
        assert!(signed[&key].iter().any(|entry| entry.version == version_of(&old) && entry.sign == Sign::Minus));
        assert!(signed[&key].iter().all(|entry| entry.key.starts_with(&rtdb_fold_core::index::projection::vector_generation_prefix(b"home", 8))));
        let histories = BTreeMap::from([(old.iid, vec![new, old]), (elsewhere.iid, vec![elsewhere])]);
        let derivation = RoutedDerivation { base: TypedDerivation { definitions: BTreeMap::from([(defined.def.table.clone(), defined)]) }, routers: vec![router] };
        assert_eq!(derivation.derive(&key, &events, &histories).unwrap(), Section::new(signed[&key].clone()));
    }

    #[test]
    fn vector_entries_apply_the_covered_filter_at_each_cut_before_hydration() {
        use crate::typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::F32, query::{Projection, Query, Shape, Staged}};

        let mut defined = parts();
        defined.def.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
        defined.def.indexes[0].kind = IndexKind::Vector { column: "v".into(), filter_fields: vec!["part".into()], recall: None, model: None };
        let row_with_vector = |id, part| {
            let mut row = row(id, part);
            row.columns.insert("v".into(), Value::Vector(vec![F32(1.0), F32(0.0)]));
            row
        };
        let first = put(1, 1, &row_with_vector(b"first", b"match"));
        let moved = put(1, 2, &row_with_vector(b"first", b"other"));
        let second = put(2, 1, &row_with_vector(b"second", b"match"));
        let entries = derive_rows(&defined, 0, vec![first.clone(), moved, second.clone()]).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let query = Query {
            predicate: Predicate {
                table: defined.def.table.clone(), places: [b"home".to_vec()].into(),
                families: Default::default(), valid: ValidSelect::All,
                filter: Some(Filter::Compare { column: Column::Field("part".into()), op: Compare::Eq, value: Value::Binary(b"match".to_vec()) }),
            },
            shape: Shape::Vector { index: "by_part".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 0, after: None },
            staged: Staged::default(),
            section_after: None,
        };
        let cut = rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let (plan, _) = query.vector_rank::<()>(&defined.def, cut, [0; 32]).unwrap();
        let versions = |at, mask: &EraseMask| {
            let source = crate::typed::ranked_sections::RankedSectionsAtPlace { place: b"home", sections: IndexRead::new(&sections, at, mask) };
            let statistics = plan.statistics(&source).unwrap();
            let versions = plan.score(&source).map(|entry| entry.unwrap().version).collect::<Vec<_>>();
            assert_eq!(statistics.covered_candidates, versions.len());
            versions
        };
        let mut mask = EraseMask::default();
        assert_eq!(versions(1, &mask), [version_of(&first), version_of(&second)]);
        assert_eq!(versions(2, &mask), [version_of(&second)]);
        mask.extend([version_of(&second)]);
        assert!(versions(2, &mask).is_empty());
    }

    #[test]
    fn a_staged_vector_keeps_its_identity_and_backfilled_entries_at_activation() {
        use crate::typed::model::{F32, StagedIndex};

        let mut staged = parts();
        staged.def.indexes.clear();
        let index = IndexDef {
            name: "by_embedding".into(),
            kind: IndexKind::Vector { column: "embedding".into(), filter_fields: Vec::new(), recall: None, model: None },
        };
        let column = ColumnDef {
            name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false,
            backfill: Some(Value::Vector(vec![F32(1.0), F32(0.0)])),
        };
        staged.staged.push(StagedIndex { index: index.clone(), added_columns: vec![column.clone()] });
        let mut active = staged.clone();
        active.staged.clear();
        active.added.insert(column.name.clone(), 2);
        active.def.columns.push(column);
        active.def.indexes.push(index.clone());
        let before = put(1, 1, &row(b"old", b"part"));
        let staged_entries = derive_rows(&staged, 0, vec![before.clone()]).unwrap();
        assert_eq!(staged_entries.values().flatten().count(), 1);
        assert_eq!(staged_entries, derive_rows(&active, 0, vec![before]).unwrap());
        let identity = projection(&active.def, &index, &[]).unwrap().identity();

        let mut recall_changed = index.clone();
        if let IndexKind::Vector { recall, .. } = &mut recall_changed.kind { *recall = Some(F64(0.8)); }
        assert_eq!(projection(&active.def, &recall_changed, &[]).unwrap().identity(), identity);
        let mut model_changed = index.clone();
        if let IndexKind::Vector { model, .. } = &mut model_changed.kind { *model = Some("embedding/v2".into()); }
        assert_ne!(projection(&active.def, &model_changed, &[]).unwrap().identity(), identity);
        let embedding = active.def.columns.last_mut().unwrap();
        embedding.ty = ColumnType::Vector { dims: 3 };
        assert_ne!(projection(&active.def, &index, &[]).unwrap().identity(), identity);
    }

    #[test]
    fn text_statistics_include_staged_nonhits_and_exclude_retractions_and_other_places() {
        use crate::typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::TextRead};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let document = |id: &[u8], place: &[u8], text: &str| {
            let mut row = row(id, b"");
            row.place = place.to_vec();
            row.columns.insert("part".into(), Value::Utf8(text.into()));
            row
        };
        let events = vec![
            put(1, 1, &document(b"a", b"home", "fox")),
            put(2, 1, &document(b"b", b"home", "fox fox")),
            put(3, 1, &document(b"c", b"outside", "fox")),
        ];
        let entries = derive_rows(&defined, 0, events).unwrap().into_values().next().unwrap();
        let sections = [Section::new(entries)];
        let mask = EraseMask::default();
        let added = document(b"d", b"annex", "owl owl owl");
        let staged = Staged::new(vec![added.clone()], vec![(b"home".to_vec(), b"b".to_vec())]).unwrap();
        let text = TextRead::new(analyzer, "fox", &ValidSelect::All, 10).unwrap();
        let home = [b"home".to_vec()].into();
        let annex = [b"annex".to_vec()].into();
        let hits = text.rank(&[
            (&text.ranges(&home), IndexRead::new(&sections, 1, &mask)),
            (&text.ranges(&annex), IndexRead::new(&sections, 1, &mask)),
        ], &staged, staged.additions(10), "part").unwrap().hits;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].id.as_slice(), b"a");
        let score = 2.0_f64.ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 2.0));
        assert!((hits[0].score.0 - score).abs() < 1e-12);

        let committed = derive_rows(&defined, 0, vec![put(1, 1, &document(b"a", b"home", "fox")), put(4, 1, &added)])
            .unwrap().into_values().next().unwrap();
        let committed = [Section::new(committed)];
        let no_edits = Staged::default();
        let materialized = text.rank(&[
            (&text.ranges(&home), IndexRead::new(&committed, 1, &mask)),
            (&text.ranges(&annex), IndexRead::new(&committed, 1, &mask)),
        ], &no_edits, no_edits.additions(10), "part").unwrap().hits;
        assert_eq!(hits.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>(),
            materialized.iter().map(|hit| (&hit.id, hit.score)).collect::<Vec<_>>());
    }

    #[test]
    fn an_empty_text_result_witnesses_later_exact_and_previously_unseen_pattern_terms() {
        use crate::typed::{filter::ValidSelect, model::TextAnalyzer, query::Staged, text::TextRead};
        use rtdb_fold_core::index::witness::{Effect, Use};

        let mut defined = parts();
        let analyzer = TextAnalyzer::default();
        defined.def.columns[0].ty = ColumnType::Utf8;
        defined.def.indexes[0].kind = IndexKind::Text { column: "part".into(), analyzer, filter_fields: Vec::new() };
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let places = [b"home".to_vec()].into();
        let edits = Staged::default();
        let mask = EraseMask::default();
        for (query, token) in [("fox", "fox"), ("fo*", "foxes"), ("boar~1", "boat"), ("NOT blocked", "")] {
            let probe = TextRead::new(analyzer, query, &ValidSelect::All, 10).unwrap();
            let ranges = probe.ranges(&places);
            let ranked = probe.rank(&[(&ranges, IndexRead::new(&[], 1, &mask))], &edits, edits.additions(10), "part").unwrap();
            assert!(ranked.hits.is_empty());
            let footprint = ranked.footprint(std::iter::once((&key, ranges)), 0);

            let mut added = row(b"a", b"");
            added.columns.insert("part".into(), Value::Utf8(token.into()));
            let writes = derive_rows(&defined, 0, vec![put(1, 2, &added)]).unwrap();
            for use_as in [Use::Live, Use::Unchanged] {
                assert_eq!(
                    footprint.matcher(use_as).commit(&writes, false, |_| true, |_| true),
                    Effect::Recheck,
                    "{query} should depend on {token:?}",
                );
            }
        }
    }

    #[test]
    fn ordered_witnesses_match_committed_valid_slices_at_the_selected_instant() {
        use crate::typed::{filter::ValidSelect, witness::DerivedFootprint};
        use rtdb_fold_core::index::witness::{Effect, Use};

        let mut defined = parts();
        defined.def.valid_time = true;
        let row = row(b"a", b"one");
        let mut outside = put(1, 2, &row);
        outside.valid_time = Interval::from_micros(20, 30).unwrap();
        let mut inside = put(1, 3, &row);
        inside.valid_time = Interval::from_micros(0, 10).unwrap();
        let key = section_key(&defined.def, "by_part", 0).unwrap();
        let footprint = DerivedFootprint::ranges(key, vec![ordered_prefix(b"home", &[Value::Binary(b"one".to_vec())]).unwrap()]);
        let at = TimedCut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let writes = witness_commits(
            &defined, 0, vec![outside, inside], at, ValidSelect::At(5), RowAccess::All, None, &footprint,
        ).unwrap();
        assert_eq!(writes.keys().copied().collect::<Vec<_>>(), [3]);
        for use_as in [Use::Live, Use::Unchanged] {
            assert_eq!(footprint.matcher(use_as).commit(&writes[&3], false, |_| true, |_| true), Effect::Recheck);
        }
    }

    #[test]
    fn the_registry_s_newest_put_of_each_row_is_its_definition() {
        let defined = parts();
        let stored = cells::encode_definition(&defined).unwrap();
        let mut registry_row = rtdb_value::ordered::StructFields::new();
        registry_row.insert(cells::DEFINITION_CELL.to_owned(), stored);
        let events = vec![event(9, 1, StoredOperation::Put(registry_row)), event(8, 1, StoredOperation::Delete)];
        let definitions = registry_definitions(events).unwrap();
        assert_eq!(definitions.get(&defined.def.table), Some(&defined));
        assert_eq!(definitions.len(), 1);
    }
}
