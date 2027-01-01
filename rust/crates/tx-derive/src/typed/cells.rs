//! How a typed row is stored: an ordinary row of its table, whose binary entity id is the row's `_id`, with the cells
//! `_key_prefix` (Binary), `_units` (a list of Binary) and `_expires` (a UTC microsecond timestamp, only when set) beside one
//! cell per non-null declared column.
//! A null declared column is no cell.
//! Reading a stored row back is directed by the table's definition, so a `Binary` cell of an `Id` column reads as an id.
//! A version written before the define that added a column reads that column's backfill; every other version reads
//! exactly the cells it was put with, an absent cell as null.
//!
//! Definitions are rows of the registry table [`definitions`], keyed by `schema.name`, whose `def` cell holds a versioned typed definition.
//! A declared table name never starts with `_`, so the registry cannot collide with a typed table.

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::live::{CompactBinaryList, CompactCellRef, IndexBatch};
use rtdb_columnar::{FundedColumn, copy_funded_column_refs, to_field};
use rtdb_format::event::{EventRef, StoredEvent, StoredOperation};
use rtdb_schema_vocab::SystemColumn;
use rtdb_index::derive::{Edit, Timeline};
use rtdb_storage_encoding::coord::Cut as Basis;
use {rtdb_value::{
    error::{Anomaly, Result},
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    list_value::ListValue,
    ordered::StructFields,
    value::Value as Stored,
}};

use rtdb_schema::model::{
    ColumnDef, ColumnType, Defined, EXPIRES, F32, F64, FieldType, KEY_PREFIX, PrimaryKey, Row, TableDef, TableName, UNITS, ValidTime, Value,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cells_step;
mod columnar;
mod common;

pub use columnar::{event_binary, event_expiry, event_scope_label, event_written_basis};
pub use columnar::{event_units, event_written_position};

use cells_step::ColumnSource;
use common::{decimal_value, invalid, type_mismatch};

pub use rtdb_fold_persisted::typed_cell::stored;
use rtdb_fold_persisted::typed_cell::{LATITUDE, LONGITUDE, end_of, micros, timestamp};
pub use rtdb_fold_persisted::typed_definition::{DEFINITION_CELL, decode_definition, decode_definition_bytes, decode_definition_bytes_shared, decode_definition_shared, definition_id, definitions, encode_definition};

/// The immutable registry address for a lookup.
/// Writes that own their table use [`definitions`].
pub fn definitions_table_ref() -> &'static rtdb_storage_encoding::id::TableRef {
    static TABLE: std::sync::LazyLock<rtdb_storage_encoding::id::TableRef> = std::sync::LazyLock::new(definitions);
    &TABLE
}

pub fn expiry(cells: &StructFields<Stored>) -> Result<Option<i64>> {
    end_of(cells).map_err(|_| invalid("A stored expiry is not a timestamp"))
}

/// The value of a stored cell of type `ty`.
pub fn value(ty: &ColumnType, cell: &Stored) -> Result<Value> {
    match (ty, cell) {
        (_, Stored::Null | Stored::Undefined) => Ok(Value::Null),
        (ColumnType::Decimal { .. }, cell) => decimal_cell(ty, cell),
        (ColumnType::Vector { .. } | ColumnType::Point | ColumnType::List(_) | ColumnType::Struct(_), cell) => nested_value(ty, cell),
        (_, Stored::Binary(bytes)) => bytes_value(ty, bytes),
        (_, cell) => scalar_value(ty, cell),
    }
}

fn float(cell: &Stored) -> Option<f64> {
    match cell {
        Stored::F64(value) => Some(*value),
        Stored::F32(value) => Some(f64::from(*value)),
        _ => None,
    }
}

fn scalar_value(ty: &ColumnType, cell: &Stored) -> Result<Value> {
    let mismatch = || type_mismatch(ty);
    Ok(match (ty, cell) {
        (ColumnType::Bool, Stored::Bool(value)) => Value::Bool(*value),
        (ColumnType::Int64, Stored::I64(value)) => Value::Int64(*value),
        (ColumnType::Utf8, Stored::Utf8(value)) => Value::Utf8(value.clone()),
        (ColumnType::Float64, cell) => Value::Float64(F64(float(cell).ok_or_else(mismatch)?)),
        (ColumnType::Timestamp, cell) => Value::Timestamp(micros(cell).ok_or_else(mismatch)?),
        _ => return Err(mismatch()),
    })
}

fn bytes_value(ty: &ColumnType, bytes: &[u8]) -> Result<Value> {
    match ty {
        ColumnType::Binary => Ok(Value::Binary(bytes.to_vec())),
        ColumnType::Id => Ok(Value::Id(bytes.to_vec())),
        ColumnType::Geometry => Ok(Value::Geometry(bytes.to_vec())),
        _ => Err(type_mismatch(ty)),
    }
}

fn decimal_cell(ty: &ColumnType, cell: &Stored) -> Result<Value> {
    let Stored::Decimal(decimal) = cell else { return Err(type_mismatch(ty)); };
    if !cells_step::is_whole_decimal(decimal.bit_width, decimal.unscaled.len()) { return Err(type_mismatch(ty)); }
    let unscaled = i128::from_be_bytes(decimal.unscaled.as_slice().try_into().map_err(|_| type_mismatch(ty))?);
    decimal_value(ty, decimal.scale, unscaled)
}

fn nested_value(ty: &ColumnType, cell: &Stored) -> Result<Value> {
    match (ty, cell) {
        (ColumnType::Vector { .. }, Stored::List(values) | Stored::FixedSizeList(values)) => {
            let view = values.view();
            if view.is_float() { return float_vector(ty, view, 0..view.len()); }
            decode_each(values.iter().map(|value| {
                float(value.as_ref()).map(|float| F32(float as f32)).ok_or_else(|| type_mismatch(ty))
            })).map(Value::Vector)
        }
        (ColumnType::Point, Stored::Struct(fields)) => point_value(ty, fields),
        (ColumnType::List(item), Stored::List(values)) => decode_each(values.iter().map(|cell| list_item(item, cell))).map(Value::List),
        (ColumnType::Struct(fields), Stored::Struct(cells)) => struct_value(fields, cells),
        _ => Err(type_mismatch(ty)),
    }
}

fn float_vector(
    ty: &ColumnType, values: rtdb_storage_encoding::list_value::ListView<'_>, range: std::ops::Range<usize>,
) -> Result<Value> {
    decode_each(range.map(|index| {
        values.float_component(index).map(|value| F32(value as f32)).ok_or_else(|| type_mismatch(ty))
    })).map(Value::Vector)
}

/// Keep the length through fallible decoding. A virtual list may fail at the first element.
fn decode_each<T>(mut items: impl ExactSizeIterator<Item = Result<T>>) -> Result<Vec<T>> {
    let len = items.len();
    let Some(first) = items.next() else { return Ok(Vec::new()); };
    let first = first?;
    let mut decoded = Vec::with_capacity(len);
    decoded.push(first);
    for item in items { decoded.push(item?); }
    Ok(decoded)
}

/// A packed scalar list lends its payload through an owned cell. Transfer that allocation to the row.
fn list_item(ty: &ColumnType, cell: Cow<'_, Stored>) -> Result<Value> {
    match (ty, cell) {
        (ColumnType::Utf8, Cow::Owned(Stored::Utf8(s))) => Ok(Value::Utf8(s)),
        (ColumnType::Binary, Cow::Owned(Stored::Binary(bytes))) => Ok(Value::Binary(bytes)),
        (ColumnType::Id, Cow::Owned(Stored::Binary(bytes))) => Ok(Value::Id(bytes)),
        (ColumnType::Geometry, Cow::Owned(Stored::Binary(bytes))) => Ok(Value::Geometry(bytes)),
        (_, cell) => value(ty, cell.as_ref()),
    }
}

fn point_value(ty: &ColumnType, fields: &StructFields<Stored>) -> Result<Value> {
    let coordinate = |name: &str| fields.get(name).and_then(float).map(F64).ok_or_else(|| type_mismatch(ty));
    Ok(Value::Point { lon: coordinate(LONGITUDE)?, lat: coordinate(LATITUDE)? })
}

/// The declared fields that the stored struct holds. One that it does not hold is left out.
fn struct_value(fields: &[FieldType], cells: &StructFields<Stored>) -> Result<Value> {
    let mut decoded = BTreeMap::new();
    for field in fields {
        if let Some(cell) = cells.get(&field.name) {
            decoded.insert(field.name.clone(), value(&field.ty, cell)?);
        }
    }
    Ok(Value::Struct(decoded))
}

/// The cells a typed row is stored with, `_id` excluded: the writer adds it from the entity id.
pub fn cells(row: &Row) -> Result<StructFields<Stored>> {
    // Reserve the writer's _id and written basis alongside the non-null cells.
    let columns = row.columns.values().filter(|value| !value.is_null()).count();
    let width = cells_step::cell_room(columns).saturating_sub(usize::from(row.expires.is_none()));
    let mut cells = StructFields::with_capacity(width.saturating_add(2));
    cells.insert(KEY_PREFIX.to_owned(), Stored::Binary(row.key.prefix.clone()));
    cells.insert(UNITS.to_owned(), Stored::List(ListValue::from_binary_slices(row.units.iter().map(Vec::as_slice))));
    if let Some(expires) = row.expires {
        cells.insert(EXPIRES.to_owned(), timestamp(expires));
    }
    for (name, value) in &row.columns {
        if !value.is_null() {
            cells.insert(name.clone(), stored(value)?);
        }
    }
    Ok(cells)
}

/// The one-row Arrow document of a put's cells: each cell under the type of its own value, in the order of the cells. The
/// author of a record and each node that replays it encode the put with this function, from the cells that the record
/// carries.
pub fn document(cells: &StructFields<Stored>, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    let mut fields = Vec::with_capacity(cells.len());
    let mut columns = Vec::with_capacity(cells.len());
    for (name, cell) in cells {
        let ty = cell.logical_type();
        fields.push(to_field(name, &ty)?);
        columns.push(copy_funded_column_refs(&ty, &[cell], memory)?);
    }
    FundedColumn::from_struct(fields.into(), columns, None, 1)
}

/// The stored valid time of a row: its own in a table with valid time, every valid time otherwise.
pub fn interval(def: &TableDef, valid: ValidTime) -> Result<Interval> {
    match cells_step::own_bounds(def.valid_time(), valid.from, valid.to) {
        Some((from, to)) => Interval::new(Timestamp(from), Timestamp(to)),
        None => Ok(Interval::ALL),
    }
}

/// The log position of the batch that wrote a stored version, from its written-basis cell.
pub fn written_position(cells: &StructFields<Stored>) -> Option<u64> {
    written_basis(cells).map(|basis| basis.position())
}

pub fn written_basis(cells: &StructFields<Stored>) -> Option<Basis> {
    match cells.get(SystemColumn::WrittenBasis.name())? {
        Stored::Binary(bytes) => Basis::from_bytes(bytes).ok(),
        _ => None,
    }
}

pub fn attached_units(cells: &StructFields<Stored>, table: &TableName) -> Result<BTreeSet<Vec<u8>>> {
    match cells.get(UNITS) {
        Some(Stored::List(units)) => {
            let view = units.view();
            unit_set((0..view.len()).map(|index| view.binary(index)
                .ok_or_else(|| invalid(format!("A row of {table} holds a unit that is not binary")))))
        }
        None => Ok(BTreeSet::new()),
        Some(_) => Err(invalid(format!("A row of {table} holds units that are not a list"))),
    }
}

fn unit_set<'a>(units: impl Iterator<Item = Result<&'a [u8]>>) -> Result<BTreeSet<Vec<u8>>> {
    let mut out = BTreeSet::new();
    for unit in units {
        let unit = unit?;
        if !out.contains(unit) { out.insert(unit.to_vec()); }
    }
    Ok(out)
}

/// The ordered, distinct erasure attachments of a retained event.
pub fn event_unit_set(event: &EventRef<'_>, table: &TableName) -> Result<BTreeSet<Vec<u8>>> {
    unit_set(event_units(event, table)?)
}

/// The typed row a stored version holds, read under `defined`, with its valid time from the stored `valid` interval: a
/// column the version predates reads its backfill, and every other column the version's own cell.
pub fn row(defined: &Defined, key: &[u8], valid: Interval, cells: &StructFields<Stored>) -> Result<Row> {
    projected_row(defined, key, valid, cells, None, |_| Ok(()))
}

/// Decode a change scan's retained cells. Apply the same demand to virtual
/// defaults, whose payload was absent from the stored document's charge.
pub fn projected_row(
    defined: &Defined, key: &[u8], valid: Interval, cells: &StructFields<Stored>,
    columns: Option<&BTreeSet<String>>, admit_default: impl FnMut(u64) -> Result<()>,
) -> Result<Row> {
    placed_row(defined, key, valid, None, cells, columns, admit_default)
}

fn placed_row(
    defined: &Defined, key: &[u8], valid: Interval, untold: Option<&BTreeSet<String>>, cells: &StructFields<Stored>,
    columns: Option<&BTreeSet<String>>, admit_default: impl FnMut(u64) -> Result<()>,
) -> Result<Row> {
    let place = || match cells.get(KEY_PREFIX) { Some(Stored::Binary(place)) => Some(place.as_slice()), _ => None };
    read_row(defined, primary_key(defined, key, place, untold)?, valid,
        || attached_units(cells, &defined.def.table),
        || expiry(cells),
        || written_position(cells), columns, admit_default,
        |name, ty| cells.get(name).map_or(Ok(Value::Null), |cell| value(ty, cell)),
    )
}

/// The columns of a version that nobody can tell, where no reader decodes its cells `aside`. A version without the position of its
/// write does not say which columns were added after it, so none of those is told either.
pub fn untold_columns(defined: &Defined, mut aside: BTreeSet<String>) -> BTreeSet<String> {
    if aside.contains(SystemColumn::WrittenBasis.name()) {
        aside.extend(defined.added.keys().cloned());
    }
    aside
}

/// [`row`] of a version that an erase takes, without the columns `untold`. Its key says its place. What an untold column holds
/// here means nothing.
pub fn erased_row(
    defined: &Defined, key: &[u8], valid: Interval, cells: &StructFields<Stored>, untold: &BTreeSet<String>,
) -> Result<Row> {
    placed_row(defined, key, valid, Some(untold), cells, None, |_| Ok(()))
}

fn primary_key<'a>(
    defined: &Defined, key: &[u8], place: impl FnOnce() -> Option<&'a [u8]>, untold: Option<&BTreeSet<String>>,
) -> Result<PrimaryKey> {
    let table = &defined.def.table;
    let parts = rtdb_storage_encoding::row_key::split_key(key);
    let erased = cells_step::takes_key_place(untold.is_some_and(|names| names.contains(KEY_PREFIX)), parts.is_some());
    let (prefix, id) = parts.ok_or_else(|| invalid(format!("A row of {table} has no place in its key")))?;
    if !erased && !cells_step::names_place(place(), &prefix) {
        return Err(invalid(format!("A row of {table} has no place, or another than its key's")));
    }
    Ok(PrimaryKey { prefix, suffix: id.to_vec() })
}

pub fn event_row(defined: &Defined, event: &EventRef<'_>, key: &[u8]) -> Result<Row> {
    read_row(
        defined,
        primary_key(defined, key, || event_binary(event, KEY_PREFIX), None)?,
        event.header().valid_time,
        || event_unit_set(event, &defined.def.table),
        || columnar::event_expiry(event),
        || event_written_position(event), None, |_| Ok(()),
        |name, ty| columnar::event_column_value(event, name, ty),
    )
}

/// Decodes one typed row directly from a compact [`rtdb_fold_persisted::live::IndexBatch`] without materializing Arrow.
pub fn compact_batch_row(
    defined: &Defined,
    batch: &IndexBatch,
    row: usize,
    key: &[u8],
) -> Result<Row> {
    let valid = batch.header(row)?.valid_time;
    compact_batch_row_selected(defined, batch, row, key, valid, None)
}

/// Decodes one typed row (optionally restricted to `selected` column names) directly from a
/// compact [`rtdb_fold_persisted::live::IndexBatch`] using the caller-supplied `valid` interval,
/// without materializing Arrow.
pub fn compact_batch_row_selected(
    defined: &Defined,
    batch: &IndexBatch,
    row: usize,
    key: &[u8],
    valid: Interval,
    selected: Option<&BTreeSet<String>>,
) -> Result<Row> {
    let not_a_list = || invalid(format!("A row of {} holds units that are not a list", defined.def.table));
    read_row(
        defined,
        primary_key(defined, key, || compact_binary(batch, row, KEY_PREFIX), None)?,
        valid,
        || match compact_units(batch, row, not_a_list)? {
            Some(units) => unit_set(units.iter().map(Ok)),
            None => Ok(BTreeSet::new()),
        },
        || compact_expiry(batch, row),
        || compact_written_position(batch, row),
        selected,
        |_| Ok(()),
        |name, ty| compact_value(batch, row, name, ty),
    )
}

/// The bytes of a binary cell of a compact batch, and none where the cell holds anything else.
pub fn compact_binary<'b>(batch: &'b IndexBatch, row: usize, name: &str) -> Option<&'b [u8]> {
    match batch.compact_cell(row, name) {
        Some(CompactCellRef::Binary(bytes)) => Some(bytes),
        _ => None,
    }
}

pub fn compact_written_basis(batch: &IndexBatch, row: usize) -> Option<Basis> {
    let basis = compact_binary(batch, row, SystemColumn::WrittenBasis.name())?;
    Basis::from_bytes(basis).ok()
}

pub(super) fn compact_written_position(batch: &IndexBatch, row: usize) -> Option<u64> {
    compact_written_basis(batch, row).map(|basis| basis.position())
}

/// The units cell of a compact row, none where it has none, and the refusal of `malformed` where it holds no list.
pub(super) fn compact_units<'b>(
    batch: &'b IndexBatch, row: usize, malformed: impl FnOnce() -> Anomaly,
) -> Result<Option<CompactBinaryList<'b>>> {
    match batch.compact_cell(row, UNITS) {
        Some(CompactCellRef::BinaryList(units)) => Ok(Some(units)),
        Some(CompactCellRef::Null) | None => Ok(None),
        Some(_) => Err(malformed()),
    }
}

fn compact_expiry(batch: &IndexBatch, row: usize) -> Result<Option<i64>> {
    match batch.compact_cell(row, EXPIRES) {
        Some(CompactCellRef::Timestamp { value, .. }) => Ok(Some(value)),
        Some(CompactCellRef::Null) | None => Ok(None),
        Some(_) => Err(invalid("A stored expiry cell must be a timestamp")),
    }
}

fn compact_value(batch: &IndexBatch, row: usize, name: &str, ty: &ColumnType) -> Result<Value> {
    match batch.compact_cell(row, name) {
        None | Some(CompactCellRef::Null) => Ok(Value::Null),
        Some(CompactCellRef::Binary(bytes) | CompactCellRef::FixedSizeBinary(bytes)) => bytes_value(ty, bytes),
        Some(CompactCellRef::BinaryList(list)) => binary_list(ty, list.iter()),
        Some(CompactCellRef::BinarySet(_)) => Err(type_mismatch(ty)),
        Some(cell) => compact_scalar(ty, cell),
    }
}

fn binary_list<'a>(ty: &ColumnType, list: impl ExactSizeIterator<Item = &'a [u8]>) -> Result<Value> {
    match ty {
        ColumnType::List(item) => decode_each(list.map(|bytes| bytes_value(item, bytes))).map(Value::List),
        ColumnType::Vector { .. } if cells_step::binary_list_fits_vector(list.len()) => Ok(Value::Vector(Vec::new())),
        _ => Err(type_mismatch(ty)),
    }
}

/// Pairs each scalar column with its one compact cell and refuses every other.
fn compact_scalar(ty: &ColumnType, cell: CompactCellRef<'_>) -> Result<Value> {
    match (ty, cell) {
        (ColumnType::Bool, CompactCellRef::Bool(value)) => Ok(Value::Bool(value)),
        (ColumnType::Int64, CompactCellRef::I64(value)) => Ok(Value::Int64(value)),
        (ColumnType::Float64, CompactCellRef::F64(value)) => Ok(Value::Float64(F64(value))),
        (ColumnType::Timestamp, CompactCellRef::Timestamp { value, .. }) => Ok(Value::Timestamp(value)),
        (ColumnType::Utf8, CompactCellRef::Utf8(value)) => Ok(Value::Utf8(value.to_owned())),
        _ => Err(type_mismatch(ty)),
    }
}

#[allow(clippy::too_many_arguments)]
fn read_row(
    defined: &Defined, key: PrimaryKey, valid: Interval,
    units: impl FnOnce() -> Result<BTreeSet<Vec<u8>>>,
    expires: impl FnOnce() -> Result<Option<i64>>,
    written: impl FnOnce() -> Option<u64>, selected: Option<&BTreeSet<String>>, admit_default: impl FnMut(u64) -> Result<()>,
    value: impl Fn(&str, &ColumnType) -> Result<Value>,
) -> Result<Row> {
    let def = &defined.def;
    let units = units()?;
    let expires = expires()?;
    let valid = match cells_step::shown_bounds(def.valid_time(), valid.lower().0, valid.upper().0) {
        Some((from, end)) => ValidTime::stored(from, end),
        None => ValidTime::ALWAYS,
    };
    let written = if defined.added.is_empty() { None } else { written() };
    let columns = read_columns(defined, written, selected, admit_default, value)?;
    Ok(Row { key, units, valid, expires: cells_step::shown_expiry(def.expires, expires), columns })
}

/// The declared columns that `selected` names, all where it is none. A default costs its demand before it is copied.
fn read_columns(
    defined: &Defined, written: Option<u64>, selected: Option<&BTreeSet<String>>,
    mut admit_default: impl FnMut(u64) -> Result<()>, value: impl Fn(&str, &ColumnType) -> Result<Value>,
) -> Result<BTreeMap<String, Value>> {
    let mut columns = BTreeMap::new();
    for column in &defined.def.columns {
        if !cells_step::is_wanted(selected.map(|names| names.contains(&column.name))) { continue; }
        let Some(cell) = read_column(defined, column, written, &mut admit_default, &value)? else { continue };
        if !cell.is_null() {
            columns.insert(column.name.clone(), cell);
        }
    }
    Ok(columns)
}

fn read_column(
    defined: &Defined, column: &ColumnDef, written: Option<u64>, admit_default: &mut impl FnMut(u64) -> Result<()>,
    value: &impl Fn(&str, &ColumnType) -> Result<Value>,
) -> Result<Option<Value>> {
    let default = column.backfill.as_ref();
    let source = cells_step::column_source(defined.predates(&column.name, written), default.map(|value| value.is_null()));
    match (source, default) {
        (ColumnSource::Stored, _) => value(&column.name, &column.ty).map(Some),
        (ColumnSource::Default, Some(default)) => {
            admit_default(rtdb_budget::row_bytes::checked_field_bytes(&column.name, default)?)?;
            Ok(Some(default.clone()))
        }
        (ColumnSource::Default | ColumnSource::Absent, _) => Ok(None),
    }
}

/// The stored typed row encoding's payload-free kept groups (SHARD-v2 R44): the version is read as a typed row under its
/// definition, and only the fields a grouped kept total's admission leaves uncovered reach its group
/// ([`rtdb_typed_index::index_projection::kept_group`]). What an inherited mask's evidence carries of a grouped total.
pub struct StoredGroups;

impl rtdb_fold_persisted::head::StoredKeptGroups for StoredGroups {
    fn group(
        &self, defined: &Defined, projection: &rtdb_index::projection::Projection, added: &[rtdb_schema::model::ColumnDef],
        key: &[u8], valid: Interval, version: rtdb_index::projection::VersionId, cells: &StructFields<Stored>,
    ) -> Result<Option<rtdb_index::kept_total::KeptGroup>> {
        use rtdb_index::derive::ProjectableImage;
        let image = rtdb_typed_index::index_projection::Image { row: row(defined, key, valid, cells)?, version };
        rtdb_typed_index::index_projection::kept_group(defined, projection, &image.project(added))
    }
}

/// The versions of one row visible at the head of system time, newest first: each version's valid interval less what
/// newer versions cover, a delete covering without showing, and nothing before the newest erase. A table without valid time
/// shows its newest version alone, and no row where that is a delete.
pub fn visible_rows<'e>(defined: &Defined, id: &[u8], mut events: impl Iterator<Item = &'e StoredEvent>) -> Result<Vec<Row>> {
    if defined.def.valid_time() {
        return Ok(visible_versions(defined, id, events, |_| true)?.into_iter().map(|(_, row)| row).collect());
    }
    let Some(event) = events.next() else { return Ok(Vec::new()); };
    let newest = newest_visible(event, |_| true, |_, valid, stored| row(defined, id, valid, stored))?;
    Ok(newest.map(|(_, row)| row).into_iter().collect())
}

/// Visible slices and the versions that supplied them, omitting puts outside the caller's admission.
pub fn visible_versions<'e>(
    defined: &Defined, id: &[u8], events: impl Iterator<Item = &'e StoredEvent>,
    admits: impl Fn(&StructFields<Stored>) -> bool,
) -> Result<Vec<(&'e StoredEvent, Row)>> {
    visible_versions_as(defined, events, admits, |_, valid, stored| row(defined, id, valid, stored))
}

/// The row that a table without valid time shows of its newest event: none where that is no put, is not admitted or holds over
/// no time.
fn newest_visible<'e>(
    event: &'e StoredEvent, admits: impl Fn(&StructFields<Stored>) -> bool,
    mut read: impl FnMut(&StoredEvent, Interval, &StructFields<Stored>) -> Result<Row>,
) -> Result<Option<(&'e StoredEvent, Row)>> {
    let StoredOperation::Put(stored) = &event.operation else { return Ok(None); };
    let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
    if !cells_step::shows_newest(admits(stored), lo, hi) { return Ok(None); }
    Ok(Some((event, read(event, Interval::from_micros(lo, hi)?, stored)?)))
}

fn admitted_put<'e>(event: &'e StoredEvent, admits: &impl Fn(&StructFields<Stored>) -> bool) -> Option<&'e StructFields<Stored>> {
    match &event.operation {
        StoredOperation::Put(stored) => Some(stored).filter(|stored| admits(stored)),
        StoredOperation::Delete(_) | StoredOperation::Redacted | StoredOperation::Erase => None,
    }
}

/// Takes the slices of an event from the timeline, and gives them where it is an admitted put.
fn shown_slices<'e>(
    timeline: &mut Timeline, event: &'e StoredEvent, admits: &impl Fn(&StructFields<Stored>) -> bool,
) -> Option<(&'e StructFields<Stored>, Vec<(i64, i64)>)> {
    let stored = admitted_put(event, admits);
    let shown = timeline.take(Edit {
        lo: event.valid_time.lower().0, hi: event.valid_time.upper().0,
        shows: stored.is_some(), erases: matches!(event.operation, StoredOperation::Erase),
    });
    Some((stored?, shown))
}

/// The rows of a table with valid time, newest first. The rows of a bound hold from their commits on. What an older one still
/// covers has ended, and it is no row.
fn timeline_versions<'e>(
    defined: &Defined, events: impl Iterator<Item = &'e StoredEvent>, admits: impl Fn(&StructFields<Stored>) -> bool,
    mut read: impl FnMut(&StoredEvent, Interval, &StructFields<Stored>) -> Result<Row>,
) -> Result<Vec<(&'e StoredEvent, Row)>> {
    let (mut timeline, mut rows) = (Timeline::new(), Vec::new());
    for event in events {
        if let Some((stored, shown)) = shown_slices(&mut timeline, event, &admits) {
            for (from, to) in shown { rows.push((event, read(event, Interval::from_micros(from, to)?, stored)?)); }
        }
        if cells_step::ends_versions(defined.def.valid_time(), timeline.settled(i64::MIN, i64::MAX)) { break; }
    }
    Ok(rows)
}

/// [`visible_versions`], each put read by `read` over the valid time that it shows.
pub fn visible_versions_as<'e>(
    defined: &Defined, mut events: impl Iterator<Item = &'e StoredEvent>, admits: impl Fn(&StructFields<Stored>) -> bool,
    read: impl FnMut(&StoredEvent, Interval, &StructFields<Stored>) -> Result<Row>,
) -> Result<Vec<(&'e StoredEvent, Row)>> {
    if defined.def.valid_time() { return timeline_versions(defined, events, admits, read); }
    Ok(events.next().map(|event| newest_visible(event, admits, read)).transpose()?.flatten().into_iter().collect())
}

/// Append the visible rows of a masked history directly to the caller's result.
/// Only a temporal history needs to hold on to synthesized tombstones while decoding older slices.
pub fn append_visible<'e, T>(
    defined: &Defined, mut events: impl Iterator<Item = Cow<'e, StoredEvent>>,
    read: impl FnMut(&StoredEvent, Interval, &StructFields<Stored>) -> Result<Row>,
    rows: &mut Vec<T>, mut map: impl FnMut(&StoredEvent, Row) -> Result<T>,
) -> Result<()> {
    if !defined.def.valid_time() {
        let Some(event) = events.next() else { return Ok(()); };
        if let Some((event, row)) = newest_visible(&event, |_| true, read)? {
            let value = map(event, row)?;
            if rows.is_empty() { rows.reserve_exact(1); }
            rows.push(value);
        }
        return Ok(());
    }
    let history: Vec<_> = events.collect();
    let visible = timeline_versions(defined, history.iter().map(Cow::as_ref), |_| true, read)?;
    rows.reserve(visible.len());
    for (event, row) in visible { rows.push(map(event, row)?); }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_lookups_share_the_address_that_writes_own() {
        assert_eq!(definitions_table_ref(), &definitions());
        assert!(std::ptr::eq(definitions_table_ref(), definitions_table_ref()));
    }

    fn def() -> TableDef {
        let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
        TableDef {
            table: TableName::new("app", "t").unwrap(),
            columns: vec![
                column("owner", ColumnType::Id),
                column("at", ColumnType::Timestamp),
                column("where_", ColumnType::Point),
                column("embedding", ColumnType::Vector { dims: 2 }),
                column("tags", ColumnType::List(Box::new(ColumnType::Utf8))),
                column("extra", ColumnType::Struct(vec![FieldType { name: "n".into(), ty: ColumnType::Int64, nullable: true }])),
            ],
            indexes: Vec::new(),
            valid_mode: true.into(),
            expires: true,
            primary_key: vec!["_id".into()], partition_by: None,
        }
    }

    /// An erase takes a row whose place cell or write position no reader decodes. No other reader does, and a column that was added
    /// later is then not told as its default.
    #[test]
    fn an_erased_row_is_read_without_its_place_cell_and_says_what_it_cannot_tell() {
        let row_of = Row {
            key: PrimaryKey { prefix: b"p\0q".to_vec(), suffix: b"k\0".to_vec() }, units: BTreeSet::new(), valid: ValidTime { from: 10, to: Some(20) },
            expires: None, columns: BTreeMap::new(),
        };
        let defined = Defined { added: BTreeMap::from([("owner".to_owned(), 7)]), ..Defined::fresh(def()) };
        let mut cells = StructFields::with_capacity(1);
        cells.insert(UNITS.to_owned(), Stored::List(ListValue::try_from_cells(std::iter::empty()).unwrap()));
        let valid = Interval::from_micros(10, 20).unwrap();
        assert!(row(&defined, &row_of.key(), valid, &cells).is_err());
        let untold = untold_columns(&defined, BTreeSet::from([KEY_PREFIX.to_owned()]));
        assert_eq!(untold, BTreeSet::from([KEY_PREFIX.to_owned()]));
        assert_eq!(erased_row(&defined, &row_of.key(), valid, &cells, &untold).unwrap().key, row_of.key);
        assert_eq!(primary_key(&defined, &row_of.key(), || panic!(), Some(&untold)).unwrap(), row_of.key);
        assert_eq!(erased_row(&defined, b"p\0\x02", valid, &cells, &untold).unwrap_err().code, crate::errors::STORED_ROW);
        let untold = untold_columns(&defined, BTreeSet::from([SystemColumn::WrittenBasis.name().to_owned()]));
        assert!(untold.contains("owner") && untold.contains(rtdb_schema::model::WRITTEN_BASIS) && !untold.contains("at"));
    }

    #[test]
    fn sparse_rows_leave_room_for_the_writer_without_storing_nulls() {
        for expires in [None, Some(99)] {
            let row = Row {
                key: PrimaryKey { prefix: Vec::new(), suffix: vec![1] },
                units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires,
                columns: BTreeMap::from([("owner".into(), Value::Null), ("at".into(), Value::Timestamp(17))]),
            };
            let mut stored = cells(&row).unwrap();
            assert!(!stored.contains_key("owner"));
            assert_eq!(stored.contains_key(EXPIRES), expires.is_some());
            let room = stored.capacity();
            stored.insert("_id".into(), Stored::Binary(row.key()));
            stored.insert(SystemColumn::WrittenBasis.name().into(), Stored::Binary(Basis::new([0; 16], 1).to_bytes().to_vec()));
            assert_eq!(stored.len(), 5 + usize::from(expires.is_some()));
            assert_eq!(stored.capacity(), room);
        }
    }

    #[test]
    fn packed_list_payloads_move_into_their_typed_cells() {
        let text = String::from("a packed value");
        let allocation = text.as_ptr();
        let Value::Utf8(decoded) = list_item(&ColumnType::Utf8, Cow::Owned(Stored::Utf8(text))).unwrap() else { panic!() };
        assert_eq!(decoded.as_ptr(), allocation);
        let bytes = vec![3, 0, 5];
        let allocation = bytes.as_ptr();
        let Value::Id(decoded) = list_item(&ColumnType::Id, Cow::Owned(Stored::Binary(bytes))).unwrap() else { panic!() };
        assert_eq!(decoded.as_ptr(), allocation);
        assert_eq!(list_item(&ColumnType::Id, Cow::Owned(Stored::Null)).unwrap(), Value::Null);
        assert!(list_item(&ColumnType::Id, Cow::Owned(Stored::Utf8(String::new()))).is_err());
    }

    #[test]
    fn only_an_empty_compact_binary_list_reads_as_a_vector() {
        let ty = ColumnType::Vector { dims: 1 };
        assert_eq!(binary_list(&ty, std::iter::empty()).unwrap(), Value::Vector(Vec::new()));
        assert_eq!(binary_list(&ty, std::iter::once(b"".as_slice())).unwrap_err().code, crate::errors::STORED_ROW);
    }

    #[test]
    fn compact_list_cells_match_stored_lists_and_units_remain_a_set() {
        let slices = [b"a\0".as_slice(), b"", b"a\0", b"b"];
        let list = Stored::List(ListValue::from_binary_slices(slices.into_iter()));
        for item in [ColumnType::Id, ColumnType::Binary, ColumnType::Geometry] {
            let ty = ColumnType::List(Box::new(item));
            assert_eq!(binary_list(&ty, slices.into_iter()).unwrap(), value(&ty, &list).unwrap());
        }
        let ty = ColumnType::List(Box::new(ColumnType::Utf8));
        assert_eq!(binary_list(&ty, slices.into_iter()).unwrap_err().code, value(&ty, &list).unwrap_err().code);
        assert_eq!(binary_list(&ty, std::iter::empty()).unwrap(), Value::List(Vec::new()));
        let table = def().table;
        let mut stored = StructFields::from([(UNITS.to_owned(), list)]);
        assert_eq!(attached_units(&stored, &table).unwrap(), BTreeSet::from([b"a\0".to_vec(), vec![], b"b".to_vec()]));
        stored.insert(UNITS.to_owned(), Stored::list(vec![Stored::Binary(vec![1]), Stored::Null]));
        assert_eq!(attached_units(&stored, &table).unwrap_err().code, crate::errors::STORED_ROW);
    }

    #[test]
    fn float_spans_keep_their_offsets_and_reject_null_components() {
        let list = ListValue::from_f32(arrow_array::Float32Array::from(vec![None, Some(-0.5), Some(2.0)]));
        let ty = ColumnType::Vector { dims: 2 };
        assert_eq!(float_vector(&ty, list.view(), 1..3).unwrap(), Value::Vector(vec![F32(-0.5), F32(2.0)]));
        assert_eq!(value(&ty, &Stored::List(list)).unwrap_err().code, crate::errors::STORED_ROW);
        let mixed = Stored::list(vec![Stored::F64(4.0), Stored::F32(-0.25)]);
        assert_eq!(value(&ty, &mixed).unwrap(), Value::Vector(vec![F32(4.0), F32(-0.25)]));
        let invalid = Stored::list(vec![Stored::F64(4.0), Stored::I64(1)]);
        assert_eq!(value(&ty, &invalid).unwrap_err().code, crate::errors::STORED_ROW);
    }

    #[test]
    fn a_stored_row_reads_back_under_its_definition() {
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"k".to_vec() }, units: BTreeSet::from([b"u".to_vec()]),
            valid: ValidTime { from: 10, to: Some(20) }, expires: Some(99),
            columns: BTreeMap::from([
                ("owner".into(), Value::Id(b"o".to_vec())),
                ("at".into(), Value::Timestamp(5)),
                ("where_".into(), Value::Point { lon: F64(1.5), lat: F64(-2.0) }),
                ("embedding".into(), Value::Vector(vec![F32(0.5), F32(1.0)])),
                ("tags".into(), Value::List(vec![Value::Utf8("a".into())])),
                ("extra".into(), Value::Struct(BTreeMap::from([("n".into(), Value::Int64(3))]))),
            ]),
        };
        let stored = cells(&row).unwrap();
        let valid = interval(&def(), row.valid).unwrap();
        let key = rtdb_storage_encoding::row_key::row_key(&row.key.prefix, &row.key.suffix);
        assert_eq!(self::row(&Defined::fresh(def()), &key, valid, &stored).unwrap(), row);
    }

    #[test]
    fn a_vector_element_is_a_float_rounded_once_and_never_an_integer() {
        let vector = |cell: Stored| {
            value(&ColumnType::Vector { dims: 1 }, &Stored::List(ListValue::try_from_cells([Ok(cell)].into_iter()).unwrap()))
        };
        let past_the_middle = 1.0 + f64::from(f32::EPSILON) / 2.0 + f64::EPSILON;
        assert_eq!(vector(Stored::F64(past_the_middle)).unwrap(), Value::Vector(vec![F32(1.0 + f32::EPSILON)]));
        assert_eq!(vector(Stored::F32(0.5)).unwrap(), Value::Vector(vec![F32(0.5)]));
        assert!(vector(Stored::I64(1)).is_err());
    }

    #[test]
    fn direct_typed_event_round_trips_match_the_durable_cells() {
        use arrow_array::Array;
        use rtdb_format::batch::{EventBatch, build_event_batch, funded_put_batch};
        use rtdb_storage_encoding::id::Iid;

        let mut defined = backfilled();
        defined.def.columns.push(ColumnDef {
            name: "amount".into(), ty: ColumnType::Decimal { precision: 9, scale: 3 },
            nullable: true, backfill: None,
        });
        defined.def.columns.push(ColumnDef {
            name: "items".into(), ty: ColumnType::List(Box::new(ColumnType::Struct(vec![
                FieldType { name: "z".into(), ty: ColumnType::Binary, nullable: true },
                FieldType { name: "a".into(), ty: ColumnType::Bool, nullable: true },
            ]))),
            nullable: true, backfill: None,
        });
        let columns = BTreeMap::from([
            ("items".into(), Value::List(vec![
                Value::Struct(BTreeMap::from([("z".into(), Value::Binary(vec![1, 2]))])),
                Value::Struct(BTreeMap::from([("a".into(), Value::Bool(true))])),
            ])),
            ("owner".into(), Value::Id(b"owner".to_vec())),
            ("at".into(), Value::Timestamp(-12)),
            ("amount".into(), Value::Decimal { scale: 3, unscaled: -1_234_567 }),
            ("where_".into(), Value::Point { lon: F64(-0.0), lat: F64(42.5) }),
            ("embedding".into(), Value::Vector(vec![F32(-0.0), F32(f32::NAN)])),
            ("tags".into(), Value::List(vec![Value::Utf8("typed".into())])),
            ("extra".into(), Value::Struct(BTreeMap::from([("n".into(), Value::Int64(3))]))),
        ]);
        let prior = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"k".to_vec() }, units: BTreeSet::from([b"u".to_vec()]),
            valid: ValidTime { from: -10, to: Some(20) }, expires: Some(99), columns,
        };
        let later = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"k".to_vec() }, units: BTreeSet::new(),
            valid: ValidTime { from: 20, to: None }, expires: None,
            columns: BTreeMap::from([("extra".into(), Value::Struct(BTreeMap::new()))]),
        };
        let mut events = Vec::new();
        for (row, position) in [(&prior, 4), (&later, 5)] {
            let mut cells = cells(row).unwrap();
            cells.sort_keys();
            cells.insert("_id".into(), Stored::Binary(row.key()));
            cells.insert(SystemColumn::WrittenBasis.name().into(), Stored::Binary(Basis::new([0; 16], position).to_bytes().to_vec()));
            events.push(StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0; 16]),
                system_from: Timestamp(position as i64), valid_time: interval(&defined.def, row.valid).unwrap(),
                operation: StoredOperation::Put(cells), recency: None,
            });
        }
        let memory = MemoryBudget::new(1 << 20);
        for (index, (row, stored)) in [&prior, &later].into_iter().zip(&events).enumerate() {
            let StoredOperation::Put(cells) = &stored.operation else { unreachable!() };
            let layout = cells.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect();
            let batch = EventBatch::new(build_event_batch(std::slice::from_ref(stored), Some(layout), None).unwrap()).unwrap();
            let event = batch.borrow_event(0).unwrap();
            let document = batch.read_put_document(0).unwrap();
            let direct = event_row(&defined, &event, &row.key()).unwrap();
            let expected = self::row(&defined, &row.key(), event.header().valid_time, &document).unwrap();
            let header = event.header();
            let authored = self::document(cells, &memory).unwrap();
            assert_eq!(authored.array().data_type(), batch.put_document().unwrap().unwrap().data_type());
            let authored = funded_put_batch(Arc::clone(authored.array()), &[header], &memory).unwrap();
            let authored = EventBatch::new(authored.as_record_batch().clone()).unwrap();
            let authored_event = authored.borrow_event(0).unwrap();
            assert_eq!(authored_event.header(), header);
            assert_eq!(direct, expected);
            let direct = event_row(&defined, &authored_event, &row.key()).unwrap();
            assert_eq!(direct, expected);
            assert_eq!((&direct.key.prefix, &direct.units, direct.expires, direct.valid), (&row.key.prefix, &row.units, row.expires, row.valid));
            assert_eq!(direct.columns.get("count"), (index == 0).then_some(&Value::Int64(7)));
            assert_eq!(event_row(&defined, &event, &rtdb_storage_encoding::row_key::row_key(b"other", &row.key.suffix)).unwrap_err().code,
                crate::errors::STORED_ROW);
        }
    }

    #[test]
    fn a_missing_expiry_in_a_durable_batch_reads_as_no_deadline() {
        let mut stored = StructFields::from([(EXPIRES.to_owned(), Stored::Null)]);
        assert_eq!(expiry(&stored).unwrap(), None);
        stored.insert(EXPIRES.to_owned(), Stored::Undefined);
        assert_eq!(expiry(&stored).unwrap(), None);
        stored.insert(EXPIRES.to_owned(), Stored::I64(99));
        assert_eq!(expiry(&stored).unwrap_err().code, crate::errors::STORED_ROW);
    }

    /// `def()` with a nullable `count` column backfilled with 7, added by the define at position 5.
    fn backfilled() -> Defined {
        let mut def = def();
        def.columns.push(ColumnDef { name: "count".into(), ty: ColumnType::Int64, nullable: true, backfill: Some(Value::Int64(7)) });
        Defined { def, added: BTreeMap::from([("count".to_owned(), 5)]), staged: Vec::new(), bounds: Default::default(), uncovered_fields: Default::default() }
    }

    fn written_at(position: u64, columns: BTreeMap<String, Value>) -> StructFields<Stored> {
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"k".to_vec() }, units: BTreeSet::new(), valid: ValidTime { from: 10, to: None }, expires: None, columns,
        };
        let mut stored = cells(&row).unwrap();
        stored.insert(SystemColumn::WrittenBasis.name().to_owned(), Stored::Binary(Basis::new([0; 16], position).to_bytes().to_vec()));
        stored
    }

    fn read(defined: &Defined, stored: &StructFields<Stored>) -> BTreeMap<String, Value> {
        let key = rtdb_storage_encoding::row_key::row_key(b"p", b"k");
        self::row(defined, &key, interval(&defined.def, ValidTime { from: 10, to: None }).unwrap(), stored).unwrap().columns
    }

    #[test]
    fn a_change_scan_admits_only_needed_defaults_before_copying_them() {
        use rtdb_budget::workspace::Workspace;
        use rtdb_budget::row_bytes::checked_field_bytes;
        use rtdb_budget::admission::Admission;
        let mut defined = backfilled();
        let key = rtdb_storage_encoding::row_key::row_key(b"p", b"k");
        let selected = BTreeSet::from(["owner".to_owned(), "count".to_owned()]);
        let prior = written_at(4, BTreeMap::from([("owner".into(), Value::Id(b"seller".to_vec()))]));
        let expected = checked_field_bytes("count", &Value::Int64(7)).unwrap();
        defined.added.insert("notes".into(), 5);
        for width in [1, 1 << 18] {
            defined.def.columns.push(ColumnDef {
                name: "notes".into(), ty: ColumnType::Utf8, nullable: false,
                backfill: Some(Value::Utf8("x".repeat(width))),
            });
            let mut budget = Workspace::new(expected);
            let image = projected_row(&defined, &key, Interval::ALL, &prior, Some(&selected), |n| budget.charge(n)).unwrap();
            assert_eq!(budget.peak(), expected);
            assert_eq!(image.columns, BTreeMap::from([
                ("count".into(), Value::Int64(7)), ("owner".into(), Value::Id(b"seller".to_vec())),
            ]));
            let mut budget = Workspace::new(expected);
            assert!(projected_row(&defined, &key, Interval::ALL, &prior, None, |n| budget.charge(n)).is_err());
            assert_eq!(read(&defined, &prior)["notes"], Value::Utf8("x".repeat(width)));
            let current = written_at(5, BTreeMap::new());
            let sparse = projected_row(&defined, &key, Interval::ALL, &current, Some(&selected), |_| panic!()).unwrap();
            assert!(sparse.columns.is_empty());
            defined.def.columns.pop();
        }
    }

    #[test]
    fn a_backfilled_column_put_as_null_reads_null() {
        let stored = written_at(5, BTreeMap::from([("count".to_owned(), Value::Null)]));
        assert_eq!(read(&backfilled(), &stored).get("count"), None);
        let later = written_at(9, BTreeMap::new());
        assert_eq!(read(&backfilled(), &later).get("count"), None);
    }

    #[test]
    fn a_version_written_before_its_columns_define_reads_the_backfill() {
        let stored = written_at(4, BTreeMap::new());
        assert_eq!(read(&backfilled(), &stored).get("count"), Some(&Value::Int64(7)));
    }

    #[test]
    fn a_version_written_after_its_columns_define_reads_what_it_was_put_with() {
        let stored = written_at(6, BTreeMap::from([("count".to_owned(), Value::Int64(3))]));
        assert_eq!(read(&backfilled(), &stored).get("count"), Some(&Value::Int64(3)));
    }

    #[test]
    fn a_defined_table_round_trips_through_the_registry_cell() {
        let defined = backfilled();
        let cells = StructFields::from([(DEFINITION_CELL.to_owned(), encode_definition(&defined).unwrap())]);
        assert_eq!(decode_definition(&cells).unwrap(), defined);
    }

    #[test]
    fn a_table_without_valid_time_shows_its_newest_version_or_no_row() {
        use rtdb_storage_encoding::time::EventPosition;
        let mut defined = backfilled();
        defined.def.valid_mode = (false).into();
        let version = |at: i64, valid: Interval, count: Option<i64>| StoredEvent {
            origin: None, entity_key: None, iid: rtdb_storage_encoding::id::Iid::MIN, commit_position: 0, recency: None,
            position: Some(EventPosition { transaction: rtdb_storage_encoding::position::TxId(at), ordinal: 0 }), system_from: Timestamp(at), valid_time: valid,
            operation: count.map_or(StoredOperation::DELETE, |count| {
                StoredOperation::Put(written_at(9, BTreeMap::from([("count".to_owned(), Value::Int64(count))])))
            }),
        };
        let since = |at: i64| Interval::from_micros(at, i64::MAX).unwrap();
        let shown = |newest_first: &[StoredEvent]| {
            let key = rtdb_storage_encoding::row_key::row_key(b"p", b"k");
            let mut rows = Vec::new();
            let events = newest_first.iter().enumerate().map(|(index, event)| {
                assert_eq!(index, 0);
                Cow::Borrowed(event)
            });
            append_visible(&defined, events, |_, valid, stored| row(&defined, &key, valid, stored),
                &mut rows, |_, row| Ok(row)).unwrap();
            assert_eq!(rows, visible_rows(&defined, &key, newest_first.iter()).unwrap());
            rows.into_iter().map(|row| (row.valid, row.columns["count"].clone())).collect::<Vec<_>>()
        };
        assert!(shown(&[]).is_empty());
        let whole = version(5, Interval::ALL, Some(1));
        let first = version(10, since(10), Some(2));
        let second = version(20, since(20), Some(3));
        let ended = version(30, since(30), None);
        assert_eq!(shown(&[second.clone(), first.clone()]), [(ValidTime::ALWAYS, Value::Int64(3))]);
        assert_eq!(shown(&[first.clone(), whole.clone()]), [(ValidTime::ALWAYS, Value::Int64(2))], "an older build stored a bound over all of time");
        assert!(shown(&[ended.clone(), second.clone(), first.clone(), whole]).is_empty(), "an ended row does not come back");
        let again = version(40, since(40), Some(4));
        assert_eq!(shown(&[again, ended, second, first]), [(ValidTime::ALWAYS, Value::Int64(4))]);
    }

    #[test]
    fn a_synthesized_tombstone_masks_only_its_valid_slice() {
        let defined = backfilled();
        let key = rtdb_storage_encoding::row_key::row_key(b"p", b"k");
        let put = StoredEvent {
            origin: None, entity_key: None, iid: rtdb_storage_encoding::id::Iid::MIN, commit_position: 0, recency: None,
            position: None, system_from: Timestamp(9), valid_time: Interval::from_micros(10, 40).unwrap(),
            operation: StoredOperation::Put(written_at(9, BTreeMap::new())),
        };
        let delete = StoredEvent {
            system_from: Timestamp(10), valid_time: Interval::from_micros(20, 30).unwrap(),
            operation: StoredOperation::DELETE, ..put.clone()
        };
        let mut rows = Vec::new();
        append_visible(&defined, [Cow::Owned(delete), Cow::Borrowed(&put)].into_iter(),
            |_, valid, stored| row(&defined, &key, valid, stored), &mut rows,
            |event, row| Ok((event.system_from, row.valid))).unwrap();
        rows.sort_by_key(|(_, valid)| valid.from);
        assert_eq!(rows, [
            (Timestamp(9), ValidTime { from: 10, to: Some(20) }),
            (Timestamp(9), ValidTime { from: 30, to: Some(40) }),
        ]);
    }

    #[test]
    fn a_table_without_valid_time_stores_every_valid_time() {
        let mut def = def();
        def.valid_mode = (false).into();
        assert_eq!(interval(&def, ValidTime::ALWAYS).unwrap(), Interval::ALL);
    }
}
