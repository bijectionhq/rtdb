mod change;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod census_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counted;
mod fold;
mod held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hidden;
mod live;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod overwrite;
mod register;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restated;
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves every sum in range.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sums;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod summary;
mod timeline;

pub use change::CountedChange;
pub use counted::{CensusEvent, NewestImage, Returned, census_counts, newest_image, predates_generation, returned};
pub use fold::CensusFold;
pub use hidden::{commit_version, hidden_by_drop};
#[cfg(verus_keep_ghost)]
pub use hidden::commit_of;
pub use live::LiveRows;
pub use register::CensusHostRegister;
pub(crate) use fold::{CensusSummary, Row, RowId};
pub use timeline::RowTimeline;
use timeline::Contribution;
pub(crate) use timeline::PackedTimeline;

use std::collections::BTreeMap;

use rtdb_schema_vocab::SystemColumn;
use rtdb_storage_encoding::canonical_size::{
    add_field_bytes, binary_list_bytes, byte_scalar_size, bytes_value_size, document_bytes,
    empty_document_bytes, half_scalar_size, long_scalar_size, value_bytes, wide_scalar_size,
    word_scalar_size,
};
use rtdb_keys::lineage::LineageKeys;
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::{EntityId, TableRef},
    ordered::StructFields,
    value::Value,
}};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Totals {
    pub live_keys: u64,
    pub logical_key_bytes: u64,
    pub logical_value_bytes: u64,
    pub index_bytes: u64,
}

impl Totals {
    pub fn values(self) -> [u64; 4] {
        [self.live_keys, self.logical_key_bytes, self.logical_value_bytes, self.index_bytes]
    }

    fn four(self) -> sums::Four { self.values().into() }

    fn of(four: Option<sums::Four>) -> Result<Self> {
        let (live_keys, logical_key_bytes, logical_value_bytes, index_bytes) = four.ok_or_else(|| {
            Anomaly::from_code(crate::errors::TOTALS_OUT_OF_RANGE, "A census total is outside the unsigned 64-bit range")
        })?;
        Ok(Self { live_keys, logical_key_bytes, logical_value_bytes, index_bytes })
    }

    fn plus(self, other: Self) -> Result<Self> { Self::of(sums::plus(self.four(), other.four())) }

    fn without(self, part: Self) -> Result<Self> { Self::of(sums::without(self.four(), part.four())) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RowSize {
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub index_bytes: u64,
}

impl From<RowSize> for Totals {
    fn from(row: RowSize) -> Self {
        Self { live_keys: 1, logical_key_bytes: row.key_bytes, logical_value_bytes: row.value_bytes, index_bytes: row.index_bytes }
    }
}

/// The totals of each table at a cut, by the id that the census keeps its rows under ([`table_id`]).
///
/// A table without a live row has no entry, so two aggregates of the same rows are equal. The id is keyed and tells no name: who
/// answers a reader asks for the tables that the head names.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Aggregate {
    tables: imbl::OrdMap<Iid, Totals>,
}

/// The totals of each table that has a live row, by its name.
pub type TableTotals = BTreeMap<TableRef, Totals>;

impl Aggregate {
    /// The totals of the table `id`, which are zero where it has no live row.
    pub fn table(&self, id: Iid) -> Totals { self.tables.get(&id).copied().unwrap_or_default() }

    /// How many tables have a live row.
    pub fn table_count(&self) -> usize { self.tables.len() }

    /// The totals of all tables together.
    pub fn total(&self) -> Result<Totals> { self.tables.values().try_fold(Totals::default(), |sum, &totals| sum.plus(totals)) }

    /// Moves the measured size of one row of the table `id`.
    fn replace(&mut self, id: Iid, before: Option<RowSize>, after: Option<RowSize>) -> Result<()> {
        // A new version may have the same size, or change only a future interval.
        // Check the outgoing contribution before retaining the shared table.
        if before == after {
            if let Some(size) = before { self.table(id).without(size.into())?; }
            return Ok(());
        }
        let entry = self.tables.get_mut(&id);
        let mut next = entry.as_deref().copied().unwrap_or_default();
        if let Some(before) = before { next = next.without(before.into())?; }
        if let Some(after) = after { next = next.plus(after.into())?; }
        if !census_step::holds_rows(next.live_keys) {
            self.tables.remove(&id);
        } else if let Some(held) = entry {
            *held = next;
        } else {
            self.tables.insert(id, next);
        }
        Ok(())
    }

    pub(super) fn remove_totals(&mut self, id: Iid, removed: Totals) -> Result<()> {
        let entry = self.tables.get_mut(&id);
        let next = entry.as_deref().copied().unwrap_or_default().without(removed)?;
        if !census_step::holds_rows(next.live_keys) {
            self.tables.remove(&id);
        } else if let Some(held) = entry {
            *held = next;
        } else {
            self.tables.insert(id, next);
        }
        Ok(())
    }
}

pub(crate) fn totals_mismatch() -> Anomaly {
    Anomaly::from_code(crate::errors::TOTALS_MISMATCH, "The census totals do not match the rows that they count")
}

pub fn includes(table: &TableRef) -> bool {
    census_step::counts_table(
        table.schema == rtdb_fold_core::temporal::time_map::SCHEMA,
        table.schema == "store" && table.table == "group_counts",
    )
}

pub fn table_id(keys: &LineageKeys, table: &TableRef) -> Iid {
    keys.handle_iid(table, b'C', b"census")
}

fn unmeasurable() -> Anomaly {
    Anomaly::from_code(rtdb_catalog::errors::INVALID_ROW, "A live census row has no measurable key or value")
}

/// The weight of a row's cells in the columns of an index, and whether the index holds the row. An ordered index is read no
/// further than the first column without a value.
fn index_cells<'a>(columns: impl Iterator<Item = &'a str>, cells: &StructFields<Value>, ordered: bool) -> Result<(u64, bool)> {
    let (mut weight, mut present, mut asked) = (0, 0, 0);
    for column in columns {
        asked += 1;
        match cells.get(column).filter(|value| !matches!(value, Value::Null | Value::Undefined)) {
            Some(value) => {
                weight = census_step::weight_with(weight, value_bytes(value)?).ok_or_else(unmeasurable)?;
                present += 1;
            }
            None if ordered => break,
            None => {}
        }
    }
    Ok((weight, census_step::enters_index(ordered, present, asked)))
}

pub fn index_bytes(
    _table: &TableRef,
    definition: Option<&crate::branch_table::BranchTable>,
    cells: &StructFields<Value>,
    key_bytes: u64,
) -> Result<u64> {
    let Some(definition) = definition else { return Ok(0); };
    let with = |total: u64, (weight, entered): (u64, bool)|
        census_step::entries_with(total, weight, key_bytes, entered).ok_or_else(unmeasurable);
    let ordered = definition.indexes.values()
        .try_fold(0, |total, index| with(total, index_cells(index.columns(), cells, true)?))?;
    definition.side_indexes.values()
        .try_fold(ordered, |total, side| with(total, index_cells(side.columns.iter().map(String::as_str), cells, false)?))
}

/// The id of a live row. Its key is the binary value as it stands, or else what the value says of itself.
fn row_id(cells: &StructFields<Value>) -> Result<EntityId> {
    match cells.get("_id").ok_or_else(unmeasurable)? {
        Value::Binary(key) | Value::FixedSizeBinary(key) => Ok(EntityId::Binary(key.clone())),
        value => value.owned_entity_id(),
    }
}

pub fn measure(
    table: &TableRef,
    definition: Option<&crate::branch_table::BranchTable>,
    mut cells: StructFields<Value>,
) -> Result<(Vec<u8>, RowSize)> {
    let id = row_id(&cells)?;
    let mut integer = [0; 8];
    let (_, key) = id.handle_parts(&mut integer);
    let key_bytes = census_step::key_weight(key.len() as u64);
    let index_bytes = index_bytes(table, definition, &cells, key_bytes)?;
    cells.remove("_id");
    cells.remove(SystemColumn::WrittenBasis.name());
    // A stored document pads an omitted field as null, so the canonical document drops null as it drops an
    // omitted field, as the index measure does: the size is the same at authoring, reopen and every rewrite.
    cells.retain(|_, value| !matches!(value, Value::Undefined | Value::Null));
    let value_bytes = document_bytes(&cells)?;
    Ok((key.to_vec(), RowSize { key_bytes, value_bytes, index_bytes }))
}

/// Fast zero-allocation canonical value size for common physical Arrow columns; returns `Ok(None)` when
/// the caller should fall back to decoding via `rtdb_columnar::read_value_as`.
fn arrow_cell_canonical_size(
    ty: &rtdb_storage_encoding::logical::LogicalType,
    array: &dyn arrow_array::Array,
    offset: usize,
) -> Result<Option<Option<u64>>> {
    use arrow_array::{
        Array, BinaryArray, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array,
        Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray,
        TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    };
    use rtdb_storage_encoding::logical::{ListKind, LogicalType, ScalarType, TimeUnit};

    let inner = match ty {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    match inner {
        LogicalType::Null => Ok(Some(None)),
        LogicalType::Scalar(ScalarType::Bool) => {
            let Some(arr) = array.as_any().downcast_ref::<BooleanArray>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(byte_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::I8) => {
            let Some(arr) = array.as_any().downcast_ref::<Int8Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(byte_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::U8) => {
            let Some(arr) = array.as_any().downcast_ref::<UInt8Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(byte_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::I16) => {
            let Some(arr) = array.as_any().downcast_ref::<Int16Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(half_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::U16) => {
            let Some(arr) = array.as_any().downcast_ref::<UInt16Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(half_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::I32) => {
            let Some(arr) = array.as_any().downcast_ref::<Int32Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(word_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::U32) => {
            let Some(arr) = array.as_any().downcast_ref::<UInt32Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(word_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::F32) => {
            let Some(arr) = array.as_any().downcast_ref::<Float32Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(word_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::I64) => {
            let Some(arr) = array.as_any().downcast_ref::<Int64Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(|| long_scalar_size(0)).transpose()?))
        }
        LogicalType::Scalar(ScalarType::U64) => {
            let Some(arr) = array.as_any().downcast_ref::<UInt64Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(|| long_scalar_size(0)).transpose()?))
        }
        LogicalType::Scalar(ScalarType::F64) => {
            let Some(arr) = array.as_any().downcast_ref::<Float64Array>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(|| long_scalar_size(0)).transpose()?))
        }
        LogicalType::Scalar(ScalarType::Uuid) => {
            let Some(arr) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() else { return Ok(None); };
            Ok(Some((!arr.is_null(offset)).then(wide_scalar_size)))
        }
        LogicalType::Scalar(ScalarType::Utf8 | ScalarType::Uri | ScalarType::Keyword) => {
            let Some(arr) = array.as_any().downcast_ref::<StringArray>() else { return Ok(None); };
            if arr.is_null(offset) { return Ok(Some(None)); }
            Ok(Some(Some(bytes_value_size(arr.value(offset).len())?)))
        }
        LogicalType::Scalar(ScalarType::Binary) => {
            let Some(arr) = array.as_any().downcast_ref::<BinaryArray>() else { return Ok(None); };
            if arr.is_null(offset) { return Ok(Some(None)); }
            Ok(Some(Some(bytes_value_size(arr.value(offset).len())?)))
        }
        LogicalType::Scalar(ScalarType::FixedSizeBinary(_)) => {
            let Some(arr) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() else { return Ok(None); };
            if arr.is_null(offset) { return Ok(Some(None)); }
            Ok(Some(Some(bytes_value_size(arr.value(offset).len())?)))
        }
        LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone }) => {
            let Some(arr) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() else { return Ok(None); };
            if arr.is_null(offset) { return Ok(Some(None)); }
            let tz_len = timezone.as_deref().map_or(0, str::len);
            Ok(Some(Some(long_scalar_size(tz_len)?)))
        }
        LogicalType::List { kind: ListKind::List | ListKind::Set, element }
            if matches!(element.as_ref(), LogicalType::Scalar(ScalarType::Binary)) =>
        {
            let Some(list) = array.as_any().downcast_ref::<ListArray>() else { return Ok(None); };
            if list.is_null(offset) { return Ok(Some(None)); }
            let Some(values) = list.values().as_any().downcast_ref::<BinaryArray>() else { return Ok(None); };
            let offsets = list.value_offsets();
            let (start, end) = offsets.get(offset).zip(offsets.get(offset + 1)).ok_or_else(unmeasurable)?;
            let start = usize::try_from(*start).map_err(|_| unmeasurable())?;
            let end = usize::try_from(*end).map_err(|_| unmeasurable())?;
            let size = binary_list_bytes((start..end).map(|idx| (!values.is_null(idx)).then(|| values.value(idx).len())))?;
            Ok(Some(Some(size)))
        }
        _ => Ok(None),
    }
}

/// Measures a put row directly from an [`EventBatch`] and precomputed `put_field_types` without allocating
/// a full `StructFields<Value>` map. Produces the exact same [`RowSize`] as [`measure`].
pub fn measure_event_batch_put(
    batch: &rtdb_format::batch::EventBatch,
    put_field_types: &[rtdb_storage_encoding::logical::LogicalType],
    row: usize,
    table: &TableRef,
    definition: Option<&crate::branch_table::BranchTable>,
) -> Result<RowSize> {
    let (put, offset) = batch.put_struct_row(row)?
        .ok_or_else(unmeasurable)?;
    if put.fields().len() != put_field_types.len() {
        return Ok(measure(table, definition, batch.read_put_document(row)?)?.1);
    }
    let key_bytes = if let Some(key) = batch.put_binary_cell(row, "_id")? {
        census_step::key_weight(key.len() as u64)
    } else {
        let id_val = batch.read_put_cell_with_types(row, "_id", put_field_types)?
            .ok_or_else(unmeasurable)?;
        let id = match id_val {
            Value::Binary(key) | Value::FixedSizeBinary(key) => EntityId::Binary(key),
            value => value.owned_entity_id()?,
        };
        let mut integer = [0; 8];
        let (_, key) = id.handle_parts(&mut integer);
        census_step::key_weight(key.len() as u64)
    };

    let has_indexes = definition.is_some_and(|d| census_step::has_indexes(d.indexes.len(), d.side_indexes.len()));
    let index_bytes = if !has_indexes {
        0
    } else {
        let cells = batch.read_put_document(row)?;
        index_bytes(table, definition, &cells, key_bytes)?
    };

    let mut total = empty_document_bytes();
    let written_basis_name = SystemColumn::WrittenBasis.name();
    for ((field, array), ty) in put.fields().iter().zip(put.columns()).zip(put_field_types) {
        let name = field.name().as_str();
        if !census_step::weighs_as_value(name == "_id", name == written_basis_name) {
            continue;
        }
        let cell_size = match arrow_cell_canonical_size(ty, array.as_ref(), offset)? {
            Some(Some(size)) => Some(size),
            Some(None) => None,
            None => {
                let value = rtdb_columnar::read_value_as(ty, field.as_ref(), array.as_ref(), offset)?;
                if matches!(value, Value::Undefined | Value::Null) {
                    None
                } else {
                    Some(value_bytes(&value)?)
                }
            }
        };
        if let Some(size) = cell_size {
            total = add_field_bytes(total, name.len(), size)?;
        }
    }
    Ok(RowSize { key_bytes, value_bytes: total, index_bytes })
}

fn compact_cell_size(cell: crate::live::CompactCellRef<'_>) -> Result<Option<u64>> {
    use crate::live::CompactCellRef;
    Ok(match cell {
        CompactCellRef::Null => None,
        CompactCellRef::Bool(_) => Some(byte_scalar_size()),
        CompactCellRef::I64(_) | CompactCellRef::U64(_) | CompactCellRef::F64(_) => Some(long_scalar_size(0)?),
        CompactCellRef::Timestamp { timezone, .. } => {
            Some(long_scalar_size(timezone.map_or(0, str::len))?)
        }
        CompactCellRef::Binary(b) | CompactCellRef::FixedSizeBinary(b) => Some(bytes_value_size(b.len())?),
        CompactCellRef::Utf8(s) => Some(bytes_value_size(s.len())?),
        CompactCellRef::BinaryList(list) | CompactCellRef::BinarySet(list) => {
            Some(binary_list_bytes(list.iter().map(|b| Some(b.len())))?)
        }
    })
}

fn compact_index_cells<'a>(
    columns: impl Iterator<Item = &'a str>,
    batch: &crate::live::IndexBatch,
    row: usize,
    ordered: bool,
) -> Result<(u64, bool)> {
    let (mut weight, mut present, mut asked) = (0, 0, 0);
    for column in columns {
        asked += 1;
        let size = batch
            .compact_col_index(column)
            .and_then(|col| batch.compact_cell_at(row, col))
            .map(compact_cell_size)
            .transpose()?
            .flatten();
        match size {
            Some(bytes) => {
                weight = census_step::weight_with(weight, bytes).ok_or_else(unmeasurable)?;
                present += 1;
            }
            None if ordered => break,
            None => {}
        }
    }
    Ok((weight, census_step::enters_index(ordered, present, asked)))
}

/// Measures a put row directly from a compact [`crate::live::IndexBatch`] without materializing Arrow
/// or allocating a `StructFields<Value>` map. Produces the exact same [`RowSize`] as [`measure`].
pub fn measure_compact_batch_put(
    batch: &crate::live::IndexBatch,
    row: usize,
    table: &TableRef,
    definition: Option<&crate::branch_table::BranchTable>,
) -> Result<RowSize> {
    let key_bytes = if let Some(key) = batch.compact_binary_id(row) {
        census_step::key_weight(key.len() as u64)
    } else {
        let cells = batch.compact_read_put_document(row).ok_or_else(unmeasurable)??;
        return Ok(measure(table, definition, cells)?.1);
    };

    let index_bytes = match definition {
        Some(definition) if census_step::has_indexes(definition.indexes.len(), definition.side_indexes.len()) => {
            let with = |total: u64, (weight, entered): (u64, bool)|
                census_step::entries_with(total, weight, key_bytes, entered).ok_or_else(unmeasurable);
            let ordered = definition.indexes.values()
                .try_fold(0, |total, index| with(total, compact_index_cells(index.columns(), batch, row, true)?))?;
            definition.side_indexes.values()
                .try_fold(ordered, |total, side| with(total, compact_index_cells(side.columns.iter().map(String::as_str), batch, row, false)?))?
        }
        _ => 0,
    };

    let mut total = empty_document_bytes();
    let written_basis_name = SystemColumn::WrittenBasis.name();
    for (col, (name, _)) in batch.put_types().iter().enumerate() {
        let name = name.as_str();
        if !census_step::weighs_as_value(name == "_id", name == written_basis_name) {
            continue;
        }
        let cell = batch.compact_cell_at(row, col).ok_or_else(unmeasurable)?;
        if let Some(size) = compact_cell_size(cell)? {
            total = add_field_bytes(total, name.len(), size)?;
        }
    }
    Ok(RowSize { key_bytes, value_bytes: total, index_bytes })
}

#[cfg(test)]
mod tests;
