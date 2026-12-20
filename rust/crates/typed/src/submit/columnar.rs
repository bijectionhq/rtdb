//! Zero-`BTreeMap` columnar submit batch representation over Arrow `RecordBatch`es.
//!
//! Validates submitted Arrow IPC batches directly over column arrays, computes exact
//! [`Row::charged_bytes`](crate::model::Row::charged_bytes) without materializing per-row
//! `BTreeMap`s, and extracts [`PutRow`]s on demand when lowering into [`crate::submit::Submit`].

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{
    Array, BinaryArray, BooleanArray, Decimal128Array, FixedSizeListArray, Float32Array,
    Float64Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use crate::model::{
    ColumnDef, ColumnType, EXPIRES, F32, F64, FieldType, ID, PLACE, Row, TableDef, TableName,
    UNITS, VALID_FROM, VALID_TO, ValidTime, Value,
};
use super::{Instant, PutRow, Term};

/// Metadata key marking columns whose Arrow data type alone does not distinguish their RTDB type.
pub use crate::read::ARROW_TYPED_KEY as TYPED_KEY;

const SYSTEM_COLUMNS: [&str; 6] = [ID, PLACE, UNITS, VALID_FROM, VALID_TO, EXPIRES];

/// A validated sequence of Arrow [`RecordBatch`]es representing submitted rows for one table,
/// stored in native columnar form without materializing per-row `BTreeMap`s.
#[derive(Clone, Debug)]
pub struct ColumnarSubmitBatch {
    layout: TableDef,
    batches: Vec<RecordBatch>,
    /// Prefix row offsets (`offsets.len() == batches.len() + 1`, `offsets[0] == 0`).
    offsets: Vec<usize>,
    /// Column indices into each batch's schema for `(id, place, units, valid_from, valid_to, expires)`.
    sys: SystemIndices,
    /// `(declared_column_index, arrow_column_index)` for each declared column in `layout.columns`.
    declared_indices: Vec<usize>,
}

#[derive(Clone, Copy, Debug)]
struct SystemIndices {
    id: usize,
    place: usize,
    units: usize,
    valid_from: Option<usize>,
    valid_to: Option<usize>,
    expires: Option<usize>,
}

impl ColumnarSubmitBatch {
    /// Infers the untyped submit [`TableDef`] from an Arrow [`Schema`].
    pub fn infer_layout(schema: &Schema) -> Result<TableDef, &'static str> {
        let mut names = BTreeSet::new();
        if schema.fields().iter().any(|field| !names.insert(field.name())) {
            return Err("typed rows repeat a column");
        }
        let columns = schema
            .fields()
            .iter()
            .filter(|field| !SYSTEM_COLUMNS.contains(&field.name().as_str()))
            .map(|field| {
                Ok(ColumnDef {
                    name: field.name().clone(),
                    ty: column_type_from_field(field)?,
                    nullable: true,
                    backfill: None,
                })
            })
            .collect::<Result<Vec<_>, &'static str>>()?;
        Ok(TableDef {
            table: TableName {
                schema: "app".to_owned(),
                name: "rows".to_owned(),
            },
            columns,
            indexes: Vec::new(),
            instant_series: false,
            valid_time: true,
            expires: true,
            place_by: None,
            domain: None,
        })
    }

    /// Validates `batches` directly over their Arrow column arrays against `schema` without
    /// materializing any per-row `Row` or `BTreeMap`.
    pub fn from_batches(schema: &Schema, batches: Vec<RecordBatch>) -> Result<Self, &'static str> {
        let layout = Self::infer_layout(schema)?;
        let sys = resolve_system_indices(schema, !batches.is_empty())?;
        let declared_indices: Vec<usize> = layout
            .columns
            .iter()
            .map(|col| {
                schema
                    .index_of(&col.name)
                    .map_err(|_| "typed rows carry a column their table does not declare")
            })
            .collect::<Result<_, _>>()?;

        let mut offsets = Vec::with_capacity(batches.len() + 1);
        offsets.push(0);
        let mut total = 0usize;

        for batch in &batches {
            if batch.schema().as_ref() != schema {
                return Err("typed batch disagrees with its stream schema");
            }
            validate_batch(batch, &layout, sys, &declared_indices)?;
            total = total
                .checked_add(batch.num_rows())
                .ok_or("typed rows exceed the row count limit")?;
            offsets.push(total);
        }

        Ok(Self {
            layout,
            batches,
            offsets,
            sys,
            declared_indices,
        })
    }

    pub fn len(&self) -> usize {
        *self.offsets.last().unwrap_or(&0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn layout(&self) -> &TableDef {
        &self.layout
    }

    pub fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    /// Resolves a global row index into `(batch_ref, row_within_batch)`.
    #[inline]
    fn locate(&self, index: usize) -> Option<(&RecordBatch, usize)> {
        if index >= self.len() {
            return None;
        }
        let batch_idx = match self.offsets.binary_search(&index) {
            Ok(mut pos) => {
                // Skip empty batches that share the same offset.
                while pos + 1 < self.batches.len() && self.batches[pos].num_rows() == 0 {
                    pos += 1;
                }
                pos
            }
            Err(next) => next - 1,
        };
        let row = index - self.offsets[batch_idx];
        Some((&self.batches[batch_idx], row))
    }

    /// Zero-copy slice view of `(_id, _place)` for row `index`.
    pub fn row_id_and_place(&self, index: usize) -> Option<(&[u8], &[u8])> {
        let (batch, row) = self.locate(index)?;
        let ids = batch.column(self.sys.id).as_any().downcast_ref::<BinaryArray>()?;
        let places = batch.column(self.sys.place).as_any().downcast_ref::<BinaryArray>()?;
        Some((ids.value(row), places.value(row)))
    }

    /// Returns `(valid_from, valid_to)` for row `index` without allocating.
    pub fn row_valid_time(&self, index: usize) -> Option<(Option<i64>, Option<i64>)> {
        let (batch, row) = self.locate(index)?;
        Some((
            timestamp_opt(batch, self.sys.valid_from, row),
            timestamp_opt(batch, self.sys.valid_to, row),
        ))
    }

    /// Returns `_expires` for row `index` without allocating.
    pub fn row_expires(&self, index: usize) -> Option<Option<i64>> {
        let (batch, row) = self.locate(index)?;
        Some(timestamp_opt(batch, self.sys.expires, row))
    }

    /// Computes the exact [`Row::charged_bytes`] for row `index` directly over Arrow column arrays,
    /// without allocating a `Row`, `BTreeMap`, or `Value`.
    pub fn row_charged_bytes(&self, index: usize) -> Option<usize> {
        let (batch, row) = self.locate(index)?;
        let ids = batch.column(self.sys.id).as_any().downcast_ref::<BinaryArray>()?;
        let places = batch.column(self.sys.place).as_any().downcast_ref::<BinaryArray>()?;
        let key = places
            .value(row)
            .len()
            .saturating_add(ids.value(row).len())
            .saturating_add(2);

        let units_arr = batch.column(self.sys.units).as_any().downcast_ref::<ListArray>()?;
        let units_bytes = unique_binary_len_sum(&unit_items(units_arr, row).ok()?);

        let expires_present = timestamp_opt(batch, self.sys.expires, row).is_some();
        let times = 16usize.saturating_add(if expires_present { 8 } else { 0 });

        let mut columns_bytes = 0usize;
        for (col_def, &col_idx) in self.layout.columns.iter().zip(&self.declared_indices) {
            let array = batch.column(col_idx);
            if !array.is_null(row) {
                columns_bytes = columns_bytes
                    .saturating_add(col_def.name.len())
                    .saturating_add(arrow_value_charged_bytes(&col_def.ty, array.as_ref(), row));
            }
        }
        Some(
            key.saturating_add(units_bytes)
                .saturating_add(times)
                .saturating_add(columns_bytes),
        )
    }

    /// Extracts one [`PutRow`] directly from the validated Arrow columns at `index`,
    /// avoiding the intermediate `Row` allocation and clone.
    pub fn put_row(&self, index: usize) -> Result<PutRow, &'static str> {
        let (batch, row) = self
            .locate(index)
            .ok_or("a put names a missing typed row")?;
        let ids = batch
            .column(self.sys.id)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or("typed rows lack a binary system column")?;
        let places = batch
            .column(self.sys.place)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or("typed rows lack a binary system column")?;
        let units_arr = batch
            .column(self.sys.units)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("typed rows lack their units")?;
        let units = row_units(units_arr, row)?;
        let valid_from = timestamp_opt(batch, self.sys.valid_from, row);
        let valid_to = timestamp_opt(batch, self.sys.valid_to, row);
        let expires = timestamp_opt(batch, self.sys.expires, row);

        let mut columns = BTreeMap::new();
        for (col_def, &col_idx) in self.layout.columns.iter().zip(&self.declared_indices) {
            let array = batch.column(col_idx);
            if !array.is_null(row) {
                let value = arrow_value_at(&col_def.ty, array.as_ref(), row)?;
                if !value.is_null() {
                    columns.insert(col_def.name.clone(), Term::Value(value));
                }
            }
        }

        Ok(PutRow {
            bound_debits: Default::default(),
            id: ids.value(row).to_vec(),
            place: places.value(row).to_vec(),
            units,
            valid_from: valid_from.map(Instant::At),
            valid_to: valid_to.map(Instant::At),
            expires: expires.map(Instant::At),
            columns,
        })
    }

    /// Materializes `(Row, valid_from)` for row `index`.
    pub fn row_image(&self, index: usize) -> Result<(Row, Option<i64>), &'static str> {
        let (batch, row) = self
            .locate(index)
            .ok_or("a put names a missing typed row")?;
        let ids = batch
            .column(self.sys.id)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or("typed rows lack a binary system column")?;
        let places = batch
            .column(self.sys.place)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or("typed rows lack a binary system column")?;
        let units_arr = batch
            .column(self.sys.units)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("typed rows lack their units")?;
        let units = row_units(units_arr, row)?;
        let valid_from = timestamp_opt(batch, self.sys.valid_from, row);
        let valid_to = timestamp_opt(batch, self.sys.valid_to, row);
        let valid = match (valid_from, valid_to) {
            (None, None) => ValidTime::ALWAYS,
            (from, to) => ValidTime::new(from.unwrap_or(i64::MIN), to)
                .ok_or("a typed row's valid time is empty")?,
        };
        let expires = timestamp_opt(batch, self.sys.expires, row);
        let mut columns = BTreeMap::new();
        for (col_def, &col_idx) in self.layout.columns.iter().zip(&self.declared_indices) {
            let array = batch.column(col_idx);
            if !array.is_null(row) {
                let value = arrow_value_at(&col_def.ty, array.as_ref(), row)?;
                if !value.is_null() {
                    columns.insert(col_def.name.clone(), value);
                }
            }
        }
        Ok((
            Row {
                id: ids.value(row).to_vec(),
                place: places.value(row).to_vec(),
                units,
                valid,
                expires,
                columns,
            },
            valid_from,
        ))
    }

    /// Returns the column index of a declared column in each `RecordBatch`, if present.
    pub fn declared_column_index(&self, name: &str) -> Option<(usize, &ColumnType)> {
        self.layout
            .columns
            .iter()
            .zip(&self.declared_indices)
            .find(|(col, _)| col.name == name)
            .map(|(col, &idx)| (idx, &col.ty))
    }

    /// Column indices for system fields inside each batch.
    pub fn id_column_index(&self) -> usize {
        self.sys.id
    }

    pub fn place_column_index(&self) -> usize {
        self.sys.place
    }

    pub fn units_column_index(&self) -> usize {
        self.sys.units
    }

    pub fn valid_from_column_index(&self) -> Option<usize> {
        self.sys.valid_from
    }

    pub fn valid_to_column_index(&self) -> Option<usize> {
        self.sys.valid_to
    }

    pub fn expires_column_index(&self) -> Option<usize> {
        self.sys.expires
    }
}

fn resolve_system_indices(schema: &Schema, has_batches: bool) -> Result<SystemIndices, &'static str> {
    let find_optional = |name: &str| schema.index_of(name).ok();
    if !has_batches {
        // An empty stream (zero batches) matches decode_with, which only inspects schema for unknown columns.
        return Ok(SystemIndices {
            id: find_optional(ID).unwrap_or(0),
            place: find_optional(PLACE).unwrap_or(0),
            units: find_optional(UNITS).unwrap_or(0),
            valid_from: find_optional(VALID_FROM),
            valid_to: find_optional(VALID_TO),
            expires: find_optional(EXPIRES),
        });
    }
    let id = schema
        .index_of(ID)
        .map_err(|_| "typed rows lack a binary system column")?;
    let place = schema
        .index_of(PLACE)
        .map_err(|_| "typed rows lack a binary system column")?;
    let units = schema
        .index_of(UNITS)
        .map_err(|_| "typed rows lack their units")?;
    Ok(SystemIndices {
        id,
        place,
        units,
        valid_from: find_optional(VALID_FROM),
        valid_to: find_optional(VALID_TO),
        expires: find_optional(EXPIRES),
    })
}

fn validate_batch(
    batch: &RecordBatch,
    layout: &TableDef,
    sys: SystemIndices,
    declared_indices: &[usize],
) -> Result<(), &'static str> {
    let ids = batch
        .column(sys.id)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or("typed rows lack a binary system column")?;
    let places = batch
        .column(sys.place)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .ok_or("typed rows lack a binary system column")?;
    let units = batch
        .column(sys.units)
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or("typed rows lack their units")?;

    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(());
    }
    if ids.null_count() != 0 || places.null_count() != 0 {
        return Err("a typed row lacks its id or place");
    }
    for row in 0..num_rows {
        unit_items(units, row)?;
    }

    let valid_from = match sys.valid_from {
        Some(idx) => Some(
            batch
                .column(idx)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or("a typed system time is not a microsecond timestamp")?,
        ),
        None => None,
    };
    let valid_to = match sys.valid_to {
        Some(idx) => Some(
            batch
                .column(idx)
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or("a typed system time is not a microsecond timestamp")?,
        ),
        None => None,
    };
    if let Some(idx) = sys.expires {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or("a typed system time is not a microsecond timestamp")?;
    }

    if valid_from.is_some() || valid_to.is_some() {
        for row in 0..num_rows {
            let from = valid_from.and_then(|c| (!c.is_null(row)).then(|| c.value(row)));
            let to = valid_to.and_then(|c| (!c.is_null(row)).then(|| c.value(row)));
            if from.is_some() || to.is_some() {
                ValidTime::new(from.unwrap_or(i64::MIN), to)
                    .ok_or("a typed row's valid time is empty")?;
            }
        }
    }

    for (col_def, &col_idx) in layout.columns.iter().zip(declared_indices) {
        validate_column_array(&col_def.ty, batch.column(col_idx).as_ref())?;
    }
    Ok(())
}

// A live list has no spelling for a missing element. Inspect only its
// visible slice, since a null parent can mask arbitrary child slots.
fn list_items(list: &ListArray, index: usize) -> Result<arrow_array::ArrayRef, &'static str> {
    if index >= list.len() || list.is_null(index) {
        return Err("missing typed list");
    }
    let items = list.value(index);
    if items.null_count() != 0 {
        return Err("a typed list contains a null item");
    }
    Ok(items)
}

fn unit_items(units: &ListArray, index: usize) -> Result<BinaryArray, &'static str> {
    list_items(units, index)?.as_any().downcast_ref::<BinaryArray>()
        .cloned().ok_or("typed units are not binary")
}

/// Decode the required set without silently discarding absent custody units.
pub fn row_units(units: &ListArray, index: usize) -> Result<BTreeSet<Vec<u8>>, &'static str> {
    Ok(unit_items(units, index)?.iter().flatten().map(<[u8]>::to_vec).collect())
}

fn validate_column_array(ty: &ColumnType, array: &dyn Array) -> Result<(), &'static str> {
    let mismatch = "a typed column does not have its declared Arrow type";
    if array.null_count() == array.len() {
        // decode_with skips type checking on null elements; all-null columns are always valid.
        return Ok(());
    }
    match ty {
        ColumnType::Bool => {
            array.as_any().downcast_ref::<BooleanArray>().ok_or(mismatch)?;
        }
        ColumnType::Int64 => {
            array.as_any().downcast_ref::<Int64Array>().ok_or(mismatch)?;
        }
        ColumnType::Float64 => {
            array.as_any().downcast_ref::<Float64Array>().ok_or(mismatch)?;
        }
        ColumnType::Decimal { precision, scale } => {
            if array.data_type() != &DataType::Decimal128(*precision, *scale as i8) {
                return Err(mismatch);
            }
            let dec = array.as_any().downcast_ref::<Decimal128Array>().ok_or(mismatch)?;
            let limit = 10u128.pow(u32::from(*precision));
            for i in 0..dec.len() {
                if !dec.is_null(i) && dec.value(i).unsigned_abs() >= limit {
                    return Err(mismatch);
                }
            }
        }
        ColumnType::Utf8 => {
            array.as_any().downcast_ref::<StringArray>().ok_or(mismatch)?;
        }
        ColumnType::Binary | ColumnType::Id => {
            array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
        }
        ColumnType::Geometry => {
            let wkb = array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
            if (0..wkb.len()).any(|i| !wkb.is_null(i) && !crate::model::canonical_geometry(wkb.value(i))) {
                return Err(mismatch);
            }
        }
        ColumnType::Timestamp => {
            array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or(mismatch)?;
        }
        ColumnType::Vector { .. } | ColumnType::Point => {
            for index in 0..array.len() {
                validate_element_at(ty, array, index)?;
            }
        }
        ColumnType::List(element) => {
            let list = array.as_any().downcast_ref::<ListArray>().ok_or(mismatch)?;
            for i in 0..list.len() {
                if !list.is_null(i) {
                    let slice = list_items(list, i)?;
                    validate_column_array(element, slice.as_ref())?;
                }
            }
        }
        ColumnType::Struct(fields) => {
            let members = array.as_any().downcast_ref::<StructArray>().ok_or(mismatch)?;
            for field_type in fields {
                let col = members.column_by_name(&field_type.name).ok_or(mismatch)?;
                if members.null_count() == 0 {
                    if !field_type.nullable && col.null_count() != 0 { return Err(mismatch); }
                    validate_column_array(&field_type.ty, col.as_ref())?;
                } else {
                    // Only validate positions where the enclosing struct is non-null.
                    for i in 0..members.len() {
                        if !members.is_null(i) {
                            if !field_type.nullable && col.is_null(i) { return Err(mismatch); }
                            validate_element_at(&field_type.ty, col.as_ref(), i)?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn validate_element_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<(), &'static str> {
    let mismatch = "a typed column does not have its declared Arrow type";
    if array.is_null(index) {
        return Ok(());
    }
    match ty {
        ColumnType::Bool => {
            array.as_any().downcast_ref::<BooleanArray>().ok_or(mismatch)?;
        }
        ColumnType::Int64 => {
            array.as_any().downcast_ref::<Int64Array>().ok_or(mismatch)?;
        }
        ColumnType::Float64 => {
            array.as_any().downcast_ref::<Float64Array>().ok_or(mismatch)?;
        }
        ColumnType::Decimal { precision, scale } => {
            if array.data_type() != &DataType::Decimal128(*precision, *scale as i8) {
                return Err(mismatch);
            }
            let dec = array.as_any().downcast_ref::<Decimal128Array>().ok_or(mismatch)?;
            if dec.value(index).unsigned_abs() >= 10u128.pow(u32::from(*precision)) {
                return Err(mismatch);
            }
        }
        ColumnType::Utf8 => {
            array.as_any().downcast_ref::<StringArray>().ok_or(mismatch)?;
        }
        ColumnType::Binary | ColumnType::Id => {
            array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
        }
        ColumnType::Geometry => {
            let wkb = array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
            if !wkb.is_null(index) && !crate::model::canonical_geometry(wkb.value(index)) {
                return Err(mismatch);
            }
        }
        ColumnType::Timestamp => {
            array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or(mismatch)?;
        }
        ColumnType::Vector { dims } => { vector_items(array, index, *dims)?; }
        ColumnType::Point => { point_at(array, index)?; }
        ColumnType::List(element) => {
            let list = array.as_any().downcast_ref::<ListArray>().ok_or(mismatch)?;
            let slice = list_items(list, index)?;
            validate_column_array(element, slice.as_ref())?;
        }
        ColumnType::Struct(fields) => {
            let members = array.as_any().downcast_ref::<StructArray>().ok_or(mismatch)?;
            for field_type in fields {
                let col = members.column_by_name(&field_type.name).ok_or(mismatch)?;
                if !field_type.nullable && col.is_null(index) { return Err(mismatch); }
                validate_element_at(&field_type.ty, col.as_ref(), index)?;
            }
        }
    }
    Ok(())
}

#[inline]
fn timestamp_opt(batch: &RecordBatch, col: Option<usize>, row: usize) -> Option<i64> {
    let idx = col?;
    let arr = batch
        .column(idx)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()?;
    (!arr.is_null(row)).then(|| arr.value(row))
}

/// Sums byte lengths of unique non-null entries in a `BinaryArray`, matching
/// `BTreeSet<Vec<u8>>` deduplication in `Row::charged_bytes` without heap-allocating byte copies.
fn unique_binary_len_sum(bin: &BinaryArray) -> usize {
    let len = bin.len();
    if len == 0 {
        return 0;
    }
    if len == 1 {
        return if bin.is_null(0) { 0 } else { bin.value(0).len() };
    }
    // Common small-set fast path without BTreeSet heap allocation for up to 8 units.
    if len <= 8 {
        let mut seen: [&[u8]; 8] = [&[]; 8];
        let mut count = 0usize;
        let mut total = 0usize;
        for i in 0..len {
            if !bin.is_null(i) {
                let v = bin.value(i);
                if !seen[..count].contains(&v) {
                    seen[count] = v;
                    count += 1;
                    total = total.saturating_add(v.len());
                }
            }
        }
        return total;
    }
    let mut seen = BTreeSet::new();
    let mut total = 0usize;
    for v in bin.iter().flatten() {
        if seen.insert(v) {
            total = total.saturating_add(v.len());
        }
    }
    total
}

/// Computes `Value::charged_bytes` directly from an Arrow array at `index` with zero allocations.
pub fn arrow_value_charged_bytes(ty: &ColumnType, array: &dyn Array, index: usize) -> usize {
    if array.is_null(index) {
        return 0;
    }
    match ty {
        ColumnType::Bool => 1,
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp => 8,
        ColumnType::Decimal { .. } => 17,
        ColumnType::Point => 16,
        ColumnType::Vector { dims } => usize::from(*dims).saturating_mul(4),
        ColumnType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .map_or(0, |a| a.value(index).len()),
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .map_or(0, |a| a.value(index).len()),
        ColumnType::List(element) => {
            let Some(list) = array.as_any().downcast_ref::<ListArray>() else {
                return 0;
            };
            let items = list.value(index);
            let mut total = 0usize;
            for i in 0..items.len() {
                total = total.saturating_add(arrow_value_charged_bytes(element, items.as_ref(), i));
            }
            total
        }
        ColumnType::Struct(fields) => {
            let Some(members) = array.as_any().downcast_ref::<StructArray>() else {
                return 0;
            };
            let mut total = 0usize;
            for field_type in fields {
                if let Some(col) = members.column_by_name(&field_type.name)
                    && !col.is_null(index)
                {
                    total = total
                        .saturating_add(field_type.name.len())
                        .saturating_add(arrow_value_charged_bytes(&field_type.ty, col.as_ref(), index));
                }
            }
            total
        }
    }
}

// A null parent masks its children. For a live parent, never interpret
// padding in a null child slot as a physical coordinate or component.
fn vector_items(array: &dyn Array, index: usize, dims: u16) -> Result<&[f32], &'static str> {
    let mismatch = "invalid typed vector";
    let list = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or(mismatch)?;
    if list.value_length() != i32::from(dims) { return Err(mismatch); }
    let items = list.values().as_any().downcast_ref::<Float32Array>().ok_or(mismatch)?;
    let start = index * usize::from(dims);
    let end = start + usize::from(dims);
    if items.null_count() != 0 && (start..end).any(|i| items.is_null(i)) { return Err(mismatch); }
    Ok(&items.values()[start..end])
}

fn point_at(array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    let mismatch = "invalid typed point";
    let point = array.as_any().downcast_ref::<StructArray>().ok_or(mismatch)?;
    let coordinate = |name| {
        let values = point.column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<Float64Array>()).ok_or(mismatch)?;
        if values.is_null(index) { return Err(mismatch); }
        Ok(F64(values.value(index)))
    };
    Ok(Value::Point { lon: coordinate("lon")?, lat: coordinate("lat")? })
}

/// Decodes one Arrow value at `index` according to `ty`.
pub fn arrow_value_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    let mismatch = "a typed column does not have its declared Arrow type";
    if index >= array.len() { return Err(mismatch); }
    if array.is_null(index) {
        return Ok(Value::Null);
    }
    macro_rules! downcast {
        ($array:ty) => {
            array.as_any().downcast_ref::<$array>().ok_or(mismatch)?
        };
    }
    Ok(match ty {
        ColumnType::Bool => Value::Bool(downcast!(BooleanArray).value(index)),
        ColumnType::Int64 => Value::Int64(downcast!(Int64Array).value(index)),
        ColumnType::Float64 => Value::Float64(F64(downcast!(Float64Array).value(index))),
        ColumnType::Decimal { precision, scale } => {
            if array.data_type() != &DataType::Decimal128(*precision, *scale as i8) {
                return Err(mismatch);
            }
            let value = Value::Decimal {
                scale: *scale,
                unscaled: downcast!(Decimal128Array).value(index),
            };
            if !ty.admits(&value) {
                return Err(mismatch);
            }
            value
        }
        ColumnType::Utf8 => Value::Utf8(downcast!(StringArray).value(index).to_owned()),
        ColumnType::Binary => Value::Binary(downcast!(BinaryArray).value(index).to_vec()),
        ColumnType::Geometry => {
            let value = Value::Geometry(downcast!(BinaryArray).value(index).to_vec());
            if !ty.admits(&value) {
                return Err(mismatch);
            }
            value
        }
        ColumnType::Id => Value::Id(downcast!(BinaryArray).value(index).to_vec()),
        ColumnType::Timestamp => Value::Timestamp(downcast!(TimestampMicrosecondArray).value(index)),
        ColumnType::Vector { dims } => Value::Vector(
            vector_items(array, index, *dims)?.iter().copied().map(F32).collect(),
        ),
        ColumnType::Point => point_at(array, index)?,
        ColumnType::List(element) => {
            let items = list_items(downcast!(ListArray), index)?;
            Value::List(
                (0..items.len())
                    .map(|item| arrow_value_at(element, items.as_ref(), item))
                    .collect::<Result<_, _>>()?,
            )
        }
        ColumnType::Struct(fields) => {
            let members = downcast!(StructArray);
            let mut values = BTreeMap::new();
            for field_type in fields {
                let column = members.column_by_name(&field_type.name).ok_or(mismatch)?;
                let value = arrow_value_at(&field_type.ty, column.as_ref(), index)?;
                if value.is_null() && !field_type.nullable { return Err(mismatch); }
                if !value.is_null() {
                    values.insert(field_type.name.clone(), value);
                }
            }
            Value::Struct(values)
        }
    })
}

/// Maps an Arrow [`Field`] to its RTDB [`ColumnType`].
pub fn column_type_from_field(field: &Field) -> Result<ColumnType, &'static str> {
    let ty = infer_type(field)?;
    ty.valid().then_some(ty).ok_or("invalid typed Arrow declaration")
}

fn infer_type(field: &Field) -> Result<ColumnType, &'static str> {
    let marked = field.metadata().get(TYPED_KEY).map(String::as_str);
    Ok(match (field.data_type(), marked) {
        (DataType::Boolean, None) => ColumnType::Bool,
        (DataType::Int64, None) => ColumnType::Int64,
        (DataType::Float64, None) => ColumnType::Float64,
        (DataType::Decimal128(precision, scale), None) => ColumnType::decimal(
            u32::from(*precision),
            u32::try_from(*scale).map_err(|_| "a decimal scale cannot be negative")?,
        )
        .ok_or("a decimal column requires 1 to 38 digits and scale at most precision")?,
        (DataType::Utf8, None) => ColumnType::Utf8,
        (DataType::Binary, Some("id")) => ColumnType::Id,
        (DataType::Binary, Some("geometry")) => ColumnType::Geometry,
        (DataType::Binary, None) => ColumnType::Binary,
        (DataType::Timestamp(TimeUnit::Microsecond, _), None) => ColumnType::Timestamp,
        (DataType::FixedSizeList(item, dims), None) if *item.data_type() == DataType::Float32
            && !item.metadata().contains_key(TYPED_KEY) => {
            ColumnType::Vector {
                dims: u16::try_from(*dims).map_err(|_| "a vector column is too wide")?,
            }
        }
        (DataType::Struct(fields), Some("point")) if fields.len() == 2
            && fields[0].name() == "lon" && fields[1].name() == "lat"
            && fields.iter().all(|child| child.data_type() == &DataType::Float64
                && !child.metadata().contains_key(TYPED_KEY)) => ColumnType::Point,
        (DataType::List(item), None) => ColumnType::List(Box::new(infer_type(item)?)),
        (DataType::Struct(fields), None) => {
            let mut names = BTreeSet::new();
            if fields.iter().any(|child| !names.insert(child.name())) {
                return Err("a typed struct repeats a field");
            }
            ColumnType::Struct(fields.iter().map(|field| Ok(FieldType {
                name: field.name().clone(),
                ty: infer_type(field)?,
                nullable: field.is_nullable(),
            })).collect::<Result<_, &'static str>>()?)
        }
        _ => return Err("a typed column has an Arrow type no typed type maps to"),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, FixedSizeListArray, Float32Array, Float64Array, StructArray};
    use arrow_schema::{DataType, Field};

    use super::{arrow_value_at, column_type_from_field, validate_column_array, TYPED_KEY};
    use crate::model::{ColumnType, F32, FieldType, Value};

    #[test]
    fn list_validity_and_declaration_bounds_precede_projection() {
        let ty = ColumnType::List(Box::new(ColumnType::Int64));
        let lists = arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Int64Type, _, _>(
            [None, Some(vec![]), Some(vec![Some(1), None])],
        );
        assert_eq!(arrow_value_at(&ty, &lists, 0), Ok(Value::Null));
        assert_eq!(arrow_value_at(&ty, &lists, 1), Ok(Value::List(vec![])));
        assert!(!ty.admits(&Value::List(vec![Value::Int64(1), Value::Null])));
        assert!(validate_column_array(&ty, &lists).is_err());
        assert!(arrow_value_at(&ty, &lists, 2).is_err());
        for width in [0, i32::from(crate::model::MAX_VECTOR_DIMS) + 1] {
            let item = Arc::new(Field::new("item", DataType::Float32, false));
            assert!(column_type_from_field(&Field::new("v", DataType::FixedSizeList(item, width), true)).is_err());
        }
    }

    #[test]
    fn only_live_vector_children_contribute_to_the_image() {
        let ty = ColumnType::Vector { dims: 2 };
        let vectors = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", DataType::Float32, true)), 2,
            Arc::new(Float32Array::from(vec![None, None, Some(-0.0), Some(0.0), None, Some(1.0)])),
            Some(vec![false, true, true].into()),
        ).unwrap();
        assert!(validate_column_array(&ty, &vectors.slice(0, 2)).is_ok());
        assert_eq!(arrow_value_at(&ty, &vectors, 0), Ok(Value::Null));
        assert_eq!(arrow_value_at(&ty, &vectors.slice(1, 1), 0), Ok(Value::Vector(vec![F32(-0.0), F32(0.0)])));
        assert!(validate_column_array(&ty, &vectors).is_err());
        assert!(arrow_value_at(&ty, &vectors, 2).is_err());
        assert!(arrow_value_at(&ty, &vectors, vectors.len()).is_err());
    }

    #[test]
    fn typed_struct_omission_is_the_only_nullable_member_spelling() {
        let ty = ColumnType::Struct(vec![FieldType { name: "x".into(), ty: ColumnType::Float64, nullable: true }]);
        let child = StructArray::new(
            vec![Field::new("x", DataType::Float64, true)].into(),
            vec![Arc::new(Float64Array::from(vec![None::<f64>]))], None,
        );
        let absent = Value::Struct(Default::default());
        assert!(ty.admits(&absent));
        assert_eq!(arrow_value_at(&ty, &child, 0), Ok(absent));
        assert!(!ty.admits(&Value::Struct([("x".into(), Value::Null)].into())));
        let wrong = Field::new("x", DataType::Float64, true)
            .with_metadata([(TYPED_KEY.to_owned(), "id".to_owned())].into());
        assert!(column_type_from_field(&wrong).is_err());
    }
}
