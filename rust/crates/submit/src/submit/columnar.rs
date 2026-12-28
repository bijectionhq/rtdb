//! Zero-`BTreeMap` columnar submit batch representation over Arrow `RecordBatch`es.
//!
//! Validates submitted Arrow IPC batches directly over column arrays, computes exact
//! [`Row::charged_bytes`](rtdb_schema::model::Row::charged_bytes) without materializing per-row
//! `BTreeMap`s, and extracts [`PutRow`]s on demand when lowering into [`crate::submit::Submit`].

use rtdb_value::model::charge as wire_charge;
use rtdb_schema::model::ColumnRules;
use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{
    Array, ArrowPrimitiveType, BinaryArray, BooleanArray, Decimal128Array, FixedSizeListArray, Float32Array,
    Float64Array, GenericByteArray, Int64Array, ListArray, PrimitiveArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, types::{BinaryType, ByteArrayType, Utf8Type},
};
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use rtdb_columnar::{page::{fixed_span, row_span}, parts::{page, texts}};

use rtdb_schema::model::{
    charge,
    ColumnDef, ColumnType, EXPIRES, F32, F64, FieldType, ID, TableDef, TableName,
    UNITS, VALID_FROM, VALID_TO, ValidTime, Value,
};
use super::{Instant, PutRow, Term};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod live_items;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod columnar_step;
use columnar_step as step;
use live_items::{all_live, every_item};
use placed::placed;

/// Metadata key marking columns whose Arrow data type alone does not distinguish their RTDB type.
pub use rtdb_typed_model::read::ARROW_TYPED_KEY as TYPED_KEY;

const SYSTEM_COLUMNS: [&str; 5] = [ID, UNITS, VALID_FROM, VALID_TO, EXPIRES];

/// A validated sequence of Arrow [`RecordBatch`]es representing submitted rows for one table,
/// stored in native columnar form without materializing per-row `BTreeMap`s.
#[derive(Clone, Debug)]
pub struct ColumnarSubmitBatch {
    layout: TableDef,
    batches: Vec<RecordBatch>,
    /// Prefix row offsets (`offsets.len() == batches.len() + 1`, `offsets[0] == 0`).
    offsets: Vec<usize>,
    /// Column indices into each batch's schema for `(key, units, valid_from, valid_to, expires)`.
    sys: SystemIndices,
    /// `(declared_column_index, arrow_column_index)` for each declared column in `layout.columns`.
    declared_indices: Vec<usize>,
}

#[derive(Clone, Copy, Debug)]
struct SystemIndices {
    id: usize,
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
            valid_mode: true.into(),
            expires: true,
            primary_key: vec!["_id".into()], partition_by: None,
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
            total = step::rows_after(total, batch.num_rows())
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
        step::rows_held(&self.offsets)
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
        let (batch, row) = placed(&self.offsets, index)?;
        Some((self.batches.get(batch)?, row))
    }

    /// Computes the exact [`Row::charged_bytes`] for row `index` directly over Arrow column arrays,
    /// without allocating a `Row`, `BTreeMap`, or `Value`.
    pub fn row_charged_bytes(&self, index: usize) -> Option<usize> {
        let (batch, row) = self.locate(index)?;
        let key = |column: usize| bytes_at(batch.column(column).as_any().downcast_ref::<BinaryArray>()?, row);
        let (prefix, suffix) = rtdb_storage_encoding::row_key::split_key(key(self.sys.id)?)?;
        let (id, place) = (suffix.len(), charge::prefix(&prefix));
        let units = unit_items(batch.column(self.sys.units).as_any().downcast_ref::<ListArray>()?, row).ok()?;
        let units = charge::distinct(&items_of(&units).ok()?);
        let expires = timestamp_at(batch, self.sys.expires, row).ok()?.is_some();

        Some(charge::row(place, id, units, expires, self.charged_columns(batch, row)))
    }

    /// The charge of the declared columns that `row` has.
    fn charged_columns(&self, batch: &RecordBatch, row: usize) -> usize {
        let mut columns = 0;
        for (col_def, &col_idx) in self.layout.columns.iter().zip(&self.declared_indices) {
            let array = batch.column(col_idx);
            if !array.is_null(row) {
                columns = wire_charge::named(columns, col_def.name.len(), arrow_value_charged_bytes(&col_def.ty, array.as_ref(), row));
            }
        }
        columns
    }

    /// Extracts one [`PutRow`] directly from the validated Arrow columns at `index`,
    /// avoiding the intermediate `Row` allocation and clone.
    pub fn put_row(&self, index: usize) -> Result<PutRow, &'static str> {
        let (batch, row) = self
            .locate(index)
            .ok_or("a put names a missing typed row")?;
        let key = |column: usize| batch.column(column).as_any().downcast_ref::<BinaryArray>()
            .and_then(|keys| bytes_at(keys, row)).ok_or("typed rows lack a binary system column");
        let (place, id) = rtdb_storage_encoding::row_key::split_key(key(self.sys.id)?).ok_or("invalid typed primary key")?;
        let id = id.to_vec();
        let units_arr = batch
            .column(self.sys.units)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("typed rows lack their units")?;
        let units = row_units(units_arr, row)?;
        let valid_from = timestamp_at(batch, self.sys.valid_from, row)?;
        let valid_to = timestamp_at(batch, self.sys.valid_to, row)?;
        let expires = timestamp_at(batch, self.sys.expires, row)?;

        let columns = self.put_columns(batch, row)?;

        Ok(PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: place, suffix: id },
            units,
            valid_from: valid_from.map(Instant::At),
            valid_to: valid_to.map(Instant::At),
            expires: expires.map(Instant::At),
            columns,
        })
    }

    /// The declared columns that `row` has. A null one is left out.
    fn put_columns(&self, batch: &RecordBatch, row: usize) -> Result<BTreeMap<String, Term>, &'static str> {
        let mut columns = BTreeMap::new();
        for (col_def, &col_idx) in self.layout.columns.iter().zip(&self.declared_indices) {
            let array = batch.column(col_idx);
            if !array.is_null(row) {
                let value = arrow_value_at(&col_def.ty, array.as_ref(), row)?;
                if !value.is_null() {
                    if !col_def.ty.admits(&value) { return Err("a typed value does not fit its column"); }
                    columns.insert(col_def.name.clone(), Term::Value(value));
                }
            }
        }
        Ok(columns)
    }
}

fn resolve_system_indices(schema: &Schema, has_batches: bool) -> Result<SystemIndices, &'static str> {
    // An empty stream (zero batches) matches decode_with, which only inspects schema for unknown columns.
    let found = |name: &str| schema.index_of(name).ok();
    let needed = |name: &str, missing: &'static str| step::needed_column(found(name), has_batches).ok_or(missing);
    Ok(SystemIndices {
        id: needed(ID, "typed rows lack a binary system column")?,
        units: needed(UNITS, "typed rows lack their units")?,
        valid_from: found(VALID_FROM),
        valid_to: found(VALID_TO),
        expires: found(EXPIRES),
    })
}

fn validate_batch(
    batch: &RecordBatch,
    layout: &TableDef,
    sys: SystemIndices,
    declared_indices: &[usize],
) -> Result<(), &'static str> {
    let units = validate_keys(batch, sys)?;
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok(());
    }
    for row in 0..num_rows {
        unit_items(units, row)?;
    }

    timestamp_at(batch, sys.expires, 0)?;
    if step::states_valid_time(sys.valid_from, sys.valid_to) {
        for row in 0..num_rows {
            let (from, to) = (timestamp_at(batch, sys.valid_from, row)?, timestamp_at(batch, sys.valid_to, row)?);
            ValidTime::new(from.unwrap_or(i64::MIN), to).ok_or("a typed row's valid time is empty")?;
        }
    }

    for (col_def, &col_idx) in layout.columns.iter().zip(declared_indices) {
        validate_column_array(&col_def.ty, batch.column(col_idx).as_ref())?;
    }
    Ok(())
}

/// Checks the encoded primary keys before returning the batch’s units.
fn validate_keys(batch: &RecordBatch, sys: SystemIndices) -> Result<&ListArray, &'static str> {
    let key = |column: usize| batch.column(column).as_any().downcast_ref::<BinaryArray>()
        .ok_or("typed rows lack a binary system column");
    let ids = key(sys.id)?;
    let units = batch.column(sys.units).as_any().downcast_ref::<ListArray>().ok_or("typed rows lack their units")?;
    if !step::keys_whole(ids.null_count()) || ids.iter().flatten().any(|key| rtdb_storage_encoding::row_key::split_key(key).is_none()) {
        return Err("a typed row lacks a valid primary key");
    }
    Ok(units)
}

// A live list has no spelling for a missing element. Inspect only its
// visible slice, since a null parent can mask arbitrary child slots.
fn list_items(list: &ListArray, index: usize) -> Result<arrow_array::ArrayRef, &'static str> {
    if !step::present(index, list.len()) || list.is_null(index) {
        return Err("missing typed list");
    }
    let items = row_span(list.value_offsets(), index, list.values().len()).ok_or("missing typed list")?;
    let items = list.values().slice(items.start, items.len());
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
    Ok(items_of(&unit_items(units, index)?)?.into_iter().map(<[u8]>::to_vec).collect())
}

/// Every item of an array that has no null.
fn items_of(items: &BinaryArray) -> Result<Vec<&[u8]>, &'static str> {
    let rows = texts(items, 0..items.len()).map_err(|_| "typed units are not binary")?;
    every_item(rows).ok_or("a typed list contains a null item")
}

/// The bytes of a row that is no null.
fn bytes_at<T: ByteArrayType<Offset = i32>>(array: &GenericByteArray<T>, row: usize) -> Option<&[u8]> {
    texts(array, row..step::next_row(row)?).ok()?.get(0).flatten()
}

const MISMATCH: &str = "a typed column does not have its declared Arrow type";

/// The Arrow array of this type that a column is.
fn typed<T: 'static>(array: &dyn Array) -> Result<&T, &'static str> {
    array.as_any().downcast_ref::<T>().ok_or(MISMATCH)
}

/// The decimals of a column that declares this precision and scale.
fn decimals(precision: u8, scale: u8, array: &dyn Array) -> Result<&Decimal128Array, &'static str> {
    if array.data_type() != &DataType::Decimal128(precision, scale as i8) {
        return Err(MISMATCH);
    }
    typed::<Decimal128Array>(array)
}

pub fn validate_column_array(ty: &ColumnType, array: &dyn Array) -> Result<(), &'static str> {
    if step::all_null(array.null_count(), array.len()) {
        // decode_with skips type checking on null elements; all-null columns are always valid.
        return Ok(());
    }
    match ty {
        ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary | ColumnType::Id
        | ColumnType::Timestamp => validate_plain(ty, array),
        ColumnType::Decimal { precision, scale } => validate_decimals(ty, *scale, decimals(*precision, *scale, array)?),
        ColumnType::Geometry => validate_geometries(typed::<BinaryArray>(array)?),
        ColumnType::Vector { .. } | ColumnType::Point => (0..array.len()).try_for_each(|index| validate_element_at(ty, array, index)),
        ColumnType::List(element) => validate_lists(element, typed::<ListArray>(array)?),
        ColumnType::Struct(fields) => validate_members(fields, typed::<StructArray>(array)?),
    }
}

/// Checks a type whose Arrow array admits every value that it can hold. Any other type is not judged by its array alone.
fn validate_plain(ty: &ColumnType, array: &dyn Array) -> Result<(), &'static str> {
    match ty {
        ColumnType::Bool => typed::<BooleanArray>(array).map(|_| ()),
        ColumnType::Int64 => typed::<Int64Array>(array).map(|_| ()),
        ColumnType::Float64 => typed::<Float64Array>(array).map(|_| ()),
        ColumnType::Utf8 => typed::<StringArray>(array).map(|_| ()),
        ColumnType::Binary | ColumnType::Id => typed::<BinaryArray>(array).map(|_| ()),
        ColumnType::Timestamp => typed::<TimestampMicrosecondArray>(array).map(|_| ()),
        ColumnType::Decimal { .. } | ColumnType::Geometry | ColumnType::Vector { .. } | ColumnType::Point | ColumnType::List(_)
        | ColumnType::Struct(_) => Err(MISMATCH),
    }
}

fn validate_decimals(ty: &ColumnType, scale: u8, array: &Decimal128Array) -> Result<(), &'static str> {
    let decimals = page(array).map_err(|_| MISMATCH)?;
    let fits = |at| decimals.get(at).flatten().is_none_or(|unscaled| ty.admits(&Value::Decimal { unscaled, scale }));
    (0..decimals.len()).all(fits).then_some(()).ok_or(MISMATCH)
}

fn validate_geometries(array: &BinaryArray) -> Result<(), &'static str> {
    let shapes = texts(array, 0..array.len()).map_err(|_| MISMATCH)?;
    let canonical = |at| shapes.get(at).flatten().is_none_or(rtdb_schema::model::canonical_geometry);
    (0..array.len()).all(canonical).then_some(()).ok_or(MISMATCH)
}

fn validate_lists(element: &ColumnType, list: &ListArray) -> Result<(), &'static str> {
    for i in 0..list.len() {
        if !list.is_null(i) {
            validate_column_array(element, list_items(list, i)?.as_ref())?;
        }
    }
    Ok(())
}

fn validate_members(fields: &[FieldType], members: &StructArray) -> Result<(), &'static str> {
    for field_type in fields {
        let col: &dyn Array = members.column_by_name(&field_type.name).ok_or(MISMATCH)?.as_ref();
        if members.null_count() == 0 {
            if !step::member_admitted(field_type.nullable, col.null_count() != 0) { return Err(MISMATCH); }
            validate_column_array(&field_type.ty, col)?;
        } else {
            // Only validate positions where the enclosing struct is non-null.
            (0..members.len()).filter(|&i| !members.is_null(i)).try_for_each(|i| validate_member_at(field_type, col, i))?;
        }
    }
    Ok(())
}

/// Checks a member of the struct at `index`, which is there.
fn validate_member_at(member: &FieldType, column: &dyn Array, index: usize) -> Result<(), &'static str> {
    if !step::member_admitted(member.nullable, column.is_null(index)) { return Err(MISMATCH); }
    validate_element_at(&member.ty, column, index)
}

fn validate_element_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<(), &'static str> {
    if array.is_null(index) {
        return Ok(());
    }
    match ty {
        ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary | ColumnType::Id
        | ColumnType::Timestamp => validate_plain(ty, array),
        ColumnType::Decimal { precision, scale } => decimal_at(ty, *scale, decimals(*precision, *scale, array)?, index).map(|_| ()),
        ColumnType::Geometry => validate_geometry_at(typed::<BinaryArray>(array)?, index),
        ColumnType::Vector { dims } => vector_items(array, index, *dims).map(|_| ()),
        ColumnType::Point => point_at(array, index).map(|_| ()),
        ColumnType::List(element) => validate_column_array(element, list_items(typed::<ListArray>(array)?, index)?.as_ref()),
        ColumnType::Struct(fields) => {
            let members = typed::<StructArray>(array)?;
            fields.iter().try_for_each(|member| {
                validate_member_at(member, members.column_by_name(&member.name).ok_or(MISMATCH)?.as_ref(), index)
            })
        }
    }
}

fn validate_geometry_at(array: &BinaryArray, index: usize) -> Result<(), &'static str> {
    if !rtdb_schema::model::canonical_geometry(bytes_at(array, index).ok_or(MISMATCH)?) {
        return Err(MISMATCH);
    }
    Ok(())
}

/// The decimal of a row that is no null, if its type admits it.
fn decimal_at(ty: &ColumnType, scale: u8, array: &Decimal128Array, index: usize) -> Result<Value, &'static str> {
    let value = Value::Decimal { scale, unscaled: cell(array, index)? };
    if !ty.admits(&value) {
        return Err(MISMATCH);
    }
    Ok(value)
}

/// The time that a system column has for `row`, and `None` where it has none.
#[inline]
fn timestamp_at(batch: &RecordBatch, column: Option<usize>, row: usize) -> Result<Option<i64>, &'static str> {
    let Some(column) = column else { return Ok(None) };
    let times = batch.column(column).as_any().downcast_ref::<TimestampMicrosecondArray>().ok_or(NO_INSTANT)?;
    if times.timezone().is_none() { return Err(NO_INSTANT); }
    page(times).ok().and_then(|times| times.get(row)).ok_or("a typed system time lacks its row")
}

/// Computes `Value::charged_bytes` directly from an Arrow array at `index` with zero allocations.
pub fn arrow_value_charged_bytes(ty: &ColumnType, array: &dyn Array, index: usize) -> usize {
    if array.is_null(index) {
        return 0;
    }
    match ty {
        ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp | ColumnType::Decimal { .. }
        | ColumnType::Point | ColumnType::Vector { .. } => fixed_charge(ty),
        ColumnType::Utf8 => charged_text::<Utf8Type>(array, index),
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => charged_text::<BinaryType>(array, index),
        ColumnType::List(element) => charged_items(element, array, index),
        ColumnType::Struct(fields) => charged_members(fields, array, index),
    }
}

/// The charge of a type whose values are all of one size. The size of any other is in its array.
fn fixed_charge(ty: &ColumnType) -> usize {
    match ty {
        ColumnType::Bool => wire_charge::BOOL,
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp => wire_charge::WORD,
        ColumnType::Decimal { .. } => wire_charge::DECIMAL,
        ColumnType::Point => wire_charge::POINT,
        ColumnType::Vector { dims } => wire_charge::vector(usize::from(*dims)),
        ColumnType::Utf8 | ColumnType::Binary | ColumnType::Id | ColumnType::Geometry | ColumnType::List(_) | ColumnType::Struct(_) => 0,
    }
}

fn charged_text<T: ByteArrayType<Offset = i32>>(array: &dyn Array, index: usize) -> usize {
    array.as_any().downcast_ref::<GenericByteArray<T>>().and_then(|text| bytes_at(text, index)).map_or(0, <[u8]>::len)
}

fn charged_items(element: &ColumnType, array: &dyn Array, index: usize) -> usize {
    let Some(list) = array.as_any().downcast_ref::<ListArray>() else {
        return 0;
    };
    let Some(items) = row_span(list.value_offsets(), index, list.values().len()) else { return 0 };
    items.fold(0, |total, item| wire_charge::plus(total, arrow_value_charged_bytes(element, list.values().as_ref(), item)))
}

fn charged_members(fields: &[FieldType], array: &dyn Array, index: usize) -> usize {
    let Some(members) = array.as_any().downcast_ref::<StructArray>() else {
        return 0;
    };
    let mut total = 0;
    for field_type in fields {
        if let Some(col) = members.column_by_name(&field_type.name)
            && !col.is_null(index)
        {
            total = wire_charge::named(total, field_type.name.len(), arrow_value_charged_bytes(&field_type.ty, col.as_ref(), index));
        }
    }
    total
}

// A null parent masks its children. For a live parent, never interpret
// padding in a null child slot as a physical coordinate or component.
fn vector_items(array: &dyn Array, index: usize, dims: u16) -> Result<&[f32], &'static str> {
    let mismatch = "invalid typed vector";
    let list = array.as_any().downcast_ref::<FixedSizeListArray>().ok_or(mismatch)?;
    if !step::width_agrees(list.value_length(), dims) { return Err(mismatch); }
    let items = list.values().as_any().downcast_ref::<Float32Array>().ok_or(mismatch)?;
    let span = fixed_span(index, usize::from(dims), items.len()).ok_or(mismatch)?;
    if !all_live(page(items).map_err(|_| mismatch)?, span.start, span.end) { return Err(mismatch); }
    items.values().get(span).ok_or(mismatch)
}

/// The value of a row that is no null.
fn cell<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>, index: usize) -> Result<T::Native, &'static str> {
    page(array).ok().and_then(|rows| rows.get(index)).flatten().ok_or("a typed column does not have its declared Arrow type")
}

fn point_at(array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    let mismatch = "invalid typed point";
    let point = array.as_any().downcast_ref::<StructArray>().ok_or(mismatch)?;
    let coordinate = |name| {
        let values = point.column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<Float64Array>()).ok_or(mismatch)?;
        cell(values, index).map(F64).map_err(|_| mismatch)
    };
    Ok(Value::Point { lon: coordinate("lon")?, lat: coordinate("lat")? })
}

/// Decodes one Arrow value at `index` according to `ty`.
/// An answer is decoded here as well as a write, so a geometry is taken as its bytes. A write admits its values itself.
pub fn arrow_value_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    if !step::present(index, array.len()) { return Err(MISMATCH); }
    if array.is_null(index) {
        return Ok(Value::Null);
    }
    match ty {
        ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp | ColumnType::Utf8 | ColumnType::Point =>
            scalar_at(ty, array, index),
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => binary_at(ty, typed::<BinaryArray>(array)?, index),
        ColumnType::Decimal { precision, scale } => decimal_at(ty, *scale, decimals(*precision, *scale, array)?, index),
        ColumnType::Vector { dims } => Ok(Value::Vector(vector_items(array, index, *dims)?.iter().copied().map(F32).collect())),
        ColumnType::List(element) => list_at(element, typed::<ListArray>(array)?, index),
        ColumnType::Struct(fields) => struct_at(fields, typed::<StructArray>(array)?, index),
    }
}

/// The value of a type that has one Arrow array and no parameter. No other type is decoded here.
fn scalar_at(ty: &ColumnType, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    match ty {
        ColumnType::Bool => Ok(Value::Bool(typed::<BooleanArray>(array)?.value(index))),
        ColumnType::Int64 => cell(typed::<Int64Array>(array)?, index).map(Value::Int64),
        ColumnType::Float64 => cell(typed::<Float64Array>(array)?, index).map(|value| Value::Float64(F64(value))),
        ColumnType::Timestamp => cell(typed::<TimestampMicrosecondArray>(array)?, index).map(Value::Timestamp),
        ColumnType::Utf8 => Ok(Value::Utf8(typed::<StringArray>(array)?.value(index).to_owned())),
        ColumnType::Point => point_at(array, index),
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry | ColumnType::Decimal { .. } | ColumnType::Vector { .. }
        | ColumnType::List(_) | ColumnType::Struct(_) => Err(MISMATCH),
    }
}

/// The bytes of a row, as the type that its column gives them. No other type is written as bytes.
fn binary_at(ty: &ColumnType, array: &BinaryArray, index: usize) -> Result<Value, &'static str> {
    let bytes = bytes_at(array, index).ok_or(MISMATCH)?.to_vec();
    match ty {
        ColumnType::Binary => Ok(Value::Binary(bytes)),
        ColumnType::Geometry => Ok(Value::Geometry(bytes)),
        ColumnType::Id => Ok(Value::Id(bytes)),
        ColumnType::Bool | ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp | ColumnType::Utf8 | ColumnType::Point
        | ColumnType::Decimal { .. } | ColumnType::Vector { .. } | ColumnType::List(_) | ColumnType::Struct(_) => Err(MISMATCH),
    }
}

fn list_at(element: &ColumnType, list: &ListArray, index: usize) -> Result<Value, &'static str> {
    let items = list_items(list, index)?;
    (0..items.len()).map(|item| arrow_value_at(element, items.as_ref(), item)).collect::<Result<_, _>>().map(Value::List)
}

fn struct_at(fields: &[FieldType], members: &StructArray, index: usize) -> Result<Value, &'static str> {
    let mut values = BTreeMap::new();
    for field_type in fields {
        let column = members.column_by_name(&field_type.name).ok_or(MISMATCH)?;
        let value = arrow_value_at(&field_type.ty, column.as_ref(), index)?;
        if !step::member_admitted(field_type.nullable, value.is_null()) { return Err(MISMATCH); }
        if !value.is_null() {
            values.insert(field_type.name.clone(), value);
        }
    }
    Ok(Value::Struct(values))
}

/// Any zone names the same instant. A time without one would have to be taken for UTC, which it does not say.
const NO_INSTANT: &str = "a typed time needs an instant: send Timestamp(Microsecond, \"UTC\"), not another unit or a timestamp without a time zone";

/// Maps an Arrow [`Field`] to its RTDB [`ColumnType`].
pub fn column_type_from_field(field: &Field) -> Result<ColumnType, &'static str> {
    let ty = infer_type(field)?;
    ty.valid().then_some(ty).ok_or("invalid typed Arrow declaration")
}

const UNMAPPED: &str = "a typed column has an Arrow type no typed type maps to";

fn infer_type(field: &Field) -> Result<ColumnType, &'static str> {
    let marked = field.metadata().get(TYPED_KEY).map(String::as_str);
    match (field.data_type(), marked) {
        (DataType::Binary, marked) => binary_type(marked),
        (DataType::Struct(fields), marked) => struct_type(fields, marked),
        (DataType::Decimal128(precision, scale), None) => decimal_type(*precision, *scale),
        (DataType::FixedSizeList(item, width), None) => vector_type(item, *width),
        (DataType::List(item), None) => Ok(ColumnType::List(Box::new(infer_type(item)?))),
        (other, None) => plain_type(other),
        (_, Some(_)) => Err(UNMAPPED),
    }
}

/// The type of an Arrow type without a parameter that the declaration has to state.
fn plain_type(arrow: &DataType) -> Result<ColumnType, &'static str> {
    match arrow {
        DataType::Boolean => Ok(ColumnType::Bool),
        DataType::Int64 => Ok(ColumnType::Int64),
        DataType::Float64 => Ok(ColumnType::Float64),
        DataType::Utf8 => Ok(ColumnType::Utf8),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Ok(ColumnType::Timestamp),
        DataType::Timestamp(..) => Err(NO_INSTANT),
        _ => Err(UNMAPPED),
    }
}

fn binary_type(marked: Option<&str>) -> Result<ColumnType, &'static str> {
    match marked {
        Some("id") => Ok(ColumnType::Id),
        Some("geometry") => Ok(ColumnType::Geometry),
        None => Ok(ColumnType::Binary),
        Some(_) => Err(UNMAPPED),
    }
}

fn decimal_type(precision: u8, scale: i8) -> Result<ColumnType, &'static str> {
    let scale = step::decimal_scale(scale).ok_or("a decimal scale cannot be negative")?;
    ColumnType::decimal(u32::from(precision), scale).ok_or("a decimal column requires 1 to 38 digits and scale at most precision")
}

fn vector_type(item: &Field, width: i32) -> Result<ColumnType, &'static str> {
    if *item.data_type() != DataType::Float32 || item.metadata().contains_key(TYPED_KEY) { return Err(UNMAPPED); }
    Ok(ColumnType::Vector { dims: step::vector_dims(width).ok_or("a vector column is too wide")? })
}

/// A point is a struct that says so and has the two coordinates of one. Any other struct has no mark.
fn struct_type(fields: &Fields, marked: Option<&str>) -> Result<ColumnType, &'static str> {
    match marked {
        Some("point") if is_point(fields) => Ok(ColumnType::Point),
        Some(_) => Err(UNMAPPED),
        None => {
            let mut names = BTreeSet::new();
            if fields.iter().any(|child| !names.insert(child.name())) {
                return Err("a typed struct repeats a field");
            }
            fields.iter().map(|field| member_type(field)).collect::<Result<_, _>>().map(ColumnType::Struct)
        }
    }
}

fn is_point(fields: &Fields) -> bool {
    matches!(&**fields, [lon, lat] if lon.name() == "lon" && lat.name() == "lat")
        && fields.iter().all(|child| child.data_type() == &DataType::Float64 && !child.metadata().contains_key(TYPED_KEY))
}

fn member_type(field: &Field) -> Result<FieldType, &'static str> {
    Ok(FieldType { name: field.name().clone(), ty: infer_type(field)?, nullable: field.is_nullable() })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, FixedSizeListArray, Float32Array, Float64Array, StructArray};
    use arrow_schema::{DataType, Field};

    use super::{arrow_value_at, column_type_from_field, validate_column_array, NO_INSTANT, TYPED_KEY};
    use rtdb_schema::model::{ColumnRules, ColumnType, F32, FieldType, Value};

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
        for width in [0, i32::from(rtdb_index::projection::MAX_DIMENSIONS) + 1] {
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

    /// A local time was taken for an instant of UTC. (Unrun.)
    #[test]
    fn a_time_without_a_zone_or_in_another_unit_is_refused() {
        let time = |unit, zone: Option<&str>| DataType::Timestamp(unit, zone.map(Into::into));
        for (unit, zone, sound) in [
            (TimeUnit::Microsecond, Some("UTC"), true), (TimeUnit::Microsecond, Some("Europe/London"), true),
            (TimeUnit::Microsecond, None, false), (TimeUnit::Second, Some("UTC"), false), (TimeUnit::Nanosecond, Some("UTC"), false),
        ] {
            let plain = Field::new("t", time(unit, zone), true);
            let nested = Field::new("ts", DataType::List(Arc::new(plain.clone())), true);
            let typed = sound.then_some(ColumnType::Timestamp).ok_or(NO_INSTANT);
            assert_eq!(column_type_from_field(&plain), typed);
            assert_eq!(column_type_from_field(&nested), typed.map(|ty| ColumnType::List(Box::new(ty))));
        }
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
            .with_metadata([(TYPED_KEY, "id")]);
        assert!(column_type_from_field(&wrong).is_err());
    }
}
