//! Zero-`BTreeMap` columnar submit batch representation over Arrow `RecordBatch`es.
//!
//! Validates submitted Arrow IPC batches directly over column arrays, computes exact
//! [`Row::charged_bytes`](crate::model::Row::charged_bytes) without materializing per-row
//! `BTreeMap`s, and extracts [`PutRow`]s on demand when lowering into [`crate::submit::Submit`].

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{
    Array, ArrowPrimitiveType, BinaryArray, BooleanArray, Decimal128Array, FixedSizeListArray, Float32Array,
    Float64Array, GenericByteArray, Int64Array, ListArray, PrimitiveArray, RecordBatch, StringArray, StructArray,
    TimestampMicrosecondArray, types::ByteArrayType,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use rtdb_columnar::{page::{fixed_span, row_span}, parts::{page, texts}};

use crate::model::{
    charge,
    ColumnDef, ColumnType, EXPIRES, F32, F64, FieldType, ID, PLACE, TableDef, TableName,
    UNITS, VALID_FROM, VALID_TO, ValidTime, Value,
};
use super::{Instant, PutRow, Term};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod live_items;
use live_items::{all_live, every_item};
use placed::placed;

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
            valid_mode: true.into(),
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
        let (batch, row) = placed(&self.offsets, index)?;
        Some((self.batches.get(batch)?, row))
    }

    /// Computes the exact [`Row::charged_bytes`] for row `index` directly over Arrow column arrays,
    /// without allocating a `Row`, `BTreeMap`, or `Value`.
    pub fn row_charged_bytes(&self, index: usize) -> Option<usize> {
        let (batch, row) = self.locate(index)?;
        let key = |column: usize| bytes_at(batch.column(column).as_any().downcast_ref::<BinaryArray>()?, row).map(<[u8]>::len);
        let (id, place) = (key(self.sys.id)?, key(self.sys.place)?);
        let units = unit_items(batch.column(self.sys.units).as_any().downcast_ref::<ListArray>()?, row).ok()?;
        let units = charge::distinct(&items_of(&units).ok()?);
        let expires = timestamp_at(batch, self.sys.expires, row).ok()?.is_some();

        let mut columns = 0;
        for (col_def, &col_idx) in self.layout.columns.iter().zip(&self.declared_indices) {
            let array = batch.column(col_idx);
            if !array.is_null(row) {
                columns = charge::named(columns, col_def.name.len(), arrow_value_charged_bytes(&col_def.ty, array.as_ref(), row));
            }
        }
        Some(charge::row(place, id, units, expires, columns))
    }

    /// Extracts one [`PutRow`] directly from the validated Arrow columns at `index`,
    /// avoiding the intermediate `Row` allocation and clone.
    pub fn put_row(&self, index: usize) -> Result<PutRow, &'static str> {
        let (batch, row) = self
            .locate(index)
            .ok_or("a put names a missing typed row")?;
        let key = |column: usize| batch.column(column).as_any().downcast_ref::<BinaryArray>()
            .and_then(|keys| bytes_at(keys, row)).map(<[u8]>::to_vec).ok_or("typed rows lack a binary system column");
        let (id, place) = (key(self.sys.id)?, key(self.sys.place)?);
        let units_arr = batch
            .column(self.sys.units)
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or("typed rows lack their units")?;
        let units = row_units(units_arr, row)?;
        let valid_from = timestamp_at(batch, self.sys.valid_from, row)?;
        let valid_to = timestamp_at(batch, self.sys.valid_to, row)?;
        let expires = timestamp_at(batch, self.sys.expires, row)?;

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

        Ok(PutRow {
            bound_debits: Default::default(),
            id,
            place,
            units,
            valid_from: valid_from.map(Instant::At),
            valid_to: valid_to.map(Instant::At),
            expires: expires.map(Instant::At),
            columns,
        })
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

    timestamp_at(batch, sys.expires, 0)?;
    if sys.valid_from.is_some() || sys.valid_to.is_some() {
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

// A live list has no spelling for a missing element. Inspect only its
// visible slice, since a null parent can mask arbitrary child slots.
fn list_items(list: &ListArray, index: usize) -> Result<arrow_array::ArrayRef, &'static str> {
    if index >= list.len() || list.is_null(index) {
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
    texts(array, row..row.checked_add(1)?).ok()?.get(0).flatten()
}

pub(crate) fn validate_column_array(ty: &ColumnType, array: &dyn Array) -> Result<(), &'static str> {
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
            let decimals = page(array.as_any().downcast_ref::<Decimal128Array>().ok_or(mismatch)?).map_err(|_| mismatch)?;
            let fits = |at| decimals.get(at).flatten().is_none_or(|unscaled| ty.admits(&Value::Decimal { unscaled, scale: *scale }));
            if !(0..decimals.len()).all(fits) { return Err(mismatch); }
        }
        ColumnType::Utf8 => {
            array.as_any().downcast_ref::<StringArray>().ok_or(mismatch)?;
        }
        ColumnType::Binary | ColumnType::Id => {
            array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
        }
        ColumnType::Geometry => {
            let wkb = array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
            let shapes = texts(wkb, 0..wkb.len()).map_err(|_| mismatch)?;
            if (0..wkb.len()).any(|at| shapes.get(at).flatten().is_some_and(|shape| !crate::model::canonical_geometry(shape))) {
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
            let decimals = page(array.as_any().downcast_ref::<Decimal128Array>().ok_or(mismatch)?).map_err(|_| mismatch)?;
            let unscaled = decimals.get(index).flatten().ok_or(mismatch)?;
            if !ty.admits(&Value::Decimal { unscaled, scale: *scale }) { return Err(mismatch); }
        }
        ColumnType::Utf8 => {
            array.as_any().downcast_ref::<StringArray>().ok_or(mismatch)?;
        }
        ColumnType::Binary | ColumnType::Id => {
            array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
        }
        ColumnType::Geometry => {
            let wkb = array.as_any().downcast_ref::<BinaryArray>().ok_or(mismatch)?;
            if !crate::model::canonical_geometry(bytes_at(wkb, index).ok_or(mismatch)?) {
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
        ColumnType::Bool => charge::BOOL,
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp => charge::WORD,
        ColumnType::Decimal { .. } => charge::DECIMAL,
        ColumnType::Point => charge::POINT,
        ColumnType::Vector { dims } => charge::vector(usize::from(*dims)),
        ColumnType::Utf8 => array
            .as_any()
            .downcast_ref::<StringArray>()
            .and_then(|text| bytes_at(text, index)).map_or(0, <[u8]>::len),
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => array
            .as_any()
            .downcast_ref::<BinaryArray>()
            .and_then(|binary| bytes_at(binary, index)).map_or(0, <[u8]>::len),
        ColumnType::List(element) => {
            let Some(list) = array.as_any().downcast_ref::<ListArray>() else {
                return 0;
            };
            let Some(items) = row_span(list.value_offsets(), index, list.values().len()) else { return 0 };
            items.fold(0, |total, item| charge::plus(total, arrow_value_charged_bytes(element, list.values().as_ref(), item)))
        }
        ColumnType::Struct(fields) => {
            let Some(members) = array.as_any().downcast_ref::<StructArray>() else {
                return 0;
            };
            let mut total = 0;
            for field_type in fields {
                if let Some(col) = members.column_by_name(&field_type.name)
                    && !col.is_null(index)
                {
                    total = charge::named(total, field_type.name.len(), arrow_value_charged_bytes(&field_type.ty, col.as_ref(), index));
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
        ColumnType::Int64 => Value::Int64(cell(downcast!(Int64Array), index)?),
        ColumnType::Float64 => Value::Float64(F64(cell(downcast!(Float64Array), index)?)),
        ColumnType::Decimal { precision, scale } => {
            if array.data_type() != &DataType::Decimal128(*precision, *scale as i8) {
                return Err(mismatch);
            }
            let value = Value::Decimal {
                scale: *scale,
                unscaled: cell(downcast!(Decimal128Array), index)?,
            };
            if !ty.admits(&value) {
                return Err(mismatch);
            }
            value
        }
        ColumnType::Utf8 => Value::Utf8(downcast!(StringArray).value(index).to_owned()),
        ColumnType::Binary => Value::Binary(bytes_at(downcast!(BinaryArray), index).ok_or(mismatch)?.to_vec()),
        ColumnType::Geometry => Value::Geometry(bytes_at(downcast!(BinaryArray), index).ok_or(mismatch)?.to_vec()),
        ColumnType::Id => Value::Id(bytes_at(downcast!(BinaryArray), index).ok_or(mismatch)?.to_vec()),
        ColumnType::Timestamp => Value::Timestamp(cell(downcast!(TimestampMicrosecondArray), index)?),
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

/// Any zone names the same instant. A time without one would have to be taken for UTC, which it does not say.
const NO_INSTANT: &str = "a typed time needs an instant: send Timestamp(Microsecond, \"UTC\"), not another unit or a timestamp without a time zone";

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
        (DataType::Timestamp(TimeUnit::Microsecond, Some(_)), None) => ColumnType::Timestamp,
        (DataType::Timestamp(..), None) => return Err(NO_INSTANT),
        (DataType::FixedSizeList(item, dims), None) if *item.data_type() == DataType::Float32
            && !item.metadata().contains_key(TYPED_KEY) => {
            ColumnType::Vector {
                dims: u16::try_from(*dims).map_err(|_| "a vector column is too wide")?,
            }
        }
        (DataType::Struct(fields), Some("point")) if matches!(&**fields, [lon, lat] if lon.name() == "lon" && lat.name() == "lat")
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
            .with_metadata([(TYPED_KEY.to_owned(), "id".to_owned())].into());
        assert!(column_type_from_field(&wrong).is_err());
    }
}
