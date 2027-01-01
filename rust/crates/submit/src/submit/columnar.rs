//! Zero-`BTreeMap` columnar submit batch representation over Arrow `RecordBatch`es.
//!
//! Validates submitted Arrow IPC batches directly over column arrays, computes exact
//! [`Row::charged_bytes`](rtdb_schema::model::Row::charged_bytes) without materializing per-row
//! `BTreeMap`s, and extracts [`PutRow`]s on demand when lowering into [`crate::submit::Submit`].

use rtdb_value::model::charge as wire_charge;
use rtdb_schema::model::ColumnRules;
use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{
    Array, BinaryArray, GenericByteArray, ListArray, RecordBatch, StructArray,
    TimestampMicrosecondArray, types::{BinaryType, ByteArrayType, Utf8Type},
};
use arrow_schema::Schema;
use rtdb_columnar::{page::row_span, parts::{page, texts}};

use rtdb_schema::model::{
    charge,
    ColumnDef, ColumnType, EXPIRES, FieldType, ID, TableDef, TableName,
    UNITS, VALID_FROM, VALID_TO, ValidTime,
};
use rtdb_read::read::arrow_value::{NO_INSTANT, arrow_value_at, column_type_from_field, validate_column_array};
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
use live_items::every_item;
use placed::placed;

/// Metadata key marking columns whose Arrow data type alone does not distinguish their RTDB type.
pub use rtdb_read::read::ARROW_TYPED_KEY as TYPED_KEY;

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
        Self::check_names(schema)?;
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

    fn check_names(schema: &Schema) -> Result<(), &'static str> {
        let mut names = BTreeSet::new();
        if schema.fields().iter().any(|field| !names.insert(field.name())) {
            return Err("typed rows repeat a column");
        }
        Ok(())
    }

    /// Validates `batches` directly over their Arrow column arrays against `schema` without
    /// materializing any per-row `Row` or `BTreeMap`.
    pub fn from_batches(schema: &Schema, batches: Vec<RecordBatch>) -> Result<Self, &'static str> {
        let layout = Self::infer_layout(schema)?;
        let sys = resolve_system_indices(schema, !batches.is_empty())?;
        let declared_indices = Self::column_indices(schema, &layout)?;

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

    fn column_indices(schema: &Schema, layout: &TableDef) -> Result<Vec<usize>, &'static str> {
        layout.columns.iter().map(|col| {
            schema.index_of(&col.name).map_err(|_| "typed rows carry a column their table does not declare")
        }).collect()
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
        let array = batch.column(self.sys.units).as_any().downcast_ref::<ListArray>()?;
        let units = step::charge_input(unit_items(array, row))?;
        let units = charge::distinct(&step::charge_input(items_of(&units))?);
        let expires = step::charge_input(timestamp_at(batch, self.sys.expires, row))?.is_some();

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
                if step::include_value(value.is_null(), col_def.ty.admits(&value)).ok_or("a typed value does not fit its column")? {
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
    if !step::checks_values(num_rows) {
        return Ok(());
    }
    for row in 0..num_rows {
        unit_items(units, row)?;
    }

    validate_times(batch, sys, num_rows)?;
    for (col_def, &col_idx) in layout.columns.iter().zip(declared_indices) {
        validate_column_array(&col_def.ty, batch.column(col_idx).as_ref())?;
    }
    Ok(())
}

fn validate_times(batch: &RecordBatch, sys: SystemIndices, num_rows: usize) -> Result<(), &'static str> {
    timestamp_at(batch, sys.expires, 0)?;
    if step::states_valid_time(sys.valid_from, sys.valid_to) {
        for row in 0..num_rows {
            let (from, to) = (timestamp_at(batch, sys.valid_from, row)?, timestamp_at(batch, sys.valid_to, row)?);
            ValidTime::new(step::valid_start(from), to).ok_or("a typed row's valid time is empty")?;
        }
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
    non_null_charge(ty, array, index)
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
enum Fixed { Bool, Word, Decimal, Point, Vector(u16) }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
enum ChargePlan<'a> {
    Fixed(Fixed),
    Text,
    Binary,
    List(&'a ColumnType),
    Struct(&'a Vec<FieldType>),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec(out => ensures
    out == match ty {
        ColumnType::Bool => ChargePlan::Fixed(Fixed::Bool),
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp => ChargePlan::Fixed(Fixed::Word),
        ColumnType::Decimal { .. } => ChargePlan::Fixed(Fixed::Decimal),
        ColumnType::Point => ChargePlan::Fixed(Fixed::Point),
        ColumnType::Vector { dims } => ChargePlan::Fixed(Fixed::Vector(*dims)),
        ColumnType::Utf8 => ChargePlan::Text,
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => ChargePlan::Binary,
        ColumnType::List(element) => ChargePlan::List(&**element),
        ColumnType::Struct(fields) => ChargePlan::Struct(fields),
    },
))]
fn charge_plan(ty: &ColumnType) -> ChargePlan<'_> {
    match ty {
        ColumnType::Bool => ChargePlan::Fixed(Fixed::Bool),
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp => ChargePlan::Fixed(Fixed::Word),
        ColumnType::Decimal { .. } => ChargePlan::Fixed(Fixed::Decimal),
        ColumnType::Point => ChargePlan::Fixed(Fixed::Point),
        ColumnType::Vector { dims } => ChargePlan::Fixed(Fixed::Vector(*dims)),
        ColumnType::Utf8 => ChargePlan::Text,
        ColumnType::Binary | ColumnType::Id | ColumnType::Geometry => ChargePlan::Binary,
        ColumnType::List(element) => ChargePlan::List(element),
        ColumnType::Struct(fields) => ChargePlan::Struct(fields),
    }
}

fn non_null_charge(ty: &ColumnType, array: &dyn Array, index: usize) -> usize {
    match charge_plan(ty) {
        ChargePlan::Fixed(width) => fixed_charge(width),
        ChargePlan::Text => charged_text::<Utf8Type>(array, index),
        ChargePlan::Binary => charged_text::<BinaryType>(array, index),
        ChargePlan::List(element) => charged_items(element, array, index),
        ChargePlan::Struct(fields) => charged_members(fields, array, index),
    }
}

fn fixed_charge(width: Fixed) -> usize {
    match width {
        Fixed::Bool => wire_charge::BOOL,
        Fixed::Word => wire_charge::WORD,
        Fixed::Decimal => wire_charge::DECIMAL,
        Fixed::Point => wire_charge::POINT,
        Fixed::Vector(dims) => wire_charge::vector(usize::from(dims)),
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
        let column = members.column_by_name(&field_type.name);
        if let Some(col) = step::charge_member(column.map(|col| (col, col.is_null(index)))) {
            total = wire_charge::named(total, field_type.name.len(), arrow_value_charged_bytes(&field_type.ty, col.as_ref(), index));
        }
    }
    total
}
