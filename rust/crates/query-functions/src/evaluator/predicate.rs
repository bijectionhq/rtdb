//! The cells a predicate compares, read from any plain layout a batch column holds, and their order, as the row
//! evaluator orders scalar values.

use arrow_array::{
    Array, BooleanArray, Date32Array, Date64Array, FixedSizeBinaryArray, Float16Array, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, PrimitiveArray, RunArray, StringArray, TimestampMicrosecondArray, UnionArray,
    types::{ArrowPrimitiveType, Int16Type, Int32Type, Int64Type},
};
use arrow_schema::{DataType, Field as ArrowField, TimeUnit as ArrowUnit, UnionMode};
use crate::comparison::{Cell, scalar};
use rtdb_value::{logical::{LogicalType, ScalarType, TimeUnit}, value::Value};
use rtdb_value::calendar::MILLIS_PER_DAY;

use rtdb_query_columnar::{Column, SelectedRows, plain_scalar};
use super::{Charged, Vector};

/// A batch column's cells, read in place.
pub(super) enum Cells<'a> {
    Null, Uuid(&'a FixedSizeBinaryArray), Int(&'a Int64Array), Int32(&'a Int32Array), Int16(&'a Int16Array), Int8(&'a Int8Array),
    Float(&'a Float64Array), Float16(&'a Float16Array), Float32(&'a Float32Array), Text(&'a StringArray), Bool(&'a BooleanArray),
    Micros(&'a TimestampMicrosecondArray, Option<&'a str>), Date32(&'a Date32Array), Date64(&'a Date64Array), Values(&'a [Value], bool),
    /// A dense union whose legs are each a plain cell type, read through the leg each cell's type id names.
    Union { array: &'a UnionArray, legs: Vec<Option<Cells<'a>>> },
    /// A run-end encoded column whose physical values are read as `Cells`.
    RunEnd16 { array: &'a RunArray<Int16Type>, values: Box<Cells<'a>> },
    RunEnd32 { array: &'a RunArray<Int32Type>, values: Box<Cells<'a>> },
    RunEnd64 { array: &'a RunArray<Int64Type>, values: Box<Cells<'a>> },
    Selected { rows: &'a SelectedRows, sources: Vec<Option<Cells<'a>>> },
}

impl<'a> Cells<'a> {
    pub(super) fn of(column: &'a Column, half: bool) -> Option<Self> {
        match column {
            Column::Values(values) => Some(Self::Values(values, half)),
            Column::Arrow { array, field, logical } => Self::arrow(array.as_ref(), field, logical.as_ref(), half),
            Column::Selected(selected) => {
                let sources = selected.sources.iter().map(|source| match source {
                    Some((array, field, logical, _)) => Self::arrow(array.as_ref(), field, logical.as_ref(), half).map(Some),
                    None => Some(None),
                }).collect::<Option<Vec<_>>>()?;
                Some(Self::Selected { rows: &selected.cells, sources })
            }
        }
    }

    fn arrow(array: &'a dyn Array, field: &'a ArrowField, logical: Option<&'a LogicalType>, half: bool) -> Option<Self> {
        let scalar = logical.and_then(plain_scalar);
        let plain = |expected: ScalarType| match logical { Some(_) => scalar == Some(&expected), None => field.metadata().is_empty() };
        let any = array.as_any();
        match array.data_type() {
            DataType::Null if field.is_nullable() && logical.is_none_or(|ty| *ty == LogicalType::Null) => Some(Self::Null),
            DataType::Int64 if plain(ScalarType::I64) => any.downcast_ref().map(Self::Int),
            DataType::Int32 if plain(ScalarType::I32) => any.downcast_ref().map(Self::Int32),
            DataType::Int16 if plain(ScalarType::I16) => any.downcast_ref().map(Self::Int16),
            DataType::Int8 if plain(ScalarType::I8) => any.downcast_ref().map(Self::Int8),
            DataType::Float16 if half && plain(ScalarType::F16) => any.downcast_ref().map(Self::Float16),
            DataType::Float32 if plain(ScalarType::F32) => any.downcast_ref().map(Self::Float32),
            DataType::Float64 if plain(ScalarType::F64) => any.downcast_ref().map(Self::Float),
            DataType::Utf8 if plain(ScalarType::Utf8) => any.downcast_ref().map(Self::Text),
            DataType::Boolean if plain(ScalarType::Bool) => any.downcast_ref().map(Self::Bool),
            DataType::Date32 if plain(ScalarType::DateDay) => any.downcast_ref().map(Self::Date32),
            DataType::Date64 if plain(ScalarType::DateMilli) => any.downcast_ref().map(Self::Date64),
            // Sixteen bytes are a UUID only where the column's logical type or Arrow extension metadata says so.
            DataType::FixedSizeBinary(16)
                if scalar == Some(&ScalarType::Uuid)
                    || (logical.is_none() && rtdb_columnar::from_field(field).ok().as_ref().and_then(plain_scalar) == Some(&ScalarType::Uuid)) =>
                any.downcast_ref().map(Self::Uuid),
            // A cell reads its zone from the column's logical type, or from the layout where it has none.
            DataType::Timestamp(ArrowUnit::Microsecond, zone) => {
                let zone = match (logical, scalar) {
                    (Some(_), Some(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone })) => timezone.as_deref(),
                    (None, _) if field.metadata().is_empty() => zone.as_deref(),
                    _ => return None,
                };
                any.downcast_ref().map(|array| Self::Micros(array, zone))
            }
            DataType::RunEndEncoded(ends, values_field) => {
                let inner_logical = match logical {
                    Some(LogicalType::RunEndEncoded { value, .. }) => Some(value.as_ref()),
                    None if field.metadata().is_empty() => None,
                    _ => return None,
                };
                match ends.data_type() {
                    DataType::Int16 => {
                        let array: &'a RunArray<Int16Type> = any.downcast_ref()?;
                        Some(Self::RunEnd16 { array, values: Box::new(Self::arrow(array.values().as_ref(), values_field, inner_logical, half)?) })
                    }
                    DataType::Int32 => {
                        let array: &'a RunArray<Int32Type> = any.downcast_ref()?;
                        Some(Self::RunEnd32 { array, values: Box::new(Self::arrow(array.values().as_ref(), values_field, inner_logical, half)?) })
                    }
                    DataType::Int64 => {
                        let array: &'a RunArray<Int64Type> = any.downcast_ref()?;
                        Some(Self::RunEnd64 { array, values: Box::new(Self::arrow(array.values().as_ref(), values_field, inner_logical, half)?) })
                    }
                    _ => None,
                }
            }
            DataType::Union(fields, UnionMode::Dense) => {
                if logical.is_some_and(|logical| rtdb_columnar::from_field(field).ok().as_ref() != Some(logical)) {
                    return None;
                }
                let array: &UnionArray = any.downcast_ref()?;
                let mut legs: Vec<Option<Self>> = Vec::new();
                for (id, child_field) in fields.iter() {
                    if id < 0 { return None; }
                    let child = array.child(id);
                    let cells = Self::arrow(child.as_ref(), child_field, None, half)?;
                    let id = id as usize;
                    if legs.len() <= id { legs.resize_with(id + 1, || None); }
                    legs[id] = Some(cells);
                }
                Some(Self::Union { array, legs })
            }
            _ => None,
        }
    }

    /// Whether the layout alone shows that no cell is null.
    pub(super) fn complete(&self) -> bool {
        match self {
            Self::Int(array) => array.null_count() == 0,
            Self::Int32(array) => array.null_count() == 0,
            Self::Int16(array) => array.null_count() == 0,
            Self::Int8(array) => array.null_count() == 0,
            Self::Float(array) => array.null_count() == 0,
            Self::Float16(array) => array.null_count() == 0,
            Self::Float32(array) => array.null_count() == 0,
            Self::Text(array) => array.null_count() == 0,
            Self::Bool(array) => array.null_count() == 0,
            Self::Micros(array, _) => array.null_count() == 0,
            Self::Date32(array) => array.null_count() == 0,
            Self::Date64(array) => array.null_count() == 0,
            Self::Uuid(array) => array.null_count() == 0,
            Self::RunEnd16 { values, .. } | Self::RunEnd32 { values, .. } | Self::RunEnd64 { values, .. } => values.complete(),
            Self::Null | Self::Values(..) | Self::Union { .. } | Self::Selected { .. } => false,
        }
    }

    /// `Err` where a cell has a type no comparison here reads.
    pub(super) fn get(&self, row: usize) -> Result<Option<Cell<'a>>, ()> {
        fn valid<A: Array>(array: &A, row: usize) -> bool { array.is_valid(row) }
        Ok(match self {
            Self::Null => None,
            Self::Selected { rows, sources } => {
                let (source, position) = rows.get(row).ok_or(())?;
                match &sources[source] {
                    Some(cells) => cells.get(position)?,
                    None => None,
                }
            }
            Self::Int(array) => integral(*array, row),
            Self::Int32(array) => integral(*array, row),
            Self::Int16(array) => integral(*array, row),
            Self::Int8(array) => integral(*array, row),
            Self::Float(array) => valid(*array, row).then(|| Cell::Float(array.value(row))),
            Self::Float16(array) => valid(*array, row).then(|| Cell::Float(array.value(row).to_f64())),
            Self::Float32(array) => valid(*array, row).then(|| Cell::Float(f64::from(array.value(row)))),
            Self::Text(array) => valid(*array, row).then(|| Cell::Text(array.value(row))),
            Self::Bool(array) => valid(*array, row).then(|| Cell::Bool(array.value(row))),
            Self::Micros(array, zone) => valid(*array, row).then(|| Cell::Micros(array.value(row), *zone)),
            Self::Date32(array) => valid(*array, row).then(|| Cell::Date(i64::from(array.value(row)))),
            Self::Date64(array) => valid(*array, row).then(|| Cell::Date(array.value(row).div_euclid(MILLIS_PER_DAY))),
            Self::Uuid(array) => match valid(*array, row).then(|| array.value(row).try_into()) {
                Some(bytes) => Some(Cell::Uuid(u128::from_be_bytes(bytes.map_err(|_| ())?))),
                None => None,
            },
            Self::Values(values, half) => scalar(&values[row], *half)?,
            Self::Union { array, legs } => {
                let leg = usize::try_from(array.type_id(row)).ok().and_then(|id| legs.get(id)).and_then(Option::as_ref).ok_or(())?;
                leg.get(array.value_offset(row))?
            }
            Self::RunEnd16 { array, values } => {
                if row >= array.len() { return Err(()); }
                values.get(array.get_physical_index(row))?
            }
            Self::RunEnd32 { array, values } => {
                if row >= array.len() { return Err(()); }
                values.get(array.get_physical_index(row))?
            }
            Self::RunEnd64 { array, values } => {
                if row >= array.len() { return Err(()); }
                values.get(array.get_physical_index(row))?
            }
        })
    }
}

fn integral<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>, row: usize) -> Option<Cell<'static>>
where i64: From<T::Native> {
    array.is_valid(row).then(|| Cell::Int(i64::from(array.value(row))))
}

/// An operand of a comparison: cells read in place from a batch column or a bound parameter, a constant, or a vector
/// the evaluator computed.
pub(super) enum Operand<'a> {
    Cells(Cells<'a>),
    Constant(Option<Cell<'a>>),
    Computed(Charged),
}

impl Operand<'_> {
    /// Each row's cell, `Err` where its type is outside these comparisons.
    pub(super) fn get(&self, row: usize) -> Result<Option<Cell<'_>>, ()> {
        match self {
            Self::Cells(cells) => cells.get(row),
            Self::Constant(cell) => Ok(*cell),
            Self::Computed(charged) => Ok(match &charged.vector {
                Vector::Null => None,
                Vector::I32(array) => integral(array, row),
                Vector::I64(array) => integral(array, row),
                Vector::F64(array) => array.is_valid(row).then(|| Cell::Float(array.value(row))),
                Vector::Text(array) => array.is_valid(row).then(|| Cell::Text(array.value(row))),
                Vector::Bool(array) => array.is_valid(row).then(|| Cell::Bool(array.value(row))),
                Vector::Micros(array, zone) => array.is_valid(row).then(|| Cell::Micros(array.value(row), zone.as_deref())),
                Vector::Date(array) => array.is_valid(row).then(|| Cell::Date(i64::from(array.value(row)))),
            }),
        }
    }
}
