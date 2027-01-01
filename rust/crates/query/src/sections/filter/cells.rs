//! What `kernels.rs` takes from Arrow: the array of a column, one cell of it, and the comparison of a whole column with one
//! value of its type.
//!
//! A page has the wire schema of `read::primary::arrow_read_schema`, and only this file reads it. Each function is one
//! choice by the declared type or one call of the library. The Verus area `filter_meaning` replaces this file with a
//! specification of the same functions.

use rtdb_read::filter::{Column, Compare};
use rtdb_schema::model::{ColumnType, EXPIRES, F64, ID, TableDef, UNITS, VALID_FROM, VALID_TO, Value};
use arrow_array::{
    Array, ArrayAccessor, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Datum, Decimal128Array, Float64Array, Int64Array, ListArray,
    RecordBatch, Scalar, StringArray, TimestampMicrosecondArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_ord::cmp as arrow_cmp;
use rtdb_value::error::Anomaly;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cells_step;

pub(super) use rtdb_value::error::Result;

pub(super) type Mask = BooleanBuffer;

/// A batch in the wire schema of its table, with a suffix view when a test reads logical ids.
pub(crate) struct Page<'a> {
    pub batch: &'a RecordBatch,
    pub def: &'a TableDef,
}

/// The array of a column, by the kind of its values.
pub(super) enum Cells<'a> {
    Flags(&'a BooleanArray),
    Integers(&'a Int64Array),
    Decimals { own: &'a Decimal128Array, precision: u8, scale: u8 },
    Floats(&'a Float64Array),
    Texts(&'a StringArray),
    Bytes(ByteCells<'a>),
    Ids(ByteCells<'a>),
    Instants(&'a TimestampMicrosecondArray),
    /// The valid start of a row, which is null on the wire for `ValidTime::ALWAYS`.
    Starts(&'a TimestampMicrosecondArray),
}

#[derive(Clone, Copy)]
pub(super) enum ByteCells<'a> {
    Field(&'a BinaryArray),
    Suffix(&'a BinaryViewArray),
}

/// The units of each row.
pub(super) struct Units<'a> { lists: &'a ListArray, members: &'a BinaryArray }

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, message) }

/// A test that `filter_supports_vectorized` does not admit.
pub(super) fn unsupported() -> Anomaly { invalid("This filter is not evaluated over columns") }

pub(super) fn filled(page: &Page<'_>, value: bool) -> Mask {
    let rows = page.batch.num_rows();
    if value { BooleanBuffer::new_set(rows) } else { BooleanBuffer::new_unset(rows) }
}

pub(super) fn both(left: &Mask, right: &Mask) -> Mask { left & right }

pub(super) fn either(left: &Mask, right: &Mask) -> Mask { left | right }

pub(super) fn flipped(mask: &Mask) -> Mask { !mask }

/// Whether every row has `value`.
pub(super) fn settled(mask: &Mask, value: bool) -> bool {
    cells_step::is_settled(mask.count_set_bits(), mask.len(), value)
}

/// The rows that pass `test`, which is asked for the rows of the page alone.
pub(super) fn marked<F: Fn(usize) -> bool>(page: &Page<'_>, test: F) -> Mask {
    BooleanBuffer::collect_bool(page.batch.num_rows(), test)
}

fn column_array<'a>(page: &Page<'a>, column: &Column) -> Result<&'a ArrayRef> {
    let name = match column {
        Column::Id => ID,
        Column::Units => UNITS,
        Column::ValidFrom => VALID_FROM,
        Column::ValidTo => VALID_TO,
        Column::Expires => EXPIRES,
        Column::Field(name) => name.as_str(),
    };
    page.batch.column_by_name(name).ok_or_else(|| invalid(format!("Column {name} missing from columnar batch")))
}

fn typed<'a, A: Array + 'static>(page: &Page<'a>, column: &Column) -> Result<&'a A> {
    column_array(page, column)?.as_any().downcast_ref().ok_or_else(|| invalid("A column has another type than its table declares"))
}

/// The cells of `column` under its declared type. A column of another type, and one that the batch lacks, is refused.
pub(super) fn of<'a>(page: &Page<'a>, column: &Column) -> Result<Cells<'a>> {
    Ok(match column {
        Column::Id => Cells::Ids(ByteCells::Suffix(typed(page, column)?)),
        Column::ValidFrom => Cells::Starts(typed(page, column)?),
        Column::ValidTo | Column::Expires => Cells::Instants(typed(page, column)?),
        Column::Units => return Err(unsupported()),
        Column::Field(name) => {
            let declared = page.def.column(name).ok_or_else(unsupported)?;
            field_cells(page, column, &declared.ty)?
        }
    })
}

/// The cells of a declared column of the type `ty`.
fn field_cells<'a>(page: &Page<'a>, column: &Column, ty: &ColumnType) -> Result<Cells<'a>> {
    Ok(match ty {
        ColumnType::Bool => Cells::Flags(typed(page, column)?),
        ColumnType::Utf8 => Cells::Texts(typed(page, column)?),
        ColumnType::Binary => Cells::Bytes(ByteCells::Field(typed(page, column)?)),
        ColumnType::Id => Cells::Ids(ByteCells::Field(typed(page, column)?)),
        ColumnType::Timestamp => Cells::Instants(typed(page, column)?),
        _ => return number_cells(page, column, ty),
    })
}

fn number_cells<'a>(page: &Page<'a>, column: &Column, ty: &ColumnType) -> Result<Cells<'a>> {
    Ok(match ty {
        ColumnType::Int64 => Cells::Integers(typed(page, column)?),
        ColumnType::Decimal { precision, scale } => Cells::Decimals { own: typed(page, column)?, precision: *precision, scale: *scale },
        ColumnType::Float64 => Cells::Floats(typed(page, column)?),
        _ => return Err(unsupported()),
    })
}

/// The rows that hold a value for `column`, and nothing where the batch lacks the column.
pub(super) fn valid(page: &Page<'_>, column: &Column) -> Option<Mask> {
    match column_array(page, column) {
        Ok(cells) => Some(cells.nulls().map_or_else(|| filled(page, true), |nulls| nulls.inner().clone())),
        Err(_) => None,
    }
}

/// The cell of a row, and nothing for a null.
pub(super) fn read<A: ArrayAccessor>(cells: A, at: usize) -> Option<A::Item> {
    if cells.is_null(at) { None } else { Some(cells.value(at)) }
}

pub(super) fn float(cells: &Float64Array, at: usize) -> Option<F64> { read(cells, at).map(F64) }

pub(super) fn text(cells: &StringArray, at: usize) -> Option<&str> { read(cells, at) }

pub(super) fn bytes<'a>(cells: ByteCells<'a>, at: usize) -> Option<&'a [u8]> {
    match cells {
        ByteCells::Field(values) => read(values, at),
        ByteCells::Suffix(views) => read(views, at),
    }
}

fn answered(op: Compare, left: &dyn Datum, right: &dyn Datum) -> Result<Mask> {
    let known = match op {
        Compare::Eq => arrow_cmp::eq(left, right),
        Compare::Ne => arrow_cmp::neq(left, right),
        Compare::Lt => arrow_cmp::lt(left, right),
        Compare::Le => arrow_cmp::lt_eq(left, right),
        Compare::Gt => arrow_cmp::gt(left, right),
        Compare::Ge => arrow_cmp::gt_eq(left, right),
    }.map_err(|error| invalid(format!("Columnar comparison failed: {error}")))?;
    Ok(match known.nulls() {
        Some(nulls) => known.values() & nulls.inner(),
        None => known.values().clone(),
    })
}

/// The rows whose cell compares so with `value`, a value of the column's type and scale. Arrow compares numbers by number,
/// and texts and binary values by their bytes.
pub(super) fn compared(op: Compare, cells: &Cells<'_>, value: &Value) -> Result<Mask> {
    match (cells, value) {
        (Cells::Flags(own), Value::Bool(right)) => answered(op, *own, &Scalar::new(BooleanArray::from(vec![*right]))),
        (Cells::Integers(own), Value::Int64(right)) => answered(op, *own, &Scalar::new(Int64Array::from(vec![*right]))),
        (Cells::Decimals { own, precision, scale }, Value::Decimal { unscaled, .. }) => {
            let right = Decimal128Array::from(vec![*unscaled]).with_precision_and_scale(*precision, cells_step::arrow_scale(*scale))
                .map_err(|error| invalid(error.to_string()))?;
            answered(op, *own, &Scalar::new(right))
        }
        (Cells::Texts(own), Value::Utf8(right)) => answered(op, *own, &Scalar::new(StringArray::from(vec![right.as_str()]))),
        (Cells::Bytes(own), Value::Binary(right)) | (Cells::Ids(own), Value::Id(right)) => match own {
            ByteCells::Field(values) => answered(op, *values, &BinaryArray::new_scalar(right.as_slice())),
            ByteCells::Suffix(views) => answered(op, *views, &BinaryViewArray::new_scalar(right.as_slice())),
        },
        (Cells::Instants(own), Value::Timestamp(right)) =>
            answered(op, *own, &Scalar::new(TimestampMicrosecondArray::from(vec![*right]).with_timezone("UTC"))),
        _ => Err(unsupported()),
    }
}

pub(super) fn units<'a>(page: &Page<'a>) -> Result<Units<'a>> {
    let lists = typed::<ListArray>(page, &Column::Units)?;
    let members = lists.values().as_any().downcast_ref().ok_or_else(|| invalid("Expected binary unit lists"))?;
    Ok(Units { lists, members })
}

/// Where the units of a row start and end among the members. An absent list holds none.
#[allow(clippy::indexing_slicing, reason = "A row stands below the row count, and an Arrow list has one offset more than it has rows.")]
pub(super) fn span(units: &Units<'_>, at: usize) -> (usize, usize) {
    // List offsets reference the original child even for a sliced page.
    let offsets = units.lists.value_offsets();
    cells_step::member_span(units.lists.is_valid(at), offsets[at], offsets[at + 1])
}

pub(super) fn member<'a>(units: &Units<'a>, at: usize) -> Option<&'a [u8]> { read(units.members, at) }
