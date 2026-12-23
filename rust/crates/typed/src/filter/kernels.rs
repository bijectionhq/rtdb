//! The kernels over the Arrow arrays of a page that `mask.rs` takes as given.
//!
//! A page has the wire schema of `read::primary::arrow_read_schema`. A kernel answers for each row what the row's own
//! columns say, in the canonical order of values, or it refuses. The Verus area `filter_meaning` replaces this file with
//! that specification.

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Datum, Decimal128Array, Float64Array, Int64Array, ListArray, RecordBatch,
    Scalar, StringArray, TimestampMicrosecondArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_ord::cmp as arrow_cmp;
use rtdb_value::error::Anomaly;

use super::{Column, Compare, leaf};
use crate::model::{ColumnType, EXPIRES, F64, ID, TableDef, UNITS, VALID_FROM, VALID_TO, Value};

pub(super) use rtdb_value::error::Result;

pub(super) type Mask = BooleanBuffer;

/// A batch in the wire schema of its table.
pub(crate) struct Page<'a> {
    pub batch: &'a RecordBatch,
    pub def: &'a TableDef,
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_PREDICATE, message) }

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
    mask.count_set_bits() == if value { mask.len() } else { 0 }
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

/// The rows that hold a value for `column`. A row has no value for a column that the batch lacks.
pub(super) fn present(page: &Page<'_>, column: &Column) -> Mask {
    match column {
        // A row always has these. `_valid_from` is NULL on the wire for `ValidTime::ALWAYS`, which starts at `i64::MIN`.
        Column::Id | Column::Units | Column::ValidFrom => filled(page, true),
        _ => match column_array(page, column) {
            Ok(cells) => cells.nulls().map_or_else(|| filled(page, true), |nulls| nulls.inner().clone()),
            Err(_) => filled(page, false),
        },
    }
}

fn compared(op: Compare, left: &dyn Datum, right: &dyn Datum) -> Result<Mask> {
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

/// The rows whose number for `column` compares so with `value`, an exact number that Arrow cannot compare with the column's
/// type and scale.
fn numbers(page: &Page<'_>, column: &Column, declared: Option<&ColumnType>, op: Compare, value: &Value) -> Result<Mask> {
    let rows = page.batch.num_rows();
    match declared {
        Some(ColumnType::Int64) => {
            let cells = typed::<Int64Array>(page, column)?;
            Ok(BooleanBuffer::collect_bool(rows, |at| {
                !cells.is_null(at) && op.holds(leaf::compare(&Value::Int64(cells.value(at)), value))
            }))
        }
        Some(ColumnType::Decimal { scale, .. }) => {
            let cells = typed::<Decimal128Array>(page, column)?;
            Ok(BooleanBuffer::collect_bool(rows, |at| {
                !cells.is_null(at) && op.holds(leaf::compare(&Value::Decimal { scale: *scale, unscaled: cells.value(at) }, value))
            }))
        }
        _ => Err(unsupported()),
    }
}

/// The rows whose value for `column` compares so with `value`, which is not null.
pub(super) fn compare(page: &Page<'_>, column: &Column, op: Compare, value: &Value) -> Result<Mask> {
    let rows = page.batch.num_rows();
    if matches!(column, Column::ValidFrom) {
        let Value::Timestamp(right) = value else { return Err(unsupported()); };
        let cells = typed::<TimestampMicrosecondArray>(page, column)?;
        return Ok(BooleanBuffer::collect_bool(rows, |at| {
            let left = if cells.is_null(at) { i64::MIN } else { cells.value(at) };
            op.holds(left.cmp(right))
        }));
    }
    let cells = column_array(page, column)?;
    let declared = match column {
        Column::Field(name) => page.def.column(name).map(|column| &column.ty),
        _ => None,
    };
    match value {
        Value::Bool(right) => compared(op, cells, &Scalar::new(BooleanArray::from(vec![*right]))),
        Value::Int64(right) if declared == Some(&ColumnType::Int64) => compared(op, cells, &Scalar::new(Int64Array::from(vec![*right]))),
        // Arrow orders floats otherwise than the canonical order (-0.0 < +0.0, NaN == NaN > +Inf).
        Value::Float64(right) => {
            let cells = typed::<Float64Array>(page, column)?;
            Ok(BooleanBuffer::collect_bool(rows, |at| !cells.is_null(at) && op.holds(F64(cells.value(at)).cmp(right))))
        }
        Value::Int64(_) | Value::Decimal { .. } => match (declared, value) {
            (Some(own @ ColumnType::Decimal { precision, scale }), Value::Decimal { unscaled, .. }) if own.admits(value) => {
                let right = Decimal128Array::from(vec![*unscaled]).with_precision_and_scale(*precision, *scale as i8)
                    .map_err(|error| invalid(error.to_string()))?;
                compared(op, cells, &Scalar::new(right))
            }
            _ => numbers(page, column, declared, op, value),
        },
        Value::Utf8(right) => compared(op, cells, &Scalar::new(StringArray::from(vec![right.as_str()]))),
        Value::Binary(right) | Value::Id(right) => compared(op, cells, &Scalar::new(BinaryArray::from(vec![right.as_slice()]))),
        Value::Timestamp(right) =>
            compared(op, cells, &Scalar::new(TimestampMicrosecondArray::from(vec![*right]).with_timezone("UTC"))),
        _ => Err(unsupported()),
    }
}

/// The rows that have a value for `column` which begins with `prefix`, or which does not.
pub(super) fn starts_with(page: &Page<'_>, column: &Column, prefix: &Value, want: bool) -> Result<Mask> {
    let rows = page.batch.num_rows();
    match prefix {
        Value::Utf8(prefix) => {
            let cells = typed::<StringArray>(page, column)?;
            Ok(BooleanBuffer::collect_bool(rows, |at| {
                !cells.is_null(at) && cells.value(at).starts_with(prefix.as_str()) == want
            }))
        }
        Value::Binary(prefix) => {
            let cells = typed::<BinaryArray>(page, column)?;
            Ok(BooleanBuffer::collect_bool(rows, |at| {
                !cells.is_null(at) && cells.value(at).starts_with(prefix.as_slice()) == want
            }))
        }
        _ => Err(unsupported()),
    }
}

/// The rows whose list for `column` is known to hold `value`, or known not to. Only `_units` is read here.
pub(super) fn contains(page: &Page<'_>, column: &Column, value: &Value, want: bool) -> Result<Mask> {
    let (Column::Units, Value::Binary(unit)) = (column, value) else { return Err(unsupported()); };
    let lists = typed::<ListArray>(page, column)?;
    let units = lists.values().as_any().downcast_ref::<BinaryArray>().ok_or_else(|| invalid("Expected binary unit lists"))?;
    // List offsets reference the original child even for a sliced page.
    let offsets = lists.value_offsets();
    // The unit list and its members are never null, so an absent list holds no unit.
    #[allow(clippy::indexing_slicing, reason = "`collect_bool` stays below the row count, and an Arrow list has one offset more than it has rows.")]
    let known = BooleanBuffer::collect_bool(page.batch.num_rows(), |at| {
        want == (lists.is_valid(at) && (offsets[at] as usize..offsets[at + 1] as usize)
            .any(|i| units.is_valid(i) && units.value(i) == unit.as_slice()))
    });
    Ok(known)
}
