use std::{
    borrow::{Borrow, Cow},
    sync::Arc,
};

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, PrimitiveArray, make_array,
    types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType, Float32Type, Float64Type},
};
use arrow_buffer::{
    IntervalDayTime, IntervalMonthDayNano, NullBuffer, OffsetBuffer, i256,
};
use arrow_schema::{DataType, Field, TimeUnit as ArrowTimeUnit, UnionMode};
use rtdb_budget::{
    credit::{Credit, FundedVec, try_funded_vec_with_capacity, try_push},
    memory::{MemoryBudget, MemoryReservation},
};
use {rtdb_storage_encoding::{
    calendar::{CalendarDate, DateUnit},
    calendar_value::CalendarValue,
    list_value::{ListValue, ListView},
    logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit},
    ordered::StructFields,
    value::Value,
}, rtdb_value::error::{Anomaly, Result}};

use crate::{
    FundedAllocation, FundedBitmapBuilder, FundedBooleanBuilder,
    FundedBufferBuilder, FundedColumn, FundedColumnBuilder, FundedDate32Builder,
    FundedDate64Builder, FundedDecimal32Builder, FundedDecimal64Builder, FundedDecimal128Builder,
    FundedDecimal256Builder, FundedDurationMicrosecondBuilder, FundedDurationMillisecondBuilder,
    FundedDurationNanosecondBuilder, FundedDurationSecondBuilder, FundedFixedSizeBinaryBuilder,
    FundedFloat16Builder, FundedFloat32Builder, FundedFloat64Builder, FundedInt8Builder,
    FundedInt16Builder, FundedInt32Builder, FundedInt64Builder, FundedIntervalDayTimeBuilder,
    FundedIntervalMonthDayNanoBuilder, FundedIntervalYearMonthBuilder, FundedNullBuilder,
    FundedPrimitiveBuilder, FundedTime32MillisecondBuilder,
    FundedTime32SecondBuilder, FundedTime64MicrosecondBuilder, FundedTime64NanosecondBuilder,
    FundedTimestampMicrosecondBuilder, FundedTimestampMillisecondBuilder,
    FundedTimestampNanosecondBuilder, FundedTimestampSecondBuilder, FundedUInt8Builder,
    FundedUInt16Builder, FundedUInt32Builder, FundedUInt64Builder, FundedUnionBuilder, from_field,
    struct_field_cell, to_field,
    run_ends::{run_end16, run_end32, run_end64},
    values::{Admission, decimal_width, layout_error, run_overflow},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod values_funded_step;
use values_funded_step as step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_funded_w29_step;
use values_funded_w29_step::{self as packed_step, Cell, Plan, View};

/// Builds a funded Arrow column with exact logical value types, allocating every buffer on `memory`.
/// Undefined cells are accepted only for bottom-typed fields.
pub fn build_funded_column(
    logical: &LogicalType,
    values: &[Value],
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    build_funded_slice(logical, values, true, memory)
}

/// Builds arrays with exact logical value types; numeric coercions belong to expressions.
/// Undefined cells are accepted only for bottom-typed fields.
/// Calendar objects use the vector object writer's truncating day and wrapping millisecond conversions.
pub fn build_array(logical: &LogicalType, values: &[Value]) -> Result<ArrayRef> {
    build_funded_column(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

pub fn build_array_refs(logical: &LogicalType, values: &[&Value]) -> Result<ArrayRef> {
    build_funded_column_refs(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

/// Builds a column from scalar evaluation results using bounded temporary cell storage.
pub fn copy_evaluated_cells(
    ty: &LogicalType, rows: usize, memory: &Arc<MemoryBudget>,
    bound: impl FnMut(usize) -> Result<usize>, read: impl FnMut(usize) -> Result<Value>,
) -> Result<(ArrayRef, Arc<MemoryReservation>)> {
    let column = copy_evaluated_funded_column(ty, rows, memory, bound, read)?;
    Ok((Arc::clone(column.array()), memory.reserve(0)?))
}

/// Reconstructs typed cells without revalidating decimal precision against their stored coefficients.
/// Every nonnull value must belong to its target logical type, including exact decimal parameters.
/// Coefficient width is checked; values are neither rescaled nor relabeled.
/// Unadmitted calendar objects are rejected, including nested cells.
/// Use `copy_funded_column` when the output must draw from a caller-supplied budget.
pub fn copy_array(logical: &LogicalType, values: &[Value]) -> Result<ArrayRef> {
    copy_funded_column(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

/// Copies existing logical cells from borrowed values without cloning them.
pub fn copy_array_refs(logical: &LogicalType, values: &[&Value]) -> Result<ArrayRef> {
    copy_funded_column_refs(logical, values, &unbounded_value_budget()).map(|column| Arc::clone(column.array()))
}

// These entry points are used where the caller already accounts for the output or builds fixtures.
fn unbounded_value_budget() -> Arc<MemoryBudget> {
    MemoryBudget::new(usize::MAX)
}

/// Builds a funded Arrow column from borrowed values, allocating every buffer on `memory`.
pub fn build_funded_column_refs(
    logical: &LogicalType,
    values: &[&Value],
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    build_funded_slice(logical, values, true, memory)
}

/// Reconstructs funded typed cells without revalidating decimal precision against stored coefficients.
/// Unadmitted calendar objects are rejected, including nested cells.
pub fn copy_funded_column(
    logical: &LogicalType,
    values: &[Value],
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    copy_funded_column_slice(logical, values, memory)
}

/// Copies borrowed logical cells into a funded Arrow column without cloning input values.
pub fn copy_funded_column_refs(
    logical: &LogicalType,
    values: &[&Value],
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    copy_funded_column_slice(logical, values, memory)
}

pub(crate) fn copy_funded_column_slice(
    logical: &LogicalType,
    values: &[impl Borrow<Value>],
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    if values.iter().map(Borrow::borrow).any(Value::has_calendar_object) {
        return Err(Anomaly::from_code(crate::errors::UNADMITTED_CALENDAR_VALUE, "Stored-cell copies require admitted calendar values"));
    }
    build_funded_slice(logical, values, false, memory)
}

fn build_funded_slice(
    logical: &LogicalType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    logical.validate()?;
    let admission = Admission::new(logical);
    for (row, value) in values.iter().map(Borrow::borrow).enumerate() {
        if !admission.accepts(value) {
            return Err(Anomaly::from_code(crate::errors::COLUMN_TYPE_MISMATCH, format!("Value at row {row} does not belong to {logical:?}")));
        }
    }
    let credit = Credit::new(memory);
    let column = build_in(logical, values, check_precision, &credit, memory)?;
    credit.flush_unused();
    Ok(column)
}

/// Builds a funded column from scalar evaluation results using bounded temporary cell storage.
pub fn copy_evaluated_funded_column(
    ty: &LogicalType,
    rows: usize,
    memory: &Arc<MemoryBudget>,
    mut bound: impl FnMut(usize) -> Result<usize>,
    mut read: impl FnMut(usize) -> Result<Value>,
) -> Result<FundedColumn> {
    const CELLS: usize = 128;
    let credit = Credit::new(memory);
    let mut columns = try_funded_vec_with_capacity(rows.div_ceil(CELLS), credit.allocator())?;
    for start in (0..rows).step_by(CELLS) {
        let end = step::group_end(start, CELLS, rows);
        let bytes = evaluated_group_bytes(start, end, &mut bound)?;
        let _cells = memory.reserve(bytes)?;
        let values = (start..end).map(&mut read).collect::<Result<Vec<_>>>()?;
        let col = copy_funded_column(ty, &values, memory)?;
        try_push(&mut columns, col)?;
    }
    if step::has_parts(columns.len()) {
        let refs = columns.iter().collect::<Vec<_>>();
        return crate::kernel::concat(&refs, memory);
    }
    match columns.pop() {
        Some(column) => Ok(column),
        None => copy_funded_column(ty, &[], memory),
    }
}

fn evaluated_group_bytes(
    start: usize, end: usize, bound: &mut impl FnMut(usize) -> Result<usize>,
) -> Result<usize> {
    let base = (end - start) * std::mem::size_of::<Value>();
    (start..end).try_fold(base, |bytes, row| {
        step::summed(bytes, bound(row)?).ok_or_else(||
            Anomaly::from_code(crate::errors::RTDB_COLUMN_SIZE, "Evaluated column exceeds addressable memory"))
    })
}

fn funded_validity(
    values: &[impl Borrow<Value>],
    credit: &Credit,
) -> Result<Option<(NullBuffer, Option<Arc<FundedAllocation>>)>> {
    let mut builder = FundedBitmapBuilder::for_nulls(credit);
    for value in values.iter().map(Borrow::borrow) {
        builder.append(!matches!(value, Value::Null | Value::Undefined))?;
    }
    let (nulls, owner) = builder.finish_null_buffer();
    Ok(nulls.map(|buffer| (buffer, owner)))
}

fn build_in(
    logical: &LogicalType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    match logical {
        LogicalType::Nothing | LogicalType::Null => {
            let mut builder = FundedNullBuilder::new();
            builder.append_nulls(values.len())?;
            builder.finish()
        }
        LogicalType::Maybe(inner) => build_in(inner, values, check_precision, credit, memory),
        LogicalType::Scalar(scalar) => build_scalar(scalar, values, check_precision, credit),
        container => build_container(container, values, check_precision, credit, memory),
    }
}

fn build_container(
    logical: &LogicalType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    match logical {
        LogicalType::RunEndEncoded { width, value } => build_runs(logical, *width, value, values, check_precision, credit, memory),
        LogicalType::Struct(children) => build_struct(logical, children, values, check_precision, credit, memory),
        LogicalType::List { kind, element } => build_list(logical, kind, element, values, check_precision, credit, memory),
        LogicalType::Union(_) => build_union(logical, values, check_precision, credit, memory),
        LogicalType::Null | LogicalType::Nothing | LogicalType::Maybe(_) | LogicalType::Scalar(_) => Err(layout_error()),
    }
}

fn build_struct(
    logical: &LogicalType,
    children: &StructFields<LogicalType>,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let field = to_field("", logical)?;
    let DataType::Struct(fields) = field.data_type() else {
        return Err(layout_error());
    };
    let mut child_cols = Vec::with_capacity(children.len());
    for (name, child_type) in children {
        let child_values = values
            .iter()
            .map(Borrow::borrow)
            .map(|v| match v {
                Value::Struct(fields) => struct_field_cell(fields, name, child_type),
                _ => &Value::Undefined,
            })
            .collect::<Vec<_>>();
        child_cols.push(build_in(child_type, &child_values, check_precision, credit, memory)?);
    }
    let nulls = funded_validity(values, credit)?;
    FundedColumn::from_struct(fields.clone(), child_cols, nulls, values.len())
}

macro_rules! funded_primitive {
    ($credit:expr, $values:expr, $builder:ty, as $data_type:expr, $pattern:pat => $value:expr) => {{
        let mut builder = <$builder>::with_capacity($credit, $values.len())?.with_data_type($data_type);
        for value in $values.iter().map(Borrow::borrow) {
            match value {
                $pattern => builder.append_value($value)?,
                _ => builder.append_null()?,
            }
        }
        builder.finish()
    }};
    ($credit:expr, $values:expr, $builder:ty, $pattern:pat => $value:expr) => {{
        let mut builder = <$builder>::with_capacity($credit, $values.len())?;
        for value in $values.iter().map(Borrow::borrow) {
            match value {
                $pattern => builder.append_value($value)?,
                _ => builder.append_null()?,
            }
        }
        builder.finish()
    }};
}

fn build_scalar(
    scalar: &ScalarType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Bool | I8 | I16 | I32 | I64 | Oid | RegClass | RegProc | U8 | U16 | U32 | U64 | F16 | F32 | F64 =>
            build_number(scalar, values, credit),
        Utf8 | Keyword | Uri | Binary | FixedSizeBinary(_) | Uuid => build_bytes(scalar, values, credit),
        Decimal { precision, scale, bit_width } => {
            build_decimal(*precision, *scale, *bit_width, values, check_precision, credit)
        }
        DateDay | DateMilli | Time { .. } | Timestamp { .. } | Duration(_) | Interval(_) | IntervalMonthDayMicro =>
            build_temporal(scalar, values, credit),
    }
}

fn build_number(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Bool => build_booleans(values, credit),
        I8 | I16 | I32 | I64 | Oid | RegClass | RegProc => build_signed(scalar, values, credit),
        U8 | U16 | U32 | U64 => build_unsigned(scalar, values, credit),
        F16 | F32 | F64 => build_floats(scalar, values, credit),
        _ => Err(layout_error()),
    }
}

fn build_booleans(values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    let mut builder = FundedBooleanBuilder::with_capacity(credit, values.len())?;
    for value in values.iter().map(Borrow::borrow) {
        match value {
            Value::Bool(v) => builder.append_value(*v)?,
            _ => builder.append_null()?,
        }
    }
    builder.finish()
}

/// Signed integers, and the catalog names that are stored as one.
fn build_signed(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        I8 => funded_primitive!(credit, values, FundedInt8Builder, Value::I8(v) => *v),
        I16 => funded_primitive!(credit, values, FundedInt16Builder, Value::I16(v) => *v),
        I32 => funded_primitive!(credit, values, FundedInt32Builder, Value::I32(v) => *v),
        I64 => funded_primitive!(credit, values, FundedInt64Builder, Value::I64(v) => *v),
        other => build_catalog_id(other, values, credit),
    }
}

fn build_catalog_id(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Oid => funded_primitive!(credit, values, FundedInt32Builder, Value::Oid(v) => *v),
        RegClass => funded_primitive!(credit, values, FundedInt32Builder, Value::RegClass(v) => *v),
        RegProc => funded_primitive!(credit, values, FundedInt32Builder, Value::RegProc(v) => *v),
        _ => Err(layout_error()),
    }
}

/// Unsigned integers.
fn build_unsigned(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        U8 => funded_primitive!(credit, values, FundedUInt8Builder, Value::U8(v) => *v),
        U16 => funded_primitive!(credit, values, FundedUInt16Builder, Value::U16(v) => *v),
        U32 => funded_primitive!(credit, values, FundedUInt32Builder, Value::U32(v) => *v),
        U64 => funded_primitive!(credit, values, FundedUInt64Builder, Value::U64(v) => *v),
        _ => Err(layout_error()),
    }
}

/// Floating-point numbers of each width.
fn build_floats(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        F16 => funded_primitive!(credit, values, FundedFloat16Builder, Value::F16(v) => half::f16::from_bits(*v)),
        F32 => funded_primitive!(credit, values, FundedFloat32Builder, Value::F32(v) => *v),
        F64 => funded_primitive!(credit, values, FundedFloat64Builder, Value::F64(v) => *v),
        _ => Err(layout_error()),
    }
}

/// Texts and bytes. A URI is parsed before any is stored.
fn build_bytes(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Utf8 | Keyword => build_text(values, credit),
        Uri => {
            require_uris(values)?;
            build_text(values, credit)
        }
        other => build_binary_storage(other, values, credit),
    }
}

fn build_binary_storage(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Binary => build_binary(values, credit),
        FixedSizeBinary(width) => build_fixed_binary(*width, values, credit),
        Uuid => build_fixed_binary(16, values, credit),
        _ => Err(layout_error()),
    }
}

/// Dates, times and durations in each unit.
fn build_temporal(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        DateDay => build_date_days(values, credit),
        DateMilli => build_date_millis(values, credit),
        Time { unit, bit_width } => build_clock_time(unit, *bit_width, values, credit),
        other => build_instant_or_duration(other, values, credit),
    }
}

fn build_clock_time(unit: &TimeUnit, bits: u8, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    if step::small_time(bits) { build_time32(unit, values, credit) } else { build_time64(unit, values, credit) }
}

fn build_instant_or_duration(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Timestamp { unit, timezone } => build_timestamp(unit, timezone.as_deref().map(Arc::from), values, credit),
        Duration(unit) => build_duration(unit, values, credit),
        Interval(_) | IntervalMonthDayMicro => build_interval(scalar, values, credit),
        _ => Err(layout_error()),
    }
}

/// Calendar intervals.
fn build_interval(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Interval(IntervalUnit::YearMonth) => funded_primitive!(
            credit,
            values,
            FundedIntervalYearMonthBuilder,
            Value::IntervalYearMonth(v) => *v
        ),
        Interval(IntervalUnit::DayTime) => funded_primitive!(
            credit,
            values,
            FundedIntervalDayTimeBuilder,
            Value::IntervalDayTime { days, milliseconds } => IntervalDayTime::new(*days, *milliseconds)
        ),
        other => build_month_day_interval(other, values, credit),
    }
}

fn build_month_day_interval(scalar: &ScalarType, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    use ScalarType::*;
    match scalar {
        Interval(IntervalUnit::MonthDayNano) => funded_primitive!(
            credit,
            values,
            FundedIntervalMonthDayNanoBuilder,
            Value::IntervalMonthDayNano { months, days, nanoseconds } => {
                IntervalMonthDayNano::new(*months, *days, *nanoseconds)
            }
        ),
        IntervalMonthDayMicro => funded_primitive!(
            credit,
            values,
            FundedIntervalMonthDayNanoBuilder,
            Value::IntervalMonthDayMicro { months, days, nanoseconds } => {
                IntervalMonthDayNano::new(*months, *days, *nanoseconds)
            }
        ),
        _ => Err(layout_error()),
    }
}

fn time_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Time exceeds i32 representation")
}

fn build_time32(unit: &TimeUnit, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    match unit {
        TimeUnit::Second => funded_primitive!(credit, values, FundedTime32SecondBuilder,
            Value::Time { value, .. } => step::time32(*value).ok_or_else(time_overflow)?),
        TimeUnit::Millisecond => funded_primitive!(credit, values, FundedTime32MillisecondBuilder,
            Value::Time { value, .. } => step::time32(*value).ok_or_else(time_overflow)?),
        TimeUnit::Microsecond | TimeUnit::Nanosecond => Err(layout_error()),
    }
}

fn build_time64(unit: &TimeUnit, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    match unit {
        TimeUnit::Microsecond =>
            funded_primitive!(credit, values, FundedTime64MicrosecondBuilder, Value::Time { value, .. } => *value),
        TimeUnit::Nanosecond =>
            funded_primitive!(credit, values, FundedTime64NanosecondBuilder, Value::Time { value, .. } => *value),
        TimeUnit::Second | TimeUnit::Millisecond => Err(layout_error()),
    }
}

fn build_timestamp(
    unit: &TimeUnit, timezone: Option<Arc<str>>, values: &[impl Borrow<Value>], credit: &Credit,
) -> Result<FundedColumn> {
    match unit {
        TimeUnit::Second => funded_primitive!(credit, values, FundedTimestampSecondBuilder,
            as DataType::Timestamp(ArrowTimeUnit::Second, timezone), Value::Timestamp { value, .. } => *value),
        TimeUnit::Millisecond => funded_primitive!(credit, values, FundedTimestampMillisecondBuilder,
            as DataType::Timestamp(ArrowTimeUnit::Millisecond, timezone), Value::Timestamp { value, .. } => *value),
        TimeUnit::Microsecond => funded_primitive!(credit, values, FundedTimestampMicrosecondBuilder,
            as DataType::Timestamp(ArrowTimeUnit::Microsecond, timezone), Value::Timestamp { value, .. } => *value),
        TimeUnit::Nanosecond => funded_primitive!(credit, values, FundedTimestampNanosecondBuilder,
            as DataType::Timestamp(ArrowTimeUnit::Nanosecond, timezone), Value::Timestamp { value, .. } => *value),
    }
}

fn build_duration(unit: &TimeUnit, values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    match unit {
        TimeUnit::Second =>
            funded_primitive!(credit, values, FundedDurationSecondBuilder, Value::Duration { value, .. } => *value),
        TimeUnit::Millisecond =>
            funded_primitive!(credit, values, FundedDurationMillisecondBuilder, Value::Duration { value, .. } => *value),
        TimeUnit::Microsecond =>
            funded_primitive!(credit, values, FundedDurationMicrosecondBuilder, Value::Duration { value, .. } => *value),
        TimeUnit::Nanosecond =>
            funded_primitive!(credit, values, FundedDurationNanosecondBuilder, Value::Duration { value, .. } => *value),
    }
}

fn build_date_days(values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    let mut builder = FundedDate32Builder::with_capacity(credit, values.len())?;
    for value in values.iter().map(Borrow::borrow) {
        match value {
            Value::DateDay(v) => builder.append_value(*v)?,
            Value::Date(v) => builder.append_value(date_days(CalendarDate::new(v.date(), DateUnit::Day).object_value()?)?)?,
            _ => builder.append_null()?,
        }
    }
    builder.finish()
}

fn build_date_millis(values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    let mut builder = FundedDate64Builder::with_capacity(credit, values.len())?;
    for value in values.iter().map(Borrow::borrow) {
        match value {
            Value::DateMilli(v) => builder.append_value(*v)?,
            Value::Date(v) => builder.append_value(date_millis(CalendarDate::new(v.date(), DateUnit::Millisecond).object_value()?)?)?,
            _ => builder.append_null()?,
        }
    }
    builder.finish()
}

fn date_days(value: Value) -> Result<i32> {
    match value { Value::DateDay(days) => Ok(days), _ => Err(layout_error()) }
}

fn date_millis(value: Value) -> Result<i64> {
    match value { Value::DateMilli(millis) => Ok(millis), _ => Err(layout_error()) }
}

/// Packs `offsets` (`i32`) and `values` (`u8`) of a small variable-width byte/string column into a single
/// 4-byte-aligned `FundedVec<i32>` slab so freezing allocates one `FundedAllocation` and one Arrow `Buffer`.
/// Larger payloads use separate buffers so Arrow's `get_array_memory_size()` does not double-count shared slabs.
const PACKED_BYTES_SLAB_MAX: usize = 4096;

fn build_packed_bytes<T: arrow_array::types::ByteArrayType<Offset = i32>>(
    values: &[impl Borrow<Value>],
    credit: &Credit,
    mut bytes_of: impl FnMut(&Value) -> Option<&[u8]>,
) -> Result<FundedColumn> {
    let (data_len, has_nulls) = values.iter().map(Borrow::borrow).try_fold((0, false), |(total, nullable), value| {
        step::byte_extent(total, nullable, bytes_of(value).map(<[u8]>::len))
            .ok_or_else(crate::funded::builder_overflow)
    })?;
    if step::shares_slab(data_len, PACKED_BYTES_SLAB_MAX) {
        build_byte_slab::<T>(values, credit, data_len, has_nulls, bytes_of)
    } else {
        build_separate_bytes::<T>(values, credit, data_len, has_nulls, bytes_of)
    }
}

fn write_byte_rows(
    values: &[impl Borrow<Value>],
    credit: &Credit,
    has_nulls: bool,
    mut bytes_of: impl FnMut(&Value) -> Option<&[u8]>,
    mut write: impl FnMut(&[u8]) -> Result<()>,
) -> Result<Option<FundedBitmapBuilder>> {
    let mut validity = has_nulls.then(|| FundedBitmapBuilder::with_capacity(credit, values.len())).transpose()?;
    for value in values.iter().map(Borrow::borrow) {
        let bytes = bytes_of(value);
        write(bytes.unwrap_or_default())?;
        validity.as_mut().map(|bitmap| bitmap.append(bytes.is_some())).transpose()?;
    }
    Ok(validity)
}

fn build_byte_slab<T: arrow_array::types::ByteArrayType<Offset = i32>>(
    values: &[impl Borrow<Value>],
    credit: &Credit,
    data_len: usize,
    has_nulls: bool,
    bytes_of: impl FnMut(&Value) -> Option<&[u8]>,
) -> Result<FundedColumn> {
    let (count, words) = step::slab_words(values.len(), data_len).ok_or_else(crate::funded::builder_overflow)?;
    let mut slab: FundedVec<i32> = try_funded_vec_with_capacity(words, credit.allocator())?;
    slab.resize(words, 0);
    let validity = fill_byte_slab(&mut slab, count, values, credit, has_nulls, bytes_of)?;
    let (buffer, owner) = FundedAllocation::from_vec(slab);
    let split = count * std::mem::size_of::<i32>();
    finish_byte_array::<T>(count, buffer.slice_with_length(0, split), buffer.slice_with_length(split, data_len), validity, owner)
}

fn fill_byte_slab(
    slab: &mut [i32],
    count: usize,
    values: &[impl Borrow<Value>],
    credit: &Credit,
    has_nulls: bool,
    bytes_of: impl FnMut(&Value) -> Option<&[u8]>,
) -> Result<Option<FundedBitmapBuilder>> {
    use zerocopy::IntoBytes as _;
    let (offsets, words) = slab.split_at_mut(count);
    let mut slots = offsets.iter_mut().skip(1);
    let data = words.as_mut_bytes();
    let mut cursor = 0;
    write_byte_rows(values, credit, has_nulls, bytes_of, |bytes| {
        let end = step::text_bytes(cursor, bytes.len()).ok_or_else(crate::funded::builder_overflow)?;
        data.get_mut(cursor..end).ok_or_else(layout_error)?.copy_from_slice(bytes);
        *slots.next().ok_or_else(layout_error)? = end as i32;
        cursor = end;
        Ok(())
    })
}

fn build_separate_bytes<T: arrow_array::types::ByteArrayType<Offset = i32>>(
    values: &[impl Borrow<Value>],
    credit: &Credit,
    data_len: usize,
    has_nulls: bool,
    bytes_of: impl FnMut(&Value) -> Option<&[u8]>,
) -> Result<FundedColumn> {
    let count = step::summed(values.len(), 1).ok_or_else(crate::funded::builder_overflow)?;
    let mut offsets: FundedVec<i32> = try_funded_vec_with_capacity(count, credit.allocator())?;
    let mut data: FundedVec<u8> = try_funded_vec_with_capacity(data_len, credit.allocator())?;
    offsets.push(0);
    let validity = write_byte_rows(values, credit, has_nulls, bytes_of, |bytes| {
        data.extend_from_slice(bytes);
        offsets.push(data.len() as i32);
        Ok(())
    })?;
    let (offsets, offset_owner) = FundedAllocation::from_vec(offsets);
    let (data, data_owner) = FundedAllocation::from_vec(data);
    finish_byte_array::<T>(count, offsets, data, validity, offset_owner.into_iter().chain(data_owner))
}

fn finish_byte_array<T: arrow_array::types::ByteArrayType<Offset = i32>>(
    count: usize,
    offsets: arrow_buffer::Buffer,
    data: arrow_buffer::Buffer,
    validity: Option<FundedBitmapBuilder>,
    owners: impl IntoIterator<Item = Arc<FundedAllocation>>,
) -> Result<FundedColumn> {
    let offsets = OffsetBuffer::new(arrow_buffer::ScalarBuffer::new(offsets, 0, count));
    let (nulls, owner) = validity.map(FundedBitmapBuilder::finish_null_buffer).unwrap_or_default();
    let array = arrow_array::GenericByteArray::<T>::try_new(offsets, data, nulls).map_err(super::arrow_error)?;
    Ok(FundedColumn::from_parts(Arc::new(array), owners.into_iter().chain(owner)))
}

fn build_text(values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    build_packed_bytes::<arrow_array::types::Utf8Type>(values, credit, |value| match value {
        Value::Utf8(s) | Value::Uri(s) => Some(s.as_bytes()),
        Value::Keyword(s) => Some(s.as_str().as_bytes()),
        _ => None,
    })
}

fn build_binary(values: &[impl Borrow<Value>], credit: &Credit) -> Result<FundedColumn> {
    build_packed_bytes::<arrow_array::types::BinaryType>(values, credit, |value| match value {
        Value::Binary(bytes) => Some(bytes.as_slice()),
        _ => None,
    })
}

fn require_uris(values: &[impl Borrow<Value>]) -> Result<()> {
    for value in values.iter().map(Borrow::borrow) {
        if let Value::Uri(text) = value {
            rtdb_storage_encoding::uri::UriParts::parse(text)?;
        }
    }
    Ok(())
}

fn build_fixed_binary(
    width: i32,
    values: &[impl Borrow<Value>],
    credit: &Credit,
) -> Result<FundedColumn> {
    let mut builder = FundedFixedSizeBinaryBuilder::with_capacity(credit, values.len(), width)?;
    for value in values.iter().map(Borrow::borrow) {
        match value {
            Value::FixedSizeBinary(bytes) => builder.append_value(bytes)?,
            Value::Uuid(bytes) => builder.append_value(bytes)?,
            _ => builder.append_null()?,
        }
    }
    builder.finish()
}

fn finish_funded_decimal<T: DecimalType>(
    builder: FundedPrimitiveBuilder<T>,
    precision: i32,
    scale: i32,
    check_precision: bool,
    coefficient: impl Fn(T::Native) -> i256,
) -> Result<FundedColumn>
where
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    let data_type = T::TYPE_CONSTRUCTOR(
        rtdb_storage_encoding::decimal_arrow::decimal_storage_precision(precision),
        rtdb_storage_encoding::decimal_arrow::decimal_storage_scale(scale),
    );
    let (array, owners) = builder.with_data_type(data_type).finish_primitive()?;
    validate_coefficients::<T>(&array, precision, check_precision, coefficient)?;
    Ok(FundedColumn::from_parts(Arc::new(array), owners))
}

fn validate_coefficients<T: DecimalType>(
    array: &PrimitiveArray<T>, precision: i32, requested: bool, coefficient: impl Fn(T::Native) -> i256,
) -> Result<()> {
    let bound = crate::decimal::precision_bound(precision);
    if step::check_coefficient(requested, bound.is_some())
        && array.iter().flatten().any(|value| !crate::decimal::fits_precision(coefficient(value), bound))
    {
        return Err(crate::decimal::precision_error());
    }
    Ok(())
}

macro_rules! decimal_cells {
    ($credit:expr, $values:expr, $builder:ty, $native:ty, $width:literal) => {{
        let mut builder = <$builder>::with_capacity($credit, $values.len())?;
        for value in $values.iter().map(Borrow::borrow) {
            match value {
                Value::Decimal(value) => {
                    let bytes: [u8; $width] = value.unscaled.as_slice().try_into().map_err(|_| decimal_width())?;
                    builder.append_value(<$native>::from_be_bytes(bytes))?;
                }
                _ => builder.append_null()?,
            }
        }
        builder
    }};
}

fn build_decimal(
    precision: i32,
    scale: i32,
    bit_width: u16,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
) -> Result<FundedColumn> {
    match step::decimal_storage(bit_width).ok_or_else(decimal_width)? {
        step::DecimalStorage::D32 => {
            let cells = decimal_cells!(credit, values, FundedDecimal32Builder, i32, 4);
            finish_funded_decimal::<Decimal32Type>(cells, precision, scale, check_precision, i256::from)
        }
        step::DecimalStorage::D64 => {
            let cells = decimal_cells!(credit, values, FundedDecimal64Builder, i64, 8);
            finish_funded_decimal::<Decimal64Type>(cells, precision, scale, check_precision, i256::from)
        }
        step::DecimalStorage::D128 => {
            let cells = decimal_cells!(credit, values, FundedDecimal128Builder, i128, 16);
            finish_funded_decimal::<Decimal128Type>(cells, precision, scale, check_precision, i256::from_i128)
        }
        step::DecimalStorage::D256 => {
            let cells = decimal_cells!(credit, values, FundedDecimal256Builder, i256, 32);
            finish_funded_decimal::<Decimal256Type>(cells, precision, scale, check_precision, std::convert::identity)
        }
    }
}

fn list_overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets")
}

/// The end of a list whose children are all up to the count `children`, behind the end `before` of the last one.
pub(crate) fn list_end(before: i32, children: usize) -> Result<i32> {
    usize::try_from(before).ok()
        .and_then(|before| crate::builders::row_ends::reached(before, children, i32::MAX as usize))
        .map(|end| end as i32)
        .ok_or_else(list_overflow)
}

fn build_list(
    logical: &LogicalType,
    kind: &ListKind,
    element: &LogicalType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let field = to_field("", logical)?;
    if let Some(column) = build_ready_lists(kind, field.data_type(), values, check_precision, credit, memory)? {
        return Ok(column);
    }
    let fixed = fixed_children(kind);
    let mut flat = try_funded_vec_with_capacity(count_children(values, fixed)?, credit.allocator())?;
    let mut ends = ListEnds::open(false, values.len(), credit)?;
    for value in values.iter().map(Borrow::borrow) {
        push_children(&mut flat, value, fixed)?;
        ends.close(flat.len())?;
    }
    let child = build_in(element, &flat, check_precision, credit, memory)?;
    let nulls = funded_validity(values, credit)?;
    finish_list(field.data_type(), ends.offsets, child, nulls, values.len())
}

/// The column of lists that are stored as Arrow arrays already. `None` where the cell writer has to build it.
fn build_ready_lists(
    kind: &ListKind,
    layout: &DataType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedColumn>> {
    let Some((item, width)) = packed_item(kind, layout) else { return Ok(None) };
    if let Some(column) = build_funded_float_lists(item, width, values, credit)? {
        return Ok(Some(column));
    }
    if !can_pack_children(item, width, values) {
        return Ok(None);
    }
    build_packed_lists(item, width, values, check_precision, credit, memory)
}

fn can_pack_children(item: &Field, width: Option<i32>, values: &[impl Borrow<Value>]) -> bool {
    let numeric = ListValue::supports_numeric_arrow(item);
    let packed = values.iter().map(Borrow::borrow).any(|value| packed_step::takes_packed(viewed(value), numeric));
    let zero = step::has_no_child(width);
    let needs_cells = packed && !zero && values.iter().map(Borrow::borrow).any(|value| packed_step::needs_cells(viewed(value)));
    step::packed_children(packed, zero, needs_cells)
}

/// The item and the fixed width of a layout that can take packed children.
fn packed_item<'a>(kind: &ListKind, layout: &'a DataType) -> Option<(&'a Arc<Field>, Option<i32>)> {
    match (kind, layout) {
        (ListKind::FixedSizeList(_), DataType::FixedSizeList(item, width)) => Some((item, Some(*width))),
        (ListKind::List, DataType::List(item)) => Some((item, None)),
        _ => None,
    }
}

fn viewed(value: &Value) -> View {
    match value.list_view() {
        None => View::Absent,
        Some(ListView::Values(cells)) => View::Cells { empty: cells.is_empty() },
        Some(ListView::TimeBins(_)) => View::Bins,
        Some(ListView::Scalars(_)) => View::Scalars,
        Some(ListView::Numeric(_) | ListView::Union(_) | ListView::F32(_) | ListView::F64(_)) => View::Numbers,
    }
}

/// How many children an absent list of this kind has, where the kind fixes it.
fn fixed_children(kind: &ListKind) -> Option<usize> {
    match kind {
        ListKind::FixedSizeList(size) => Some(*size as usize),
        ListKind::TimestampTzRange => Some(2),
        _ => None,
    }
}

/// How many children a present list has.
fn held_children(value: &Value) -> Option<usize> {
    match value {
        Value::Set(children) => Some(children.len()),
        Value::List(children) | Value::FixedSizeList(children) => Some(children.len()),
        Value::TimestampTzRange(_) => Some(2),
        Value::Map { entries, .. } => Some(entries.len()),
        _ => None,
    }
}

fn count_children(values: &[impl Borrow<Value>], fixed: Option<usize>) -> Result<usize> {
    values.iter().map(Borrow::borrow).try_fold(0usize, |total, value| {
        step::summed(total, step::list_slots(held_children(value), fixed)).ok_or_else(layout_error)
    })
}

fn push_children<'a>(flat: &mut FundedVec<Cow<'a, Value>>, value: &'a Value, fixed: Option<usize>) -> Result<()> {
    match value {
        Value::Set(children) => push_list_items(flat, children.iter().map(Cow::Borrowed)),
        Value::List(children) | Value::FixedSizeList(children) => push_list_items(flat, children.iter()),
        other => push_structured_children(flat, other, fixed),
    }
}

fn push_structured_children<'a>(flat: &mut FundedVec<Cow<'a, Value>>, value: &'a Value, fixed: Option<usize>) -> Result<()> {
    match value {
        Value::TimestampTzRange(period) => {
            try_push(flat, Cow::Owned(Value::instant(period.lower(), TimeUnit::Microsecond, "UTC")))?;
            try_push(flat, Cow::Owned(Value::instant(period.upper(), TimeUnit::Microsecond, "UTC")))
        }
        Value::Map { entries, .. } => push_entries(flat, entries),
        _ => push_list_items(flat, std::iter::repeat_n(Cow::Borrowed(&Value::Undefined), step::list_slots(None, fixed))),
    }
}

fn push_list_items<'a>(flat: &mut FundedVec<Cow<'a, Value>>, children: impl Iterator<Item = Cow<'a, Value>>) -> Result<()> {
    for child in children { try_push(flat, child)?; }
    Ok(())
}

fn push_entries(flat: &mut FundedVec<Cow<'_, Value>>, entries: &[(Value, Value)]) -> Result<()> {
    for (key, value) in entries {
        if matches!(key, Value::Null | Value::Undefined) {
            return Err(Anomaly::from_code(crate::errors::NULL_MAP_KEY, "Arrow map keys cannot be null"));
        }
        try_push(flat, Cow::Owned(Value::Struct(StructFields::from([
            ("key".to_owned(), key.clone()),
            ("value".to_owned(), value.clone()),
        ]))))?;
    }
    Ok(())
}

/// The offsets of a list column as its rows are written. A layout of a fixed width has none.
struct ListEnds {
    offsets: FundedBufferBuilder<i32>,
    end: i32,
    fixed: bool,
}

impl ListEnds {
    fn open(fixed: bool, rows: usize, credit: &Credit) -> Result<Self> {
        let mut offsets = FundedBufferBuilder::<i32>::with_capacity(credit, step::offset_room(fixed, rows))?;
        if !fixed { offsets.append(0)?; }
        Ok(Self { offsets, end: 0, fixed })
    }

    /// Ends a row behind the child `children`, counted from the first row.
    fn close(&mut self, children: usize) -> Result<()> {
        if self.fixed { return Ok(()); }
        self.end = list_end(self.end, children)?;
        self.offsets.append(self.end)
    }
}

fn list_layout(item: &Arc<Field>, width: Option<i32>) -> DataType {
    match width {
        Some(width) => DataType::FixedSizeList(Arc::clone(item), width),
        None => DataType::List(Arc::clone(item)),
    }
}

fn finish_list(
    layout: &DataType,
    offsets: FundedBufferBuilder<i32>,
    child: FundedColumn,
    nulls: Option<(NullBuffer, Option<Arc<FundedAllocation>>)>,
    rows: usize,
) -> Result<FundedColumn> {
    if let DataType::Map(field, sorted) = layout {
        let (offsets, owner) = offsets.finish_scalar();
        return FundedColumn::from_map(Arc::clone(field), (OffsetBuffer::new(offsets), owner), child, nulls, *sorted);
    }
    finish_sequence(layout, offsets, child, nulls, rows)
}

fn finish_sequence(
    layout: &DataType,
    offsets: FundedBufferBuilder<i32>,
    child: FundedColumn,
    nulls: Option<(NullBuffer, Option<Arc<FundedAllocation>>)>,
    rows: usize,
) -> Result<FundedColumn> {
    // Child union nulls are represented by a leg, not an Arrow validity bitmap.
    let mut owners = child.owners().to_vec();
    let mut data = arrow_data::ArrayData::builder(layout.clone()).len(rows).add_child_data(child.array().to_data());
    if let Some((nulls, owner)) = nulls {
        owners.extend(owner);
        data = data.nulls(Some(nulls));
    }
    if matches!(layout, DataType::List(_)) {
        let (offsets, owner) = offsets.finish();
        owners.extend(owner);
        data = data.add_buffer(offsets);
    }
    Ok(FundedColumn::from_parts(make_array(data.build().map_err(super::arrow_error)?), owners))
}

fn build_packed_lists(
    item: &Arc<Field>,
    width: Option<i32>,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<FundedColumn>> {
    let mut lists = PackedLists::open(item, width, values.len(), check_precision, credit, memory)?;
    let mut ends = ListEnds::open(width.is_some(), values.len(), credit)?;
    for value in values.iter().map(Borrow::borrow) {
        if !lists.append(value)? { return Ok(None); }
        ends.close(lists.length)?;
    }
    let Some(child) = lists.join(credit)? else { return Ok(None) };
    let nulls = funded_validity(values, credit)?;
    finish_list(&list_layout(item, width), ends.offsets, child, nulls, values.len()).map(Some)
}

/// The packed children of a list column, with the reservations of the arrays that were made for it.
struct PackedLists<'a> {
    item: &'a Arc<Field>,
    width: Option<i32>,
    check_precision: bool,
    memory: &'a Arc<MemoryBudget>,
    children: FundedVec<ArrayRef>,
    scratch: FundedVec<Arc<MemoryReservation>>,
    /// The null children of one absent list, made when the first one is met.
    padding: Option<ArrayRef>,
    length: usize,
}

impl<'a> PackedLists<'a> {
    fn open(
        item: &'a Arc<Field>, width: Option<i32>, rows: usize, check_precision: bool, credit: &Credit,
        memory: &'a Arc<MemoryBudget>,
    ) -> Result<Self> {
        let children = try_funded_vec_with_capacity(rows, credit.allocator())?;
        let scratch = try_funded_vec_with_capacity(rows, credit.allocator())?;
        Ok(Self { item, width, check_precision, memory, children, scratch, padding: None, length: 0 })
    }

    /// Takes the children of one row. `false` where the packed layout cannot hold the row.
    fn append(&mut self, value: &Value) -> Result<bool> {
        match packed_step::packed_cell(list_cell(value), self.width) {
            Plan::Pad(children) => {
                let child = self.pad(children)?;
                self.push_child(child)
            }
            Plan::Nothing => Ok(true),
            Plan::Take(list) => self.append_list(list),
            Plan::Unpacked => Ok(false),
        }
    }

    fn append_list(&mut self, list: &ListValue) -> Result<bool> {
        let Some(array) = self.take(list)? else { return Ok(false); };
        self.push_child(array)
    }

    fn push_child(&mut self, child: ArrayRef) -> Result<bool> {
        self.length = step::summed(self.length, child.len()).ok_or_else(list_overflow)?;
        try_push(&mut self.children, child)?;
        Ok(true)
    }

    fn pad(&mut self, children: usize) -> Result<ArrayRef> {
        if let Some(padding) = &self.padding { return Ok(Arc::clone(padding)); }
        let bound = packed_step::padding_bound(crate::estimate_null_copy_cell_bytes(self.item)?, children)
            .ok_or_else(list_overflow)?;
        try_push(&mut self.scratch, self.memory.reserve(bound)?)?;
        let padding = arrow_array::new_null_array(self.item.data_type(), children);
        self.padding = Some(Arc::clone(&padding));
        Ok(padding)
    }

    fn take(&mut self, list: &ListValue) -> Result<Option<ArrayRef>> {
        let Some((source, array)) = list.packed_column() else { return Ok(None) };
        let Some(array) = self.align(&source, array)? else { return Ok(None) };
        if self.check_precision { crate::validate_projected_decimals(self.item, array.as_ref())?; }
        Ok(Some(array))
    }

    /// The array in the layout of the column. `None` where it has no such layout.
    fn align(&mut self, source: &Field, array: ArrayRef) -> Result<Option<ArrayRef>> {
        let wanted = self.item.data_type();
        if packed_step::keeps_layout(
            source.data_type() == wanted, source.metadata() == self.item.metadata(),
            matches!(wanted, DataType::Union(..) | DataType::RunEndEncoded(..)),
        ) {
            return Ok(Some(array));
        }
        self.relayout_child(source, array)
    }

    fn relayout_child(&mut self, source: &Field, array: ArrayRef) -> Result<Option<ArrayRef>> {
        let wanted = self.item.data_type();
        let bound = crate::arrow_relayout_bound(array.as_ref(), source, self.item)?;
        try_push(&mut self.scratch, self.memory.reserve(bound)?)?;
        let Ok((_, aligned)) = crate::relayout_arrow_column(array, source, self.item) else { return Ok(None) };
        Ok((aligned.data_type() == wanted).then_some(aligned))
    }

    /// One column of all children. `None` where no row has any.
    fn join(&self, credit: &Credit) -> Result<Option<FundedColumn>> {
        match self.children.as_slice() {
            [] => Ok(None),
            [array] => FundedColumn::admit_raw(Arc::clone(array), self.memory).map(Some),
            arrays => join_arrays(arrays, self.length, credit, self.memory).map(Some),
        }
    }
}

fn list_cell(value: &Value) -> Cell<&ListValue> {
    match value {
        Value::Null | Value::Undefined => Cell::Missing,
        Value::List(list) | Value::FixedSizeList(list) => Cell::List(list, list.len()),
        _ => Cell::Other,
    }
}

/// Copies every row of `arrays`, `length` in all, one array behind the other.
fn join_arrays(arrays: &[ArrayRef], length: usize, credit: &Credit, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
    let refs = arrays.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
    let bound = crate::kernel::concat_arrays_bound(&refs)?;
    let mut picks = try_funded_vec_with_capacity(length, credit.allocator())?;
    for (source, array) in arrays.iter().enumerate() {
        for row in 0..array.len() { try_push(&mut picks, (source, row))?; }
    }
    crate::kernel::run_bounded_array(&[], bound, memory, || crate::copy_selected_cells(&refs, &picks))
}

fn build_funded_float_lists(
    item: &Arc<Field>,
    width: Option<i32>,
    values: &[impl Borrow<Value>],
    credit: &Credit,
) -> Result<Option<FundedColumn>> {
    if !step::try_float_storage(item.metadata().is_empty(), step::has_no_child(width)) {
        return Ok(None);
    }
    match item.data_type() {
        DataType::Float32 => build_float_lists::<Float32Type>(item, width, values, credit),
        DataType::Float64 => build_float_lists::<Float64Type>(item, width, values, credit),
        _ => Ok(None),
    }
}

fn build_float_lists<T: ArrowPrimitiveType>(
    item: &Arc<Field>,
    width: Option<i32>,
    values: &[impl Borrow<Value>],
    credit: &Credit,
) -> Result<Option<FundedColumn>>
where
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    let mut builder = FundedPrimitiveBuilder::<T>::with_capacity(credit, count_floats(values, width)?)?;
    let mut ends = ListEnds::open(width.is_some(), values.len(), credit)?;
    for value in values.iter().map(Borrow::borrow) {
        if !append_floats(&mut builder, value, width)? { return Ok(None); }
        ends.close(builder.len())?;
    }
    let child = builder.finish()?;
    let nulls = funded_validity(values, credit)?;
    finish_list(&list_layout(item, width), ends.offsets, child, nulls, values.len()).map(Some)
}

fn count_floats(values: &[impl Borrow<Value>], width: Option<i32>) -> Result<usize> {
    values.iter().map(Borrow::borrow).try_fold(0usize, |total, value| {
        let holds = match value {
            Value::List(list) | Value::FixedSizeList(list) => Some(list.len()),
            _ => None,
        };
        step::summed(total, step::list_slots(holds, Some(step::padding(width)))).ok_or_else(layout_error)
    })
}

/// Appends the children of one row. `false` where they are no array of this type, or not as many as the layout takes.
fn append_floats<T: ArrowPrimitiveType>(
    builder: &mut FundedPrimitiveBuilder<T>, value: &Value, width: Option<i32>,
) -> Result<bool>
where
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    match value {
        Value::Null | Value::Undefined => builder.append_nulls(step::padding(width))?,
        Value::List(list) | Value::FixedSizeList(list) => return append_float_page(builder, list, width),
        _ => return Ok(false),
    }
    Ok(true)
}

fn append_float_page<T: ArrowPrimitiveType>(
    builder: &mut FundedPrimitiveBuilder<T>, list: &ListValue, width: Option<i32>,
) -> Result<bool>
where
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    let Some(array) = list.array().and_then(|array| array.as_any().downcast_ref::<PrimitiveArray<T>>()) else {
        return Ok(false);
    };
    if !step::fits_width(width, array.len()) { return Ok(false); }
    builder.append_page(crate::parts::page(array)?)?;
    Ok(true)
}

fn build_union(
    logical: &LogicalType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let field = to_field("", logical)?;
    let DataType::Union(fields, UnionMode::Dense) = field.data_type() else {
        return build_in(&from_field(&field)?, values, check_precision, credit, memory);
    };
    build_dense_union(fields, values, check_precision, credit, memory)
}

fn build_dense_union(
    fields: &arrow_schema::UnionFields, values: &[impl Borrow<Value>], check_precision: bool,
    credit: &Credit, memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let legs = fields.iter().map(|(_, field)| from_field(field)).collect::<Result<Vec<_>>>()?;
    let ids = fields.iter().map(|(id, _)| id).collect::<Vec<_>>();
    let admissions = legs.iter().map(Admission::new).collect::<Vec<_>>();
    let mut children: Vec<Vec<&Value>> = legs.iter().map(|_| Vec::new()).collect();
    let mut places = crate::UnionPlaces::new(legs.len());
    let mut union_builder = FundedUnionBuilder::dense(credit, fields.clone());
    for value in values.iter().map(Borrow::borrow) {
        let leg = funded_union_leg(value, &admissions)?;
        let offset = places.place(leg).ok_or_else(|| {
            Anomaly::from_code(crate::errors::UNION_OFFSET_OVERFLOW, "Union child exceeds i32 offsets")
        })?;
        let (Some(&id), Some(child)) = (ids.get(leg), children.get_mut(leg)) else {
            return Err(Anomaly::from_code(crate::errors::UNION_VALUE, "Value has no matching union leg"));
        };
        union_builder.append_dense(id, offset)?;
        child.push(value);
    }
    let child_cols = legs
        .iter()
        .zip(children)
        .map(|(leg, vals)| build_in(leg, &vals, check_precision, credit, memory))
        .collect::<Result<Vec<_>>>()?;
    union_builder.finish(child_cols)
}

fn funded_union_leg(value: &Value, admissions: &[Admission<'_>]) -> Result<usize> {
    crate::union_legs::writing_leg(matches!(value, Value::Undefined), admissions.len(), |at| {
        admissions.get(at).is_some_and(|leg| leg.accepts(value))
    }).ok_or_else(|| Anomaly::from_code(crate::errors::UNION_VALUE, "Value has no matching union leg"))
}

fn build_runs(
    logical: &LogicalType,
    width: RunEndWidth,
    value_type: &LogicalType,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let mut distinct = Vec::new();
    let mut runs = crate::RunEnds::new();
    let mut previous: Option<&Value> = None;
    for value in values.iter().map(Borrow::borrow) {
        if runs.row(previous.is_some_and(|previous| previous.is_same(value))) { distinct.push(value); }
        previous = Some(value);
    }
    let ends = runs.ends();
    let child = build_in(value_type, &distinct, check_precision, credit, memory)?;
    pack_funded_runs(to_field("", logical)?.data_type(), width, &ends, child, credit)
}

/// Encodes consecutive run ends with funded buffers under `data_type`.
pub fn pack_funded_runs(
    data_type: &DataType,
    width: RunEndWidth,
    ends: &[usize],
    values: FundedColumn,
    credit: &Credit,
) -> Result<FundedColumn> {
    let run_ends = build_run_ends(width, ends, credit)?;
    FundedColumn::from_run_end(data_type.clone(), run_ends, values)
}

pub(crate) fn build_run_ends(width: RunEndWidth, ends: &[usize], credit: &Credit) -> Result<FundedColumn> {
    match width {
        RunEndWidth::I16 => write_run_ends(FundedInt16Builder::with_capacity(credit, ends.len())?, ends, run_end16),
        RunEndWidth::I32 => write_run_ends(FundedInt32Builder::with_capacity(credit, ends.len())?, ends, run_end32),
        RunEndWidth::I64 => write_run_ends(FundedInt64Builder::with_capacity(credit, ends.len())?, ends, run_end64),
    }
}

fn write_run_ends<T: ArrowPrimitiveType>(
    mut builder: FundedPrimitiveBuilder<T>, ends: &[usize], convert: impl Fn(usize) -> Option<T::Native>,
) -> Result<FundedColumn>
where
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    for &end in ends {
        builder.append_value(convert(end).ok_or_else(run_overflow)?)?;
    }
    builder.finish()
}

#[test]
fn byte_extent_distinguishes_empty_from_null_and_keeps_validity() {
    assert_eq!(step::byte_extent(4, false, Some(0)), Some((4, false)));
    assert_eq!(step::byte_extent(4, false, None), Some((4, true)));
    assert_eq!(step::byte_extent(4, true, Some(3)), Some((7, true)));
    assert_eq!(step::byte_extent(i32::MAX as usize, false, Some(1)), None);
}
