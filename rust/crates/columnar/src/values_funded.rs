use std::{
    borrow::{Borrow, Cow},
    sync::Arc,
};

use arrow_array::{
    Array, ArrayRef, Float32Array, Float64Array, make_array,
    types::{Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, DecimalType},
};
use arrow_buffer::{
    IntervalDayTime, IntervalMonthDayNano, NullBuffer, OffsetBuffer, i256,
};
use arrow_schema::{DataType, Field, TimeUnit as ArrowTimeUnit, UnionMode};
use rtdb_budget::{
    credit::{Credit, try_funded_vec_with_capacity, try_push},
    memory::MemoryBudget,
};
use rtdb_value::{
    calendar::{CalendarDate, DateUnit},
    calendar_value::CalendarValue,
    error::{Anomaly, Result},
    list_value::{ListValue, ListView},
    logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit},
    ordered::StructFields,
    value::Value,
};

use crate::{
    FundedAllocation, FundedBinaryBuilder, FundedBitmapBuilder, FundedBooleanBuilder,
    FundedBufferBuilder, FundedColumn, FundedColumnBuilder, FundedDate32Builder,
    FundedDate64Builder, FundedDecimal32Builder, FundedDecimal64Builder, FundedDecimal128Builder,
    FundedDecimal256Builder, FundedDurationMicrosecondBuilder, FundedDurationMillisecondBuilder,
    FundedDurationNanosecondBuilder, FundedDurationSecondBuilder, FundedFixedSizeBinaryBuilder,
    FundedFloat16Builder, FundedFloat32Builder, FundedFloat64Builder, FundedInt8Builder,
    FundedInt16Builder, FundedInt32Builder, FundedInt64Builder, FundedIntervalDayTimeBuilder,
    FundedIntervalMonthDayNanoBuilder, FundedIntervalYearMonthBuilder, FundedNullBuilder,
    FundedPrimitiveBuilder, FundedStringBuilder, FundedTime32MillisecondBuilder,
    FundedTime32SecondBuilder, FundedTime64MicrosecondBuilder, FundedTime64NanosecondBuilder,
    FundedTimestampMicrosecondBuilder, FundedTimestampMillisecondBuilder,
    FundedTimestampNanosecondBuilder, FundedTimestampSecondBuilder, FundedUInt8Builder,
    FundedUInt16Builder, FundedUInt32Builder, FundedUInt64Builder, FundedUnionBuilder, from_field,
    struct_field_cell, to_field,
    values::{Admission, decimal_width, layout_error, run_overflow, same_representation},
};

/// Builds a funded Arrow column with exact logical value types, allocating every buffer on `memory`.
/// Undefined cells are accepted only for bottom-typed fields.
pub fn build_funded_column(
    logical: &LogicalType,
    values: &[Value],
    memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    build_funded_slice(logical, values, true, memory)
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
    let overflow = || {
        Anomaly::from_code(crate::errors::RTDB_COLUMN_SIZE, "Evaluated column exceeds addressable memory")
    };
    let credit = Credit::new(memory);
    let mut columns = try_funded_vec_with_capacity(rows.div_ceil(CELLS), credit.allocator())?;
    for start in (0..rows).step_by(CELLS) {
        let end = start.saturating_add(CELLS).min(rows);
        let bytes = (start..end).try_fold((end - start) * std::mem::size_of::<Value>(), |bytes, row| {
            bytes.checked_add(bound(row)?).ok_or_else(overflow)
        })?;
        let _cells = memory.reserve(bytes)?;
        let values = (start..end).map(&mut read).collect::<Result<Vec<_>>>()?;
        let col = copy_funded_column(ty, &values, memory)?;
        try_push(&mut columns, col)?;
    }
    if columns.len() > 1 {
        let refs = columns.iter().collect::<Vec<_>>();
        return crate::kernel::concat(&refs, memory);
    }
    match columns.pop() {
        Some(column) => Ok(column),
        None => copy_funded_column(ty, &[], memory),
    }
}

fn funded_validity(
    values: &[impl Borrow<Value>],
    credit: &Credit,
) -> Result<Option<(NullBuffer, Option<Arc<FundedAllocation>>)>> {
    let mut builder = FundedBitmapBuilder::with_capacity(credit, values.len())?;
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
        LogicalType::RunEndEncoded { width, value } => {
            build_runs(logical, *width, value, values, check_precision, credit, memory)
        }
        LogicalType::Scalar(scalar) => build_scalar(scalar, values, check_precision, credit),
        LogicalType::Struct(children) => {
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
        LogicalType::List { kind, element } => {
            build_list(logical, kind, element, values, check_precision, credit, memory)
        }
        LogicalType::Union(_) => build_union(logical, values, check_precision, credit, memory),
    }
}

macro_rules! funded_primitive {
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
        Bool => {
            let mut builder = FundedBooleanBuilder::with_capacity(credit, values.len())?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Bool(v) => builder.append_value(*v)?,
                    _ => builder.append_null()?,
                }
            }
            builder.finish()
        }
        I8 => funded_primitive!(credit, values, FundedInt8Builder, Value::I8(v) => *v),
        I16 => funded_primitive!(credit, values, FundedInt16Builder, Value::I16(v) => *v),
        I32 => funded_primitive!(credit, values, FundedInt32Builder, Value::I32(v) => *v),
        I64 => funded_primitive!(credit, values, FundedInt64Builder, Value::I64(v) => *v),
        U8 => funded_primitive!(credit, values, FundedUInt8Builder, Value::U8(v) => *v),
        U16 => funded_primitive!(credit, values, FundedUInt16Builder, Value::U16(v) => *v),
        U32 => funded_primitive!(credit, values, FundedUInt32Builder, Value::U32(v) => *v),
        U64 => funded_primitive!(credit, values, FundedUInt64Builder, Value::U64(v) => *v),
        F16 => funded_primitive!(credit, values, FundedFloat16Builder, Value::F16(v) => half::f16::from_bits(*v)),
        F32 => funded_primitive!(credit, values, FundedFloat32Builder, Value::F32(v) => *v),
        F64 => funded_primitive!(credit, values, FundedFloat64Builder, Value::F64(v) => *v),
        DateDay => {
            let mut builder = FundedDate32Builder::with_capacity(credit, values.len())?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::DateDay(v) => builder.append_value(*v)?,
                    Value::Date(v) => match CalendarDate::new(v.date(), DateUnit::Day).object_value()? {
                        Value::DateDay(days) => builder.append_value(days)?,
                        _ => return Err(layout_error()),
                    },
                    _ => builder.append_null()?,
                }
            }
            builder.finish()
        }
        DateMilli => {
            let mut builder = FundedDate64Builder::with_capacity(credit, values.len())?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::DateMilli(v) => builder.append_value(*v)?,
                    Value::Date(v) => match CalendarDate::new(v.date(), DateUnit::Millisecond).object_value()? {
                        Value::DateMilli(millis) => builder.append_value(millis)?,
                        _ => return Err(layout_error()),
                    },
                    _ => builder.append_null()?,
                }
            }
            builder.finish()
        }
        Oid => funded_primitive!(credit, values, FundedInt32Builder, Value::Oid(v) => *v),
        RegClass => funded_primitive!(credit, values, FundedInt32Builder, Value::RegClass(v) => *v),
        RegProc => funded_primitive!(credit, values, FundedInt32Builder, Value::RegProc(v) => *v),
        Utf8 | Uri | Keyword => {
            if *scalar == Uri {
                for value in values.iter().map(Borrow::borrow) {
                    if let Value::Uri(text) = value {
                        rtdb_value::uri::UriParts::parse(text)?;
                    }
                }
            }
            let data_cap = values
                .iter()
                .map(Borrow::borrow)
                .map(|value| match value {
                    Value::Utf8(s) | Value::Uri(s) => s.len(),
                    Value::Keyword(s) => s.as_str().len(),
                    _ => 0,
                })
                .sum();
            let mut builder = FundedStringBuilder::with_capacity(credit, values.len(), data_cap)?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Utf8(v) | Value::Uri(v) => builder.append_value(v.as_str())?,
                    Value::Keyword(v) => builder.append_value(v.as_str())?,
                    _ => builder.append_null()?,
                }
            }
            builder.finish()
        }
        Binary => {
            let data_cap = values
                .iter()
                .map(Borrow::borrow)
                .map(|value| match value {
                    Value::Binary(bytes) => bytes.len(),
                    _ => 0,
                })
                .sum();
            let mut builder = FundedBinaryBuilder::with_capacity(credit, values.len(), data_cap)?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Binary(v) => builder.append_value(v.as_slice())?,
                    _ => builder.append_null()?,
                }
            }
            builder.finish()
        }
        FixedSizeBinary(width) => build_fixed_binary(*width, values, credit),
        Uuid => build_fixed_binary(16, values, credit),
        Decimal { precision, scale, bit_width } => {
            build_decimal(*precision, *scale, *bit_width, values, check_precision, credit)
        }
        Time { unit, bit_width } => {
            if *bit_width == 32 {
                let overflow = || {
                    Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Time exceeds i32 representation")
                };
                match unit {
                    TimeUnit::Second => {
                        let mut builder = FundedTime32SecondBuilder::with_capacity(credit, values.len())?;
                        for value in values.iter().map(Borrow::borrow) {
                            match value {
                                Value::Time { value, .. } => {
                                    builder.append_value(i32::try_from(*value).map_err(|_| overflow())?)?;
                                }
                                _ => builder.append_null()?,
                            }
                        }
                        builder.finish()
                    }
                    TimeUnit::Millisecond => {
                        let mut builder = FundedTime32MillisecondBuilder::with_capacity(credit, values.len())?;
                        for value in values.iter().map(Borrow::borrow) {
                            match value {
                                Value::Time { value, .. } => {
                                    builder.append_value(i32::try_from(*value).map_err(|_| overflow())?)?;
                                }
                                _ => builder.append_null()?,
                            }
                        }
                        builder.finish()
                    }
                    _ => Err(layout_error()),
                }
            } else {
                match unit {
                    TimeUnit::Microsecond => funded_primitive!(
                        credit,
                        values,
                        FundedTime64MicrosecondBuilder,
                        Value::Time { value, .. } => *value
                    ),
                    TimeUnit::Nanosecond => funded_primitive!(
                        credit,
                        values,
                        FundedTime64NanosecondBuilder,
                        Value::Time { value, .. } => *value
                    ),
                    _ => Err(layout_error()),
                }
            }
        }
        Timestamp { unit, timezone } => {
            let tz: Option<Arc<str>> = timezone.as_deref().map(Arc::from);
            match unit {
                TimeUnit::Second => {
                    let mut builder = FundedTimestampSecondBuilder::with_capacity(credit, values.len())?
                        .with_data_type(DataType::Timestamp(ArrowTimeUnit::Second, tz));
                    for value in values.iter().map(Borrow::borrow) {
                        match value {
                            Value::Timestamp { value, .. } => builder.append_value(*value)?,
                            _ => builder.append_null()?,
                        }
                    }
                    builder.finish()
                }
                TimeUnit::Millisecond => {
                    let mut builder = FundedTimestampMillisecondBuilder::with_capacity(credit, values.len())?
                        .with_data_type(DataType::Timestamp(ArrowTimeUnit::Millisecond, tz));
                    for value in values.iter().map(Borrow::borrow) {
                        match value {
                            Value::Timestamp { value, .. } => builder.append_value(*value)?,
                            _ => builder.append_null()?,
                        }
                    }
                    builder.finish()
                }
                TimeUnit::Microsecond => {
                    let mut builder = FundedTimestampMicrosecondBuilder::with_capacity(credit, values.len())?
                        .with_data_type(DataType::Timestamp(ArrowTimeUnit::Microsecond, tz));
                    for value in values.iter().map(Borrow::borrow) {
                        match value {
                            Value::Timestamp { value, .. } => builder.append_value(*value)?,
                            _ => builder.append_null()?,
                        }
                    }
                    builder.finish()
                }
                TimeUnit::Nanosecond => {
                    let mut builder = FundedTimestampNanosecondBuilder::with_capacity(credit, values.len())?
                        .with_data_type(DataType::Timestamp(ArrowTimeUnit::Nanosecond, tz));
                    for value in values.iter().map(Borrow::borrow) {
                        match value {
                            Value::Timestamp { value, .. } => builder.append_value(*value)?,
                            _ => builder.append_null()?,
                        }
                    }
                    builder.finish()
                }
            }
        }
        Duration(unit) => match unit {
            TimeUnit::Second => funded_primitive!(
                credit,
                values,
                FundedDurationSecondBuilder,
                Value::Duration { value, .. } => *value
            ),
            TimeUnit::Millisecond => funded_primitive!(
                credit,
                values,
                FundedDurationMillisecondBuilder,
                Value::Duration { value, .. } => *value
            ),
            TimeUnit::Microsecond => funded_primitive!(
                credit,
                values,
                FundedDurationMicrosecondBuilder,
                Value::Duration { value, .. } => *value
            ),
            TimeUnit::Nanosecond => funded_primitive!(
                credit,
                values,
                FundedDurationNanosecondBuilder,
                Value::Duration { value, .. } => *value
            ),
        },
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
    }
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
        rtdb_value::decimal_arrow::decimal_storage_precision(precision),
        rtdb_value::decimal_arrow::decimal_storage_scale(scale),
    );
    let (array, owners) = builder.with_data_type(data_type).finish_primitive()?;
    if check_precision
        && let Some(bound) = crate::decimal::precision_bound(precision)
        && array
            .iter()
            .flatten()
            .any(|value| !crate::decimal::fits_precision(coefficient(value), Some(bound)))
    {
        return Err(crate::decimal::precision_error());
    }
    Ok(FundedColumn::from_parts(Arc::new(array), owners))
}

fn build_decimal(
    precision: i32,
    scale: i32,
    bit_width: u16,
    values: &[impl Borrow<Value>],
    check_precision: bool,
    credit: &Credit,
) -> Result<FundedColumn> {
    match bit_width {
        32 => {
            let mut builder = FundedDecimal32Builder::with_capacity(credit, values.len())?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Decimal(value) => {
                        let bytes: [u8; 4] = value.unscaled.as_slice().try_into().map_err(|_| decimal_width())?;
                        builder.append_value(i32::from_be_bytes(bytes))?;
                    }
                    _ => builder.append_null()?,
                }
            }
            finish_funded_decimal::<Decimal32Type>(builder, precision, scale, check_precision, i256::from)
        }
        64 => {
            let mut builder = FundedDecimal64Builder::with_capacity(credit, values.len())?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Decimal(value) => {
                        let bytes: [u8; 8] = value.unscaled.as_slice().try_into().map_err(|_| decimal_width())?;
                        builder.append_value(i64::from_be_bytes(bytes))?;
                    }
                    _ => builder.append_null()?,
                }
            }
            finish_funded_decimal::<Decimal64Type>(builder, precision, scale, check_precision, i256::from)
        }
        128 => {
            let mut builder = FundedDecimal128Builder::with_capacity(credit, values.len())?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Decimal(value) => {
                        let bytes: [u8; 16] = value.unscaled.as_slice().try_into().map_err(|_| decimal_width())?;
                        builder.append_value(i128::from_be_bytes(bytes))?;
                    }
                    _ => builder.append_null()?,
                }
            }
            finish_funded_decimal::<Decimal128Type>(builder, precision, scale, check_precision, i256::from_i128)
        }
        256 => {
            let mut builder = FundedDecimal256Builder::with_capacity(credit, values.len())?;
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Decimal(value) => {
                        let bytes: [u8; 32] = value.unscaled.as_slice().try_into().map_err(|_| decimal_width())?;
                        builder.append_value(i256::from_be_bytes(bytes))?;
                    }
                    _ => builder.append_null()?,
                }
            }
            finish_funded_decimal::<Decimal256Type>(
                builder,
                precision,
                scale,
                check_precision,
                std::convert::identity,
            )
        }
        _ => Err(decimal_width()),
    }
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
    let packed_schema = match (kind, field.data_type()) {
        (ListKind::FixedSizeList(_), DataType::FixedSizeList(item, width)) => Some((item, Some(*width))),
        (ListKind::List, DataType::List(item)) => Some((item, None)),
        _ => None,
    };
    if let Some((item, width)) = packed_schema {
        if item.metadata().is_empty()
            && let Some(column) = build_funded_float_lists(item, width, values, credit)?
        {
            return Ok(column);
        }
        let packed = values.iter().map(Borrow::borrow).any(|value| match value.list_view() {
            Some(ListView::Scalars(_)) => true,
            Some(ListView::Numeric(_) | ListView::Union(_) | ListView::F32(_) | ListView::F64(_)) =>
                ListValue::supports_numeric_arrow(item),
            _ => false,
        });
        if packed
            && let Some(column) = build_packed_lists(item, width, values, check_precision, credit, memory)?
        {
            return Ok(column);
        }
    }
    let fixed = match kind {
        ListKind::FixedSizeList(size) => Some(*size as usize),
        ListKind::TimestampTzRange => Some(2),
        _ => None,
    };
    let total_children = values.iter().map(Borrow::borrow).try_fold(0usize, |total, value| {
        let add = match value {
            Value::Set(children) => children.len(),
            Value::List(children) | Value::FixedSizeList(children) => children.len(),
            Value::TimestampTzRange { .. } => 2,
            Value::Map { entries, .. } => entries.len(),
            _ => fixed.unwrap_or(0),
        };
        total.checked_add(add).ok_or_else(layout_error)
    })?;
    let mut flat = try_funded_vec_with_capacity(total_children, credit.allocator())?;
    let mut offsets = FundedBufferBuilder::<i32>::with_capacity(credit, values.len().saturating_add(1))?;
    offsets.append(0)?;
    for value in values.iter().map(Borrow::borrow) {
        match value {
            Value::Set(children) => {
                for child in children {
                    try_push(&mut flat, Cow::Borrowed(child))?;
                }
            }
            Value::List(children) | Value::FixedSizeList(children) => {
                for child in children.iter() {
                    try_push(&mut flat, child)?;
                }
            }
            Value::TimestampTzRange { lower, upper } => {
                try_push(&mut flat, Cow::Owned(Value::Timestamp {
                    value: *lower,
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".to_owned()),
                }))?;
                try_push(&mut flat, Cow::Owned(Value::Timestamp {
                    value: *upper,
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".to_owned()),
                }))?;
            }
            Value::Map { entries, .. } => {
                for (key, value) in entries {
                    if matches!(key, Value::Null | Value::Undefined) {
                        return Err(Anomaly::from_code(crate::errors::NULL_MAP_KEY, "Arrow map keys cannot be null"));
                    }
                    try_push(&mut flat, Cow::Owned(Value::Struct(StructFields::from([
                        ("key".to_owned(), key.clone()),
                        ("value".to_owned(), value.clone()),
                    ]))))?;
                }
            }
            _ => {
                if let Some(size) = fixed {
                    for _ in 0..size {
                        try_push(&mut flat, Cow::Borrowed(&Value::Undefined))?;
                    }
                }
            }
        }
        let next_offset = i32::try_from(flat.len()).map_err(|_| {
            Anomaly::from_code(crate::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets")
        })?;
        offsets.append(next_offset)?;
    }
    let child = build_in(element, &flat, check_precision, credit, memory)?;
    let nulls = funded_validity(values, credit)?;
    finish_list(field.data_type(), offsets, child, nulls, values.len())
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
    if width.is_some_and(|width| width <= 0) { return Ok(None); }
    // Fall back to the cell writer for mixtures of packed and populated row lists.
    if values.iter().map(Borrow::borrow).any(|value| match value.list_view() {
        Some(ListView::Values(cells)) => !cells.is_empty(),
        Some(ListView::TimeBins(_)) => true,
        _ => false,
    }) {
        return Ok(None);
    }

    let overflow = || Anomaly::from_code(crate::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets");
    let mut children = try_funded_vec_with_capacity::<ArrayRef>(values.len(), credit.allocator())?;
    let mut scratch = try_funded_vec_with_capacity(values.len(), credit.allocator())?;
    let mut padding = None;
    let mut offsets = FundedBufferBuilder::<i32>::with_capacity(
        credit, if width.is_none() { values.len().saturating_add(1) } else { 0 },
    )?;
    if width.is_none() { offsets.append(0)?; }
    let mut length = 0usize;
    for value in values.iter().map(Borrow::borrow) {
        let child = match value {
            Value::Null | Value::Undefined => {
                if let Some(width) = width {
                    if padding.is_none() {
                        let bound = crate::estimate_null_copy_cell_bytes(item)?
                            .checked_mul(width as usize).and_then(|bytes| bytes.checked_add(4096))
                            .ok_or_else(overflow)?;
                        try_push(&mut scratch, memory.reserve(bound)?)?;
                        padding = Some(arrow_array::new_null_array(item.data_type(), width as usize));
                    }
                    padding.clone()
                } else { None }
            }
            Value::List(list) | Value::FixedSizeList(list) => {
                if width.is_some_and(|width| list.len() != width as usize) { return Ok(None); }
                if list.is_empty() {
                    None
                } else {
                    let Some((source, array)) = list.packed_column() else { return Ok(None); };
                    let array = if source.data_type() == item.data_type() && source.metadata() == item.metadata()
                        && !matches!(item.data_type(), DataType::Union(..) | DataType::RunEndEncoded(..))
                    {
                        array
                    } else {
                        let bound = crate::arrow_relayout_bound(array.as_ref(), &source, item)?;
                        try_push(&mut scratch, memory.reserve(bound)?)?;
                        let Ok((_, aligned)) = crate::relayout_arrow_column(array, &source, item) else { return Ok(None); };
                        if aligned.data_type() != item.data_type() { return Ok(None); }
                        aligned
                    };
                    if check_precision { crate::validate_projected_decimals(item, array.as_ref())?; }
                    Some(array)
                }
            }
            _ => return Ok(None),
        };
        if let Some(child) = child {
            length = length.checked_add(child.len()).ok_or_else(overflow)?;
            try_push(&mut children, child)?;
        }
        if width.is_none() {
            offsets.append(i32::try_from(length).map_err(|_| overflow())?)?;
        }
    }
    let child = match children.as_slice() {
        [] => return Ok(None),
        [array] => FundedColumn::admit_raw(Arc::clone(array), memory)?,
        arrays => {
            let refs = arrays.iter().map(|array| array.as_ref()).collect::<Vec<_>>();
            let bound = crate::kernel::concat_arrays_bound(&refs)?;
            let mut picks = try_funded_vec_with_capacity(length, credit.allocator())?;
            for (source, array) in arrays.iter().enumerate() {
                for row in 0..array.len() { try_push(&mut picks, (source, row))?; }
            }
            crate::kernel::run_bounded_array(&[], bound, memory, || crate::copy_selected_cells(&refs, &picks))?
        }
    };
    let layout = match width {
        Some(width) => DataType::FixedSizeList(Arc::clone(item), width),
        None => DataType::List(Arc::clone(item)),
    };
    let nulls = funded_validity(values, credit)?;
    finish_list(&layout, offsets, child, nulls, values.len()).map(Some)
}

fn build_funded_float_lists(
    item: &Arc<Field>,
    width: Option<i32>,
    values: &[impl Borrow<Value>],
    credit: &Credit,
) -> Result<Option<FundedColumn>> {
    if width.is_some_and(|width| width <= 0) {
        return Ok(None);
    }
    if !matches!(item.data_type(), DataType::Float32 | DataType::Float64) {
        return Ok(None);
    }
    let total = values.iter().map(Borrow::borrow).try_fold(0usize, |length, value| {
        let add = match value {
            Value::List(list) | Value::FixedSizeList(list) => list.len(),
            _ => width.unwrap_or(0) as usize,
        };
        length.checked_add(add).ok_or_else(layout_error)
    })?;
    macro_rules! build_float {
        ($builder_ty:ty, $array_ty:ty) => {{
            let mut builder = <$builder_ty>::with_capacity(credit, total)?;
            let mut offsets = FundedBufferBuilder::<i32>::with_capacity(
                credit,
                if width.is_none() { values.len().saturating_add(1) } else { 0 },
            )?;
            if width.is_none() {
                offsets.append(0)?;
            }
            for value in values.iter().map(Borrow::borrow) {
                match value {
                    Value::Null | Value::Undefined => builder.append_nulls(width.unwrap_or(0) as usize)?,
                    Value::List(list) | Value::FixedSizeList(list) => {
                        let Some(array) = list.array().and_then(|array| array.as_any().downcast_ref::<$array_ty>()) else {
                            return Ok(None);
                        };
                        if width.is_some_and(|width| array.len() != width as usize) {
                            return Ok(None);
                        }
                        if array.null_count() == 0 {
                            builder.append_slice(array.values().as_ref())?;
                        } else {
                            for cell in array.iter() {
                                builder.append_option(cell)?;
                            }
                        }
                    }
                    _ => return Ok(None),
                }
                if width.is_none() {
                    let next = i32::try_from(builder.len()).map_err(|_| {
                        Anomaly::from_code(crate::errors::LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets")
                    })?;
                    offsets.append(next)?;
                }
            }
            let child = builder.finish()?;
            let nulls = funded_validity(values, credit)?;
            let layout = match width {
                Some(width) => DataType::FixedSizeList(Arc::clone(item), width),
                None => DataType::List(Arc::clone(item)),
            };
            finish_list(&layout, offsets, child, nulls, values.len()).map(Some)
        }};
    }
    match item.data_type() {
        DataType::Float32 => build_float!(FundedFloat32Builder, Float32Array),
        DataType::Float64 => build_float!(FundedFloat64Builder, Float64Array),
        _ => Ok(None),
    }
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
    let legs = fields.iter().map(|(_, field)| from_field(field)).collect::<Result<Vec<_>>>()?;
    let ids = fields.iter().map(|(id, _)| id).collect::<Vec<_>>();
    let admissions = legs.iter().map(Admission::new).collect::<Vec<_>>();
    let mut children: Vec<Vec<&Value>> = legs.iter().map(|_| Vec::new()).collect();
    let mut places = crate::UnionPlaces::new(legs.len());
    let mut union_builder = FundedUnionBuilder::dense(credit, fields.clone());
    for value in values.iter().map(Borrow::borrow) {
        let leg = if matches!(value, Value::Undefined) {
            0
        } else {
            admissions.iter().position(|leg| leg.accepts(value)).ok_or_else(|| {
                Anomaly::from_code(crate::errors::UNION_VALUE, "Value has no matching union leg")
            })?
        };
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
        if runs.row(previous.is_some_and(|previous| same_representation(previous, value))) { distinct.push(value); }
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
        RunEndWidth::I16 => {
            let mut builder = FundedInt16Builder::with_capacity(credit, ends.len())?;
            for &end in ends {
                builder.append_value(i16::try_from(end).map_err(|_| run_overflow())?)?;
            }
            builder.finish()
        }
        RunEndWidth::I32 => {
            let mut builder = FundedInt32Builder::with_capacity(credit, ends.len())?;
            for &end in ends {
                builder.append_value(i32::try_from(end).map_err(|_| run_overflow())?)?;
            }
            builder.finish()
        }
        RunEndWidth::I64 => {
            let mut builder = FundedInt64Builder::with_capacity(credit, ends.len())?;
            for &end in ends {
                builder.append_value(i64::try_from(end).map_err(|_| run_overflow())?)?;
            }
            builder.finish()
        }
    }
}
