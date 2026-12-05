//! Arrow input and output layouts for column-backed aggregate reductions.

use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, cast::AsArray, types::*};
use arrow_schema::{DataType, Field as ArrowField, TimeUnit as ArrowTimeUnit};
use rtdb_columnar::ArrowCell;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::AggregateFunction;
use rtdb_query_columnar::{Column, ColumnBatch};
use rtdb_value::{error::{Anomaly, Result}, calendar_value::CalendarValue, logical::{LogicalType, ScalarType, TimeUnit}, value::Value};

use crate::reduction::{NumericCell, ScalarAccumulator, ScalarState, sum_state, without_nullability};

fn invalid(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

pub fn fixed_scalar_results(
    states: &[ScalarAccumulator], function: &AggregateFunction, field: &rtdb_plan::Field, memory: &Arc<MemoryBudget>,
    check_cancelled_at: &impl Fn(usize) -> Result<()>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    use AggregateFunction as A;
    use ScalarType as S;
    use rtdb_value::logical::TimeUnit;
    use arrow_array::builder::BooleanBuilder;

    let LogicalType::Scalar(scalar) = without_nullability(&field.data_type) else { return Ok(None); };
    let state_error = || invalid("aggregate-state", "Aggregate result state does not match its output vector");
    macro_rules! primitive {
        ($ty:ty, $read:expr) => {
            primitive_results::<$ty>(states, field, memory, check_cancelled_at, $read).map(Some)
        };
    }
    macro_rules! retained {
        ($state:expr, $pat:pat => $value:expr) => {
            match &$state.accumulator {
                ScalarState::Empty => Ok(None),
                state => match state.retained() {
                    Some($pat) => Ok(Some($value)),
                    _ => Err(state_error()),
                },
            }
        };
    }
    macro_rules! numeric {
        ($ty:ty, $variant:ident) => {
            primitive!($ty, |state| match &state.accumulator {
                ScalarState::$variant(value) => Ok(Some(*value)),
                _ => retained!(state, Value::$variant(value) => *value),
            })
        };
    }
    // A winning timestamp has already been cast to the output type by the reducer.
    let timestamp = |state: &ScalarAccumulator| match &state.accumulator {
        ScalarState::TemporalExtremum(value) => Ok(Some(*value)),
        _ => retained!(state, Value::Timestamp { value, .. } => *value),
    };
    let time = |state: &ScalarAccumulator| match &state.accumulator {
        ScalarState::Empty => Ok(None),
        ScalarState::TemporalExtremum(value) => Ok(Some(*value)),
        _ => Err(state_error()),
    };
    let time32 = |state: &ScalarAccumulator| time(state)?.map(|value| {
        i32::try_from(value).map_err(|_| rtdb_value::error::Anomaly::incorrect("rtdb/time-overflow", "Time exceeds i32 representation")
            .with_kind(rtdb_value::error::AnomalyKind::NumericValueOutOfRange))
    }).transpose();
    let duration = |state: &ScalarAccumulator| match (&state.accumulator, function) {
        (_, A::Average) if state.count == 0 => Ok(None),
        (ScalarState::Duration(value, _), A::Average) => Ok(Some(value.wrapping_div(state.count))),
        (ScalarState::Duration(value, _), _) => Ok(Some(*value)),
        (ScalarState::TemporalExtremum(value), A::Min | A::Max) => Ok(Some(*value)),
        _ => retained!(state, Value::Duration { value, .. } => *value),
    };
    match (function, scalar) {
        (A::Sum | A::Min | A::Max, S::I32) => numeric!(Int32Type, I32),
        (A::Sum | A::Min | A::Max, S::I64) => numeric!(Int64Type, I64),
        (A::Sum | A::Min | A::Max, S::F32) => numeric!(Float32Type, F32),
        (A::Min | A::Max, S::F64) => numeric!(Float64Type, F64),
        (A::Sum, S::F64) => primitive!(Float64Type, |state| match state.accumulator {
            ScalarState::F64(sum) => Ok(Some(sum)),
            ScalarState::Empty => Ok(None),
            _ => Err(invalid("aggregate-input", "Expected a floating-point aggregate state")),
        }),
        (A::Average, S::F64) => primitive!(Float64Type, |state| Ok(state.average_double())),
        (A::VariancePopulation | A::VarianceSample | A::StddevPopulation | A::StddevSample, S::F64) =>
            primitive!(Float64Type, |state| Ok(state.variance_double(function))),
        (A::Min | A::Max, S::I8) => numeric!(Int8Type, I8),
        (A::Min | A::Max, S::I16) => numeric!(Int16Type, I16),
        (A::Min | A::Max, S::Time { unit: TimeUnit::Second, bit_width: 32 }) => primitive!(Time32SecondType, time32),
        (A::Min | A::Max, S::Time { unit: TimeUnit::Millisecond, bit_width: 32 }) => primitive!(Time32MillisecondType, time32),
        (A::Min | A::Max, S::Time { unit: TimeUnit::Microsecond, bit_width: 64 }) => primitive!(Time64MicrosecondType, time),
        (A::Min | A::Max, S::Time { unit: TimeUnit::Nanosecond, bit_width: 64 }) => primitive!(Time64NanosecondType, time),
        (A::Min | A::Max, S::DateDay) => primitive!(Date32Type, |state| {
            date_result(state, rtdb_value::calendar::DateUnit::Day)?.map(i32::try_from).transpose().map_err(|_| state_error())
        }),
        (A::Min | A::Max, S::DateMilli) => primitive!(Date64Type, |state| date_result(state, rtdb_value::calendar::DateUnit::Millisecond)),
        (A::Min | A::Max, S::Timestamp { unit, .. }) => match unit {
            TimeUnit::Second => primitive!(TimestampSecondType, timestamp),
            TimeUnit::Millisecond => primitive!(TimestampMillisecondType, timestamp),
            TimeUnit::Microsecond => primitive!(TimestampMicrosecondType, timestamp),
            TimeUnit::Nanosecond => primitive!(TimestampNanosecondType, timestamp),
        },
        (A::Sum | A::Average | A::Min | A::Max, S::Duration(unit)) => match unit {
            TimeUnit::Second => primitive!(DurationSecondType, duration),
            TimeUnit::Millisecond => primitive!(DurationMillisecondType, duration),
            TimeUnit::Microsecond => primitive!(DurationMicrosecondType, duration),
            TimeUnit::Nanosecond => primitive!(DurationNanosecondType, duration),
        },
        (A::Min | A::Max, S::Decimal { bit_width: 128, .. })
            if states.iter().any(|state| matches!(state.accumulator, ScalarState::Retained(_))) => Ok(None),
        (A::Sum | A::Min | A::Max, S::Decimal { bit_width: 128, .. }) => primitive!(Decimal128Type, |state| {
            Ok(match &state.accumulator {
                ScalarState::Empty => None,
                ScalarState::Decimal128(bytes) => Some(i128::from_ne_bytes(*bytes)),
                state => {
                    let Some(Value::Decimal(value)) = state.retained() else { return Err(sum_state()); };
                    Some(i128::from_be_bytes(value.unscaled.as_slice().try_into().map_err(|_| sum_state())?))
                }
            })
        }),
        (A::Every | A::Any, S::Bool) => {
            let len = states.len();
            let (column, charge) = build_fixed_results(&field.name, &field.data_type, memory, len, len.div_ceil(8), |_| {
                let mut builder = BooleanBuilder::with_capacity(len);
                for (row, state) in states.iter().enumerate() {
                    check_cancelled_at(row)?;
                    let value = match state.accumulator {
                        ScalarState::Boolean(value) => Some(value),
                        _ => retained!(state, Value::Bool(value) => *value)?,
                    };
                    builder.append_option(value);
                }
                Ok(Arc::new(builder.finish()))
            })?;
            Ok(Some((column, charge)))
        }
        _ => Ok(None),
    }
}

fn date_result(state: &ScalarAccumulator, unit: rtdb_value::calendar::DateUnit) -> Result<Option<i64>> {
    match &state.accumulator {
        ScalarState::Empty => Ok(None),
        ScalarState::TemporalExtremum(value) => Ok(Some(*value)),
        state => {
            if let Some(Value::Date(value)) = state.retained() {
                match rtdb_value::calendar::CalendarDate::new(value.date(), unit).object_value()? {
                    Value::DateDay(days) => return Ok(Some(i64::from(days))),
                    Value::DateMilli(millis) => return Ok(Some(millis)),
                    _ => {}
                }
            }
            Err(invalid("aggregate-state", "Expected a date extremum"))
        }
    }
}

pub fn byte_scalar_results(
    states: &[ScalarAccumulator], function: &AggregateFunction, field: &rtdb_plan::Field, memory: &Arc<MemoryBudget>,
    check_cancelled_at: &impl Fn(usize) -> Result<()>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    use arrow_array::builder::{BinaryBuilder, StringBuilder};
    use ScalarType as S;
    if !matches!(function, AggregateFunction::Min | AggregateFunction::Max) {
        return Ok(None);
    }
    let required = without_nullability(&field.data_type);
    let LogicalType::Scalar(scalar @ (S::Utf8 | S::Binary | S::Keyword | S::Uri)) = required else { return Ok(None); };
    let len = states.len();
    let mut payload = 0usize;
    let mut has_winner = false;
    let mut has_null = false;
    for (row, state) in states.iter().enumerate() {
        check_cancelled_at(row)?;
        let size = match (scalar, state.accumulator.retained()) {
            (S::Utf8, Some(Value::Utf8(value))) | (S::Uri, Some(Value::Uri(value))) => value.len(),
            (S::Binary, Some(Value::Binary(value))) => value.len(),
            (S::Keyword, Some(Value::Keyword(value))) => value.as_str().len(),
            (_, None) if matches!(state.accumulator, ScalarState::Empty) => {
                has_null = true;
                continue;
            }
            _ => return Ok(None),
        };
        has_winner = true;
        let Some(bytes) = payload.checked_add(size).filter(|bytes| i32::try_from(*bytes).is_ok()) else {
            return Ok(None);
        };
        payload = bytes;
    }
    if !has_winner {
        let charge = memory.reserve(512)?;
        let field = Arc::new(rtdb_columnar::to_field("value", &LogicalType::Null)?);
        let array = Arc::new(arrow_array::NullArray::new(len));
        return Ok(Some((Column::Arrow { array, field, logical: Some(LogicalType::Null) }, charge)));
    }
    let bytes = len.checked_add(1)
        .and_then(|offsets| offsets.checked_mul(size_of::<i32>()))
        .and_then(|bytes| bytes.checked_add(payload))
        .ok_or_else(|| invalid("aggregate-size", "Aggregate output exceeds addressable memory"))?;
    let observed;
    let (name, logical) = if matches!(scalar, S::Keyword | S::Uri) {
        observed = if has_null { required.clone().maybe() } else { required.clone() };
        ("value", &observed)
    } else {
        (field.name.as_str(), &field.data_type)
    };
    build_fixed_results(name, logical, memory, len, bytes, |_| {
        macro_rules! build {
            ($builder:ty, $variant:ident, $value:ident => $text:expr) => {{
                let mut builder = <$builder>::with_capacity(len, payload);
                for (row, state) in states.iter().enumerate() {
                    check_cancelled_at(row)?;
                    match state.accumulator.retained() {
                        Some(Value::$variant($value)) => builder.append_value($text),
                        _ => builder.append_null(),
                    }
                }
                Ok(Arc::new(builder.finish()))
            }};
        }
        match scalar {
            S::Utf8 => build!(StringBuilder, Utf8, value => value),
            S::Binary => build!(BinaryBuilder, Binary, value => value),
            S::Keyword => build!(StringBuilder, Keyword, value => value.as_str()),
            S::Uri => build!(StringBuilder, Uri, value => {
                rtdb_value::uri::UriParts::parse(value)?;
                value
            }),
            _ => unreachable!(),
        }
    }).map(Some)
}

fn primitive_results<T: ArrowPrimitiveType>(
    states: &[ScalarAccumulator], field: &rtdb_plan::Field, memory: &Arc<MemoryBudget>,
    check_cancelled_at: &impl Fn(usize) -> Result<()>,
    read: impl Fn(&ScalarAccumulator) -> Result<Option<T::Native>>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let len = states.len();
    let values = len.checked_mul(size_of::<T::Native>())
        .ok_or_else(|| invalid("aggregate-size", "Aggregate output exceeds addressable memory"))?;
    build_fixed_results(&field.name, &field.data_type, memory, len, values, |data_type| {
        let mut builder = arrow_array::builder::PrimitiveBuilder::<T>::with_capacity(len).with_data_type(data_type.clone());
        for (row, state) in states.iter().enumerate() {
            check_cancelled_at(row)?;
            builder.append_option(read(state)?);
        }
        Ok(Arc::new(builder.finish()))
    })
}

fn build_fixed_results(
    name: &str, logical: &LogicalType, memory: &Arc<MemoryBudget>, len: usize, values: usize,
    build: impl FnOnce(&DataType) -> Result<arrow_array::ArrayRef>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let logical_bytes = logical.retained_bytes()?;
    let bytes = values.checked_add(len.div_ceil(8))
        .and_then(|bytes| bytes.checked_add(logical_bytes.checked_mul(2)?))
        .and_then(|bytes| bytes.checked_add(name.len()))
        .and_then(|bytes| bytes.checked_add(512))
        .ok_or_else(|| invalid("aggregate-size", "Aggregate output exceeds addressable memory"))?;
    let charge = memory.reserve(bytes)?;
    let field = Arc::new(rtdb_columnar::to_field(name, logical)?);
    let array = build(field.data_type())?;
    Ok((Column::Arrow { array, field, logical: Some(logical.clone()) }, charge))
}

pub fn double_results(values: Vec<Option<f64>>, reservation: Arc<MemoryReservation>) -> Result<(Column, Arc<MemoryReservation>)> {
    let (array, logical): (arrow_array::ArrayRef, _) = if values.iter().all(Option::is_none) {
        (Arc::new(arrow_array::NullArray::new(values.len())), LogicalType::Null)
    } else {
        let logical = LogicalType::Scalar(ScalarType::F64);
        let logical = if values.iter().any(Option::is_none) { logical.maybe() } else { logical };
        (Arc::new(arrow_array::Float64Array::from(values)), logical)
    };
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    Ok((Column::Arrow { array, field, logical: Some(logical) }, reservation))
}

pub fn direct_rank_type(ty: &LogicalType) -> bool {
    use ScalarType as S;
    matches!(without_nullability(ty), LogicalType::Null | LogicalType::Scalar(
        S::Bool | S::I8 | S::I16 | S::I32 | S::I64 | S::F32 | S::F64 | S::Utf8 | S::Binary))
}

pub fn admits_discrete_winners(ty: &LogicalType, batches: &[ColumnBatch]) -> bool {
    let legs = ty.legs();
    let leaf = |field: &ArrowField, actual: &LogicalType| {
        let scalar = without_nullability(actual);
        if *scalar == LogicalType::Null { return field.is_nullable(); }
        if !legs.contains(scalar) || !matches!(scalar, LogicalType::Scalar(
            ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
            | ScalarType::F32 | ScalarType::F64 | ScalarType::Utf8 | ScalarType::Binary
            | ScalarType::Keyword | ScalarType::FixedSizeBinary(_) | ScalarType::Uuid
            | ScalarType::DateDay | ScalarType::DateMilli | ScalarType::Timestamp { .. }
            | ScalarType::Time { .. } | ScalarType::Duration(_) | ScalarType::Decimal { .. }
            | ScalarType::Interval(rtdb_value::logical::IntervalUnit::YearMonth | rtdb_value::logical::IntervalUnit::MonthDayNano)
            | ScalarType::IntervalMonthDayMicro
        )) {
            return false;
        }
        rtdb_columnar::to_field(field.name(), actual)
            .is_ok_and(|expected| expected.data_type() == field.data_type() && expected.metadata() == field.metadata())
    };
    let accepts = |array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>| {
        if array.data_type() != field.data_type() { return false; }
        let Ok(actual) = rtdb_columnar::from_field(field) else { return false; };
        if logical.is_some_and(|ty| *ty != actual) { return false; }
        if let DataType::Union(children, arrow_schema::UnionMode::Dense) = field.data_type() {
            // A named leg can override the physical type during scalar reads.
            return field.metadata().is_empty() && children.iter().all(|(_, child)| {
                rtdb_columnar::from_field(child).is_ok_and(|leg| {
                    rtdb_columnar::leg_name(without_nullability(&leg)).is_ok_and(|name| name == *child.name())
                        && leaf(child, &leg)
                })
            });
        }
        leaf(field, &actual)
    };
    !batches.is_empty() && batches.iter().all(|batch| match &batch.columns[0] {
        Column::Arrow { array, field, logical } => accepts(array.as_ref(), field, logical.as_ref()),
        Column::Selected(selected) => selected.source_layouts().all(|(array, field, logical)| accepts(array, field, logical)),
        Column::Values(_) => false,
    })
}

pub fn unsigned_discrete_winner_type(ty: &LogicalType, batches: &[ColumnBatch]) -> Option<ScalarType> {
    use ScalarType as S;
    let (physical, signed) = match without_nullability(ty) {
        LogicalType::Scalar(S::U8) => (DataType::UInt8, S::I8),
        LogicalType::Scalar(S::U16) => (DataType::UInt16, S::I16),
        LogicalType::Scalar(S::U32) => (DataType::UInt32, S::I32),
        LogicalType::Scalar(S::U64) => (DataType::UInt64, S::I64),
        _ => return None,
    };
    let accepts = |array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>| {
        (field.data_type() == &physical || (field.data_type() == &DataType::Null && field.is_nullable()))
            && field.data_type() == array.data_type() && field.metadata().is_empty()
            && logical.is_none_or(|ty| rtdb_columnar::from_field(field).is_ok_and(|actual| actual == *ty))
    };
    batches.iter().all(|batch| match &batch.columns[0] {
        Column::Arrow { array, field, logical } => accepts(array.as_ref(), field, logical.as_ref()),
        Column::Selected(selected) => selected.source_layouts().all(|(array, field, logical)| accepts(array, field, logical)),
        Column::Values(_) => false,
    }).then_some(signed)
}

pub fn copy_unsigned_winners(
    batches: &[ColumnBatch], picks: &[Option<(usize, usize)>], signed: ScalarType, memory: &Arc<MemoryBudget>,
    check_cancelled_at: &impl Fn(usize) -> Result<()>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let has_nulls = picks.iter().any(Option::is_none);
    let logical = if picks.iter().all(Option::is_none) {
        LogicalType::Null
    } else {
        let ty = LogicalType::Scalar(signed.clone());
        if has_nulls { ty.maybe() } else { ty }
    };
    let reservation = memory.reserve(rtdb_columnar::estimate_scalar_builder_bytes(
        &logical, picks.iter().map(|pick| pick.map(|_| (&signed, 0))),
    )?)?;
    macro_rules! build {
        ($arrow:ty, $native:ty) => {{
            let mut builder = arrow_array::builder::PrimitiveBuilder::<$arrow>::with_capacity(picks.len());
            for (index, pick) in picks.iter().enumerate() {
                check_cancelled_at(index)?;
                let value = pick.map(|(page, row)| {
                    ranked_arrow_cell((&batches[page].columns[0], row)).signed_integer()
                        .expect("An admitted unsigned percentile winner is present") as $native
                });
                builder.append_option(value);
            }
            Arc::new(builder.finish())
        }};
    }
    let array: arrow_array::ArrayRef = if logical == LogicalType::Null {
        Arc::new(arrow_array::NullArray::new(picks.len()))
    } else {
        match signed {
            ScalarType::I8 => build!(Int8Type, i8),
            ScalarType::I16 => build!(Int16Type, i16),
            ScalarType::I32 => build!(Int32Type, i32),
            ScalarType::I64 => build!(Int64Type, i64),
            _ => unreachable!("Unsigned winners have a signed integer execution width"),
        }
    };
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    Ok((Column::Arrow { array, field, logical: Some(logical) }, reservation))
}

pub fn ranked_arrow_cell((column, row): (&Column, usize)) -> ArrowCell<'_> {
    let (array, field, _, row) = column.arrow_cell(row).flatten().expect("A ranked Arrow cell is present");
    ArrowCell { array, field, row }
}

pub fn copy_ranked_cells(
    batches: &[ColumnBatch], positions: &[Option<(usize, usize)>], field: ArrowField, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<(Column, Arc<MemoryReservation>)> {
    // Fixed-size binary interleave also allocates ArrayData and extension closures for its sources.
    let bytes_per_position = if matches!(field.data_type(), DataType::FixedSizeBinary(_)) { 512 } else { 256 };
    let bytes = positions.len().checked_mul(bytes_per_position)
        .and_then(|bytes| field.size().checked_mul(8).and_then(|field| bytes.checked_add(field)))
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(|| invalid("aggregate-size", "Percentile output exceeds addressable memory"))?;
    let reservation = memory.reserve(bytes)?;
    let mut sources = HashMap::new();
    let mut arrays = Vec::new();
    let picks = positions.iter().map(|position| position.map(|(page, row)| {
        let ArrowCell { array, row, .. } = ranked_arrow_cell((&batches[page].columns[0], row));
        let source = *sources.entry(std::ptr::from_ref(array).cast::<()>()).or_insert_with(|| {
            let source = arrays.len();
            arrays.push(array);
            source
        });
        (source, row)
    })).collect::<Vec<_>>();
    let (array, field) = if arrays.is_empty() {
        (Arc::new(arrow_array::NullArray::new(picks.len())) as arrow_array::ArrayRef, ArrowField::new("value", DataType::Null, true))
    } else {
        let array = rtdb_columnar::copy_nullable_cells(&arrays, &picks)?;
        let field = field.with_nullable(array.null_count() != 0);
        (array, field)
    };
    let logical = rtdb_columnar::from_field(&field)?;
    Ok((Column::Arrow { array, field: Arc::new(field), logical: Some(logical) }, reservation))
}

pub fn count_layout(data_type: &DataType) -> bool {
    use DataType as T;
    matches!(data_type, T::Boolean | T::Int8 | T::Int16 | T::Int32 | T::Int64
        | T::UInt8 | T::UInt16 | T::UInt32 | T::UInt64 | T::Float32 | T::Float64
        | T::Utf8 | T::Binary | T::FixedSizeBinary(_))
}

pub fn decimal_storage(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..))
}

pub fn decimal_leaf(field: &ArrowField, logical: Option<&LogicalType>) -> bool {
    if field.data_type() == &DataType::Null {
        return field.metadata().is_empty() && field.is_nullable() && logical.is_none_or(|ty| *ty == LogicalType::Null);
    }
    decimal_storage(field.data_type())
        && rtdb_value::decimal_arrow::decimal_field_parameters(field).is_ok_and(|parameters| parameters.is_some())
        && logical.is_none_or(|ty| rtdb_query_columnar::stable_read_layout(ty, field))
}

fn masked_count_layout(data_type: &DataType) -> bool {
    count_layout(data_type) || matches!(data_type,
        DataType::Date32 | DataType::Date64 | DataType::Timestamp(..) | DataType::Duration(_)
        | DataType::Time32(ArrowTimeUnit::Second | ArrowTimeUnit::Millisecond)
        | DataType::Time64(ArrowTimeUnit::Microsecond | ArrowTimeUnit::Nanosecond))
}

pub fn accepts_masked_count(column: &Column) -> bool {
    admits_reduction_column(column, |field, logical| {
        if decimal_storage(field.data_type()) { return decimal_leaf(field, logical); }
        admits_plain_leaf(field, logical, masked_count_layout) || admits_dense_numeric(field, logical)
    })
}

fn admits_dense_numeric(field: &ArrowField, logical: Option<&LogicalType>) -> bool {
    use DataType as T;
    let T::Union(children, arrow_schema::UnionMode::Dense) = field.data_type() else { return false; };
    if !field.metadata().is_empty() || logical == Some(&LogicalType::Nothing) { return false; }
    children.iter().all(|(_, child)| {
        if !child.metadata().is_empty() { return false; }
        // A named leg can override the physical type during scalar reads.
        match (child.name().as_str(), child.data_type()) {
            ("null", T::Null) => child.is_nullable(),
            ("i8", T::Int8) | ("i16", T::Int16) | ("i32", T::Int32) | ("i64", T::Int64)
            | ("u8", T::UInt8) | ("u16", T::UInt16) | ("u32", T::UInt32) | ("u64", T::UInt64)
            | ("f32", T::Float32) | ("f64", T::Float64) => true,
            _ => false,
        }
    })
}

pub fn accepts_typed_column(column: &Column, accepts_type: impl Fn(&DataType) -> bool) -> bool {
    admits_reduction_column(column, |field, logical| admits_plain_leaf(field, logical, &accepts_type))
}

pub fn admits_plain_leaf(field: &ArrowField, logical: Option<&LogicalType>, accepts_type: impl Fn(&DataType) -> bool) -> bool {
    if !field.metadata().is_empty() { return false; }
    if field.data_type() == &DataType::Null {
        return field.is_nullable() && logical.is_none_or(|ty| *ty == LogicalType::Null);
    }
    accepts_type(field.data_type())
        && logical.is_none_or(|ty| rtdb_query_columnar::stable_read_layout(ty, field))
}

pub fn admits_byte_extremum(column: &Column, output: &LogicalType) -> bool {
    use rtdb_columnar::{EXTENSION_METADATA_KEY, EXTENSION_NAME_KEY};
    use ScalarType as S;
    match output {
        LogicalType::Scalar(S::Utf8) => accepts_typed_column(column, |ty| *ty == DataType::Utf8),
        LogicalType::Scalar(S::Binary) => accepts_typed_column(column, |ty| *ty == DataType::Binary),
        LogicalType::Scalar(scalar @ (S::Keyword | S::Uri)) => admits_reduction_column(column, |field, logical| {
            if field.data_type() == &DataType::Null {
                return admits_plain_leaf(field, logical, |_| false);
            }
            let extension = if *scalar == S::Uri { "uri" } else { "xt/clj-keyword" };
            let metadata = field.metadata();
            field.data_type() == &DataType::Utf8 && metadata.len() == 2
                && metadata.get(EXTENSION_NAME_KEY).is_some_and(|name| name == extension)
                && metadata.get(EXTENSION_METADATA_KEY).is_some_and(String::is_empty)
                && logical.is_none_or(|ty| without_nullability(ty) == output
                    && matches!(ty, LogicalType::Maybe(_)) == field.is_nullable())
        }),
        _ => false,
    }
}

pub fn admits_reduction_column(column: &Column, leaf: impl Fn(&ArrowField, Option<&LogicalType>) -> bool) -> bool {
    let accepts = |array: &dyn Array, field: &ArrowField, logical: Option<&LogicalType>| {
        field.data_type() == array.data_type() && admits_reduction_field(field, logical, &leaf)
    };
    match column {
        Column::Arrow { array, field, logical } => accepts(array.as_ref(), field, logical.as_ref()),
        Column::Selected(selected) => selected.source_layouts().all(|(array, field, logical)| accepts(array, field, logical)),
        Column::Values(_) => false,
    }
}

fn admits_reduction_field(field: &ArrowField, logical: Option<&LogicalType>, leaf: &impl Fn(&ArrowField, Option<&LogicalType>) -> bool) -> bool {
    if let DataType::RunEndEncoded(ends, values) = field.data_type() {
        if !field.metadata().is_empty() || !matches!(ends.data_type(), DataType::Int16 | DataType::Int32 | DataType::Int64) {
            return false;
        }
        let child_type = match logical {
            Some(LogicalType::RunEndEncoded { value, .. }) => Some(value.as_ref()),
            None => None,
            _ => return false,
        };
        return admits_reduction_field(values, child_type, leaf);
    }
    leaf(field, logical)
}

pub fn present_column_cell(column: &Column, row: usize) -> Result<Option<(&dyn Array, usize)>> {
    Ok(present_column_position(column, row)?.map(|cell| (cell.array, cell.row)))
}

pub fn present_column_position(column: &Column, row: usize) -> Result<Option<ArrowCell<'_>>> {
    present_arrow_position(column.arrow_cell(row).ok_or_else(|| invalid("column-row", "Column row is outside its page"))?)
}

pub fn present_column_cells(column: &Column) -> impl Iterator<Item = Result<Option<(&dyn Array, usize)>>> + '_ {
    let mut selected = match column {
        Column::Selected(column) => Some(column.arrow_cells()),
        _ => None,
    };
    (0..).map(move |row| match &mut selected {
        Some(cells) => {
            let cell = cells.next().ok_or_else(|| invalid("column-row", "Column row is outside its page"))?;
            Ok(present_arrow_position(cell)?.map(|cell| (cell.array, cell.row)))
        }
        None => present_column_cell(column, row),
    })
}

fn present_arrow_position<'a>(cell: Option<(&'a dyn Array, &'a ArrowField, Option<&LogicalType>, usize)>) -> Result<Option<ArrowCell<'a>>> {
    let Some((array, field, _, row)) = cell else { return Ok(None); };
    let cell = ArrowCell { array, field, row }.physical()?;
    Ok((cell.array.data_type() != &DataType::Null && !cell.array.is_null(cell.row)).then_some(cell))
}

pub fn admits_temporal_extremum(ty: &LogicalType, physical: &DataType) -> bool {
    matches!((without_nullability(ty), physical),
        (LogicalType::Scalar(ScalarType::Timestamp { .. }), DataType::Timestamp(..))
        | (LogicalType::Scalar(ScalarType::Time { .. }), DataType::Time32(ArrowTimeUnit::Second | ArrowTimeUnit::Millisecond)
            | DataType::Time64(ArrowTimeUnit::Microsecond | ArrowTimeUnit::Nanosecond))
        | (LogicalType::Scalar(ScalarType::Duration(_)), DataType::Duration(_))
        | (LogicalType::Scalar(ScalarType::DateDay), DataType::Date32)
        | (LogicalType::Scalar(ScalarType::DateMilli), DataType::Date64))
}

pub fn admits_dense_temporal(field: &ArrowField, logical: Option<&LogicalType>, output: &LogicalType) -> bool {
    let DataType::Union(children, arrow_schema::UnionMode::Dense) = field.data_type() else { return false; };
    if !field.metadata().is_empty() { return false; }
    let Ok(actual) = rtdb_columnar::from_field(field) else { return false; };
    if logical.is_some_and(|ty| *ty != actual) { return false; }
    children.iter().all(|(_, child)| {
        if !child.metadata().is_empty() { return false; }
        if child.data_type() == &DataType::Null { return child.name() == "null" && child.is_nullable(); }
        // A named leg can override the physical type during scalar reads.
        admits_temporal_extremum(output, child.data_type()) && rtdb_columnar::from_field(child)
            .is_ok_and(|leg| rtdb_columnar::leg_name(without_nullability(&leg)).is_ok_and(|name| name == *child.name()))
    })
}

pub fn time_unit(unit: &ArrowTimeUnit) -> TimeUnit {
    match unit {
        ArrowTimeUnit::Second => TimeUnit::Second,
        ArrowTimeUnit::Millisecond => TimeUnit::Millisecond,
        ArrowTimeUnit::Microsecond => TimeUnit::Microsecond,
        ArrowTimeUnit::Nanosecond => TimeUnit::Nanosecond,
    }
}

pub fn cast_extremum_ticks(cell: ArrowCell<'_>, output: &LogicalType, timezone: &str) -> Result<i64> {
    match without_nullability(output) {
        LogicalType::Scalar(ScalarType::Timestamp { unit, timezone: zone }) => {
            rtdb_expr::cast_bound_timestamp(cell, *unit, zone.is_some(), timezone)?
                .ok_or_else(|| invalid("aggregate-state", "Expected a timestamp extremum input"))
        }
        LogicalType::Scalar(ScalarType::Time { unit, .. } | ScalarType::Duration(unit)) => {
            let source = match cell.field.data_type() {
                DataType::Time32(source) | DataType::Time64(source) | DataType::Duration(source) => time_unit(source),
                _ => return Err(invalid("aggregate-state", "Expected a time or duration input")),
            };
            let ticks = temporal_ticks(cell.array, cell.row)?;
            if source == *unit { Ok(ticks) } else { rtdb_expr::rescale_units(ticks, source, *unit) }
        }
        _ => Err(invalid("aggregate-state", "Expected a temporal extremum output")),
    }
}

pub fn temporal_ticks(array: &dyn Array, row: usize) -> Result<i64> {
    use ArrowTimeUnit as T;
    macro_rules! ticks {
        ($ty:ty) => { array.as_primitive_opt::<$ty>().map(|array| i64::from(array.value(row))) };
    }
    let value = match array.data_type() {
        DataType::Date32 => ticks!(Date32Type),
        DataType::Date64 => ticks!(Date64Type),
        DataType::Time32(T::Second) => ticks!(Time32SecondType),
        DataType::Time32(T::Millisecond) => ticks!(Time32MillisecondType),
        DataType::Time64(T::Microsecond) => ticks!(Time64MicrosecondType),
        DataType::Time64(T::Nanosecond) => ticks!(Time64NanosecondType),
        DataType::Duration(T::Second) => ticks!(DurationSecondType),
        DataType::Duration(T::Millisecond) => ticks!(DurationMillisecondType),
        DataType::Duration(T::Microsecond) => ticks!(DurationMicrosecondType),
        DataType::Duration(T::Nanosecond) => ticks!(DurationNanosecondType),
        _ => None,
    };
    value.ok_or_else(|| rtdb_value::error::Anomaly::incorrect("rtdb/array-layout", "Arrow array and logical field layout disagree"))
}

pub struct NumericColumn<'a>(&'a Column);

impl<'a> NumericColumn<'a> {
    pub fn admits_leaf(field: &ArrowField, logical: Option<&LogicalType>, expected: Option<&LogicalType>) -> bool {
        use LogicalType::Scalar;
        use ScalarType::{I16, I32, I64};

        if !field.metadata().is_empty() { return false; }
        let physical = match field.data_type() {
            DataType::Null => return field.is_nullable() && logical.is_none_or(|ty| *ty == LogicalType::Null),
            DataType::Int8 => ScalarType::I8,
            DataType::Int16 => ScalarType::I16,
            DataType::Int32 => ScalarType::I32,
            DataType::Int64 => ScalarType::I64,
            DataType::UInt8 => ScalarType::U8,
            DataType::UInt16 => ScalarType::U16,
            DataType::UInt32 => ScalarType::U32,
            DataType::UInt64 => ScalarType::U64,
            DataType::Float32 => ScalarType::F32,
            DataType::Float64 => ScalarType::F64,
            _ => return false,
        };
        let physical = Scalar(physical);
        logical.is_none_or(|ty| without_nullability(ty) == &physical)
            && expected.is_none_or(|ty| {
                let ty = without_nullability(ty);
                ty == &physical || matches!((field.data_type(), ty),
                    (DataType::Int8, Scalar(I16))
                    | (DataType::Int8 | DataType::Int16, Scalar(I32))
                    | (DataType::Int8 | DataType::Int16 | DataType::Int32, Scalar(I64)))
            })
    }

    pub fn bind(column: &'a Column, expected: Option<&LogicalType>) -> Option<Self> {
        admits_reduction_column(column, |field, logical| {
            Self::admits_leaf(field, logical, expected) || (expected.is_none() && admits_dense_numeric(field, logical))
        }).then_some(Self(column))
    }

    pub fn get(&self, row: usize) -> Result<Option<NumericCell>> {
        present_column_position(self.0, row)?.map(NumericCell::read_arrow).transpose()
    }
}
