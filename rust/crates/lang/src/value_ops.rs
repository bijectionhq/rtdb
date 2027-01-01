//! Pure value-level query-language helpers: timezone/timestamp conversion, scalar casts,
//! SQL equality via `rtdb_storage_encoding::order::OrderKey`, decimal arithmetic helpers, Arrow cell
//! formatting.

use std::{ops::Range, sync::Arc};

use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, PrimitiveArray, UnionArray,
    cast::AsArray,
    types::{
        Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    },
};
use arrow_schema::{DataType, Field, TimeUnit as ArrowUnit, UnionMode};
use rtdb_budget::{
    allocation::AllocationScope,
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_columnar::ArrowCell;
use {rtdb_storage_encoding::{
    calendar::{CivilDate, CivilDateTime},
    instant_text::Instant,
    list_value::{FloatComponent, ListValue, ListView},
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    order::OrderKey,
    sql_time::{parse_query_clock, parse_timestamp},
    value::Value,
    zone::ZoneId,
}, rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
}};

use crate::{
    CastPlan, CastTarget, EmptyCatalogNames, EvalContext, NeverCancelled, StatementInstant,
    value_ops_step,
};

pub use crate::decimal::{decimal_term, decimal_to_f64, decimal_total};
use crate::errors::arithmetic_overflow as overflow;

fn parse_zone(timezone: &str) -> Result<ZoneId> {
    ZoneId::parse(timezone)
}

/// Converts a temporal or text [`Value`] into a microsecond [`Timestamp`] in `timezone`.
pub fn timestamp_micros(value: &Value, timezone: &str) -> Result<Timestamp> {
    match value {
        Value::Timestamp { value, unit, timezone: Some(_), .. } => unit.timestamp_micros(*value),
        Value::Timestamp { value, unit, timezone: None, .. } => {
            query_clock_instant(&Value::timestamp(*value, *unit, None)?, timezone)?.as_micros()
        }
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => query_clock_instant(value, timezone)?.as_micros(),
        Value::Utf8(text) => parse_timestamp(text, timezone),
        _ => Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Expected a date, timestamp, or temporal string")),
    }
}

/// Resolves a query clock without narrowing its fractional precision.
pub fn query_clock_instant(value: &Value, timezone: &str) -> Result<Instant> {
    if let Some(days) = value.date_days() {
        return parse_zone(timezone)?
            .resolve_local(CivilDateTime::midnight(CivilDate::from_epoch_day(days)?), None);
    }
    match value {
        Value::Timestamp {
            value,
            unit,
            timezone: source_zone, ..
        } => {
            clock_ticks(*value, *unit, source_zone.is_some(), timezone)
        }
        Value::Utf8(text) => parse_query_clock(text, timezone),
        _ => Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Expected a date, timestamp, or temporal string")),
    }
}

/// Converts an epoch day count to raw timestamp ticks in `unit`, respecting `zoned` and `timezone`.
pub fn cast_date_timestamp_ticks(
    days: i64,
    unit: TimeUnit,
    zoned: bool,
    timezone: &str,
) -> Result<i64> {
    let zone = zoned.then(|| parse_zone(timezone)).transpose()?;
    crate::cast::date_timestamp_ticks(days, unit, zone.as_ref())
}

/// Casts a selected plain text or timestamp Arrow cell to raw storage ticks of a declared timestamp.
pub fn cast_bound_timestamp(
    cell: ArrowCell<'_>,
    unit: TimeUnit,
    zoned: bool,
    timezone: &str,
) -> Result<Option<i64>> {
    if !plain_present(cell) {
        return Ok(None);
    }
    let DataType::Timestamp(source_unit, zone) = cell.field.data_type() else {
        return cast_bound_utf8_timestamp(cell, unit, zoned, timezone);
    };
    let (raw, source) = extract_arrow_timestamp(source_unit, cell.array, cell.row);
    if value_ops_step::timestamp_direct_cast_eligible(zone.is_some(), zoned) {
        return crate::cast::timestamp_ticks(raw, source, unit).map(Some);
    }
    cast_rezone_timestamp(raw, source, zone.as_deref(), unit, zoned, timezone)
}

fn cast_bound_utf8_timestamp(
    cell: ArrowCell<'_>,
    unit: TimeUnit,
    zoned: bool,
    timezone: &str,
) -> Result<Option<i64>> {
    cell.utf8()
        .map(|text| {
            let zone = zoned.then(|| parse_zone(timezone)).transpose()?;
            crate::cast::text_timestamp_ticks(text, unit, zone.as_ref())
        })
        .transpose()
}

fn extract_arrow_timestamp(source_unit: &ArrowUnit, array: &dyn Array, row: usize) -> (i64, TimeUnit) {
    match source_unit {
        ArrowUnit::Second => (array.as_primitive::<TimestampSecondType>().value(row), TimeUnit::Second),
        ArrowUnit::Millisecond => (array.as_primitive::<TimestampMillisecondType>().value(row), TimeUnit::Millisecond),
        ArrowUnit::Microsecond => (array.as_primitive::<TimestampMicrosecondType>().value(row), TimeUnit::Microsecond),
        ArrowUnit::Nanosecond => (array.as_primitive::<TimestampNanosecondType>().value(row), TimeUnit::Nanosecond),
    }
}

fn cast_rezone_timestamp(
    raw: i64,
    source: TimeUnit,
    source_zone: Option<&str>,
    unit: TimeUnit,
    zoned: bool,
    timezone: &str,
) -> Result<Option<i64>> {
    let value = Value::timestamp(raw, source, source_zone.map(str::to_owned))?;
    let target = LogicalType::Scalar(ScalarType::Timestamp {
        unit,
        timezone: zoned.then(|| timezone.to_owned()),
    });
    match cast(&value, &target, timezone)? {
        Value::Timestamp { value, .. } => Ok(Some(value)),
        _ => Err(overflow()),
    }
}

/// Casts a single [`Value`] to `target` in `timezone` using the unified [`CastPlan`] service.
pub fn cast(value: &Value, target: &LogicalType, timezone: &str) -> Result<Value> {
    if matches!(value, Value::Null | Value::Undefined) {
        return Ok(Value::Null);
    }
    let target = target.unencoded();
    let inner = match &target {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    cast_target(value, &CastTarget::fixed(inner.clone()), timezone)
}

/// Casts a single [`Value`] to the type that an SQL client declares for it, by the rules of an SQL cast.
pub fn cast_sql(value: &Value, target: &LogicalType, timezone: &str) -> Result<Value> {
    cast_target(value, &CastTarget::sql(target.unencoded()), timezone)
}

/// Evaluates a [`CastTarget`] against a single [`Value`] in `timezone`.
pub fn cast_target(value: &Value, target: &CastTarget, timezone: &str) -> Result<Value> {
    if matches!(value, Value::Null | Value::Undefined) {
        return Ok(Value::Null);
    }
    let zone = parse_zone(timezone)?;
    let plan = CastPlan::plan(&value.logical_type(), target)?;
    let budget = MemoryBudget::new(64 << 20);
    let scope = AllocationScope::new(&budget)?;
    let path: [String; 0] = [];
    let ctx = EvalContext {
        text_scores: None,
        snapshot_token: None,
        timezone: zone,
        statement_instant: StatementInstant::pinned(Instant::default()),
        entropy: None,
        budget: &budget,
        allocation: &scope,
        cancellation: &NeverCancelled,
        names: &EmptyCatalogNames,
        principal: None,
        database: "",
        search_path: &path,
        server_version: "",
    };
    plan.apply_value(value, &ctx)
}

/// Returns the converted float child and its observed element type for a one-row Arrow list binding.
pub fn cast_bound_float_list(
    cell: ArrowCell<'_>,
    target: &LogicalType,
    allocation: &AllocationScope,
    backing: Option<&Arc<MemoryReservation>>,
) -> Result<Option<(LogicalType, ArrayRef, bool)>> {
    let Some(target_scalar) = float_list_target_scalar(target) else { return Ok(None); };
    let Some(values) = bound_float_list_values(cell)? else { return Ok(None); };
    convert_bound_list(values, target_scalar, allocation, backing)
}

fn convert_bound_list(values: ArrayRef, target_scalar: ScalarType, allocation: &AllocationScope, backing: Option<&Arc<MemoryReservation>>) -> Result<Option<(LogicalType, ArrayRef, bool)>> {
    let is_f32 = target_scalar == ScalarType::F32;
    let width = value_ops_step::float_target_byte_width(is_f32);
    let data_type = if is_f32 { DataType::Float32 } else { DataType::Float64 };
    let visible = value_ops_step::float_list_visible_bytes(values.len(), width, values.null_count())
        .ok_or_else(overflow)?;
    let lease_bytes = backing.map_or(0, |lease| lease.bytes().max(values.get_buffer_memory_size()));
    let shared = value_ops_step::float_list_can_share_backing(
        values.data_type() == &data_type, backing.is_some(), lease_bytes, visible,
    );
    let array = build_float_list_array(values.as_ref(), &target_scalar, width, shared, allocation)?;
    let element_ty = LogicalType::Scalar(target_scalar);
    let element_ty = if value_ops_step::float_list_element_nullable(array.null_count()) {
        element_ty.maybe()
    } else {
        element_ty
    };
    Ok(Some((element_ty, array, shared)))
}

fn float_list_target_scalar(target: &LogicalType) -> Option<ScalarType> {
    let target = match target {
        LogicalType::Maybe(target) => target.as_ref(),
        target => target,
    };
    let LogicalType::List { kind: ListKind::List, element } = target else { return None; };
    match plain_type(element.as_ref()) {
        LogicalType::Scalar(scalar @ (ScalarType::F32 | ScalarType::F64)) => Some(scalar.clone()),
        _ => None,
    }
}

fn bound_float_list_values(cell: ArrowCell<'_>) -> Result<Option<ArrayRef>> {
    if !matches!(cell.sequence_kind(), Some(ListKind::List | ListKind::FixedSizeList(_))) || cell.is_null()? {
        return Ok(None);
    }
    Ok(float_sequence(cell))
}

fn float_sequence(cell: ArrowCell<'_>) -> Option<ArrayRef> {
    let (field, values, range) = cell.sequence_range()?;
    let values = values.slice(range.start, range.len());
    source_float_scalar(field, values.as_ref()).filter(|source| !source.is_empty()).map(|_| values)
}

fn build_float_list_array(
    values: &dyn Array,
    target_scalar: &ScalarType,
    width: usize,
    shared: bool,
    allocation: &AllocationScope,
) -> Result<ArrayRef> {
    if shared {
        allocation.reserve(256)?;
        return Ok(match target_scalar {
            ScalarType::F32 => Arc::new(primitive_view::<Float32Type>(values)),
            _ => Arc::new(primitive_view::<Float64Type>(values)),
        });
    }
    let reserve = value_ops_step::float_list_copy_reservation_bytes(values.len(), width)
        .ok_or_else(overflow)?;
    allocation.reserve(reserve)?;
    match target_scalar {
        ScalarType::F32 => convert_f32_array(values),
        _ => Ok(Arc::new(convert_float::<Float64Type>(values, |n| n, |n| n as f64)?)),
    }
}

fn convert_f32_array(values: &dyn Array) -> Result<ArrayRef> {
    let lost = std::cell::Cell::new(false);
    let real = |number: f64| {
        let real = number as f32;
        if rtdb_storage_encoding::numeric::real_is_lost(number, real) { lost.set(true); }
        real
    };
    let array = convert_float::<Float32Type>(values, real, |n| n as f32)?;
    if lost.get() { return Err(rtdb_storage_encoding::numeric::past_real()); }
    Ok(Arc::new(array))
}

fn plain_type(ty: &LogicalType) -> &LogicalType {
    match ty {
        LogicalType::RunEndEncoded { value, .. } => plain_type(value),
        _ => ty,
    }
}

fn absent_child(child: &dyn Array, row: usize) -> bool {
    child.data_type() == &DataType::Null || child.is_null(row)
}

fn arrow_float_scalar_type(ty: &DataType) -> Option<ScalarType> {
    match ty {
        DataType::Float16 => Some(ScalarType::F16),
        DataType::Float32 => Some(ScalarType::F32),
        DataType::Float64 => Some(ScalarType::F64),
        _ => signed_arrow_type(ty),
    }
}

fn signed_arrow_type(ty: &DataType) -> Option<ScalarType> {
    match ty {
        DataType::Int8 => Some(ScalarType::I8),
        DataType::Int16 => Some(ScalarType::I16),
        DataType::Int32 => Some(ScalarType::I32),
        DataType::Int64 => Some(ScalarType::I64),
        _ => None,
    }
}

fn scan_float_union_scalars(union: &UnionArray) -> Option<Vec<ScalarType>> {
    let mut seen = Vec::with_capacity(2);
    for row in 0..union.len() {
        let child = union.child(union.type_id(row));
        if absent_child(child.as_ref(), union.value_offset(row)) {
            continue;
        }
        let ty = arrow_float_scalar_type(child.data_type())?;
        if !seen.contains(&ty) {
            seen.push(ty);
        }
    }
    Some(seen)
}

fn source_float_scalar(field: &Field, values: &dyn Array) -> Option<Vec<ScalarType>> {
    if !field.metadata().is_empty() {
        return None;
    }
    if ListValue::supports_float_union(values.data_type()) {
        let union = values.as_any().downcast_ref::<UnionArray>()?;
        return scan_float_union_scalars(union);
    }
    let scalar = arrow_float_scalar_type(values.data_type())?;
    Some(if value_ops_step::source_scalar_all_null(values.null_count(), values.len()) {
        Vec::new()
    } else {
        vec![scalar]
    })
}

fn primitive_view<T: ArrowPrimitiveType>(values: &dyn Array) -> PrimitiveArray<T> {
    let values = values.as_primitive::<T>();
    let nulls = values.nulls().filter(|nulls| nulls.null_count() != 0).cloned();
    PrimitiveArray::new(values.values().clone(), nulls)
}

fn convert_each_primitive<S: ArrowPrimitiveType, T: ArrowPrimitiveType>(
    values: &dyn Array,
    cast: impl Fn(S::Native) -> T::Native,
) -> PrimitiveArray<T> {
    values.as_primitive::<S>().iter().map(|value| value.map(&cast)).collect()
}

fn convert_float_union<T: ArrowPrimitiveType>(
    values: &dyn Array,
    through: impl Fn(f64) -> T::Native,
) -> Result<PrimitiveArray<T>> {
    let union = values.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
        Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A list of floats has another layout")
    })?;
    let view = ListView::Union(union);
    let same = |child: &dyn Array, row: usize| {
        (child.data_type() == &T::DATA_TYPE).then(|| child.as_primitive::<T>().value(row))
    };
    Ok((0..union.len())
        .map(|row| {
            let child = union.child(union.type_id(row));
            let offset = union.value_offset(row);
            if absent_child(child.as_ref(), offset) { return None; }
            same(child.as_ref(), offset).or_else(|| view.float_component(row).map(&through))
        })
        .collect())
}

fn convert_float<T: ArrowPrimitiveType>(
    values: &dyn Array,
    through: impl Fn(f64) -> T::Native,
    whole: impl Fn(i64) -> T::Native,
) -> Result<PrimitiveArray<T>> {
    if *values.data_type() == T::DATA_TYPE {
        return Ok(convert_each_primitive::<T, T>(values, |number| number));
    }
    if let Some(converted) = convert_primitive_int_to_float::<T>(values, &through, &whole) {
        return Ok(converted);
    }
    convert_fractional::<T>(values, through)
}

fn convert_fractional<T: ArrowPrimitiveType>(values: &dyn Array, through: impl Fn(f64) -> T::Native) -> Result<PrimitiveArray<T>> {
    match values.data_type() {
        DataType::Float16 => Ok(convert_each_primitive::<Float16Type, T>(values, |n| through(n.to_f64()))),
        DataType::Float32 => Ok(convert_each_primitive::<Float32Type, T>(values, |n| through(f64::from(n)))),
        DataType::Float64 => Ok(convert_each_primitive::<Float64Type, T>(values, &through)),
        _ => convert_float_union::<T>(values, through),
    }
}

fn convert_primitive_int_to_float<T: ArrowPrimitiveType>(
    values: &dyn Array,
    through: &impl Fn(f64) -> T::Native,
    whole: &impl Fn(i64) -> T::Native,
) -> Option<PrimitiveArray<T>> {
    Some(match values.data_type() {
        DataType::Int8 => convert_each_primitive::<Int8Type, T>(values, |n| through(f64::from(n))),
        DataType::Int16 => convert_each_primitive::<Int16Type, T>(values, |n| through(f64::from(n))),
        DataType::Int32 => convert_each_primitive::<Int32Type, T>(values, |n| through(f64::from(n))),
        DataType::Int64 => convert_each_primitive::<Int64Type, T>(values, whole),
        _ => return None,
    })
}

/// Three-valued SQL equality in UTC via `rtdb_storage_encoding::order::OrderKey`.
pub fn sql_eq(
    left: &Value,
    right: &Value,
    allocation: &AllocationScope,
) -> Result<Option<bool>> {
    sql_eq_in_timezone(left, right, "UTC", allocation)
}

/// Three-valued SQL equality in `timezone` via `rtdb_storage_encoding::order::OrderKey`.
pub fn sql_eq_in_timezone(
    left: &Value,
    right: &Value,
    timezone: &str,
    _allocation: &AllocationScope,
) -> Result<Option<bool>> {
    if crate::kernel_step::strict_pair_null(matches!(left, Value::Null | Value::Undefined), matches!(right, Value::Null | Value::Undefined)) {
        return Ok(None);
    }
    sql_eq_values(left, right, parse_zone(timezone)?)
}

pub(crate) fn sql_eq_values(left: &Value, right: &Value, zone: rtdb_storage_encoding::zone::ZoneId) -> Result<Option<bool>> {
    if crate::kernel_step::strict_pair_null(matches!(left, Value::Null | Value::Undefined), matches!(right, Value::Null | Value::Undefined)) {
        return Ok(None);
    }
    // A list and a fixed-size list hold their elements alike. A set has no element order, so it never equals a list.
    if let (Value::List(left) | Value::FixedSizeList(left), Value::List(right) | Value::FixedSizeList(right)) = (left, right) {
        return sql_eq_list_views(left.view(), right.view(), zone);
    }
    let ka = OrderKey::from_value(left, zone)?;
    let kb = OrderKey::from_value(right, zone)?;
    Ok(ka.sql_eq(&kb))
}

fn sql_eq_list_views(
    left: ListView<'_>,
    right: ListView<'_>,
    zone: rtdb_storage_encoding::zone::ZoneId,
) -> Result<Option<bool>> {
    if !value_ops_step::sql_list_lengths_equal(left.len(), right.len()) {
        return Ok(Some(false));
    }
    let mut equal = Some(true);
    for (left, right) in left.iter().zip(right.iter()) {
        equal = rtdb_scalar::truth::and(equal, sql_eq_values(left.as_ref(), right.as_ref(), zone)?);
        // A false element decides the conjunction (verified `truth::absorbs`), so the rest is not read.
        if rtdb_scalar::truth::absorbs(true, equal) {
            break;
        }
    }
    Ok(equal)
}

/// Whether GROUP BY, DISTINCT and set operations put two values together, in `timezone` ([`OrderKey::same_sql_group`]).
pub fn same_group_in_timezone(left: &Value, right: &Value, timezone: &str) -> Result<bool> {
    let zone = parse_zone(timezone)?;
    Ok(OrderKey::from_value(left, zone)?.same_sql_group(&OrderKey::from_value(right, zone)?))
}

/// Formats an ordinary Arrow string or floating-point list with SQL `str` semantics.
pub fn arrow_text(cell: ArrowCell<'_>, allocation: &AllocationScope) -> Result<Option<String>> {
    if let Some(text) = cell.utf8() {
        let bytes = value_ops_step::arrow_utf8_reservation_bytes(text.len()).ok_or_else(overflow)?;
        allocation.reserve(bytes)?;
        return Ok(Some(text.to_owned()));
    }
    let Some((view, range)) = cell.float_list_span() else { return Ok(None); };
    let Some(width) = float_list_view_width(view) else { return Ok(None); };
    let bytes = value_ops_step::arrow_float_list_reservation_bytes(range.len(), std::mem::size_of::<Value>(), width)
        .ok_or_else(overflow)?;
    allocation.reserve(bytes)?;
    Ok(float_list_text(view, range))
}

fn float_list_view_width(view: ListView<'_>) -> Option<usize> {
    match view {
        ListView::F32(_) => Some(4),
        ListView::F64(_) => Some(8),
        ListView::Union(array) if dense_float_union_nullable(array.data_type()) => Some(16),
        _ => None,
    }
}

fn dense_float_union_nullable(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Union(fields, UnionMode::Dense)
            if fields.iter().all(|(_, field)| field.data_type() != &DataType::Null || field.is_nullable())
    )
}

pub(crate) fn float_list_text(view: ListView<'_>, range: Range<usize>) -> Option<String> {
    let mut is_float = view.is_float();
    let mut output = String::from("[");
    for (index, row) in range.enumerate() {
        if index != 0 {
            output.push(' ');
        }
        is_float |= append_float_component(&mut output, view.typed_float(row)?);
    }
    output.push(']');
    is_float.then_some(output)
}

/// Evaluates three-valued SQL truth to a filter boolean: `IS TRUE` (verified `truth::tested`), so only
/// `Value::Bool(true)` keeps a row. A value that is neither boolean nor NULL is refused.
pub fn is_true(value: &Value) -> Result<bool> {
    let truth = match value {
        Value::Bool(value) => Some(*value),
        Value::Null | Value::Undefined => None,
        _ => return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Boolean predicate requires a boolean value")),
    };
    Ok(rtdb_scalar::truth::tested(truth, rtdb_scalar::truth::Definite::IsTrue))
}

fn clock_ticks(value: i64, unit: TimeUnit, zoned: bool, timezone: &str) -> Result<Instant> {
    let (seconds, nanos) = crate::date_shift::series_point(value, unit);
    let nanos = u32::try_from(nanos).map_err(|_| overflow())?;
    if zoned {
        Instant::new(seconds, nanos)
    } else {
        let local = CivilDateTime::from_epoch_second(seconds, nanos)?;
        parse_zone(timezone)?.resolve_local(local, None)
    }
}

fn plain_present(cell: ArrowCell<'_>) -> bool {
    cell.field.metadata().is_empty() && !cell.array.is_null(cell.row)
}

fn append_float_component(output: &mut String, component: FloatComponent) -> bool {
    match component {
        FloatComponent::Null => { output.push_str("nil"); return false; }
        FloatComponent::F32(value) => output.push_str(&rtdb_scalar::float_text::java_f32_text(value)),
        FloatComponent::F64(value) => output.push_str(&rtdb_scalar::float_text::java_f64_text(value)),
    }
    true
}
