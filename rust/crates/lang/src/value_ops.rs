//! Pure value-level query-language helpers: timezone/timestamp conversion, scalar casts,
//! SQL equality via `rtdb_value::order::OrderKey`, decimal arithmetic helpers, Arrow cell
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
use num_bigint::BigUint;
use num_traits::Zero;
use rtdb_budget::{
    allocation::AllocationScope,
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_columnar::ArrowCell;
use rtdb_value::{
    calendar::{CivilDate, CivilDateTime},
    decimal_text::{DecimalValue, decimal_spelling},
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    instant_text::Instant,
    list_value::{FloatComponent, ListValue, ListView},
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    order::OrderKey,
    sql_time::{parse_query_clock, parse_timestamp},
    timestamp::Timestamp,
    value::Value,
    zone::ZoneId,
};

use crate::{
    CastPlan, CastTarget, EmptyCatalogNames, EvalContext, NeverCancelled, StatementInstant,
    decimal_bytes, decimal_digits,
    decimal_row::{self, DecimalFault, Exact, Parts, Toward},
    decimal_shape::DecimalShape,
    operator_type::Arithmetic,
    value_ops_step,
    wide::Wide,
};

fn overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "Arithmetic or size overflow")
}

fn parse_zone(timezone: &str) -> Result<ZoneId> {
    ZoneId::parse(timezone)
}

/// Validates and canonicalizes an IANA or fixed-offset timezone string.
pub fn normalize_timezone(timezone: &str) -> Result<String> {
    Ok(parse_zone(timezone)?.to_string())
}

/// Converts a temporal or text [`Value`] into a microsecond [`Timestamp`] in `timezone`.
pub fn timestamp_micros(value: &Value, timezone: &str) -> Result<Timestamp> {
    match value {
        Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
            query_clock_instant(value, timezone)?.as_micros()
        }
        Value::Timestamp {
            value,
            unit,
            timezone: Some(_), ..
        } => unit.timestamp_micros(*value),
        Value::Timestamp {
            value,
            unit,
            timezone: None, ..
        } => {
            let instant = query_clock_instant(
                &Value::timestamp(*value, *unit, None)?,
                timezone,
            )?;
            instant.as_micros()
        }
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
            let hz = unit.units_per_second();
            let seconds = value.div_euclid(hz);
            let nanos = (value.rem_euclid(hz) * (1_000_000_000 / hz)) as u32;
            if source_zone.is_some() {
                Instant::new(seconds, nanos)
            } else {
                let local = CivilDateTime::from_epoch_second(seconds, nanos)?;
                parse_zone(timezone)?.resolve_local(local, None)
            }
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
    if !cell.field.metadata().is_empty() || cell.array.is_null(cell.row) {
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
    let Some((field, values, range)) = cell.sequence_range() else { return Ok(None); };
    let values = values.slice(range.start, range.len());
    let Some(source) = source_float_scalar(field, values.as_ref()) else { return Ok(None); };
    if source.is_empty() { return Ok(None); }
    Ok(Some(values))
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
        if rtdb_value::numeric::real_is_lost(number, real) { lost.set(true); }
        real
    };
    let array = convert_float::<Float32Type>(values, real, |n| n as f32)?;
    if lost.get() { return Err(rtdb_value::numeric::past_real()); }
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
    Some(match ty {
        DataType::Int8 => ScalarType::I8,
        DataType::Int16 => ScalarType::I16,
        DataType::Int32 => ScalarType::I32,
        DataType::Int64 => ScalarType::I64,
        DataType::Float16 => ScalarType::F16,
        DataType::Float32 => ScalarType::F32,
        DataType::Float64 => ScalarType::F64,
        _ => return None,
    })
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

/// Three-valued SQL equality in UTC via `rtdb_value::order::OrderKey`.
pub fn sql_eq(
    left: &Value,
    right: &Value,
    allocation: &AllocationScope,
) -> Result<Option<bool>> {
    sql_eq_in_timezone(left, right, "UTC", allocation)
}

/// Three-valued SQL equality in `timezone` via `rtdb_value::order::OrderKey`.
pub fn sql_eq_in_timezone(
    left: &Value,
    right: &Value,
    timezone: &str,
    _allocation: &AllocationScope,
) -> Result<Option<bool>> {
    if matches!(left, Value::Null | Value::Undefined) || matches!(right, Value::Null | Value::Undefined) {
        return Ok(None);
    }
    sql_eq_values(left, right, parse_zone(timezone)?)
}

pub(crate) fn sql_eq_values(left: &Value, right: &Value, zone: rtdb_value::zone::ZoneId) -> Result<Option<bool>> {
    if matches!(left, Value::Null | Value::Undefined) || matches!(right, Value::Null | Value::Undefined) {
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
    zone: rtdb_value::zone::ZoneId,
) -> Result<Option<bool>> {
    if !value_ops_step::sql_list_lengths_equal(left.len(), right.len()) {
        return Ok(Some(false));
    }
    let mut equal = Some(true);
    for (left, right) in left.iter().zip(right.iter()) {
        equal = rtdb_value::truth::and(equal, sql_eq_values(left.as_ref(), right.as_ref(), zone)?);
        // A false element decides the conjunction (verified `truth::absorbs`), so the rest is not read.
        if rtdb_value::truth::absorbs(true, equal) {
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

/// The decimal with the opposite sign, or without its sign, at the same precision and scale.
pub(crate) fn decimal_sign(value: &DecimalValue, absolute: bool) -> Result<DecimalValue> {
    let shape = DecimalShape { precision: value.precision, scale: value.scale, bit_width: value.bit_width };
    // A stored coefficient can have more digits than its type says, so only the width limits it. 78 digits are past each.
    let width = DecimalShape { precision: 78, ..shape };
    decimal_of(decimal_row::sign_changed(limbs(&value.unscaled)?, absolute, width).ok_or_else(overflow)?, shape)
}

/// The whole number beside a decimal, with its precision and at [`decimal_row::whole_scale`]. No decimal is refused.
pub(crate) fn decimal_whole(value: &DecimalValue, to: Toward) -> Result<DecimalValue> {
    let limbs = limbs(&value.unscaled)?;
    let (quotient, rest) = divided(decimal_row::whole_parts(limbs, value.scale));
    let whole = decimal_row::whole_of(limbs, value.scale, to, &quotient, &rest).ok_or_else(no_division)?;
    let scale = decimal_row::whole_scale(value.scale);
    decimal_of(whole, DecimalShape { precision: value.precision, scale, bit_width: value.bit_width })
}

fn no_division() -> Anomaly { Anomaly::from_code(crate::errors::DECIMAL_DIVISION, "A decimal division gave no quotient") }

/// The coefficient in two's complement bytes at `scale`, as a decimal of this type, or an overflow where the type does not
/// hold it.
pub(crate) fn decimal_at(unscaled: &[u8], scale: i32, shape: DecimalShape) -> Result<DecimalValue> {
    let number = Exact { limbs: limbs(unscaled)?, scale };
    let (quotient, rest) = divided(decimal_row::quotient_parts(number, decimal_row::one(), shape.scale));
    decimal_of(decimal_row::rescaled(number, shape, &quotient, &rest).map_err(refused)?, shape)
}

/// The number that a decimal text writes, as a decimal of this type, or an overflow where the type does not hold it.
pub(crate) fn decimal_from_text(text: &str, shape: DecimalShape) -> Result<DecimalValue> {
    let spelling = decimal_spelling(text)?;
    let limbs = decimal_digits::coefficient_of(spelling.ascii().as_bytes(), spelling.scale(), shape);
    decimal_of(limbs.ok_or_else(overflow)?, shape)
}

fn refused(fault: DecimalFault) -> Anomaly {
    match fault {
        DecimalFault::ByZero => Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "data exception - division by zero"),
        DecimalFault::Overflow => overflow(),
        DecimalFault::NoDivision => no_division(),
    }
}

/// `+ - * / %` over exact numbers, as the decimal `gives`. A result with more digits than its precision is an overflow.
pub(crate) fn decimal_arithmetic(op: Arithmetic, left: &Value, right: &Value, gives: &ScalarType) -> Result<Value> {
    let exact = |value: &Value| match value {
        Value::Decimal(value) => limbs(&value.unscaled).map(|limbs| Exact { limbs, scale: value.scale }).map(Some),
        _ => rtdb_value::numeric::integer(value).map(|value| {
            limbs(&value.to_be_bytes()).map(|limbs| Exact { limbs, scale: 0 })
        }).transpose(),
    };
    let (ScalarType::Decimal { precision, scale, bit_width }, Some(left), Some(right)) = (gives, exact(left)?, exact(right)?) else {
        return Err(Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "Decimal arithmetic takes exact numbers"));
    };
    let shape = DecimalShape { precision: *precision, scale: *scale, bit_width: *bit_width };
    let result = match op {
        Arithmetic::Add => decimal_row::total_of(left, right, false, shape),
        Arithmetic::Subtract => decimal_row::total_of(left, right, true, shape),
        Arithmetic::Multiply => decimal_row::product_of(left, right, shape),
        Arithmetic::Divide => {
            let (quotient, rest) = divided(decimal_row::quotient_parts(left, right, shape.scale));
            decimal_row::quotient_of(left, right, shape, &quotient, &rest)
        }
        Arithmetic::Remainder => {
            let (quotient, rest) = divided(decimal_row::remainder_parts(left, right));
            decimal_row::remainder_of(left, right, shape, &quotient, &rest)
        }
    };
    decimal_of(result.map_err(refused)?, shape).map(Value::Decimal)
}

/// Quotient and rest of the two numbers. Nothing here is under contract: `decimal_row` tests the answer before it uses it.
fn divided(parts: Parts) -> (Wide, Wide) {
    let none = ([0; 10], [0; 10]);
    let Parts::Both { dividend, divisor } = parts else { return none; };
    let number = |limbs: Wide| BigUint::from_slice(&limbs.iter().flat_map(|limb| [*limb as u32, (*limb >> 32) as u32]).collect::<Vec<_>>());
    let (dividend, divisor) = (number(dividend), number(divisor));
    if divisor.is_zero() { return none; }
    let wide = |number: BigUint| {
        let mut out = [0; 10];
        for (limb, digit) in out.iter_mut().zip(number.iter_u64_digits()) { *limb = digit; }
        out
    };
    (wide(&dividend / &divisor), wide(&dividend % &divisor))
}

/// The decimal of this type with the coefficient that the limbs spell, or an overflow where its width does not hold it.
fn decimal_of(limbs: [u64; 4], shape: DecimalShape) -> Result<DecimalValue> {
    let bytes = decimal_bytes::bytes_of(limbs, shape.bit_width).ok_or_else(overflow)?;
    DecimalValue::new(bytes, shape.precision, shape.scale, shape.bit_width)
}

/// What a decimal adds to a sum at `scale`: its coefficient there, in 256 bits of two's complement, the lowest limb
/// first. One that needs more bits is an overflow by itself, whatever stands beside it.
pub fn decimal_term(input: &DecimalValue, scale: i32) -> Result<[u64; 4]> {
    if !value_ops_step::decimal_term_valid(input.unscaled.len(), input.bit_width, input.scale, scale) {
        return Err(overflow());
    }
    let delta = value_ops_step::decimal_term_scale_delta(input.scale, scale);
    decimal_row::at_more_places(limbs(&input.unscaled)?, delta).ok_or_else(overflow)
}

/// The total of a sum as a decimal of this type, or an overflow where its width does not hold the total.
pub fn decimal_total(total: [u64; 4], precision: i32, scale: i32, bit_width: u16) -> Result<DecimalValue> {
    decimal_of(total, DecimalShape { precision, scale, bit_width })
}

fn limbs(bytes: &[u8]) -> Result<[u64; 4]> { decimal_bytes::limbs_of(bytes).ok_or_else(overflow) }

/// Rounds a decimal to binary64, retaining signed underflow and IEEE infinities.
pub fn decimal_to_f64(value: &DecimalValue) -> f64 {
    rtdb_value::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale)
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
        match view.typed_float(row)? {
            FloatComponent::Null => output.push_str("nil"),
            FloatComponent::F32(value) => {
                is_float = true;
                output.push_str(&rtdb_value::float_text::java_f32_text(value));
            }
            FloatComponent::F64(value) => {
                is_float = true;
                output.push_str(&rtdb_value::float_text::java_f64_text(value));
            }
        }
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
    Ok(rtdb_value::truth::tested(truth, rtdb_value::truth::Definite::IsTrue))
}
