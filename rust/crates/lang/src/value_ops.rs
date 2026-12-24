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
use num_bigint::{BigInt, Sign};
use num_traits::Zero;
use rtdb_budget::{
    allocation::AllocationScope,
    memory::{MemoryBudget, MemoryReservation},
};
use rtdb_columnar::ArrowCell;
use rtdb_value::{
    calendar::{CivilDate, CivilDateTime},
    decimal_text::DecimalValue,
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
    decimal_shape::{DecimalOp, arithmetic_shape},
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
        return cell
            .utf8()
            .map(|text| {
                let zone = zoned.then(|| parse_zone(timezone)).transpose()?;
                crate::cast::text_timestamp_ticks(text, unit, zone.as_ref())
            })
            .transpose();
    };
    let (raw, source) = match source_unit {
        ArrowUnit::Second => (
            cell.array
                .as_primitive::<TimestampSecondType>()
                .value(cell.row),
            TimeUnit::Second,
        ),
        ArrowUnit::Millisecond => (
            cell.array
                .as_primitive::<TimestampMillisecondType>()
                .value(cell.row),
            TimeUnit::Millisecond,
        ),
        ArrowUnit::Microsecond => (
            cell.array
                .as_primitive::<TimestampMicrosecondType>()
                .value(cell.row),
            TimeUnit::Microsecond,
        ),
        ArrowUnit::Nanosecond => (
            cell.array
                .as_primitive::<TimestampNanosecondType>()
                .value(cell.row),
            TimeUnit::Nanosecond,
        ),
    };
    if zone.is_some() == zoned {
        return crate::cast::timestamp_ticks(raw, source, unit).map(Some);
    }
    let value = Value::timestamp(raw, source, zone.as_ref().map(|z| z.to_string()))?;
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
        principal: "",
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
    let target = match target {
        LogicalType::Maybe(target) => target.as_ref(),
        target => target,
    };
    let LogicalType::List {
        kind: ListKind::List,
        element,
    } = target
    else {
        return Ok(None);
    };
    let target_scalar = match plain_type(element.as_ref()) {
        LogicalType::Scalar(scalar @ (ScalarType::F32 | ScalarType::F64)) => scalar.clone(),
        _ => return Ok(None),
    };
    if !matches!(
        cell.sequence_kind(),
        Some(ListKind::List | ListKind::FixedSizeList(_))
    ) || cell.is_null()?
    {
        return Ok(None);
    }
    let Some((field, values, range)) = cell.sequence_range() else {
        return Ok(None);
    };
    let values = values.slice(range.start, range.len());
    let Some(source) = source_float_scalar(field, values.as_ref()) else {
        return Ok(None);
    };
    if source.is_empty() {
        return Ok(None);
    }
    let (data_type, width) = if target_scalar == ScalarType::F32 {
        (DataType::Float32, 4usize)
    } else {
        (DataType::Float64, 8usize)
    };
    let payload = values.len().checked_mul(width).ok_or_else(overflow)?;
    let validity = values.len().div_ceil(8);
    let visible = if values.null_count() == 0 {
        payload
    } else {
        payload.checked_add(validity).ok_or_else(overflow)?
    };
    let shared = values.data_type() == &data_type
        && backing.is_some_and(|lease| {
            lease.bytes().max(values.get_buffer_memory_size())
                <= visible.saturating_mul(2).saturating_add(4096)
        });
    let array: ArrayRef = if shared {
        allocation.reserve(256)?;
        match target_scalar {
            ScalarType::F32 => Arc::new(primitive_view::<Float32Type>(values.as_ref())),
            _ => Arc::new(primitive_view::<Float64Type>(values.as_ref())),
        }
    } else {
        allocation.reserve(payload.checked_add(validity + 256).ok_or_else(overflow)?)?;
        match target_scalar {
            ScalarType::F32 => {
                let lost = std::cell::Cell::new(false);
                let real = |number: f64| {
                    let real = number as f32;
                    if rtdb_value::numeric::real_is_lost(number, real) { lost.set(true); }
                    real
                };
                let array = convert_float::<Float32Type>(values.as_ref(), real, |n| n as f32)?;
                if lost.get() { return Err(rtdb_value::numeric::past_real()); }
                Arc::new(array)
            }
            _ => Arc::new(convert_float::<Float64Type>(values.as_ref(), |n| n, |n| n as f64)?),
        }
    };
    let element_ty = LogicalType::Scalar(target_scalar);
    let element_ty = if array.null_count() == 0 {
        element_ty
    } else {
        element_ty.maybe()
    };
    Ok(Some((element_ty, array, shared)))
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

fn source_float_scalar(field: &Field, values: &dyn Array) -> Option<Vec<ScalarType>> {
    if !field.metadata().is_empty() {
        return None;
    }
    let scalar = |ty: &DataType| {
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
    };
    match values.data_type() {
        _ if ListValue::supports_float_union(values.data_type()) => {
            let union = values.as_any().downcast_ref::<UnionArray>()?;
            let mut seen = Vec::with_capacity(2);
            for row in 0..union.len() {
                let child = union.child(union.type_id(row));
                if absent_child(child.as_ref(), union.value_offset(row)) {
                    continue;
                }
                let ty = scalar(child.data_type())?;
                if !seen.contains(&ty) {
                    seen.push(ty);
                }
            }
            Some(seen)
        }
        ty => {
            let scalar = scalar(ty)?;
            Some(if values.null_count() == values.len() {
                Vec::new()
            } else {
                vec![scalar]
            })
        }
    }
}

fn primitive_view<T: ArrowPrimitiveType>(values: &dyn Array) -> PrimitiveArray<T> {
    let values = values.as_primitive::<T>();
    let nulls = values.nulls().filter(|nulls| nulls.null_count() != 0).cloned();
    PrimitiveArray::new(values.values().clone(), nulls)
}

fn convert_float<T: ArrowPrimitiveType>(
    values: &dyn Array,
    through: impl Fn(f64) -> T::Native,
    whole: impl Fn(i64) -> T::Native,
) -> Result<PrimitiveArray<T>> {
    fn each<S: ArrowPrimitiveType, T: ArrowPrimitiveType>(
        values: &dyn Array,
        cast: impl Fn(S::Native) -> T::Native,
    ) -> PrimitiveArray<T> {
        values
            .as_primitive::<S>()
            .iter()
            .map(|value| value.map(&cast))
            .collect()
    }
    let same = |child: &dyn Array, row: usize| {
        (child.data_type() == &T::DATA_TYPE).then(|| child.as_primitive::<T>().value(row))
    };
    Ok(match values.data_type() {
        ty if *ty == T::DATA_TYPE => each::<T, T>(values, |number| number),
        DataType::Int8 => each::<Int8Type, T>(values, |number| through(f64::from(number))),
        DataType::Int16 => each::<Int16Type, T>(values, |number| through(f64::from(number))),
        DataType::Int32 => each::<Int32Type, T>(values, |number| through(f64::from(number))),
        DataType::Int64 => each::<Int64Type, T>(values, &whole),
        DataType::Float16 => each::<Float16Type, T>(values, |number| through(number.to_f64())),
        DataType::Float32 => each::<Float32Type, T>(values, |number| through(f64::from(number))),
        DataType::Float64 => each::<Float64Type, T>(values, &through),
        _ => {
            let union = values
                .as_any()
                .downcast_ref::<UnionArray>()
                .ok_or_else(|| {
                    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, "A list of floats has another layout")
                })?;
            let view = ListView::Union(union);
            (0..union.len())
                .map(|row| {
                    let child = union.child(union.type_id(row));
                    let offset = union.value_offset(row);
                    if absent_child(child.as_ref(), offset) {
                        return None;
                    }
                    same(child.as_ref(), offset).or_else(|| view.float_component(row).map(&through))
                })
                .collect()
        }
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
        let (left, right) = (left.view(), right.view());
        if left.len() != right.len() { return Ok(Some(false)); }
        let mut equal = Some(true);
        for (left, right) in left.iter().zip(right.iter()) {
            equal = rtdb_value::truth::and(equal, sql_eq_values(left.as_ref(), right.as_ref(), zone)?);
            // A false element decides the conjunction (verified `truth::absorbs`), so the rest is not read.
            if rtdb_value::truth::absorbs(true, equal) {
                break;
            }
        }
        return Ok(equal);
    }
    let ka = OrderKey::from_value(left, zone)?;
    let kb = OrderKey::from_value(right, zone)?;
    Ok(ka.sql_eq(&kb))
}

/// Whether GROUP BY, DISTINCT and set operations put two values together, in `timezone` ([`OrderKey::same_sql_group`]).
pub fn same_group_in_timezone(left: &Value, right: &Value, timezone: &str) -> Result<bool> {
    let zone = parse_zone(timezone)?;
    Ok(OrderKey::from_value(left, zone)?.same_sql_group(&OrderKey::from_value(right, zone)?))
}

fn coefficient(value: &DecimalValue) -> BigInt {
    BigInt::from_signed_bytes_be(&value.unscaled)
}

fn digits(value: &BigInt) -> usize {
    value.to_str_radix(10).trim_start_matches('-').len()
}

fn power10(exponent: i64) -> Result<BigInt> {
    Ok(BigInt::from(10u8).pow(u32::try_from(exponent).map_err(|_| overflow())?))
}

fn physical_digits(bit_width: u16) -> Result<usize> {
    match bit_width {
        32 => Ok(10),
        64 => Ok(19),
        128 => Ok(39),
        256 => Ok(77),
        _ => Err(overflow()),
    }
}

/// The decimal with the opposite sign, or without its sign, at the same precision and scale.
pub(crate) fn decimal_sign(value: &DecimalValue, absolute: bool) -> Result<DecimalValue> {
    let coefficient = coefficient(value);
    if absolute && coefficient.sign() != Sign::Minus { return Ok(value.clone()); }
    store_coefficient(-coefficient, value.precision, value.scale, value.bit_width)
}

pub(crate) fn store_coefficient(
    value: BigInt,
    precision: i32,
    scale: i32,
    bit_width: u16,
) -> Result<DecimalValue> {
    physical_digits(bit_width)?;
    let bytes = value.to_signed_bytes_be();
    let width = usize::from(bit_width / 8);
    if bytes.len() > width {
        return Err(overflow());
    }
    let mut padded = vec![if value.sign() == Sign::Minus { 0xff } else { 0 }; width - bytes.len()];
    padded.extend(bytes);
    DecimalValue::new(padded, precision, scale, bit_width)
}

fn align(value: BigInt, shift: i64, maximum: usize) -> Result<BigInt> {
    if value.is_zero() {
        return Ok(value);
    }
    if digits(&value) as i64 + shift > maximum as i64 {
        return Err(overflow());
    }
    Ok(value * power10(shift)?)
}

/// The five operators over exact numbers.
#[derive(Clone, Copy)]
pub(crate) enum DecimalArithmetic { Add, Subtract, Multiply, Divide, Remainder }

/// `+ - * / %` over exact numbers when one of them is a decimal, else none. The result has the type that the plan gives
/// it: [`arithmetic_shape`], and for `%` [`crate::types::remainder_type`]. A result with more digits than the precision of
/// that type is an overflow.
pub(crate) fn decimal_arithmetic(op: DecimalArithmetic, left: &Value, right: &Value) -> Option<Result<Value>> {
    fn parts(value: &Value) -> Option<(BigInt, i32, i32)> {
        match value {
            Value::Decimal(value) => Some((coefficient(value), value.precision, value.scale)),
            Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) => {
                let value = rtdb_value::numeric::integer(value)?;
                Some((BigInt::from(value), 32, 0))
            }
            _ => None,
        }
    }

    if !matches!(left, Value::Decimal(_)) && !matches!(right, Value::Decimal(_)) {
        return None;
    }
    let (one, other) = (parts(left)?, parts(right)?);
    Some(if matches!(op, DecimalArithmetic::Remainder) {
        crate::types::remainder_type(&left.logical_type(), &right.logical_type())
            .ok_or_else(overflow)
            .and_then(|common| decimal_remainder((one.0, one.2), (other.0, other.2), &common))
    } else {
        decimal_result(op, one, other)
    })
}

fn decimal_result(op: DecimalArithmetic, left: (BigInt, i32, i32), right: (BigInt, i32, i32)) -> Result<Value> {
    let shaped = match op {
        DecimalArithmetic::Multiply => DecimalOp::Product,
        DecimalArithmetic::Divide => DecimalOp::Quotient,
        _ => DecimalOp::Sum,
    };
    let shape = arithmetic_shape(shaped, (left.1, left.2), (right.1, right.2)).ok_or_else(overflow)?;
    let (left_shift, right_shift) = (i64::from(shape.scale) - i64::from(left.2), i64::from(shape.scale) - i64::from(right.2));
    let coefficient = match op {
        DecimalArithmetic::Multiply => left.0 * right.0,
        DecimalArithmetic::Divide => decimal_quotient(left.0, right.0, left_shift + i64::from(right.2))?,
        _ => {
            // Operands of opposite signs may cancel, so each is aligned within all digits of 256 bits.
            let left = align(left.0, left_shift, physical_digits(256)?)?;
            let right = align(right.0, right_shift, physical_digits(256)?)?;
            if matches!(op, DecimalArithmetic::Subtract) { left - right } else { left + right }
        }
    };
    within_precision(coefficient, shape.precision, shape.scale, shape.bit_width)
}

/// The decimal of this type, or an overflow where the number has more digits than the precision.
fn within_precision(coefficient: BigInt, precision: i32, scale: i32, bit_width: u16) -> Result<Value> {
    if !coefficient.is_zero() && digits(&coefficient) as i64 > i64::from(precision) { return Err(overflow()); }
    Ok(Value::Decimal(store_coefficient(coefficient, precision, scale, bit_width)?))
}

fn zero_divisor() -> Anomaly {
    Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "data exception - division by zero")
}

/// The whole number nearest to `dividend * 10^shift / divisor`, a half away from zero.
fn decimal_quotient(dividend: BigInt, divisor: BigInt, shift: i64) -> Result<BigInt> {
    if divisor.is_zero() { return Err(zero_divisor()); }
    if dividend.is_zero() { return Ok(dividend); }
    let (dividend, divisor) = if shift >= 0 {
        // A result past the digits of 256 bits is refused before its power of ten is built.
        if digits(&dividend) as i64 + shift > digits(&divisor) as i64 + physical_digits(256)? as i64 + 1 { return Err(overflow()); }
        (dividend * power10(shift)?, divisor)
    } else {
        // Below a tenth of the last digit, the nearest whole number is zero.
        if -shift > digits(&dividend) as i64 + 1 { return Ok(BigInt::zero()); }
        (dividend, divisor * power10(-shift)?)
    };
    let (quotient, rest) = (&dividend / &divisor, &dividend % &divisor);
    if rest.magnitude() * 2u8 < *divisor.magnitude() { return Ok(quotient); }
    Ok(if dividend.sign() == divisor.sign() { quotient + 1 } else { quotient - 1 })
}

/// What the truncated quotient leaves, with the sign of the dividend, as a decimal of the type `common`.
fn decimal_remainder(left: (BigInt, i32), right: (BigInt, i32), common: &LogicalType) -> Result<Value> {
    let LogicalType::Scalar(ScalarType::Decimal { precision, scale, bit_width }) = common else { return Err(overflow()); };
    if right.0.is_zero() { return Err(zero_divisor()); }
    let finer = left.1.max(right.1);
    let most = 2 * physical_digits(256)?;
    let dividend = align(left.0, i64::from(finer) - i64::from(left.1), most)?;
    let rest = dividend % align(right.0, i64::from(finer) - i64::from(right.1), most)?;
    let shift = i64::from(*scale) - i64::from(finer);
    let coefficient = if shift >= 0 {
        align(rest, shift, most)?
    } else if rest.is_zero() {
        rest
    } else {
        // A common type with fewer fraction digits than an operand takes the remainder only where it loses none.
        if -shift > most as i64 { return Err(overflow()); }
        let power = power10(-shift)?;
        if !(&rest % &power).is_zero() { return Err(overflow()); }
        rest / power
    };
    within_precision(coefficient, *precision, *scale, *bit_width)
}

/// What a decimal adds to a sum at `scale`: its coefficient there, in 256 bits of two's complement, the lowest limb
/// first. One that needs more bits is an overflow by itself, whatever stands beside it.
pub fn decimal_term(input: &DecimalValue, scale: i32) -> Result<[u64; 4]> {
    let most = physical_digits(256)?;
    physical_digits(input.bit_width)?;
    if input.unscaled.len() != usize::from(input.bit_width / 8) || input.scale > scale {
        return Err(overflow());
    }
    if input.scale == scale {
        return limbs(&input.unscaled);
    }
    limbs(&align(coefficient(input), i64::from(scale) - i64::from(input.scale), most)?.to_signed_bytes_be())
}

/// The total of a sum as a decimal of this type, or an overflow where its width does not hold the total.
pub fn decimal_total(total: [u64; 4], precision: i32, scale: i32, bit_width: u16) -> Result<DecimalValue> {
    let bytes: Vec<u8> = total.iter().rev().flat_map(|limb| limb.to_be_bytes()).collect();
    store_coefficient(BigInt::from_signed_bytes_be(&bytes), precision, scale, bit_width)
}

/// The limbs of a two's complement number, the lowest first, from its bytes, the highest first.
fn limbs(bytes: &[u8]) -> Result<[u64; 4]> {
    if bytes.len() > 32 { return Err(overflow()); }
    let sign = if bytes.first().is_some_and(|first| *first >= 0x80) { u64::MAX } else { 0 };
    let mut limbs = [sign; 4];
    for (limb, part) in limbs.iter_mut().zip(bytes.rchunks(8)) {
        *limb = part.iter().fold(sign, |number, byte| number << 8 | u64::from(*byte));
    }
    Ok(limbs)
}

/// Rounds a decimal to binary64, retaining signed underflow and IEEE infinities.
pub fn decimal_to_f64(value: &DecimalValue) -> f64 {
    rtdb_value::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale)
}

/// Formats an ordinary Arrow string or floating-point list with SQL `str` semantics.
pub fn arrow_text(cell: ArrowCell<'_>, allocation: &AllocationScope) -> Result<Option<String>> {
    if let Some(text) = cell.utf8() {
        allocation.reserve(
            text.len()
                .checked_mul(4)
                .and_then(|bytes| bytes.checked_add(4096))
                .ok_or_else(overflow)?,
        )?;
        return Ok(Some(text.to_owned()));
    }
    let Some((view, range)) = cell.float_list_span() else {
        return Ok(None);
    };
    let width = match view {
        ListView::F32(_) => 4usize,
        ListView::F64(_) => 8usize,
        ListView::Union(array)
            if matches!(
                array.data_type(),
                DataType::Union(fields, UnionMode::Dense)
                    if fields
                        .iter()
                        .all(|(_, field)| field.data_type() != &DataType::Null || field.is_nullable())
            ) =>
        {
            16usize
        }
        _ => return Ok(None),
    };
    let bytes = range
        .len()
        .checked_mul(4096 + 64 * (std::mem::size_of::<Value>() + width))
        .and_then(|bytes| bytes.checked_add(8192))
        .ok_or_else(overflow)?;
    allocation.reserve(bytes)?;
    Ok(float_list_text(view, range))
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
