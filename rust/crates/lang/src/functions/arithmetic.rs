//! Arithmetic and mathematical scalar callables (Pass I §3.2).


use arrow_array::{PrimitiveArray, types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type}};
use rtdb_columnar::ChargedColumn;

use rtdb_value::{
    calendar::CivilDateTime,
    coercion::Width,
    division::{self, Refusal},
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    extremum,
    instant_text::Instant,
    logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit},
    numeric::{floating_value, integer, integer_cell, number},
    numeric_list::NumericCell,
    order::compare_extremum_values,
    temporal_text::{interval_parts, nanos},
    value::Value,
    whole_part::nearest_whole,
};

use crate::arrow_kernel::{NumericInput, SignedInput, check_row, primitive, primitive_column};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::errors::overflow;
use crate::integer_result::{common_width, result_width};
use crate::kernel::{Kernel, Operand, RowFn};
use crate::operator_type::{Arithmetic, Computation};
use crate::types::{arithmetic_result, operator_over};
use crate::volatility::Volatility;

fn div_zero() -> Anomaly {
    Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "data exception - division by zero")
}

fn type_mismatch(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn signed_width(value: &Value) -> Option<Width> {
    match value {
        Value::I8(_) => Some(Width::W8),
        Value::I16(_) => Some(Width::W16),
        Value::I32(_) => Some(Width::W32),
        Value::I64(_) => Some(Width::W64),
        _ => None,
    }
}

/// `left op right` over whole numbers. The result has the longer type of the two, or the shortest one that holds it.
fn integers(op: Arithmetic, a: &Value, b: &Value) -> Result<Value> {
    let (Some(ia), Some(ib)) = (integer(a), integer(b)) else { return Err(type_mismatch("Arithmetic requires numeric operands")); };
    let out = match op {
        Arithmetic::Add => ia.checked_add(ib).ok_or_else(overflow),
        Arithmetic::Subtract => ia.checked_sub(ib).ok_or_else(overflow),
        Arithmetic::Multiply => ia.checked_mul(ib).ok_or_else(overflow),
        Arithmetic::Divide => integer_div(ia, ib),
        Arithmetic::Remainder => integer_mod(ia, ib),
    }?;
    // An unsigned operand has no signed width, and its result is a BIGINT.
    let (left, right) = (signed_width(a).unwrap_or(Width::W64), signed_width(b).unwrap_or(Width::W64));
    let ty = match result_width(left, right, out)? {
        Width::W8 => ScalarType::I8,
        Width::W16 => ScalarType::I16,
        Width::W32 => ScalarType::I32,
        Width::W64 => ScalarType::I64,
    };
    integer_cell(out, &ty).map(NumericCell::into_value)
}

/// `left op right` over two numbers of which one is a float, rounded once to `gives`.
fn floats(op: Arithmetic, a: &Value, b: &Value, gives: &ScalarType) -> Result<Value> {
    let (Some(a), Some(b)) = (number(a), number(b)) else { return Err(type_mismatch("Arithmetic requires numeric operands")); };
    let out = match op {
        Arithmetic::Add => a + b,
        Arithmetic::Subtract => a - b,
        Arithmetic::Multiply => a * b,
        Arithmetic::Divide => float_div(a, b)?,
        Arithmetic::Remainder => float_mod(a, b)?,
    };
    Ok(floating_value(out, gives))
}

/// The sum or the difference of the three parts of two intervals.
fn intervals(op: Arithmetic, left: &Value, right: &Value, gives: &ScalarType) -> Result<Value> {
    let (Some((lm, ld, ln)), Some((rm, rd, rn))) = (interval_parts(left), interval_parts(right)) else {
        return Err(type_mismatch("Interval arithmetic requires interval operands"));
    };
    let (months, days, nanoseconds) = if op == Arithmetic::Subtract {
        (lm.checked_sub(rm), ld.checked_sub(rd), ln.checked_sub(rn))
    } else {
        (lm.checked_add(rm), ld.checked_add(rd), ln.checked_add(rn))
    };
    let (months, days) = (months.ok_or_else(overflow)?, days.ok_or_else(overflow)?);
    let nanoseconds = nanoseconds.ok_or_else(overflow)?;
    match gives {
        ScalarType::Interval(IntervalUnit::YearMonth) => Ok(Value::IntervalYearMonth(months)),
        ScalarType::Interval(IntervalUnit::MonthDayNano) => Ok(Value::IntervalMonthDayNano { months, days, nanoseconds }),
        ScalarType::IntervalMonthDayMicro => Ok(Value::IntervalMonthDayMicro { months, days, nanoseconds }),
        _ => Err(type_mismatch("Interval arithmetic requires interval operands")),
    }
}

/// The nanoseconds of a value that counts ticks.
fn ticks_in_nanos(value: &Value) -> Result<i128> {
    match value {
        Value::Timestamp { value, unit, .. } | Value::Time { value, unit, .. } | Value::Duration { value, unit } => Ok(nanos(*value, *unit)),
        _ => Err(type_mismatch("Time arithmetic requires a timestamp, a time or a duration")),
    }
}

/// The sum or the difference of two values that count ticks, as the duration `gives`.
fn duration(op: Arithmetic, left: &Value, right: &Value, gives: &ScalarType) -> Result<Value> {
    let ScalarType::Duration(unit) = gives else { return Err(type_mismatch("Time arithmetic must give a duration")); };
    let (left, right) = (ticks_in_nanos(left)?, ticks_in_nanos(right)?);
    let nanoseconds = if op == Arithmetic::Subtract { left - right } else { left + right };
    Ok(Value::Duration { value: timestamp_ticks(nanoseconds, *unit)?, unit: *unit })
}

fn scaled(left: &Value, right: &Value) -> Result<Value> {
    let (value, factor) = match (integer(left), integer(right)) {
        (Some(factor), None) => (right, factor),
        (None, Some(factor)) => (left, factor),
        _ => return Err(type_mismatch("Scaling requires one integer")),
    };
    match value {
        Value::Duration { value, unit } => {
            let ticks = i128::from(*value).checked_mul(factor).and_then(|ticks| i64::try_from(ticks).ok()).ok_or_else(overflow)?;
            Ok(Value::Duration { value: ticks, unit: *unit })
        }
        _ => scale_interval(value, factor),
    }
}

/// `left op right` for two values of any type: the computation that the table names, with the type that it gives.
fn operate(op: Arithmetic, args: &[Value]) -> Result<Value> {
    let [left, right] = args else { return Err(type_mismatch("Binary arithmetic expects 2 arguments")); };
    if is_null(left) || is_null(right) { return Ok(Value::Null); }
    let refused = || type_mismatch("The operator does not take these types");
    let (LogicalType::Scalar(left_type), LogicalType::Scalar(right_type)) = (left.logical_type(), right.logical_type()) else {
        return Err(refused());
    };
    let Some((computation, gives)) = operator_over(op, &left_type, &right_type) else {
        let numbers = crate::types::is_numeric_scalar(&left_type) && crate::types::is_numeric_scalar(&right_type);
        return Err(if numbers { overflow() } else { refused() });
    };
    match computation {
        Computation::Integers => integers(op, left, right),
        Computation::Floats => floats(op, left, right, &gives),
        Computation::Decimals => crate::value_ops::decimal_arithmetic(op, left, right, &gives),
        Computation::MovedTimestamp | Computation::MovedDate => shift_timestamp(op, left, right, gives),
        Computation::BetweenTimestamps | Computation::BetweenTimes | Computation::Durations => duration(op, left, right, &gives),
        Computation::BetweenDates => date_difference(left, right),
        Computation::Intervals => intervals(op, left, right, &gives),
        Computation::ScaledDuration | Computation::ScaledInterval => scaled(left, right),
    }
}

fn eval_add(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Add, args) }

fn eval_sub(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Subtract, args) }

fn eval_mul(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Multiply, args) }

fn scalar_operand(ty: &LogicalType) -> Option<ScalarType> {
    match ty.unencoded() {
        LogicalType::Scalar(scalar) => Some(scalar),
        LogicalType::Maybe(inner) => match *inner {
            LogicalType::Scalar(scalar) => Some(scalar),
            _ => None,
        },
        _ => None,
    }
}

fn timestamp_ticks(nanoseconds: i128, unit: TimeUnit) -> Result<i64> {
    let nanos_per_tick = 1_000_000_000 / i128::from(unit.units_per_second());
    i64::try_from(nanoseconds.div_euclid(nanos_per_tick)).map_err(|_| overflow())
}

fn calendar_shift(value: i64, unit: TimeUnit, timezone: Option<&str>, months: i64, days: i64) -> Result<i128> {
    let zone = timezone.map_or_else(|| Ok(rtdb_value::zone::ZoneId::utc()), super::temporal::truncation_zone)?;
    let ticks_per_second = unit.units_per_second();
    let seconds = value.div_euclid(ticks_per_second);
    let subsecond = value.rem_euclid(ticks_per_second) * (1_000_000_000 / ticks_per_second);
    let instant = Instant::new(seconds, subsecond as u32)?;
    let local = zone.local_datetime(instant)?;
    let target = CivilDateTime::new(local.date().plus_months(months)?.plus_days(days)?, local.nano_of_day())?;
    let shifted = zone.resolve_local(target, Some(zone.offset_at(seconds)?))?;
    Ok(i128::from(shifted.seconds()) * 1_000_000_000 + i128::from(shifted.nanos()))
}

/// The ticks of a timestamp, or of the midnight of a date. None for an offset.
fn moved_ticks(value: &Value) -> Result<Option<(i64, TimeUnit)>> {
    if let Value::Timestamp { value, unit, .. } = value { return Ok(Some((*value, *unit))); }
    let Some(day) = value.date_days() else { return Ok(None); };
    Ok(Some((TimeUnit::Microsecond.midnight_ticks(day)?, TimeUnit::Microsecond)))
}

/// A timestamp, or the midnight of a date, moved by a duration or an interval, as the timestamp `gives`.
fn shift_timestamp(op: Arithmetic, left: &Value, right: &Value, gives: ScalarType) -> Result<Value> {
    let ScalarType::Timestamp { unit: output, timezone } = gives else {
        return Err(type_mismatch("Timestamp offset must preserve the timestamp type"));
    };
    let ((value, unit), offset) = match (moved_ticks(left)?, moved_ticks(right)?) {
        (Some(base), None) => (base, right),
        (None, Some(base)) => (base, left),
        _ => return Err(type_mismatch("Timestamp arithmetic requires one timestamp or date")),
    };
    let direction = if op == Arithmetic::Subtract { -1 } else { 1 };
    let (base, offset) = if let Value::Duration { value: offset, unit: duration_unit } = offset {
        (nanos(value, unit), nanos(*offset, *duration_unit))
    } else {
        let (months, days, subday) = interval_parts(offset)
            .ok_or_else(|| type_mismatch("Timestamp offset must be a duration or interval"))?;
        let base = if months == 0 && days == 0 {
            nanos(value, unit)
        } else {
            calendar_shift(value, unit, timezone.as_deref(), i64::from(months) * direction, i64::from(days) * direction)?
        };
        (base, i128::from(subday))
    };
    let value = timestamp_ticks(base + offset * i128::from(direction), output)?;
    Value::timestamp(value, output, timezone)
}

fn date_difference(left: &Value, right: &Value) -> Result<Value> {
    let (Some(left), Some(right)) = (left.date_days(), right.date_days()) else {
        return Err(type_mismatch("Date subtraction requires two dates"));
    };
    let days = left.checked_sub(right).ok_or_else(overflow)?;
    i32::try_from(days).map(Value::I32).map_err(|_| overflow())
}

fn scale_interval(value: &Value, factor: i128) -> Result<Value> {
    let scale = |part: i128| part.checked_mul(factor).ok_or_else(overflow);
    let scale_i32 = |part: i32| i32::try_from(scale(i128::from(part))?).map_err(|_| overflow());
    Ok(match value {
        Value::IntervalYearMonth(months) => Value::IntervalYearMonth(scale_i32(*months)?),
        Value::IntervalDayTime { days, milliseconds } => Value::IntervalDayTime {
            days: scale_i32(*days)?, milliseconds: scale_i32(*milliseconds)?,
        },
        Value::IntervalMonthDayMicro { months, days, nanoseconds }
        | Value::IntervalMonthDayNano { months, days, nanoseconds } => {
            let months = scale_i32(*months)?;
            let days = scale_i32(*days)?;
            let nanoseconds = i64::try_from(scale(i128::from(*nanoseconds))?).map_err(|_| overflow())?;
            if matches!(value, Value::IntervalMonthDayMicro { .. }) {
                Value::IntervalMonthDayMicro { months, days, nanoseconds }
            } else {
                Value::IntervalMonthDayNano { months, days, nanoseconds }
            }
        }
        _ => return Err(type_mismatch("Interval scaling requires an interval")),
    })
}

fn refused(refusal: Refusal) -> Anomaly {
    match refusal {
        Refusal::ByZero => div_zero(),
        Refusal::Overflow => overflow(),
    }
}

/// SQL `/` on integers: truncation toward zero, a zero divisor refused (verified `rtdb_value::division::quotient`, Lean
/// `Arithmetic.quotient_truncates`). The result narrows once, so a BIGINT or INTEGER `MIN / -1` refuses overflow.
fn integer_div(a: i128, b: i128) -> Result<i128> {
    division::quotient(a, b).map_err(refused)
}

fn float_div(a: f64, b: f64) -> Result<f64> {
    if b == 0.0 {
        return Err(div_zero());
    }
    Ok(a / b)
}

/// SQL `%` on integers: what the truncated quotient leaves, with the dividend's sign, so `a = b * (a / b) + a % b`
/// (verified `rtdb_value::division::remainder`); a zero divisor refused.
fn integer_mod(a: i128, b: i128) -> Result<i128> {
    division::remainder(a, b).map_err(refused)
}

/// `%` on floating values follows the same rule: the remainder has the dividend's sign (`f64` `%` truncates).
fn float_mod(a: f64, b: f64) -> Result<f64> {
    if b == 0.0 {
        return Err(div_zero());
    }
    Ok(a % b)
}

fn eval_div(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Divide, args) }

fn eval_mod(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Remainder, args) }

fn division_column(
    args: &[Operand<'_>],
    len: usize,
    ctx: &EvalContext<'_>,
    modulo: bool,
    result_type: &LogicalType,
) -> Result<ChargedColumn> {
    let (integers, floats, fallback): (_, _, RowFn) = if modulo {
        (integer_mod as fn(_, _) -> _, float_mod as fn(_, _) -> _, eval_mod)
    } else {
        (integer_div as fn(_, _) -> _, float_div as fn(_, _) -> _, eval_div)
    };
    if let [a, b] = args
        && let (Some(a), Some(b)) = (NumericInput::new(*a), NumericInput::new(*b))
    {
        if let (NumericInput::Integer(left), NumericInput::Integer(right)) = (&a, &b) {
            let at = |row| left.get(row).zip(right.get(row));
            let evaluate = |row| at(row).map(|(a, b)| integers(i128::from(a), i128::from(b))).transpose();
            // A quotient is past the common type only where the least number of that type is divided by -1. Such a column
            // goes by rows, which widen one by one.
            macro_rules! typed {
                ($ty:ty, $native:ty) => {{
                    for row in 0..len {
                        check_row(row, ctx)?;
                        if !modulo && at(row) == Some((i64::from(<$native>::MIN), -1)) {
                            return crate::lift::lift_elementwise_column(fallback, args, len, &LogicalType::Nothing, ctx);
                        }
                    }
                    return primitive_column::<$ty>(len, ctx, |row| {
                        evaluate(row)?.map(|value| <$native>::try_from(value).map_err(|_| overflow())).transpose()
                    });
                }};
            }
            match common_width(left.width(), right.width()) {
                Width::W8 => typed!(Int8Type, i8),
                Width::W16 => typed!(Int16Type, i16),
                Width::W32 => typed!(Int32Type, i32),
                Width::W64 => return primitive_column::<Int64Type>(len, ctx, |row| {
                    evaluate(row)?.map(|value| i64::try_from(value).map_err(|_| overflow())).transpose()
                }),
            }
        }
        let evaluate = |row| a.get(row).zip(b.get(row)).map(|(a, b)| floats(a, b)).transpose();
        if scalar_operand(result_type) == Some(ScalarType::F32) {
            return primitive_column::<Float32Type>(len, ctx, |row| {
                Ok(evaluate(row)?.map(|value| value as f32))
            });
        }
        return primitive_column::<Float64Type>(len, ctx, evaluate);
    }
    crate::lift::lift_elementwise_column(fallback, args, len, &LogicalType::Nothing, ctx)
}

fn div_column(args: &[Operand<'_>], len: usize, result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    division_column(args, len, ctx, false, result_type)
}

fn mod_column(args: &[Operand<'_>], len: usize, result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    division_column(args, len, ctx, true, result_type)
}

/// The sign bit of a half float, which a value holds as its bits.
const HALF_SIGN: u16 = 0x8000;

fn eval_negate(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(type_mismatch("Negation expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    match a {
        Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. }
        | Value::IntervalMonthDayMicro { .. } | Value::IntervalMonthDayNano { .. } => scale_interval(a, -1),
        Value::I8(v) => v.checked_neg().map(Value::I8).ok_or_else(overflow),
        Value::I16(v) => v.checked_neg().map(Value::I16).ok_or_else(overflow),
        Value::I32(v) => v.checked_neg().map(Value::I32).ok_or_else(overflow),
        Value::I64(v) => v.checked_neg().map(Value::I64).ok_or_else(overflow),
        Value::F16(bits) => Ok(Value::F16(bits ^ HALF_SIGN)),
        Value::F32(v) => Ok(Value::F32(-v)),
        Value::F64(v) => Ok(Value::F64(-v)),
        Value::Decimal(v) => crate::value_ops::decimal_sign(v, false).map(Value::Decimal),
        _ => number(a)
            .map(|n| Value::F64(-n))
            .ok_or_else(|| type_mismatch("Negation requires numeric operand")),
    }
}

fn eval_abs(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else {
        return Err(type_mismatch("ABS expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    match a {
        Value::I8(v) => v.checked_abs().map(Value::I8).ok_or_else(overflow),
        Value::I16(v) => v.checked_abs().map(Value::I16).ok_or_else(overflow),
        Value::I32(v) => v.checked_abs().map(Value::I32).ok_or_else(overflow),
        Value::I64(v) => v.checked_abs().map(Value::I64).ok_or_else(overflow),
        Value::F16(bits) => Ok(Value::F16(bits & !HALF_SIGN)),
        Value::F32(v) => Ok(Value::F32(v.abs())),
        Value::F64(v) => Ok(Value::F64(v.abs())),
        Value::Decimal(v) => crate::value_ops::decimal_sign(v, true).map(Value::Decimal),
        _ => number(a)
            .map(|n| Value::F64(n.abs()))
            .ok_or_else(|| type_mismatch("ABS requires numeric operand")),
    }
}

fn sign_column(
    args: &[Operand<'_>],
    len: usize,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
    abs: bool,
) -> Result<ChargedColumn> {
    if let [input] = args {
        macro_rules! apply {
            ($arrow:ty, $value:ident, $change:expr) => {
                if let Some(input) = primitive::<$arrow>(*input, |v| match v {
                    Value::$value(v) => Some(*v),
                    _ => None,
                }) {
                    return primitive_column::<$arrow>(len, ctx, |row| {
                        input.get(row, PrimitiveArray::value).map($change).transpose()
                    });
                }
            };
        }
        macro_rules! signed {
            ($arrow:ty, $value:ident, $native:ty) => {
                apply!($arrow, $value, |v: $native| {
                    let result = if abs { v.checked_abs() } else { v.checked_neg() };
                    result.ok_or_else(overflow)
                });
            };
        }
        // Without a physical primitive type, the fallback retains a null-only result.
        if !matches!(input, Operand::Null | Operand::Constant(Value::Null | Value::Undefined))
            && !matches!(input, Operand::Column { array, .. } if array.data_type() == &arrow_schema::DataType::Null)
        {
            signed!(Int8Type, I8, i8);
            signed!(Int16Type, I16, i16);
            signed!(Int32Type, I32, i32);
            signed!(Int64Type, I64, i64);
            apply!(Float32Type, F32, |v: f32| Ok(if abs { v.abs() } else { -v }));
            apply!(Float64Type, F64, |v: f64| Ok(if abs { v.abs() } else { -v }));
        }
    }
    let fallback = if abs { eval_abs } else { eval_negate };
    let ty = if *ty == LogicalType::Null { ty } else { &LogicalType::Nothing };
    crate::lift::lift_elementwise_column(fallback, args, len, ty, ctx)
}

fn abs_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    sign_column(args, len, ty, ctx, true)
}

fn negate_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    sign_column(args, len, ty, ctx, false)
}

fn float_math_column(
    args: &[Operand<'_>],
    len: usize,
    ty: &LogicalType,
    ctx: &EvalContext<'_>,
    op: fn(f64) -> f64,
    fallback: RowFn,
) -> Result<ChargedColumn> {
    if let [input] = args && let Some(input) = NumericInput::new(*input) {
        return primitive_column::<Float64Type>(len, ctx, |row| Ok(input.get(row).map(op)));
    }
    // A nonfinite ROUND input can survive a null scale even when the declared type is Null.
    let output = if *ty == LogicalType::Null { &LogicalType::Nothing } else { ty };
    crate::lift::lift_elementwise_column(fallback, args, len, output, ctx)
}

fn floor_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    float_math_column(args, len, ty, ctx, f64::floor, eval_floor)
}

fn ceil_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    float_math_column(args, len, ty, ctx, f64::ceil, eval_ceil)
}

fn round_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    if let [value, scale] = args
        && let (Some(value), Some(scale)) = (NumericInput::new(*value), SignedInput::new(*scale))
    {
        return primitive_column::<Float64Type>(len, ctx, |row| {
            Ok(value.get(row).and_then(|value| {
                if value.is_finite() {
                    scale.get(row).map(|scale| round_scaled(value, i128::from(scale)))
                } else {
                    Some(value)
                }
            }))
        });
    }
    float_math_column(args, len, ty, ctx, f64::round, eval_round)
}

fn sql_round_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    if let [value, scale] = args
        && let (Some(value), Some(scale)) = (NumericInput::new(*value), SignedInput::new(*scale))
    {
        return primitive_column::<Float64Type>(len, ctx, |row| {
            Ok(value.get(row).zip(scale.get(row)).map(|(value, scale)| round_places(value, i128::from(scale))))
        });
    }
    float_math_column(args, len, ty, ctx, f64::round_ties_even, eval_sql_round)
}

fn unary_f64(args: &[Value], op: fn(f64) -> f64) -> Result<Value> {
    let [a] = args else {
        return Err(type_mismatch("Math function expects 1 argument"));
    };
    if is_null(a) {
        return Ok(Value::Null);
    }
    let x = number(a).ok_or_else(|| type_mismatch("Math function requires numeric operand"))?;
    Ok(Value::F64(op(x)))
}

fn eval_ceil(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::ceil)
}

fn eval_floor(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::floor)
}

fn round_scaled(value: f64, scale: i128) -> f64 {
    // Below this the product is less than a sixteenth away from the scaled decimal.
    const NEAR: f64 = (1u64 << 48) as f64;
    // From here on the place is finer than the spacing of doubles at the value.
    const FINER: f64 = (1u64 << 55) as f64;

    if scale < -308 {
        return value * 0.0;
    }
    let factor = 10f64.powi(scale.clamp(-308, 308) as i32);
    // No double holds a power of ten past 10^308.
    let scaled = value * factor * 10f64.powi(scale.saturating_sub(308).clamp(0, 308) as i32);
    if scale <= 0 || scale <= 22 && scaled.abs() < NEAR {
        return scaled.round() / factor;
    }
    if value == 0.0 || !scaled.is_finite() || scaled.abs() >= FINER {
        return value;
    }
    match crate::cast::shortest_decimal(value) {
        Some((digits, places)) if i128::from(places) > scale => nearest_whole(digits, places - scale as i32)
            .and_then(|whole| format!("{whole}e-{scale}").parse::<f64>().ok())
            .map_or(value, |rounded| rounded.copysign(value)),
        _ => value,
    }
}

/// `value` rounded to `scale` places, a half away from zero. A NaN and an infinity stay as they are.
fn round_places(value: f64, scale: i128) -> f64 {
    if value.is_finite() { round_scaled(value, scale) } else { value }
}

/// `ROUND` of SQL: a whole number takes a half to the even one, and a null scale gives null for every value.
fn eval_sql_round(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [_] => unary_f64(args, f64::round_ties_even),
        [value, scale] => {
            if is_null(value) || is_null(scale) {
                return Ok(Value::Null);
            }
            let value = number(value).ok_or_else(|| type_mismatch("ROUND requires numeric operand"))?;
            let scale = integer(scale).ok_or_else(|| type_mismatch("ROUND scale must be integer"))?;
            Ok(Value::F64(round_places(value, scale)))
        }
        _ => Err(type_mismatch("ROUND expects 1 or 2 arguments")),
    }
}

fn eval_round(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [a] => {
            if is_null(a) {
                return Ok(Value::Null);
            }
            let x = number(a).ok_or_else(|| type_mismatch("ROUND requires numeric operand"))?;
            Ok(Value::F64(x.round()))
        }
        [a, scale] => {
            if is_null(a) {
                return Ok(Value::Null);
            }
            let x = number(a).ok_or_else(|| type_mismatch("ROUND requires numeric operand"))?;
            if !x.is_finite() {
                return Ok(Value::F64(x));
            }
            if is_null(scale) {
                return Ok(Value::Null);
            }
            let s = integer(scale).ok_or_else(|| type_mismatch("ROUND scale must be integer"))?;
            Ok(Value::F64(round_scaled(x, s)))
        }
        _ => Err(type_mismatch("ROUND expects 1 or 2 arguments")),
    }
}

fn eval_power(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(type_mismatch("POWER expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    let (Some(x), Some(y)) = (number(a), number(b)) else {
        return Err(type_mismatch("POWER requires numeric operands"));
    };
    Ok(Value::F64(libm::pow(x, y)))
}

fn eval_sqrt(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::sqrt)
}

// The logarithms, exponentials and trigonometry come from the pinned `libm`. The platform's differ in the last bit, and a
// value that one node computed or stored must equal the one that another node computes.
fn eval_exp(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, libm::exp)
}

fn eval_ln(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, libm::log)
}

fn eval_log10(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, libm::log10)
}

fn eval_log(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [a] => unary_f64(&[a.clone()], libm::log10),
        [base, x] => {
            if is_null(base) || is_null(x) {
                return Ok(Value::Null);
            }
            let (Some(b), Some(v)) = (number(base), number(x)) else {
                return Err(type_mismatch("LOG requires numeric operands"));
            };
            Ok(Value::F64(libm::log(v) / libm::log(b)))
        }
        _ => Err(type_mismatch("LOG expects 1 or 2 arguments")),
    }
}

fn eval_sin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::sin) }
fn eval_cos(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::cos) }
fn eval_tan(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::tan) }
fn eval_asin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::asin) }
fn eval_acos(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::acos) }
fn eval_atan(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::atan) }
fn eval_sinh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::sinh) }
fn eval_cosh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::cosh) }
fn eval_tanh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::tanh) }

fn out_of_domain() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - the argument is outside the domain of the function")
}

/// SQL's rule for a function of floating values: a NaN and an infinity come only from one in the arguments.
/// Any other is an argument outside the domain or a result outside the range, and is refused.
fn in_range(args: &[Value], answer: Result<Value>) -> Result<Value> {
    let answer = answer?;
    let Value::F64(value) = &answer else { return Ok(answer) };
    let any = |test: fn(f64) -> bool| args.iter().filter_map(number).any(test);
    if value.is_nan() && !any(f64::is_nan) {
        return Err(out_of_domain());
    }
    if value.is_infinite() && !any(f64::is_infinite) {
        return Err(overflow());
    }
    Ok(answer)
}

/// `in_range`, and a zero that stands for a smaller number than a double holds is refused too.
fn in_range_nonzero(args: &[Value], answer: Result<Value>) -> Result<Value> {
    let answer = in_range(args, answer)?;
    let finite = args.iter().filter_map(number).all(f64::is_finite);
    let zero_base = args.first().and_then(number) == Some(0.0);
    if matches!(answer, Value::F64(value) if value == 0.0) && finite && !zero_base {
        return Err(overflow());
    }
    Ok(answer)
}

fn eval_sql_power(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if let [base, exponent] = args
        && number(base) == Some(0.0)
        && number(exponent).is_some_and(|exponent| exponent < 0.0)
    {
        return Err(out_of_domain());
    }
    in_range_nonzero(args, eval_power(args, ctx))
}

fn eval_sql_log(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if args.iter().any(is_null) {
        return Ok(Value::Null);
    }
    for argument in args {
        let argument = std::slice::from_ref(argument);
        in_range(argument, eval_ln(argument, ctx))?;
    }
    in_range(args, eval_log(args, ctx))
}

/// `GREATEST` and `LEAST`, as MAX and MIN read their inputs: a NULL argument is skipped, two present ones that have no
/// comparison (intervals with months) are refused, and the present ones are
/// folded by the verified rule (`extremum::replaces`). This loop is Lean `Aggregates.scalarExtremum`, equal to the
/// aggregate's `extremum` over the arguments (`scalarExtremum_eq`): NULL exactly when every argument is NULL
/// (`scalarExtremum_none_iff`), else a present argument at or beyond every other one (`scalarExtremum_mem`,
/// `scalarExtremum_least`, `scalarExtremum_greatest`), a tie keeping the earlier argument. Of two zeros -0.0
/// is the smaller, as in MIN and MAX over floats (`compare_extremum_values`). The argument that wins is given in `common`,
/// the common type of all of them.
fn eval_extremum(args: &[Value], common: &LogicalType, ctx: &EvalContext<'_>, pick_greater: bool) -> Result<Value> {
    let mut best: Option<&Value> = None;
    for arg in args {
        if is_null(arg) {
            continue;
        }
        let order = best.map(|candidate| compare_extremum_values(arg, candidate, ctx.timezone)).transpose()?;
        if extremum::replaces(order.map(Into::into), !pick_greater) {
            best = Some(arg);
        }
    }
    best.map_or(Ok(Value::Null), |best| crate::cast::in_common_type(best, common, ctx))
}

fn eval_greatest(args: &[Value], common: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    eval_extremum(args, common, ctx, true)
}

fn eval_least(args: &[Value], common: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    eval_extremum(args, common, ctx, false)
}

/// A REAL as the DOUBLE of the same number. Every other value stays as it is.
fn eval_real_as_double(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [value] = args else { return Err(type_mismatch("A REAL operand expects 1 argument")); };
    Ok(match value {
        Value::F32(number) => Value::F64(f64::from(*number)),
        other => other.clone(),
    })
}

/// A DOUBLE as the nearest REAL. Every other value stays as it is.
fn eval_double_as_real(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [value] = args else { return Err(type_mismatch("A DOUBLE operand expects 1 argument")); };
    Ok(match value {
        Value::F64(number) => Value::F32(*number as f32),
        other => other.clone(),
    })
}

/// The type of the one operand, with `to` in the place of `from`.
fn with_float(args: &[LogicalType], from: ScalarType, to: ScalarType) -> Result<LogicalType> {
    let from = LogicalType::Scalar(from);
    let to = LogicalType::Scalar(to);
    let legs: Vec<_> = super::operand(args, 0)?.legs().into_iter().map(|leg| if leg == from { to.clone() } else { leg }).collect();
    Ok(LogicalType::join_all(&legs))
}

fn float_def(id: ScalarId, result: fn(&[LogicalType]) -> Result<LogicalType>, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::SyntaxOnly,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any]),
            result: ResultRule::Derived(result),
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn f64_rule() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64))
}

fn unary_math_def(id: ScalarId, names: Nameable, kernel: Kernel) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Numeric]),
            result: f64_rule(),
            kernel,
            volatility: Volatility::Immutable,
        }]),
    }
}

/// A number of any leg gives a DOUBLE, and each other leg NULL.
fn meta_double_type(args: &[LogicalType]) -> Result<LogicalType> {
    let legs: Vec<_> = super::operand(args, 0)?.legs().into_iter().map(|leg| match leg {
        LogicalType::Scalar(scalar) if crate::types::is_numeric_scalar(&scalar) => LogicalType::Scalar(ScalarType::F64),
        _ => LogicalType::Null,
    }).collect();
    Ok(LogicalType::join_all(&legs))
}

/// A function under SQL's rule. Only the SQL binder calls it; XTQL keeps the function of the same name without `Sql`.
fn sql_math_def(id: ScalarId, kernel: RowFn) -> FunctionDef {
    unary_math_def(id, Nameable::SyntaxOnly, Kernel::Elementwise(kernel))
}

fn sql_math_pair_def(id: ScalarId, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::SyntaxOnly,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
            result: f64_rule(),
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

/// The one overload of an operator. Its table refuses the pairs that nothing computes, and names the kernel of the others.
fn operator_overload(op: Arithmetic, kernel: Kernel) -> ComputeOverload {
    ComputeOverload {
        params: Params::fixed([TypePattern::Any, TypePattern::Any]),
        result: ResultRule::Derived(match op {
            Arithmetic::Add => |args| arithmetic_result(Arithmetic::Add, args),
            Arithmetic::Subtract => |args| arithmetic_result(Arithmetic::Subtract, args),
            Arithmetic::Multiply => |args| arithmetic_result(Arithmetic::Multiply, args),
            Arithmetic::Divide => |args| arithmetic_result(Arithmetic::Divide, args),
            Arithmetic::Remainder => |args| arithmetic_result(Arithmetic::Remainder, args),
        }),
        kernel,
        volatility: Volatility::Immutable,
    }
}

fn arithmetic_def(id: ScalarId, overloads: Vec<ComputeOverload>) -> FunctionDef {
    FunctionDef { id, names: Nameable::SyntaxOnly, body: Body::Compute(overloads) }
}

fn round_def(id: ScalarId, names: Nameable, kernel: Kernel) -> FunctionDef {
    let overload = |params| ComputeOverload { params, result: f64_rule(), kernel, volatility: Volatility::Immutable };
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![
            overload(Params::fixed([TypePattern::Numeric])),
            overload(Params::fixed([TypePattern::Numeric, TypePattern::Int])),
        ]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        arithmetic_def(ScalarId::Add, vec![operator_overload(Arithmetic::Add, Kernel::Elementwise(eval_add))]),
        arithmetic_def(ScalarId::Sub, vec![operator_overload(Arithmetic::Subtract, Kernel::Elementwise(eval_sub))]),
        arithmetic_def(ScalarId::Mul, vec![
            ComputeOverload {
                params: Params::fixed([TypePattern::Period, TypePattern::Period]),
                result: ResultRule::FixedNullable(super::period::period_ty().maybe()),
                kernel: Kernel::Elementwise(super::period::eval_intersection),
                volatility: Volatility::Immutable,
            },
            operator_overload(Arithmetic::Multiply, Kernel::Elementwise(eval_mul)),
        ]),
        arithmetic_def(ScalarId::Div, vec![operator_overload(Arithmetic::Divide, Kernel::column(div_column, eval_div))]),
        FunctionDef {
            id: ScalarId::Mod,
            names: Nameable::named("mod"),
            body: Body::Compute(vec![operator_overload(Arithmetic::Remainder, Kernel::column(mod_column, eval_mod))]),
        },
        FunctionDef {
            id: ScalarId::Negate,
            names: Nameable::SyntaxOnly,
            body: Body::Compute([TypePattern::Numeric, TypePattern::Interval].into_iter().map(|operand| {
                let kernel = if matches!(operand, TypePattern::Numeric) {
                    Kernel::column(negate_column, eval_negate)
                } else {
                    Kernel::Elementwise(eval_negate)
                };
                ComputeOverload {
                    params: Params::fixed([operand]),
                    result: ResultRule::SameAsArg(0),
                    kernel,
                    volatility: Volatility::Immutable,
                }
            }).collect()),
        },
        float_def(ScalarId::RealAsDouble, |args| with_float(args, ScalarType::F32, ScalarType::F64), eval_real_as_double),
        float_def(ScalarId::DoubleAsReal, |args| with_float(args, ScalarType::F64, ScalarType::F32), eval_double_as_real),
        FunctionDef {
            id: ScalarId::Abs,
            names: Nameable::named("abs"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric]),
                result: ResultRule::SameAsArg(0),
                kernel: Kernel::column(abs_column, eval_abs),
                volatility: Volatility::Immutable,
            }]),
        },
        unary_math_def(ScalarId::Ceil, Nameable::with_aliases("ceil", &["ceiling"]), Kernel::column(ceil_column, eval_ceil)),
        unary_math_def(ScalarId::Floor, Nameable::named("floor"), Kernel::column(floor_column, eval_floor)),
        round_def(ScalarId::Round, Nameable::named("round"), Kernel::column(round_column, eval_round)),
        round_def(ScalarId::SqlRound, Nameable::SyntaxOnly, Kernel::column(sql_round_column, eval_sql_round)),
        FunctionDef {
            id: ScalarId::Power,
            names: Nameable::with_aliases("power", &["pow"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
                result: f64_rule(),
                kernel: Kernel::Elementwise(eval_power),
                volatility: Volatility::Immutable,
            }]),
        },
        unary_math_def(ScalarId::Sqrt, Nameable::named("sqrt"), Kernel::Elementwise(eval_sqrt)),
        unary_math_def(ScalarId::Exp, Nameable::named("exp"), Kernel::Elementwise(eval_exp)),
        unary_math_def(ScalarId::Ln, Nameable::named("ln"), Kernel::Elementwise(eval_ln)),
        FunctionDef {
            id: ScalarId::Log,
            names: Nameable::named("log"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
                result: f64_rule(),
                kernel: Kernel::Elementwise(eval_log),
                volatility: Volatility::Immutable,
            }]),
        },
        unary_math_def(ScalarId::Log10, Nameable::named("log10"), Kernel::Elementwise(eval_log10)),
        unary_math_def(ScalarId::Sin, Nameable::named("sin"), Kernel::Elementwise(eval_sin)),
        unary_math_def(ScalarId::Cos, Nameable::named("cos"), Kernel::Elementwise(eval_cos)),
        unary_math_def(ScalarId::Tan, Nameable::named("tan"), Kernel::Elementwise(eval_tan)),
        unary_math_def(ScalarId::Asin, Nameable::named("asin"), Kernel::Elementwise(eval_asin)),
        unary_math_def(ScalarId::Acos, Nameable::named("acos"), Kernel::Elementwise(eval_acos)),
        sql_math_def(ScalarId::SqlSqrt, |args, ctx| in_range(args, eval_sqrt(args, ctx))),
        sql_math_def(ScalarId::SqlExp, |args, ctx| in_range_nonzero(args, eval_exp(args, ctx))),
        sql_math_def(ScalarId::SqlLn, |args, ctx| in_range(args, eval_ln(args, ctx))),
        sql_math_def(ScalarId::SqlLog10, |args, ctx| in_range(args, eval_log10(args, ctx))),
        sql_math_def(ScalarId::SqlSin, |args, ctx| in_range(args, eval_sin(args, ctx))),
        sql_math_def(ScalarId::SqlCos, |args, ctx| in_range(args, eval_cos(args, ctx))),
        sql_math_def(ScalarId::SqlTan, |args, ctx| in_range(args, eval_tan(args, ctx))),
        sql_math_def(ScalarId::SqlAsin, |args, ctx| in_range(args, eval_asin(args, ctx))),
        sql_math_def(ScalarId::SqlAcos, |args, ctx| in_range(args, eval_acos(args, ctx))),
        sql_math_pair_def(ScalarId::SqlPower, eval_sql_power),
        sql_math_pair_def(ScalarId::SqlLog, eval_sql_log),
        unary_math_def(ScalarId::Atan, Nameable::named("atan"), Kernel::Elementwise(eval_atan)),
        unary_math_def(ScalarId::Sinh, Nameable::named("sinh"), Kernel::Elementwise(eval_sinh)),
        unary_math_def(ScalarId::Cosh, Nameable::named("cosh"), Kernel::Elementwise(eval_cosh)),
        unary_math_def(ScalarId::Tanh, Nameable::named("tanh"), Kernel::Elementwise(eval_tanh)),
        FunctionDef {
            id: ScalarId::Double,
            names: Nameable::named("double"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: f64_rule(),
                kernel: Kernel::Elementwise(|args, _| {
                    let [a] = args else { return Err(type_mismatch("double expects 1 argument")); };
                    if matches!(a, Value::Null | Value::Undefined) { return Ok(Value::Null); }
                    number(a).map(Value::F64).ok_or_else(|| type_mismatch("double requires numeric operand"))
                }),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::MetaDouble,
            names: Nameable::named("_meta_double"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: ResultRule::Derived(meta_double_type),
                kernel: Kernel::Elementwise(|args, _| {
                    let [a] = args else { return Err(type_mismatch("_meta_double expects 1 argument")); };
                    if matches!(a, Value::Null | Value::Undefined) { return Ok(Value::Null); }
                    Ok(number(a).map_or(Value::Null, Value::F64))
                }),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Greatest,
            names: Nameable::named("greatest"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::PromotePresent,
                kernel: Kernel::Typed(eval_greatest),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Least,
            names: Nameable::named("least"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::PromotePresent,
                kernel: Kernel::Typed(eval_least),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

/// (Unrun.)
#[cfg(test)]
#[test]
fn an_interval_keeps_its_fraction_beside_a_timestamp_in_seconds() {
    let at = |value, unit| Value::timestamp(value, unit, None).unwrap();
    let half = Value::IntervalMonthDayMicro { months: 0, days: 0, nanoseconds: 500_000_000 };
    let clock = Value::IntervalDayTime { days: 1, milliseconds: 250 };
    for (op, unit, ticks, offset, expected) in [
        (Arithmetic::Add, TimeUnit::Second, 10, &half, at(10_500_000, TimeUnit::Microsecond)),
        (Arithmetic::Subtract, TimeUnit::Second, 10, &half, at(9_500_000, TimeUnit::Microsecond)),
        (Arithmetic::Add, TimeUnit::Millisecond, 10_001, &half, at(10_501_000, TimeUnit::Microsecond)),
        (Arithmetic::Add, TimeUnit::Second, 10, &clock, at(86_410_250, TimeUnit::Millisecond)),
        (Arithmetic::Add, TimeUnit::Second, 0, &Value::IntervalYearMonth(1), at(2_678_400, TimeUnit::Second)),
        (Arithmetic::Add, TimeUnit::Nanosecond, 1, &half, at(500_000_001, TimeUnit::Nanosecond)),
    ] {
        let sum = operate(op, &[at(ticks, unit), offset.clone()]).unwrap();
        assert_eq!(sum, expected, "{unit:?} {offset:?}");
        let planned = arithmetic_result(op, &[at(ticks, unit).logical_type(), offset.logical_type()]).unwrap();
        assert_eq!(sum.logical_type(), planned);
    }
}

/// Every pair of types: where the table names a computation the row has a value of the planned type, and else it is refused.
/// (Unrun.)
#[cfg(test)]
#[test]
fn a_row_computes_exactly_the_pairs_of_the_table() {
    let values = [
        Value::I32(2), Value::U8(2), Value::F64(2.0), Value::DateDay(3), Value::timestamp(5, TimeUnit::Second, None).unwrap(),
        Value::instant(5, TimeUnit::Second, "UTC"), Value::Time { value: 7, unit: TimeUnit::Nanosecond, bit_width: 64 },
        Value::Time { value: 1, unit: TimeUnit::Second, bit_width: 32 }, Value::Duration { value: 3, unit: TimeUnit::Millisecond },
        Value::Duration { value: 3, unit: TimeUnit::Nanosecond }, Value::IntervalYearMonth(1),
        Value::IntervalDayTime { days: 1, milliseconds: 2 }, Value::IntervalMonthDayMicro { months: 1, days: 2, nanoseconds: 3_000 },
        Value::IntervalMonthDayNano { months: 1, days: 2, nanoseconds: 3 }, Value::Bool(true), Value::Utf8("2".into()),
    ];
    for op in [Arithmetic::Add, Arithmetic::Subtract, Arithmetic::Multiply, Arithmetic::Divide, Arithmetic::Remainder] {
        for left in &values {
            for right in &values {
                let planned = arithmetic_result(op, &[left.logical_type(), right.logical_type()]);
                match (operate(op, &[left.clone(), right.clone()]), planned) {
                    (Ok(row), Ok(planned)) => assert_eq!(row.logical_type(), planned, "{left:?} {op:?} {right:?}"),
                    (row, planned) => assert!(row.is_err() && planned.is_err(), "{left:?} {op:?} {right:?}: {row:?} {planned:?}"),
                }
            }
        }
    }
}

/// (Unrun.)
#[cfg(test)]
#[test]
fn dates_times_durations_and_intervals_compute_exactly() {
    use Arithmetic::{Add, Multiply, Subtract};
    let local = |value, unit| Value::timestamp(value, unit, None).unwrap();
    let span = |value, unit| Value::Duration { value, unit };
    let interval = |months, days, nanoseconds| Value::IntervalMonthDayMicro { months, days, nanoseconds };
    let day = 86_400_000_000;
    for (op, left, right, expected) in [
        (Add, Value::DateDay(30), Value::IntervalYearMonth(1), local(58 * day, TimeUnit::Microsecond)),
        (Add, interval(0, 1, 0), Value::DateDay(1), local(2 * day, TimeUnit::Microsecond)),
        (Subtract, Value::DateDay(1), span(1, TimeUnit::Nanosecond), local(day * 1_000 - 1, TimeUnit::Nanosecond)),
        (Subtract, interval(3, 1, 5_000), interval(1, 2, 7_000), interval(2, -1, -2_000)),
        (Subtract, span(1, TimeUnit::Second), span(1, TimeUnit::Millisecond), span(999, TimeUnit::Millisecond)),
        (Multiply, Value::I32(-3), span(7, TimeUnit::Second), span(-21, TimeUnit::Second)),
        (Subtract, Value::Time { value: 1, unit: TimeUnit::Second, bit_width: 32 },
            Value::Time { value: 3, unit: TimeUnit::Second, bit_width: 32 }, span(-2, TimeUnit::Second)),
    ] {
        assert_eq!(operate(op, &[left.clone(), right.clone()]).unwrap(), expected, "{left:?} {op:?} {right:?}");
    }
    for (op, left, right) in [
        (Add, span(i64::MAX, TimeUnit::Second), span(1, TimeUnit::Second)),
        (Multiply, span(i64::MAX, TimeUnit::Second), Value::I8(2)),
        (Subtract, interval(i32::MIN, 0, 0), interval(1, 0, 0)),
    ] {
        assert_eq!(operate(op, &[left, right]).unwrap_err().code.name, OVERFLOW_ERROR.name);
    }
}

/// (Unrun.)
#[cfg(test)]
#[test]
fn each_operator_gives_a_value_of_the_type_that_the_table_gives() {
    use rtdb_value::decimal_text::DecimalValue;
    let decimal = |coefficient: i128, precision, scale| {
        Value::Decimal(DecimalValue::new(coefficient.to_be_bytes().to_vec(), precision, scale, 128).unwrap())
    };
    let numbers = [
        Value::I8(7), Value::I16(7), Value::I32(7), Value::I64(7), Value::F32(7.0), Value::F64(7.0),
        decimal(725, 10, 2), decimal(725, 38, 5),
    ];
    let operators: [(Arithmetic, RowFn); 5] = [
        (Arithmetic::Add, eval_add), (Arithmetic::Subtract, eval_sub), (Arithmetic::Multiply, eval_mul),
        (Arithmetic::Divide, eval_div), (Arithmetic::Remainder, eval_mod),
    ];
    let budget = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let allocation = rtdb_budget::allocation::AllocationScope::new(&budget).unwrap();
    let ctx = EvalContext {
        budget: &budget,
        allocation: &allocation,
        cancellation: &crate::NeverCancelled,
        statement_instant: crate::StatementInstant::pinned(Instant::new(0, 0).unwrap()),
        timezone: rtdb_value::zone::ZoneId::utc(),
        entropy: None,
        names: &crate::EmptyCatalogNames,
        text_scores: None,
        snapshot_token: None,
        principal: "test",
        database: "xtdb",
        search_path: &[],
        server_version: "test",
    };
    for (op, eval) in operators {
        for left in &numbers {
            for right in &numbers {
                let planned = arithmetic_result(op, &[left.logical_type(), right.logical_type()]).unwrap();
                let row = eval(&[left.clone(), right.clone()], &ctx).unwrap();
                assert_eq!(row.logical_type(), planned, "{left:?} {op:?} {right:?}");
            }
        }
    }
}

/// (Unrun.)
#[cfg(test)]
#[test]
fn the_double_of_a_nullable_number_is_planned_as_a_nullable_double() {
    let (integer, text) = (LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::Utf8));
    let double = LogicalType::Scalar(ScalarType::F64);
    for (argument, planned) in [
        (LogicalType::Nothing, LogicalType::Nothing),
        (integer.clone(), double.clone()),
        (integer.clone().maybe(), double.clone().maybe()),
        (integer.join(&text), double.maybe()),
        (text, LogicalType::Null),
    ] {
        assert_eq!(meta_double_type(&[argument]).unwrap(), planned);
    }
}
