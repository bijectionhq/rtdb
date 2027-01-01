use super::{scalar_operand, meta_double_type};

use arrow_array::{PrimitiveArray, types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type}};
use rtdb_columnar::ChargedColumn;
use rtdb_storage_encoding::column_type::ColumnKind;

use {rtdb_scalar::{
    arithmetic::Arithmetic,
    decimal_row::Toward,
    division::{self, Refusal},
    extremum,
    whole_part::nearest_whole,
}, rtdb_storage_encoding::{
    coercion::Width,
    logical::{LogicalType, ScalarType, TimeUnit},
    numeric::{floating_value, integer, number},
    order::compare_extremum_values,
    temporal_text::{interval_parts, nanos},
    value::Value,
}, rtdb_value::{
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
}};

use crate::arithmetic_step::{self, RangeVerdict, RoundScalePlan, TickScale};
use crate::lift::check_row;
use crate::arrow_kernel::{NumericInput, SignedInput, primitive, primitive_column};
use crate::common_type::Number;
use crate::context::EvalContext;
use crate::date_shift;
use crate::errors::overflow;
use crate::integer_result::sign_changed;
use crate::kernel::{Operand, RowFn};
use crate::operator_row::{self, Computed, Elsewhere, Fault, Outcome};
use crate::types::{arithmetic_result, number_of, scalar_given};
use crate::decimal::decimal_whole;

fn div_zero() -> Anomaly {
    Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "data exception - division by zero")
}

fn type_mismatch(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

/// `left op right` over two numbers of which one is a float, rounded once to `gives`.
fn floats(op: Arithmetic, a: &Value, b: &Value, gives: &ScalarType) -> Result<Value> {
    let (Some(a), Some(b)) = (number(a), number(b)) else { return Err(type_mismatch("Arithmetic requires numeric operands")); };
    float_operation(op, a, b).map(|out| floating_value(out, gives))
}

fn float_operation(op: Arithmetic, a: f64, b: f64) -> Result<f64> {
    Ok(match op {
        Arithmetic::Add => a + b,
        Arithmetic::Subtract => a - b,
        Arithmetic::Multiply => a * b,
        Arithmetic::Divide => float_div(a, b)?,
        Arithmetic::Remainder => float_mod(a, b)?,
    })
}

fn faulted(fault: Fault) -> Anomaly {
    match fault {
        Fault::NoOperator => type_mismatch("The operator does not take these types"),
        Fault::ByZero => div_zero(),
        Fault::Overflow => overflow(),
    }
}

/// The value that [`operator_row`] computed. Verus reads neither this nor `Value::held`; a test holds that each gives back
/// what the other took.
fn stored(computed: Computed) -> Value {
    match computed {
        Computed::Integer { width, value } => stored_integer(width, value),
        Computed::Duration { value, unit } => Value::Duration { value, unit },
        Computed::Months(months) => Value::IntervalYearMonth(months),
        Computed::Days { days, millis } => Value::IntervalDayTime { days, milliseconds: millis },
        Computed::Micro { months, days, nanos } | Computed::Nano { months, days, nanos } =>
            stored_temporal(computed, months, days, nanos),
    }
}

fn stored_integer(width: Width, value: i64) -> Value {
    match width {
        Width::W8 => Value::I8(value as i8),
        Width::W16 => Value::I16(value as i16),
        Width::W32 => Value::I32(value as i32),
        Width::W64 => Value::I64(value),
    }
}

fn stored_temporal(computed: Computed, months: i32, days: i32, nanoseconds: i64) -> Value {
    if matches!(computed, Computed::Micro { .. }) {
        Value::IntervalMonthDayMicro { months, days, nanoseconds }
    } else {
        Value::IntervalMonthDayNano { months, days, nanoseconds }
    }
}

/// `left op right` for two values of any type, with the type that the table gives.
fn operate(op: Arithmetic, args: &[Value]) -> Result<Value> {
    let [left, right] = args else { return Err(type_mismatch("Binary arithmetic expects 2 arguments")); };
    if crate::kernel_step::strict_pair_null(is_null(left), is_null(right)) { return Ok(Value::Null); }
    match operator_row::compute(op, left.held(), right.held()).map_err(faulted)? {
        Outcome::Done(computed) => Ok(stored(computed)),
        Outcome::Elsewhere { by, gives } => operate_elsewhere(op, by, left, right, gives),
    }
}

fn timestamp_zone(value: &Value) -> Option<&str> {
    match value {
        Value::Timestamp { timezone, .. } => timezone.as_deref(),
        _ => None,
    }
}

fn operate_elsewhere(op: Arithmetic, by: Elsewhere, left: &Value, right: &Value, gives: crate::operator_type::Kind) -> Result<Value> {
    let zone = [left, right].into_iter().find_map(timestamp_zone);
    let gives = scalar_given(gives, zone).ok_or_else(|| faulted(Fault::NoOperator))?;
    match by {
        Elsewhere::Floats => floats(op, left, right, &gives),
        Elsewhere::Decimals => crate::decimal::decimal_arithmetic(op, left, right, &gives),
        Elsewhere::Moved => shift_timestamp(op, left, right, gives),
        Elsewhere::BetweenDates => date_difference(left, right),
    }
}

pub(super) fn eval_add(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Add, args) }

pub(super) fn eval_sub(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Subtract, args) }

pub(super) fn eval_mul(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Multiply, args) }

fn tick_scale(unit: TimeUnit) -> TickScale {
    match unit {
        TimeUnit::Second => TickScale::Second,
        TimeUnit::Millisecond => TickScale::Millisecond,
        TimeUnit::Microsecond => TickScale::Microsecond,
        TimeUnit::Nanosecond => TickScale::Nanosecond,
    }
}

fn calendar_shift(value: i64, unit: TimeUnit, timezone: Option<&str>, months: i64, days: i64) -> Result<i128> {
    let zone = timezone.map_or_else(|| Ok(rtdb_storage_encoding::zone::ZoneId::utc()), crate::functions::temporal::truncation_zone)?;
    let (seconds, subsecond) = arithmetic_step::calendar_shift_subsecond_nanos(value, tick_scale(unit));
    Ok(i128::from(zone.moved(seconds, months, days)?) * 1_000_000_000 + i128::from(subsecond))
}

/// The ticks of a timestamp, or of the midnight of a date. None for an offset.
fn moved_ticks(value: &Value) -> Result<Option<(i64, TimeUnit)>> {
    if let Value::Timestamp { value, unit, .. } = value { return Ok(Some((*value, *unit))); }
    let Some(day) = value.date_days() else { return Ok(None); };
    Ok(Some((TimeUnit::Microsecond.midnight_ticks(day)?, TimeUnit::Microsecond)))
}

fn shift_offset_parts(offset: &Value) -> Result<(i32, i32, i64, TimeUnit)> {
    if let Value::Duration { value, unit } = offset {
        return Ok((0, 0, *value, *unit));
    }
    let (months, days, subday) = interval_parts(offset)
        .ok_or_else(|| type_mismatch("Timestamp offset must be a duration or interval"))?;
    Ok((months, days, subday, TimeUnit::Nanosecond))
}

fn movement_operands<'a>(left: &'a Value, right: &'a Value) -> Result<((i64, TimeUnit), &'a Value)> {
    Ok(match (moved_ticks(left)?, moved_ticks(right)?) {
        (Some(base), None) => (base, right),
        (None, Some(base)) => (base, left),
        _ => return Err(type_mismatch("Timestamp arithmetic requires one timestamp or date")),
    })
}

/// A timestamp, or the midnight of a date, moved by a duration or an interval, as the timestamp `gives`.
fn shift_timestamp(op: Arithmetic, left: &Value, right: &Value, gives: ScalarType) -> Result<Value> {
    let ScalarType::Timestamp { unit: output, timezone } = gives else {
        return Err(type_mismatch("Timestamp offset must preserve the timestamp type"));
    };
    let ((value, unit), offset) = movement_operands(left, right)?;
    let back = op == Arithmetic::Subtract;
    let (months, days, length, length_unit) = shift_offset_parts(offset)?;
    // Without months each day has 24 hours where no zone is. Else the calendar and the zone say which day and hour it is.
    let ticks = if arithmetic_step::timestamp_shift_uses_fixed_day(months, days, timezone.is_some()) {
        date_shift::moved(value, unit, days, length, length_unit, back, output)
    } else {
        let direction = arithmetic_step::shift_direction_sign(back);
        let base = calendar_shift(value, unit, timezone.as_deref(), i64::from(months) * direction, i64::from(days) * direction)?;
        date_shift::tick_of(base + nanos(length, length_unit) * i128::from(direction), output)
    };
    Value::timestamp(ticks.ok_or_else(overflow)?, output, timezone)
}

fn date_difference(left: &Value, right: &Value) -> Result<Value> {
    let (Some(left), Some(right)) = (left.date_days(), right.date_days()) else {
        return Err(type_mismatch("Date subtraction requires two dates"));
    };
    date_shift::days_between(left, right).map(Value::I32).ok_or_else(overflow)
}

fn refused(refusal: Refusal) -> Anomaly {
    match refusal {
        Refusal::ByZero => div_zero(),
        Refusal::Overflow => overflow(),
    }
}

/// SQL `/` on integers: truncation toward zero, a zero divisor refused (verified `rtdb_scalar::division::quotient`, Lean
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
/// (verified `rtdb_scalar::division::remainder`); a zero divisor refused.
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

pub(super) fn eval_div(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Divide, args) }

pub(super) fn eval_mod(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { operate(Arithmetic::Remainder, args) }

fn numeric_input_number(input: &NumericInput<'_>) -> Number {
    match input {
        NumericInput::Integer(input) => Number::Signed(input.width()),
        NumericInput::F32(_) => Number::Real,
        NumericInput::F64(_) => Number::Double,
    }
}

fn division_typed_narrow<T>(
    left: &SignedInput<'_>,
    right: &SignedInput<'_>,
    len: usize,
    ctx: &EvalContext<'_>,
    modulo: bool,
    min_val: i64,
    integers: fn(i128, i128) -> Result<i128>,
    narrow: fn(i128) -> Result<T::Native>,
) -> Result<Option<ChargedColumn>>
where
    T: arrow_array::ArrowPrimitiveType,
    T::Native: Send + Sync + std::panic::RefUnwindSafe + 'static,
{
    for row in 0..len {
        check_row(row, ctx)?;
        if let Some((a, b)) = left.get(row).zip(right.get(row))
            && arithmetic_step::min_div_neg_one_widens(modulo, a, b, min_val)
        {
            return Ok(None);
        }
    }
    primitive_column::<T>(len, ctx, |row| {
        left.get(row).zip(right.get(row))
            .map(|(a, b)| integers(i128::from(a), i128::from(b)).and_then(narrow))
            .transpose()
    }).map(Some)
}

fn division_int_column(
    column: ColumnKind,
    left: &SignedInput<'_>,
    right: &SignedInput<'_>,
    len: usize,
    ctx: &EvalContext<'_>,
    modulo: bool,
    integers: fn(i128, i128) -> Result<i128>,
) -> Result<Option<ChargedColumn>> {
    match column {
        ColumnKind::Int8 => division_typed_narrow::<Int8Type>(left, right, len, ctx, modulo, i64::from(i8::MIN), integers, |v| i8::try_from(v).map_err(|_| overflow())),
        ColumnKind::Int16 => division_typed_narrow::<Int16Type>(left, right, len, ctx, modulo, i64::from(i16::MIN), integers, |v| i16::try_from(v).map_err(|_| overflow())),
        ColumnKind::Int32 => division_typed_narrow::<Int32Type>(left, right, len, ctx, modulo, i64::from(i32::MIN), integers, |v| i32::try_from(v).map_err(|_| overflow())),
        ColumnKind::Int64 => division_i64(left, right, len, ctx, integers).map(Some),
        _ => Ok(None),
    }
}

fn division_i64(
    left: &SignedInput<'_>, right: &SignedInput<'_>, len: usize, ctx: &EvalContext<'_>,
    integers: fn(i128, i128) -> Result<i128>,
) -> Result<ChargedColumn> {
    primitive_column::<Int64Type>(len, ctx, |row| {
        left.get(row).zip(right.get(row))
            .map(|(a, b)| integers(i128::from(a), i128::from(b)).and_then(|v| i64::try_from(v).map_err(|_| overflow())))
            .transpose()
    })
}

fn division_float_column(
    column: ColumnKind,
    a: &NumericInput<'_>,
    b: &NumericInput<'_>,
    len: usize,
    ctx: &EvalContext<'_>,
    floats: fn(f64, f64) -> Result<f64>,
) -> Result<Option<ChargedColumn>> {
    let evaluate = |row| a.get(row).zip(b.get(row)).map(|(a, b)| floats(a, b)).transpose();
    match column {
        ColumnKind::Float32 => primitive_column::<Float32Type>(len, ctx, |row| Ok(evaluate(row)?.map(|v| v as f32))).map(Some),
        ColumnKind::Float64 => primitive_column::<Float64Type>(len, ctx, evaluate).map(Some),
        _ => Ok(None),
    }
}

fn numeric_pair<'a>(args: &[Operand<'a>]) -> Option<(NumericInput<'a>, NumericInput<'a>)> {
    let [a, b] = args else { return None; };
    NumericInput::new(*a).zip(NumericInput::new(*b))
}

fn division_callbacks(modulo: bool) -> (fn(i128, i128) -> Result<i128>, fn(f64, f64) -> Result<f64>, RowFn) {
    if modulo { (integer_mod, float_mod, eval_mod) } else { (integer_div, float_div, eval_div) }
}

fn division_column(
    args: &[Operand<'_>],
    len: usize,
    ctx: &EvalContext<'_>,
    modulo: bool,
    result_type: &LogicalType,
) -> Result<ChargedColumn> {
    let (integers, floats, fallback) = division_callbacks(modulo);
    if let Some((a, b)) = numeric_pair(args) {
        let planned = scalar_operand(result_type).as_ref().and_then(number_of);
        let column = operator_row::quotient_column(numeric_input_number(&a), numeric_input_number(&b), planned);
        let fast = match (&a, &b) {
            (NumericInput::Integer(left), NumericInput::Integer(right)) =>
                division_int_column(column, left, right, len, ctx, modulo, integers)?,
            _ => division_float_column(column, &a, &b, len, ctx, floats)?,
        };
        if let Some(charged) = fast { return Ok(charged); }
    }
    crate::lift::lift_elementwise_column(fallback, args, len, &LogicalType::Nothing, ctx)
}

pub(super) fn div_column(args: &[Operand<'_>], len: usize, result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    division_column(args, len, ctx, false, result_type)
}

pub(super) fn mod_column(args: &[Operand<'_>], len: usize, result_type: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    division_column(args, len, ctx, true, result_type)
}

fn sign_change_integer(a: &Value, abs: bool) -> Option<Result<Value>> {
    Some(match a {
        Value::I8(v) => sign_changed((*v).into(), Width::W8, abs).map(|v| Value::I8(v as i8)).ok_or_else(overflow),
        Value::I16(v) => sign_changed((*v).into(), Width::W16, abs).map(|v| Value::I16(v as i16)).ok_or_else(overflow),
        Value::I32(v) => sign_changed((*v).into(), Width::W32, abs).map(|v| Value::I32(v as i32)).ok_or_else(overflow),
        Value::I64(v) => sign_changed(*v, Width::W64, abs).map(Value::I64).ok_or_else(overflow),
        _ => return None,
    })
}

fn signed_f32(value: f32, abs: bool) -> f32 {
    f32::from_bits(arithmetic_step::sign_bits_32(value.to_bits(), abs))
}

fn signed_f64(value: f64, abs: bool) -> f64 {
    f64::from_bits(arithmetic_step::sign_bits_64(value.to_bits(), abs))
}

fn sign_change_other(a: &Value, abs: bool, err_msg: &str) -> Result<Value> {
    match a {
        Value::F16(bits) => Ok(Value::F16(arithmetic_step::half_float_sign_bits(*bits, abs))),
        Value::F32(v) => Ok(Value::F32(signed_f32(*v, abs))),
        Value::F64(v) => Ok(Value::F64(signed_f64(*v, abs))),
        Value::Decimal(v) => crate::decimal::decimal_sign(v, abs).map(Value::Decimal),
        _ => number(a).map(|n| Value::F64(signed_f64(n, abs))).ok_or_else(|| type_mismatch(err_msg)),
    }
}

pub(super) fn eval_negate(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(type_mismatch("Negation expects 1 argument")); };
    match a {
        Value::Null | Value::Undefined => return Ok(Value::Null),
        Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. }
        | Value::IntervalMonthDayMicro { .. } | Value::IntervalMonthDayNano { .. } =>
            return operator_row::scale(a.held(), -1).map(stored).map_err(faulted),
        _ => {}
    }
    numeric_sign(a, false, "Negation requires numeric operand")
}

pub(super) fn eval_abs(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(type_mismatch("ABS expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    numeric_sign(a, true, "ABS requires numeric operand")
}

fn numeric_sign(a: &Value, abs: bool, message: &str) -> Result<Value> {
    match sign_change_integer(a, abs) {
        Some(result) => result,
        None => sign_change_other(a, abs, message),
    }
}

fn is_null_only_operand(input: Operand<'_>) -> bool {
    matches!(input, Operand::Null | Operand::Constant(Value::Null | Value::Undefined))
        || matches!(input, Operand::Column { array, .. } if array.data_type() == &arrow_schema::DataType::Null)
}

fn sign_int_column(input: Operand<'_>, len: usize, ctx: &EvalContext<'_>, abs: bool) -> Result<Option<ChargedColumn>> {
    macro_rules! signed {
        ($arrow:ty, $value:ident, $native:ty, $width:ident) => {
            if let Some(input) = primitive::<$arrow>(input, |v| match v { Value::$value(v) => Some(*v), _ => None }) {
                return primitive_column::<$arrow>(len, ctx, |row| {
                    input.get(row, PrimitiveArray::value)
                        .map(|v: $native| sign_changed(v.into(), Width::$width, abs).map(|v| v as $native).ok_or_else(overflow))
                        .transpose()
                }).map(Some);
            }
        };
    }
    signed!(Int8Type, I8, i8, W8);
    signed!(Int16Type, I16, i16, W16);
    signed!(Int32Type, I32, i32, W32);
    signed!(Int64Type, I64, i64, W64);
    Ok(None)
}

fn sign_float_column(input: Operand<'_>, len: usize, ctx: &EvalContext<'_>, abs: bool) -> Result<Option<ChargedColumn>> {
    if let Some(input) = primitive::<Float32Type>(input, |v| match v { Value::F32(v) => Some(*v), _ => None }) {
        return primitive_column::<Float32Type>(len, ctx, |row| {
            Ok(input.get(row, PrimitiveArray::value).map(|v| signed_f32(v, abs)))
        }).map(Some);
    }
    sign_double_column(input, len, ctx, abs)
}

fn sign_double_column(input: Operand<'_>, len: usize, ctx: &EvalContext<'_>, abs: bool) -> Result<Option<ChargedColumn>> {
    if let Some(input) = primitive::<Float64Type>(input, |v| match v { Value::F64(v) => Some(*v), _ => None }) {
        return primitive_column::<Float64Type>(len, ctx, |row| {
            Ok(input.get(row, PrimitiveArray::value).map(|v| signed_f64(v, abs)))
        }).map(Some);
    }
    Ok(None)
}

fn signed_column(input: Operand<'_>, len: usize, ctx: &EvalContext<'_>, abs: bool) -> Result<Option<ChargedColumn>> {
    if is_null_only_operand(input) { return Ok(None); }
    match sign_int_column(input, len, ctx, abs)? {
        Some(col) => Ok(Some(col)),
        None => sign_float_column(input, len, ctx, abs),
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
        if let Some(col) = signed_column(*input, len, ctx, abs)? { return Ok(col); }
    }
    let fallback = if abs { eval_abs } else { eval_negate };
    let ty = if *ty == LogicalType::Null { ty } else { &LogicalType::Nothing };
    crate::lift::lift_elementwise_column(fallback, args, len, ty, ctx)
}

pub(super) fn abs_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    sign_column(args, len, ty, ctx, true)
}

pub(super) fn negate_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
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

pub(super) fn floor_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    float_math_column(args, len, ty, ctx, f64::floor, eval_floor)
}

pub(super) fn ceil_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
    float_math_column(args, len, ty, ctx, f64::ceil, eval_ceil)
}

pub(super) fn round_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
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

pub(super) fn sql_round_column(args: &[Operand<'_>], len: usize, ty: &LogicalType, ctx: &EvalContext<'_>) -> Result<ChargedColumn> {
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

/// A decimal gives the whole number `to` which it goes, as a decimal, and any other number the DOUBLE of `op`.
fn whole_number(args: &[Value], to: Toward, op: fn(f64) -> f64) -> Result<Value> {
    match args {
        [Value::Decimal(value)] => decimal_whole(value, to).map(Value::Decimal),
        _ => unary_f64(args, op),
    }
}

pub(super) fn eval_ceil(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    whole_number(args, Toward::Above, f64::ceil)
}

pub(super) fn eval_floor(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    whole_number(args, Toward::Below, f64::floor)
}

fn round_shortest_decimal(value: f64, scale: i128) -> f64 {
    rounded_magnitude(value, scale).map_or(value, |rounded| rounded.copysign(value))
}

fn rounded_magnitude(value: f64, scale: i128) -> Option<f64> {
    let (digits, places) = crate::cast::shortest_decimal(value)?;
    let diff = arithmetic_step::round_decimal_places_diff(places, scale)?;
    nearest_whole(digits, diff)
        .and_then(|whole| format!("{whole}e-{scale}").parse::<f64>().ok())
}

fn round_scaled(value: f64, scale: i128) -> f64 {
    let RoundScalePlan::Scaled { exp1, exp2, non_positive, within_near_scale } = arithmetic_step::round_scale_plan(scale) else {
        return value * 0.0;
    };
    let factor = 10f64.powi(exp1);
    // No double holds a power of ten past 10^308.
    let scaled = value * factor * 10f64.powi(exp2);
    let magnitude = scaled.abs().to_bits();
    if arithmetic_step::round_takes_direct_path(non_positive, within_near_scale, magnitude) {
        return scaled.round() / factor;
    }
    if arithmetic_step::round_returns_unchanged(value == 0.0, magnitude) {
        return value;
    }
    round_shortest_decimal(value, scale)
}

/// `value` rounded to `scale` places, a half away from zero. A NaN and an infinity stay as they are.
fn round_places(value: f64, scale: i128) -> f64 {
    if value.is_finite() { round_scaled(value, scale) } else { value }
}

#[cfg(test)]
#[test]
fn rounding_splits_large_scales_and_observes_binary64_cutoffs() {
    for (scale, tail) in [(308, 0), (309, 1), (615, 307), (616, 308), (i128::MAX, 308)] {
        let RoundScalePlan::Scaled { exp1, exp2, .. } = arithmetic_step::round_scale_plan(scale) else {
            panic!("positive scale must have a factor");
        };
        assert_eq!((exp1, exp2), (308, tail));
    }
    let near = ((1u64 << 48) as f64).to_bits();
    let finer = ((1u64 << 55) as f64).to_bits();
    assert!(arithmetic_step::round_takes_direct_path(false, true, near - 1));
    assert!(!arithmetic_step::round_takes_direct_path(false, true, near));
    assert!(!arithmetic_step::round_returns_unchanged(false, finer - 1));
    for bits in [finer, f64::INFINITY.to_bits(), f64::NAN.to_bits()] {
        assert!(arithmetic_step::round_returns_unchanged(false, bits));
    }
    assert_eq!(round_places(-1.0, i128::MIN).to_bits(), (-0.0f64).to_bits());
    assert_eq!(round_places(-f64::MAX, i128::MAX), -f64::MAX);
    assert_eq!(round_places(1.25, 1), 1.3);
}

/// `ROUND` of SQL: a DOUBLE rounded to a whole number takes a half to the even one, and a null scale gives null for every value.
pub(super) fn eval_sql_round(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match (arithmetic_step::arity_one_or_two(args.len()), args) {
        (arithmetic_step::ArityOneOrTwo::One, [_]) => whole_number(args, Toward::Nearest, f64::round_ties_even),
        (arithmetic_step::ArityOneOrTwo::Two, [value, scale]) => sql_round_pair(value, scale),
        _ => Err(type_mismatch("ROUND expects 1 or 2 arguments")),
    }
}

fn sql_round_pair(value: &Value, scale: &Value) -> Result<Value> {
    if crate::kernel_step::strict_pair_null(is_null(value), is_null(scale)) {
        return Ok(Value::Null);
    }
    let value = number(value).ok_or_else(|| type_mismatch("ROUND requires numeric operand"))?;
    let scale = integer(scale).ok_or_else(|| type_mismatch("ROUND scale must be integer"))?;
    Ok(Value::F64(round_places(value, scale)))
}

pub(super) fn eval_round(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [_] => whole_number(args, Toward::Nearest, f64::round),
        [a, scale] => round_pair(a, scale),
        _ => Err(type_mismatch("ROUND expects 1 or 2 arguments")),
    }
}

fn round_pair(a: &Value, scale: &Value) -> Result<Value> {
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

pub(super) fn eval_power(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else {
        return Err(type_mismatch("POWER expects 2 arguments"));
    };
    if crate::kernel_step::strict_pair_null(is_null(a), is_null(b)) {
        return Ok(Value::Null);
    }
    let (Some(x), Some(y)) = (number(a), number(b)) else {
        return Err(type_mismatch("POWER requires numeric operands"));
    };
    Ok(Value::F64(libm::pow(x, y)))
}

pub(super) fn eval_sqrt(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::sqrt)
}

// The logarithms, exponentials and trigonometry come from the pinned `libm`. The platform's differ in the last bit, and a
// value that one node computed or stored must equal the one that another node computes.
pub(super) fn eval_exp(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, libm::exp)
}

pub(super) fn eval_ln(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, libm::log)
}

pub(super) fn eval_log10(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, libm::log10)
}

pub(super) fn eval_log(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [a] => unary_f64(&[a.clone()], libm::log10),
        [base, x] => log_pair(base, x),
        _ => Err(type_mismatch("LOG expects 1 or 2 arguments")),
    }
}

fn log_pair(base: &Value, x: &Value) -> Result<Value> {
    if crate::kernel_step::strict_pair_null(is_null(base), is_null(x)) {
        return Ok(Value::Null);
    }
    let (Some(b), Some(v)) = (number(base), number(x)) else {
        return Err(type_mismatch("LOG requires numeric operands"));
    };
    Ok(Value::F64(libm::log(v) / libm::log(b)))
}

pub(super) fn eval_sin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::sin) }
pub(super) fn eval_cos(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::cos) }
pub(super) fn eval_tan(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::tan) }
pub(super) fn eval_asin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::asin) }
pub(super) fn eval_acos(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::acos) }
pub(super) fn eval_atan(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::atan) }
pub(super) fn eval_sinh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::sinh) }
pub(super) fn eval_cosh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::cosh) }
pub(super) fn eval_tanh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, libm::tanh) }

fn out_of_domain() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - the argument is outside the domain of the function")
}

/// SQL's rule for a function of floating values: a NaN and an infinity come only from one in the arguments.
/// Any other is an argument outside the domain or a result outside the range, and is refused.
pub(super) fn in_range(args: &[Value], answer: Result<Value>) -> Result<Value> {
    let answer = answer?;
    let Value::F64(value) = &answer else { return Ok(answer) };
    apply_range(float_verdict(args, *value), answer)
}

fn float_verdict(args: &[Value], value: f64) -> RangeVerdict {
    let any = |test: fn(f64) -> bool| args.iter().filter_map(number).any(test);
    arithmetic_step::float_range_verdict(value.is_nan(), any(f64::is_nan), value.is_infinite(), any(f64::is_infinite))
}

fn apply_range(verdict: RangeVerdict, answer: Value) -> Result<Value> {
    match verdict {
        RangeVerdict::OutOfDomain => Err(out_of_domain()),
        RangeVerdict::Overflow => Err(overflow()),
        RangeVerdict::Ok => Ok(answer),
    }
}

/// `in_range`, and a zero that stands for a smaller number than a double holds is refused too.
pub(super) fn in_range_nonzero(args: &[Value], answer: Result<Value>) -> Result<Value> {
    let answer = in_range(args, answer)?;
    let finite = args.iter().filter_map(number).all(f64::is_finite);
    let zero_base = args.first().and_then(number) == Some(0.0);
    let zero = match &answer { Value::F64(value) => *value == 0.0, _ => false };
    if arithmetic_step::nonzero_underflow_refused(zero, finite, zero_base) {
        return Err(overflow());
    }
    Ok(answer)
}

pub(super) fn eval_sql_power(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    if let [base, exponent] = args
        && arithmetic_step::sql_power_zero_neg_domain_error(
            number(base) == Some(0.0),
            number(exponent).is_some_and(|exponent| exponent < 0.0),
        )
    {
        return Err(out_of_domain());
    }
    in_range_nonzero(args, eval_power(args, ctx))
}

pub(super) fn eval_sql_log(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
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
    let best = extremum_value(args, ctx, pick_greater)?;
    best.map_or(Ok(Value::Null), |best| crate::cast::in_common_type(best, common, ctx))
}

fn extremum_value<'a>(args: &'a [Value], ctx: &EvalContext<'_>, pick_greater: bool) -> Result<Option<&'a Value>> {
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
    Ok(best)
}

pub(super) fn eval_greatest(args: &[Value], common: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    eval_extremum(args, common, ctx, true)
}

pub(super) fn eval_least(args: &[Value], common: &LogicalType, ctx: &EvalContext<'_>) -> Result<Value> {
    eval_extremum(args, common, ctx, false)
}

/// A REAL as the DOUBLE of the same number. Every other value stays as it is.
pub(super) fn eval_real_as_double(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [value] = args else { return Err(type_mismatch("A REAL operand expects 1 argument")); };
    Ok(match value {
        Value::F32(number) => Value::F64(f64::from(*number)),
        other => other.clone(),
    })
}

/// A DOUBLE as the nearest REAL. Every other value stays as it is.
pub(super) fn eval_double_as_real(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [value] = args else { return Err(type_mismatch("A DOUBLE operand expects 1 argument")); };
    Ok(match value {
        Value::F64(number) => Value::F32(*number as f32),
        other => other.clone(),
    })
}

pub(super) fn eval_double(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(type_mismatch("double expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    number(a).map(Value::F64).ok_or_else(|| type_mismatch("double requires numeric operand"))
}

pub(super) fn eval_meta_double(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(type_mismatch("_meta_double expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    Ok(number(a).map_or(Value::Null, Value::F64))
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

/// Verus reads neither side of this: what was computed is stored as the value that shows it, with the same kind. (Unrun.)
#[cfg(test)]
#[test]
fn a_stored_value_shows_what_was_computed() {
    use crate::operator_type::{Kind, Span};
    let integer = |width, value| Computed::Integer { width, value };
    let whole = |width| Kind::Number(Number::Signed(width));
    for (computed, value, kind) in [
        (integer(Width::W8, -128), Value::I8(-128), whole(Width::W8)),
        (integer(Width::W16, -129), Value::I16(-129), whole(Width::W16)),
        (integer(Width::W32, 40_000), Value::I32(40_000), whole(Width::W32)),
        (integer(Width::W64, i64::MIN), Value::I64(i64::MIN), whole(Width::W64)),
        (Computed::Duration { value: 3, unit: TimeUnit::Second }, Value::Duration { value: 3, unit: TimeUnit::Second },
            Kind::Duration(TimeUnit::Second)),
        (Computed::Months(4), Value::IntervalYearMonth(4), Kind::Interval(Span::Months)),
        (Computed::Days { days: 1, millis: 2 }, Value::IntervalDayTime { days: 1, milliseconds: 2 }, Kind::Interval(Span::Days)),
        (Computed::Micro { months: 1, days: 2, nanos: 3_000 },
            Value::IntervalMonthDayMicro { months: 1, days: 2, nanoseconds: 3_000 }, Kind::Interval(Span::Micro)),
        (Computed::Nano { months: 1, days: 2, nanos: 3 },
            Value::IntervalMonthDayNano { months: 1, days: 2, nanoseconds: 3 }, Kind::Interval(Span::Nano)),
    ] {
        assert_eq!(stored(computed), value);
        assert_eq!(operator_row::kind_held(value.held()), Some(kind), "{value:?}");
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
    use rtdb_storage_encoding::decimal_text::DecimalValue;
    let decimal = |coefficient: i128, precision, scale| {
        Value::Decimal(DecimalValue::new(coefficient.to_be_bytes().to_vec(), precision, scale, 128).unwrap())
    };
    let numbers = [
        Value::I8(7), Value::I16(7), Value::I32(7), Value::I64(7), Value::F16(0x4700), Value::F32(7.0), Value::F64(7.0),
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
        statement_instant: crate::StatementInstant::pinned(rtdb_storage_encoding::instant_text::Instant::new(0, 0).unwrap()),
        timezone: rtdb_storage_encoding::zone::ZoneId::utc(),
        entropy: None,
        names: &crate::EmptyCatalogNames,
        text_scores: None,
        snapshot_token: None,
        principal: Some("test"),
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
