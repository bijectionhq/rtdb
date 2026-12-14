//! Arithmetic and mathematical scalar callables (Pass I §3.2).

use std::cmp::Ordering;

use rtdb_value::{
    calendar::CivilDateTime,
    error::{Anomaly, Result},
    errors::OVERFLOW_ERROR,
    instant_text::Instant,
    logical::{IntervalUnit, LogicalType, ScalarType, TimeUnit},
    numeric::{integer, number},
    order::{Direction, OrderKey},
    temporal_text::{interval_parts, nanos},
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

use super::temporal::{TemporalArithOp, temporal_arithmetic_type};

fn overflow() -> Anomaly {
    Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")
}

fn div_zero() -> Anomaly {
    Anomaly::from_code(crate::errors::DIVISION_BY_ZERO, "data exception - division by zero")
}

fn type_mismatch(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn binary_num(
    args: &[Value],
    int_op: fn(i128, i128) -> Result<i128>,
    flt_op: fn(f64, f64) -> Result<f64>,
) -> Result<Value> {
    let [a, b] = args else {
        return Err(type_mismatch("Binary arithmetic expects 2 arguments"));
    };
    if is_null(a) || is_null(b) {
        return Ok(Value::Null);
    }
    if let (Some(ia), Some(ib)) = (integer(a), integer(b)) {
        let out = int_op(ia, ib)?;
        let narrow = matches!(a, Value::I8(_) | Value::I16(_) | Value::I32(_))
            && matches!(b, Value::I8(_) | Value::I16(_) | Value::I32(_));
        return if narrow {
            if let Ok(v) = i32::try_from(out) {
                Ok(Value::I32(v))
            } else {
                i64::try_from(out).map(Value::I64).map_err(|_| overflow())
            }
        } else {
            i64::try_from(out).map(Value::I64).map_err(|_| overflow())
        };
    }
    let (Some(fa), Some(fb)) = (number(a), number(b)) else {
        return Err(type_mismatch("Arithmetic requires numeric operands"));
    };
    Ok(Value::F64(flt_op(fa, fb)?))
}

fn eval_add(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if let [left, right] = args && let Some(result) = crate::value_ops::decimal_add_sub(left, right, false) {
        return result;
    }
    binary_num(
        args,
        |a, b| a.checked_add(b).ok_or_else(overflow),
        |a, b| Ok(a + b),
    )
}

fn interval_add_type(args: &[LogicalType]) -> Result<LogicalType> {
    let [left, right] = args else {
        return Err(type_mismatch("Interval addition requires interval operands"));
    };
    if args.contains(&LogicalType::Nothing) { return Ok(LogicalType::Nothing); }
    if args.contains(&LogicalType::Null) { return Ok(LogicalType::Null); }
    let (Some(left), Some(right)) = (scalar_operand(left), scalar_operand(right)) else {
        return Err(type_mismatch("Interval addition requires interval operands"));
    };
    let result = temporal_arithmetic_type(TemporalArithOp::Add, &left, &right)
        .ok_or_else(|| type_mismatch("Interval addition requires interval operands"))?;
    ResultRule::FixedNullable(LogicalType::Scalar(result)).derive(args)
}

fn eval_interval_add(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [left, right] = args else { return Err(type_mismatch("Interval addition requires two operands")); };
    if is_null(left) || is_null(right) { return Ok(Value::Null); }
    let (Some((lm, ld, ln)), Some((rm, rd, rn))) = (interval_parts(left), interval_parts(right)) else {
        return Err(type_mismatch("Interval addition requires interval operands"));
    };
    let months = lm.checked_add(rm).ok_or_else(overflow)?;
    let days = ld.checked_add(rd).ok_or_else(overflow)?;
    let nanoseconds = ln.checked_add(rn).ok_or_else(overflow)?;
    match interval_add_type(&[left.logical_type(), right.logical_type()])? {
        LogicalType::Scalar(ScalarType::Interval(IntervalUnit::YearMonth)) => Ok(Value::IntervalYearMonth(months)),
        LogicalType::Scalar(ScalarType::Interval(IntervalUnit::MonthDayNano)) => Ok(Value::IntervalMonthDayNano { months, days, nanoseconds }),
        LogicalType::Scalar(ScalarType::IntervalMonthDayMicro) => Ok(Value::IntervalMonthDayMicro { months, days, nanoseconds }),
        _ => Err(type_mismatch("Interval addition requires interval operands")),
    }
}

fn eval_sub(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    if let [left, right] = args && let Some(result) = crate::value_ops::decimal_add_sub(left, right, true) {
        return result;
    }
    binary_num(
        args,
        |a, b| a.checked_sub(b).ok_or_else(overflow),
        |a, b| Ok(a - b),
    )
}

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

fn timestamp_arithmetic_type(op: TemporalArithOp, args: &[LogicalType]) -> Result<LogicalType> {
    let [left, right] = args else {
        return Err(type_mismatch("Timestamp arithmetic requires two temporal operands"));
    };
    if args.contains(&LogicalType::Nothing) { return Ok(LogicalType::Nothing); }
    if args.contains(&LogicalType::Null) { return Ok(LogicalType::Null); }
    let (Some(left), Some(right)) = (scalar_operand(left), scalar_operand(right)) else {
        return Err(type_mismatch("Timestamp arithmetic requires two temporal operands"));
    };
    let result = temporal_arithmetic_type(op, &left, &right)
        .ok_or_else(|| type_mismatch("Incompatible timestamp arithmetic operands"))?;
    ResultRule::FixedNullable(LogicalType::Scalar(result)).derive(args)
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

fn shift_timestamp(op: TemporalArithOp, timestamp: &Value, offset: &Value) -> Result<Value> {
    let Value::Timestamp { value, unit, .. } = timestamp else {
        return Err(type_mismatch("Timestamp arithmetic requires a timestamp"));
    };
    let LogicalType::Scalar(ScalarType::Timestamp { unit: output, timezone }) =
        timestamp_arithmetic_type(op, &[timestamp.logical_type(), offset.logical_type()])?
    else {
        return Err(type_mismatch("Timestamp offset must preserve the timestamp type"));
    };
    let direction = if op == TemporalArithOp::Add { 1 } else { -1 };
    let (base, offset) = if let Value::Duration { value: offset, unit: duration_unit } = offset {
        (nanos(*value, *unit), nanos(*offset, *duration_unit))
    } else {
        let (months, days, subday) = interval_parts(offset)
            .ok_or_else(|| type_mismatch("Timestamp offset must be a duration or interval"))?;
        let base = if months == 0 && days == 0 {
            nanos(*value, *unit)
        } else {
            calendar_shift(*value, *unit, timezone.as_deref(), i64::from(months) * direction, i64::from(days) * direction)?
        };
        (base, i128::from(subday))
    };
    let value = timestamp_ticks(base + offset * i128::from(direction), output)?;
    Ok(Value::Timestamp { value, unit: output, timezone })
}

fn eval_timestamp_add(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [left, right] = args else { return Err(type_mismatch("Timestamp addition requires two operands")); };
    if is_null(left) || is_null(right) { return Ok(Value::Null); }
    let (timestamp, offset) = if matches!(left, Value::Timestamp { .. }) { (left, right) } else { (right, left) };
    shift_timestamp(TemporalArithOp::Add, timestamp, offset)
}

fn eval_timestamp_sub(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [left, right] = args else { return Err(type_mismatch("Timestamp subtraction requires two operands")); };
    if is_null(left) || is_null(right) { return Ok(Value::Null); }
    if let (Value::Timestamp { value: a, unit: a_unit, .. }, Value::Timestamp { value: b, unit: b_unit, .. }) = (left, right) {
        let LogicalType::Scalar(ScalarType::Duration(unit)) =
            timestamp_arithmetic_type(TemporalArithOp::Sub, &[left.logical_type(), right.logical_type()])?
        else {
            return Err(type_mismatch("Timestamp difference must produce a duration"));
        };
        let value = timestamp_ticks(nanos(*a, *a_unit) - nanos(*b, *b_unit), unit)?;
        return Ok(Value::Duration { value, unit });
    }
    shift_timestamp(TemporalArithOp::Sub, left, right)
}

fn eval_date_difference(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [left, right] = args else {
        return Err(type_mismatch("Date subtraction expects two operands"));
    };
    if is_null(left) || is_null(right) {
        return Ok(Value::Null);
    }
    let (Some(left), Some(right)) = (left.date_days(), right.date_days()) else {
        return Err(type_mismatch("Date subtraction requires two dates"));
    };
    let days = left.checked_sub(right).ok_or_else(overflow)?;
    i32::try_from(days).map(Value::I32).map_err(|_| overflow())
}

fn eval_mul(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_num(
        args,
        |a, b| a.checked_mul(b).ok_or_else(overflow),
        |a, b| Ok(a * b),
    )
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

fn eval_interval_product(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [left, right] = args else {
        return Err(type_mismatch("Interval multiplication expects two operands"));
    };
    if is_null(left) || is_null(right) {
        return Ok(Value::Null);
    }
    if let Some(factor) = integer(left) {
        scale_interval(right, factor)
    } else {
        let factor = integer(right).ok_or_else(|| type_mismatch("Interval multiplication requires an integer"))?;
        scale_interval(left, factor)
    }
}

fn eval_div(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_num(
        args,
        |a, b| {
            if b == 0 {
                return Err(div_zero());
            }
            a.checked_div(b).ok_or_else(overflow)
        },
        |a, b| {
            if b == 0.0 {
                return Err(div_zero());
            }
            Ok(a / b)
        },
    )
}

fn eval_mod(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    binary_num(
        args,
        |a, b| {
            if b == 0 {
                return Err(div_zero());
            }
            let remainder = if b == -1 { 0 } else { a % b };
            if remainder != 0 && (remainder < 0) != (b < 0) {
                Ok(remainder + b)
            } else {
                Ok(remainder)
            }
        },
        |a, b| {
            if b == 0.0 {
                return Err(div_zero());
            }
            let remainder = a % b;
            if remainder != 0.0 && b.is_finite() && (remainder < 0.0) != (b < 0.0) {
                Ok(remainder + b)
            } else {
                Ok(remainder)
            }
        },
    )
}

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
        Value::F32(v) => Ok(Value::F32(-v)),
        Value::F64(v) => Ok(Value::F64(-v)),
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
        Value::F32(v) => Ok(Value::F32(v.abs())),
        Value::F64(v) => Ok(Value::F64(v.abs())),
        _ => number(a)
            .map(|n| Value::F64(n.abs()))
            .ok_or_else(|| type_mismatch("ABS requires numeric operand")),
    }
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
            let factor = 10f64.powi(s.clamp(-308, 308) as i32);
            Ok(Value::F64((x * factor).round() / factor))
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
    Ok(Value::F64(x.powf(y)))
}

fn eval_sqrt(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::sqrt)
}

fn eval_exp(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::exp)
}

fn eval_ln(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::ln)
}

fn eval_log10(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    unary_f64(args, f64::log10)
}

fn eval_log(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    match args {
        [a] => unary_f64(&[a.clone()], f64::log10),
        [base, x] => {
            if is_null(base) || is_null(x) {
                return Ok(Value::Null);
            }
            let (Some(b), Some(v)) = (number(base), number(x)) else {
                return Err(type_mismatch("LOG requires numeric operands"));
            };
            Ok(Value::F64(v.log(b)))
        }
        _ => Err(type_mismatch("LOG expects 1 or 2 arguments")),
    }
}

fn eval_sin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::sin) }
fn eval_cos(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::cos) }
fn eval_tan(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::tan) }
fn eval_asin(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::asin) }
fn eval_acos(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::acos) }
fn eval_atan(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::atan) }
fn eval_sinh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::sinh) }
fn eval_cosh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::cosh) }
fn eval_tanh(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> { unary_f64(args, f64::tanh) }

fn eval_extremum(args: &[Value], ctx: &EvalContext<'_>, pick_greater: bool) -> Result<Value> {
    let mut best: Option<(rtdb_value::order::OwnedOrderKey, &Value)> = None;
    for arg in args {
        if is_null(arg) {
            return Ok(Value::Null);
        }
        let key = OrderKey::from_value(arg, ctx.timezone)?.into_owned();
        let replace = match &best {
            None => true,
            Some((cur, _)) => {
                let ord = Direction::ASC_NULLS_LAST.compare_scalar(&key, cur)?;
                if pick_greater { ord == Ordering::Greater } else { ord == Ordering::Less }
            }
        };
        if replace {
            best = Some((key, arg));
        }
    }
    Ok(best.map_or(Value::Null, |(_, v)| v.clone()))
}

fn eval_greatest(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_extremum(args, ctx, true)
}

fn eval_least(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    eval_extremum(args, ctx, false)
}

fn f64_rule() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64))
}

fn unary_math_def(id: ScalarId, names: Nameable, func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Numeric]),
            result: f64_rule(),
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn binary_arith_def(id: ScalarId, func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::SyntaxOnly,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
            result: ResultRule::PromoteArgs,
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        {
            let mut def = binary_arith_def(ScalarId::Add, eval_add);
            let Body::Compute(overloads) = &mut def.body else { unreachable!() };
            overloads.push(ComputeOverload {
                params: Params::fixed([TypePattern::Interval, TypePattern::Interval]),
                result: ResultRule::Derived(interval_add_type),
                kernel: Kernel::Elementwise(eval_interval_add),
                volatility: Volatility::Immutable,
            });
            for offset in [TypePattern::Duration, TypePattern::Interval] {
                for params in [[TypePattern::Timestamp, offset.clone()], [offset, TypePattern::Timestamp]] {
                    overloads.push(ComputeOverload {
                        params: Params::fixed(params),
                        result: ResultRule::Derived(|args| timestamp_arithmetic_type(TemporalArithOp::Add, args)),
                        kernel: Kernel::Elementwise(eval_timestamp_add),
                        volatility: Volatility::Immutable,
                    });
                }
            }
            def
        },
        {
            let mut def = binary_arith_def(ScalarId::Sub, eval_sub);
            let Body::Compute(overloads) = &mut def.body else { unreachable!() };
            overloads.push(ComputeOverload {
                params: Params::fixed([TypePattern::Date, TypePattern::Date]),
                result: ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32)),
                kernel: Kernel::Elementwise(eval_date_difference),
                volatility: Volatility::Immutable,
            });
            for offset in [TypePattern::Duration, TypePattern::Interval, TypePattern::Timestamp] {
                overloads.push(ComputeOverload {
                    params: Params::fixed([TypePattern::Timestamp, offset]),
                    result: ResultRule::Derived(|args| timestamp_arithmetic_type(TemporalArithOp::Sub, args)),
                    kernel: Kernel::Elementwise(eval_timestamp_sub),
                    volatility: Volatility::Immutable,
                });
            }
            def
        },
        {
            let mut def = binary_arith_def(ScalarId::Mul, eval_mul);
            let Body::Compute(overloads) = &mut def.body else { unreachable!() };
            for (params, interval) in [
                ([TypePattern::Interval, TypePattern::Int], 0),
                ([TypePattern::Int, TypePattern::Interval], 1),
            ] {
                overloads.push(ComputeOverload {
                    params: Params::fixed(params),
                    result: ResultRule::SameAsArg(interval),
                    kernel: Kernel::Elementwise(eval_interval_product),
                    volatility: Volatility::Immutable,
                });
            }
            overloads.push(ComputeOverload {
                params: Params::fixed([TypePattern::Period, TypePattern::Period]),
                result: ResultRule::FixedNullable(super::period::period_ty().maybe()),
                kernel: Kernel::Elementwise(super::period::eval_intersection),
                volatility: Volatility::Immutable,
            });
            def
        },
        binary_arith_def(ScalarId::Div, eval_div),
        FunctionDef {
            id: ScalarId::Mod,
            names: Nameable::named("mod"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
                result: ResultRule::PromoteArgs,
                kernel: Kernel::Elementwise(eval_mod),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Negate,
            names: Nameable::SyntaxOnly,
            body: Body::Compute([TypePattern::Numeric, TypePattern::Interval].into_iter().map(|operand| {
                ComputeOverload {
                    params: Params::fixed([operand]),
                    result: ResultRule::SameAsArg(0),
                    kernel: Kernel::Elementwise(eval_negate),
                    volatility: Volatility::Immutable,
                }
            }).collect()),
        },
        FunctionDef {
            id: ScalarId::Abs,
            names: Nameable::named("abs"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric]),
                result: ResultRule::SameAsArg(0),
                kernel: Kernel::Elementwise(eval_abs),
                volatility: Volatility::Immutable,
            }]),
        },
        unary_math_def(ScalarId::Ceil, Nameable::with_aliases("ceil", &["ceiling"]), eval_ceil),
        unary_math_def(ScalarId::Floor, Nameable::named("floor"), eval_floor),
        FunctionDef {
            id: ScalarId::Round,
            names: Nameable::named("round"),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Numeric]),
                    result: f64_rule(),
                    kernel: Kernel::Elementwise(eval_round),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Numeric, TypePattern::Int]),
                    result: f64_rule(),
                    kernel: Kernel::Elementwise(eval_round),
                    volatility: Volatility::Immutable,
                },
            ]),
        },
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
        unary_math_def(ScalarId::Sqrt, Nameable::named("sqrt"), eval_sqrt),
        unary_math_def(ScalarId::Exp, Nameable::named("exp"), eval_exp),
        unary_math_def(ScalarId::Ln, Nameable::named("ln"), eval_ln),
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
        unary_math_def(ScalarId::Log10, Nameable::named("log10"), eval_log10),
        unary_math_def(ScalarId::Sin, Nameable::named("sin"), eval_sin),
        unary_math_def(ScalarId::Cos, Nameable::named("cos"), eval_cos),
        unary_math_def(ScalarId::Tan, Nameable::named("tan"), eval_tan),
        unary_math_def(ScalarId::Asin, Nameable::named("asin"), eval_asin),
        unary_math_def(ScalarId::Acos, Nameable::named("acos"), eval_acos),
        unary_math_def(ScalarId::Atan, Nameable::named("atan"), eval_atan),
        unary_math_def(ScalarId::Sinh, Nameable::named("sinh"), eval_sinh),
        unary_math_def(ScalarId::Cosh, Nameable::named("cosh"), eval_cosh),
        unary_math_def(ScalarId::Tanh, Nameable::named("tanh"), eval_tanh),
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
                result: ResultRule::Derived(|args| Ok(match &args[0] {
                    LogicalType::Nothing => LogicalType::Nothing,
                    LogicalType::Scalar(scalar) if crate::types::is_numeric_scalar(scalar) => LogicalType::Scalar(ScalarType::F64),
                    _ => LogicalType::Null,
                })),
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
                result: ResultRule::PromoteArgs,
                kernel: Kernel::Elementwise(eval_greatest),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Least,
            names: Nameable::named("least"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::PromoteArgs,
                kernel: Kernel::Elementwise(eval_least),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}
