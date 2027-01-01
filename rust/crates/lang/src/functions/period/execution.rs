use super::period_step;

use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{
    logical::TimeUnit,
    period_relation::{self, Period, Relation},
    value::Value,
}};

use crate::context::EvalContext;

use super::period_step::{Answer, Containment, Held, Placed};

/// What an operand holds.
fn held(value: &Value) -> Held {
    match value {
        Value::Null | Value::Undefined => Held::Null,
        Value::TimestampTzRange(_) => Held::Period,
        Value::Timestamp { .. } => Held::Instant,
        _ => Held::Other,
    }
}

fn is_null(v: &Value) -> bool {
    matches!(held(v), Held::Null)
}

fn period_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

/// The operands of a call that takes `N` of them.
fn operands<'a, const N: usize>(args: &'a [Value], arity: &str) -> Result<&'a [Value; N]> {
    if !period_step::takes(args.len(), N) { return Err(period_err(arity)); }
    args.first_chunk().ok_or_else(|| period_err(arity))
}

/// The period that an operand holds.
fn period_of<'a>(value: &'a Value, refusal: &str) -> Result<&'a Period> {
    match value {
        Value::TimestampTzRange(period) => Ok(period),
        _ => Err(period_err(refusal)),
    }
}

/// The period of the one operand of a call, or `None` for a null.
fn only_period<'a>(args: &'a [Value], arity: &str) -> Result<Option<&'a Period>> {
    let [value] = operands(args, arity)?;
    match period_step::one_answer(held(value)) {
        Answer::Null => Ok(None),
        Answer::Evaluated | Answer::Refused => period_of(value, "Expected period").map(Some),
    }
}

/// The two periods of a call, or `None` where either is null.
fn two_periods<'a>(args: &'a [Value], arity: &str, refusal: &str) -> Result<Option<(&'a Period, &'a Period)>> {
    let [left, right] = operands(args, arity)?;
    match period_step::pair_answer(held(left), held(right)) {
        Answer::Null => Ok(None),
        Answer::Evaluated | Answer::Refused => Ok(Some((period_of(left, refusal)?, period_of(right, refusal)?))),
    }
}

/// The microsecond of a bound, or `None` for the open end that NULL is.
fn bound_micros(value: &Value, ctx: &EvalContext<'_>) -> Result<Option<i64>> {
    if is_null(value) { Ok(None) } else { instant_micros(value, ctx).map(Some) }
}

fn timestamp_parts(value: &Value) -> (i64, TimeUnit, Option<bool>) {
    match value {
        Value::Timestamp { value, unit, timezone, .. } => (*value, *unit, Some(timezone.is_some())),
        _ => (0, TimeUnit::Microsecond, None),
    }
}

/// The microsecond of an instant. A date and a local timestamp are placed in the session zone.
fn instant_micros(value: &Value, ctx: &EvalContext<'_>) -> Result<i64> {
    let day = value.date_days();
    let (ticks, unit, zoned) = timestamp_parts(value);
    let endpoint = || period_err("PERIOD endpoints must be dates, timestamps or NULL");
    match period_step::placed(day.is_some(), zoned) {
        Placed::Day => crate::cast::date_timestamp_ticks(day.ok_or_else(endpoint)?, TimeUnit::Microsecond, Some(&ctx.timezone)),
        Placed::Zoned => unit.timestamp_micros(ticks).map(|time| time.0),
        Placed::Local => crate::cast::local_timestamp_ticks(ticks, unit, TimeUnit::Microsecond, &ctx.timezone),
        Placed::Refused => Err(endpoint()),
    }
}

pub(super) fn eval_period(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [from, to] = operands(args, "PERIOD expects 2 arguments")?;
    Period::new(bound_micros(from, ctx)?, bound_micros(to, ctx)?).map(Value::TimestampTzRange)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PERIOD, "PERIOD start must be strictly before end"))
}

/// A bound as an instant, or null for the open end.
fn bound_value(at: Option<i64>) -> Value {
    at.map_or(Value::Null, |at| Value::instant(at, TimeUnit::Microsecond, "UTC"))
}

pub(in crate::functions) fn eval_period_lower(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "Period lower expects 1 argument")?;
    Ok(bound_value(period.and_then(|period| period_step::start_of(period.lower()))))
}

pub(in crate::functions) fn eval_period_upper(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "Period upper expects 1 argument")?;
    Ok(bound_value(period.and_then(|period| period_step::end_of(period.upper()))))
}

pub(super) fn eval_lower_inf(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "LOWER_INF expects 1 argument")?;
    Ok(period.map_or(Value::Null, |period| Value::Bool(period_step::starts_open(period.lower()))))
}

pub(super) fn eval_upper_inf(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "UPPER_INF expects 1 argument")?;
    Ok(period.map_or(Value::Null, |period| Value::Bool(period_step::ends_open(period.upper()))))
}

pub(super) fn period_pair(args: &[Value], relation: Relation) -> Result<Value> {
    let periods = two_periods(args, "Period predicate expects 2 arguments", "Period predicate requires period operands")?;
    Ok(periods.map_or(Value::Null, |(left, right)| {
        Value::Bool(period_relation::relates(relation, left.lower(), left.upper(), right.lower(), right.upper()))
    }))
}

pub(super) fn eval_contains(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [outer, inner] = operands(args, "CONTAINS expects 2 arguments")?;
    containment_value(outer, inner, ctx)
}

fn containment_value(outer: &Value, inner: &Value, ctx: &EvalContext<'_>) -> Result<Value> {
    let first = "CONTAINS first operand must be a period";
    let second = "CONTAINS second operand must be period or timestamp";
    match period_step::containment(held(outer), held(inner)) {
        Containment::Null => Ok(Value::Null),
        Containment::OfPeriod => contains_period(period_of(outer, first)?, period_of(inner, second)?),
        Containment::OfInstant => contains_instant(period_of(outer, first)?, instant_micros(inner, ctx)?),
        Containment::OuterRefused => Err(period_err(first)),
        Containment::InnerRefused => Err(period_err(second)),
    }
}

fn contains_period(outer: &Period, inner: &Period) -> Result<Value> {
    Ok(Value::Bool(period_relation::contains(outer.lower(), outer.upper(), inner.lower(), inner.upper())))
}

fn contains_instant(outer: &Period, instant: i64) -> Result<Value> {
    Ok(Value::Bool(period_relation::contains_point(outer.lower(), outer.upper(), i128::from(instant))))
}

pub(super) fn eval_overlaps(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    let (mut lower, mut upper) = (i64::MIN, i64::MAX);
    for value in args {
        if matches!(period_step::one_answer(held(value)), Answer::Null) {
            return Ok(Value::Null);
        }
        let period = period_of(value, "OVERLAPS requires period operands")?;
        (lower, upper) = period_relation::narrow(lower, upper, period.lower(), period.upper());
    }
    Ok(Value::Bool(period_relation::nonempty(lower, upper)))
}

pub(in crate::functions) fn eval_intersection(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    let periods = two_periods(args, "Period intersection expects two arguments", "Period intersection requires period operands")?;
    let Some((left, right)) = periods else { return Ok(Value::Null) };
    let (lower, upper) = period_relation::narrow(left.lower(), left.upper(), right.lower(), right.upper());
    Ok(Period::new(Some(lower), Some(upper)).map_or(Value::Null, Value::TimestampTzRange))
}
