//! SQL:2011 temporal period constructor and predicate callables (Pass I §3.2).

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    period_relation,
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

fn is_null(v: &Value) -> bool {
    matches!(v, Value::Null | Value::Undefined)
}

fn period_err(msg: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FUNCTION_TYPE_MISMATCH, msg)
}

fn to_micros(value: &Value, default_bound: i64, ctx: &EvalContext<'_>) -> Result<i64> {
    if is_null(value) { Ok(default_bound) } else { instant_micros(value, ctx) }
}

/// The microsecond of an instant. A date and a local timestamp are placed in the session zone.
fn instant_micros(value: &Value, ctx: &EvalContext<'_>) -> Result<i64> {
    if let Some(day) = value.date_days() {
        return crate::cast::date_timestamp_ticks(day, TimeUnit::Microsecond, Some(&ctx.timezone));
    }
    match value {
        Value::Timestamp { value, unit, timezone: Some(_) } => unit.timestamp_micros(*value).map(|time| time.0),
        Value::Timestamp { value, unit, timezone: None } => crate::cast::local_timestamp_ticks(*value, *unit, TimeUnit::Microsecond, &ctx.timezone),
        _ => Err(period_err("PERIOD endpoints must be dates, timestamps or NULL")),
    }
}

fn eval_period(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [from, to] = args else { return Err(period_err("PERIOD expects 2 arguments")); };
    let lower = to_micros(from, i64::MIN, ctx)?;
    let upper = to_micros(to, i64::MAX, ctx)?;
    if lower >= upper {
        return Err(Anomaly::from_code(crate::errors::INVALID_PERIOD, "PERIOD start must be strictly before end"));
    }
    Ok(Value::TimestampTzRange { lower, upper })
}

pub(super) fn eval_period_lower(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(period_err("Period lower expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::TimestampTzRange { lower, .. } = a else { return Err(period_err("Expected period")); };
    if *lower == i64::MIN {
        Ok(Value::Null)
    } else {
        Ok(Value::Timestamp { value: *lower, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) })
    }
}

pub(super) fn eval_period_upper(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(period_err("Period upper expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::TimestampTzRange { upper, .. } = a else { return Err(period_err("Expected period")); };
    if *upper == i64::MAX {
        Ok(Value::Null)
    } else {
        Ok(Value::Timestamp { value: *upper, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) })
    }
}

fn eval_lower_inf(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(period_err("LOWER_INF expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::TimestampTzRange { lower, .. } = a else { return Err(period_err("Expected period")); };
    Ok(Value::Bool(*lower == i64::MIN))
}

fn eval_upper_inf(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let [a] = args else { return Err(period_err("UPPER_INF expects 1 argument")); };
    if is_null(a) { return Ok(Value::Null); }
    let Value::TimestampTzRange { upper, .. } = a else { return Err(period_err("Expected period")); };
    Ok(Value::Bool(*upper == i64::MAX))
}

fn period_pair(args: &[Value], pred: fn((i64, i64), (i64, i64)) -> bool) -> Result<Value> {
    let [a, b] = args else { return Err(period_err("Period predicate expects 2 arguments")); };
    if is_null(a) || is_null(b) { return Ok(Value::Null); }
    let (
        Value::TimestampTzRange { lower: l1, upper: u1 },
        Value::TimestampTzRange { lower: l2, upper: u2 },
    ) = (a, b)
    else {
        return Err(period_err("Period predicate requires period operands"));
    };
    Ok(Value::Bool(pred((*l1, *u1), (*l2, *u2))))
}

fn eval_contains(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [a, b] = args else { return Err(period_err("CONTAINS expects 2 arguments")); };
    if is_null(a) || is_null(b) { return Ok(Value::Null); }
    let Value::TimestampTzRange { lower: l1, upper: u1 } = a else {
        return Err(period_err("CONTAINS first operand must be a period"));
    };
    match b {
        Value::TimestampTzRange { lower: l2, upper: u2 } => {
            Ok(Value::Bool(period_relation::contains(*l1, *u1, *l2, *u2)))
        }
        Value::Timestamp { .. } => {
            Ok(Value::Bool(period_relation::contains_point(*l1, *u1, i128::from(instant_micros(b, ctx)?))))
        }
        _ => Err(period_err("CONTAINS second operand must be period or timestamp")),
    }
}

fn eval_equals(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 == l2 && u1 == u2)
}
fn eval_overlaps(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    let (mut lower, mut upper) = (i64::MIN, i64::MAX);
    for value in args {
        if is_null(value) {
            return Ok(Value::Null);
        }
        let Value::TimestampTzRange { lower: from, upper: to } = value else {
            return Err(period_err("OVERLAPS requires period operands"));
        };
        (lower, upper) = period_relation::narrow(lower, upper, *from, *to);
    }
    Ok(Value::Bool(period_relation::nonempty(lower, upper)))
}

pub(super) fn eval_intersection(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    let [left, right] = args else { return Err(period_err("Period intersection expects two arguments")); };
    if is_null(left) || is_null(right) {
        return Ok(Value::Null);
    }
    let (Value::TimestampTzRange { lower: l1, upper: u1 }, Value::TimestampTzRange { lower: l2, upper: u2 }) =
        (left, right) else { return Err(period_err("Period intersection requires period operands")); };
    let (lower, upper) = period_relation::narrow(*l1, *u1, *l2, *u2);
    Ok(if period_relation::nonempty(lower, upper) { Value::TimestampTzRange { lower, upper } } else { Value::Null })
}
fn eval_strictly_contains(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 < l2 && u1 > u2)
}
fn eval_strictly_overlaps(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 < u2 && l2 < u1 && !(l1 == l2 && u1 == u2))
}
fn eval_precedes(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(_, u1), (l2, _)| u1 <= l2)
}
fn eval_strictly_precedes(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(_, u1), (l2, _)| u1 < l2)
}
fn eval_immediately_precedes(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(_, u1), (l2, _)| u1 == l2)
}
fn eval_succeeds(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, _), (_, u2)| l1 >= u2)
}
fn eval_strictly_succeeds(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, _), (_, u2)| l1 > u2)
}
fn eval_immediately_succeeds(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, _), (_, u2)| l1 == u2)
}
fn eval_lags(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 >= l2 && u1 >= u2)
}
fn eval_strictly_lags(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 > l2 && u1 > u2)
}
fn eval_immediately_lags(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 > l2 && u1 == u2)
}
fn eval_leads(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 <= l2 && u1 <= u2)
}
fn eval_strictly_leads(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 < l2 && u1 < u2)
}
fn eval_immediately_leads(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    period_pair(args, |(l1, u1), (l2, u2)| l1 == l2 && u1 < u2)
}

pub(super) fn period_ty() -> LogicalType {
    LogicalType::List {
        kind: ListKind::TimestampTzRange,
        element: Box::new(LogicalType::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".to_owned()),
        })),
    }
}

pub(super) fn period_bound_type() -> ResultRule {
    ResultRule::Derived(|args| Ok(match super::operand(args, 0)? {
        LogicalType::Nothing => LogicalType::Nothing,
        LogicalType::Null => LogicalType::Null,
        _ => LogicalType::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        }).maybe(),
    }))
}

fn bool_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool))
}

fn period_pred_def(id: ScalarId, name: &'static str, aliases: &'static [&'static str], func: crate::kernel::RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::with_aliases(name, aliases),
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Period, TypePattern::Period]),
            result: bool_nullable(),
            kernel: Kernel::Elementwise(func),
            volatility: Volatility::Immutable,
        }]),
    }
}

pub fn defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Period,
            names: Nameable::with_aliases("period", &["tstzrange"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any, TypePattern::Any]),
                result: ResultRule::Fixed(period_ty()),
                kernel: Kernel::Elementwise(eval_period),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PeriodLower,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: period_bound_type(),
                kernel: Kernel::Elementwise(eval_period_lower),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PeriodUpper,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: period_bound_type(),
                kernel: Kernel::Elementwise(eval_period_upper),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::LowerInf,
            names: Nameable::named("lower_inf"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: bool_nullable(),
                kernel: Kernel::Elementwise(eval_lower_inf),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::UpperInf,
            names: Nameable::named("upper_inf"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: bool_nullable(),
                kernel: Kernel::Elementwise(eval_upper_inf),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PeriodContains,
            names: Nameable::with_aliases("contains", &["contains?"]),
            body: Body::Compute(vec![
                ComputeOverload {
                    params: Params::fixed([TypePattern::Period, TypePattern::Period]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(eval_contains),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Period, TypePattern::Timestamp]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(eval_contains),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        period_pred_def(ScalarId::PeriodEquals, "equals", &["equals?"], eval_equals),
        FunctionDef {
            id: ScalarId::PeriodOverlaps,
            names: Nameable::with_aliases("overlaps", &["overlaps?"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 2, pattern: TypePattern::Period },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(eval_overlaps),
                volatility: Volatility::Immutable,
            }]),
        },
        period_pred_def(ScalarId::PeriodStrictlyContains, "strictly_contains", &["strictly_contains?"], eval_strictly_contains),
        period_pred_def(ScalarId::PeriodStrictlyOverlaps, "strictly_overlaps", &["strictly_overlaps?"], eval_strictly_overlaps),
        period_pred_def(ScalarId::PeriodPrecedes, "precedes", &["precedes?"], eval_precedes),
        period_pred_def(ScalarId::PeriodStrictlyPrecedes, "strictly_precedes", &["strictly_precedes?"], eval_strictly_precedes),
        period_pred_def(ScalarId::PeriodImmediatelyPrecedes, "immediately_precedes", &["immediately_precedes?"], eval_immediately_precedes),
        period_pred_def(ScalarId::PeriodSucceeds, "succeeds", &["succeeds?"], eval_succeeds),
        period_pred_def(ScalarId::PeriodStrictlySucceeds, "strictly_succeeds", &["strictly_succeeds?"], eval_strictly_succeeds),
        period_pred_def(ScalarId::PeriodImmediatelySucceeds, "immediately_succeeds", &["immediately_succeeds?"], eval_immediately_succeeds),
        period_pred_def(ScalarId::PeriodLags, "lags", &["lags?"], eval_lags),
        period_pred_def(ScalarId::PeriodStrictlyLags, "strictly_lags", &["strictly_lags?"], eval_strictly_lags),
        period_pred_def(ScalarId::PeriodImmediatelyLags, "immediately_lags", &["immediately_lags?"], eval_immediately_lags),
        period_pred_def(ScalarId::PeriodLeads, "leads", &["leads?"], eval_leads),
        period_pred_def(ScalarId::PeriodStrictlyLeads, "strictly_leads", &["strictly_leads?"], eval_strictly_leads),
        period_pred_def(ScalarId::PeriodImmediatelyLeads, "immediately_leads", &["immediately_leads?"], eval_immediately_leads),
    ]
}
