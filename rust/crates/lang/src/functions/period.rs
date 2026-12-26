//! SQL:2011 temporal period constructor and predicate callables (Pass I §3.2).

use rtdb_value::{
    error::{Anomaly, Result},
    logical::{ListKind, LogicalType, ScalarType, TimeUnit},
    period_relation::{self, Period, Relation},
    value::Value,
};

use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::context::EvalContext;
use crate::kernel::Kernel;
use crate::volatility::Volatility;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod period_step;
use period_step::{Answer, Containment, Held, Placed};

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

/// The microsecond of an instant. A date and a local timestamp are placed in the session zone.
fn instant_micros(value: &Value, ctx: &EvalContext<'_>) -> Result<i64> {
    let day = value.date_days();
    let (ticks, unit, zoned) = match value {
        Value::Timestamp { value, unit, timezone, .. } => (*value, *unit, Some(timezone.is_some())),
        _ => (0, TimeUnit::Microsecond, None),
    };
    let endpoint = || period_err("PERIOD endpoints must be dates, timestamps or NULL");
    match period_step::placed(day.is_some(), zoned) {
        Placed::Day => crate::cast::date_timestamp_ticks(day.ok_or_else(endpoint)?, TimeUnit::Microsecond, Some(&ctx.timezone)),
        Placed::Zoned => unit.timestamp_micros(ticks).map(|time| time.0),
        Placed::Local => crate::cast::local_timestamp_ticks(ticks, unit, TimeUnit::Microsecond, &ctx.timezone),
        Placed::Refused => Err(endpoint()),
    }
}

fn eval_period(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [from, to] = operands(args, "PERIOD expects 2 arguments")?;
    Period::new(bound_micros(from, ctx)?, bound_micros(to, ctx)?).map(Value::TimestampTzRange)
        .ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_PERIOD, "PERIOD start must be strictly before end"))
}

/// A bound as an instant, or null for the open end.
fn bound_value(at: Option<i64>) -> Value {
    at.map_or(Value::Null, |at| Value::instant(at, TimeUnit::Microsecond, "UTC"))
}

pub(super) fn eval_period_lower(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "Period lower expects 1 argument")?;
    Ok(bound_value(period.and_then(|period| period_step::start_of(period.lower()))))
}

pub(super) fn eval_period_upper(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "Period upper expects 1 argument")?;
    Ok(bound_value(period.and_then(|period| period_step::end_of(period.upper()))))
}

fn eval_lower_inf(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "LOWER_INF expects 1 argument")?;
    Ok(period.map_or(Value::Null, |period| Value::Bool(period_step::starts_open(period.lower()))))
}

fn eval_upper_inf(args: &[Value], _ctx: &EvalContext<'_>) -> Result<Value> {
    let period = only_period(args, "UPPER_INF expects 1 argument")?;
    Ok(period.map_or(Value::Null, |period| Value::Bool(period_step::ends_open(period.upper()))))
}

fn period_pair(args: &[Value], relation: Relation) -> Result<Value> {
    let periods = two_periods(args, "Period predicate expects 2 arguments", "Period predicate requires period operands")?;
    Ok(periods.map_or(Value::Null, |(left, right)| {
        Value::Bool(period_relation::relates(relation, left.lower(), left.upper(), right.lower(), right.upper()))
    }))
}

fn eval_contains(args: &[Value], ctx: &EvalContext<'_>) -> Result<Value> {
    let [outer, inner] = operands(args, "CONTAINS expects 2 arguments")?;
    let first = "CONTAINS first operand must be a period";
    let second = "CONTAINS second operand must be period or timestamp";
    match period_step::containment(held(outer), held(inner)) {
        Containment::Null => Ok(Value::Null),
        Containment::OfPeriod => {
            let (outer, inner) = (period_of(outer, first)?, period_of(inner, second)?);
            Ok(Value::Bool(period_relation::contains(outer.lower(), outer.upper(), inner.lower(), inner.upper())))
        }
        Containment::OfInstant => {
            let outer = period_of(outer, first)?;
            Ok(Value::Bool(period_relation::contains_point(outer.lower(), outer.upper(), i128::from(instant_micros(inner, ctx)?))))
        }
        Containment::OuterRefused => Err(period_err(first)),
        Containment::InnerRefused => Err(period_err(second)),
    }
}

fn eval_overlaps(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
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

pub(super) fn eval_intersection(args: &[Value], _: &EvalContext<'_>) -> Result<Value> {
    let periods = two_periods(args, "Period intersection expects two arguments", "Period intersection requires period operands")?;
    let Some((left, right)) = periods else { return Ok(Value::Null) };
    let (lower, upper) = period_relation::narrow(left.lower(), left.upper(), right.lower(), right.upper());
    Ok(Period::new(Some(lower), Some(upper)).map_or(Value::Null, Value::TimestampTzRange))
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
    ResultRule::Derived(|args| {
        let operand = super::operand(args, 0)?;
        if period_step::bound_passes(matches!(operand, LogicalType::Nothing), matches!(operand, LogicalType::Null)) {
            return Ok(operand.clone());
        }
        Ok(LogicalType::Scalar(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".into()),
        }).maybe())
    })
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
    let mut defs = bound_defs();
    defs.extend(relation_defs());
    defs
}

/// The constructor of a period and the scalars over one period.
fn bound_defs() -> Vec<FunctionDef> {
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
    ]
}

/// The predicates over two periods or more, and over a period and an instant.
fn relation_defs() -> Vec<FunctionDef> {
    vec![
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
        period_pred_def(ScalarId::PeriodEquals, "equals", &["equals?"], |args, _| period_pair(args, Relation::Equals)),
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
        period_pred_def(ScalarId::PeriodStrictlyContains, "strictly_contains", &["strictly_contains?"], |args, _| period_pair(args, Relation::StrictlyContains)),
        period_pred_def(ScalarId::PeriodStrictlyOverlaps, "strictly_overlaps", &["strictly_overlaps?"], |args, _| period_pair(args, Relation::StrictlyOverlaps)),
        period_pred_def(ScalarId::PeriodPrecedes, "precedes", &["precedes?"], |args, _| period_pair(args, Relation::Precedes)),
        period_pred_def(ScalarId::PeriodStrictlyPrecedes, "strictly_precedes", &["strictly_precedes?"], |args, _| period_pair(args, Relation::StrictlyPrecedes)),
        period_pred_def(ScalarId::PeriodImmediatelyPrecedes, "immediately_precedes", &["immediately_precedes?"], |args, _| period_pair(args, Relation::ImmediatelyPrecedes)),
        period_pred_def(ScalarId::PeriodSucceeds, "succeeds", &["succeeds?"], |args, _| period_pair(args, Relation::Succeeds)),
        period_pred_def(ScalarId::PeriodStrictlySucceeds, "strictly_succeeds", &["strictly_succeeds?"], |args, _| period_pair(args, Relation::StrictlySucceeds)),
        period_pred_def(ScalarId::PeriodImmediatelySucceeds, "immediately_succeeds", &["immediately_succeeds?"], |args, _| period_pair(args, Relation::ImmediatelySucceeds)),
        period_pred_def(ScalarId::PeriodLags, "lags", &["lags?"], |args, _| period_pair(args, Relation::Lags)),
        period_pred_def(ScalarId::PeriodStrictlyLags, "strictly_lags", &["strictly_lags?"], |args, _| period_pair(args, Relation::StrictlyLags)),
        period_pred_def(ScalarId::PeriodImmediatelyLags, "immediately_lags", &["immediately_lags?"], |args, _| period_pair(args, Relation::ImmediatelyLags)),
        period_pred_def(ScalarId::PeriodLeads, "leads", &["leads?"], |args, _| period_pair(args, Relation::Leads)),
        period_pred_def(ScalarId::PeriodStrictlyLeads, "strictly_leads", &["strictly_leads?"], |args, _| period_pair(args, Relation::StrictlyLeads)),
        period_pred_def(ScalarId::PeriodImmediatelyLeads, "immediately_leads", &["immediately_leads?"], |args, _| period_pair(args, Relation::ImmediatelyLeads)),
    ]
}
