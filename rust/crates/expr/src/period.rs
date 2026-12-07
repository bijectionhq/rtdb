use rtdb_plan::BuiltinFunction;
use crate::{EvalContext, cast};
use crate::{compare::nullish, numeric::inapplicable};
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType, ScalarType, TimeUnit}, value::Value};

/// Checks the ordering of canonical microsecond period endpoints, including the infinity sentinels.
pub fn validate_period_bounds(lower: i64, upper: i64) -> Result<()> {
    if lower < upper { return Ok(()); }
    Err(Anomaly::incorrect("xtdb/invalid-period", "'from' must be earlier than 'to' when constructing a period")
        .with_context("from", lower.into()).with_context("to", upper.into()))
}

pub(crate) fn intersection(left: &Value, right: &Value) -> Option<Value> {
    let (Value::TimestampTzRange { lower: lf, upper: lt }, Value::TimestampTzRange { lower: rf, upper: rt }) = (left, right) else { return None; };
    let (lower, upper) = ((*lf).max(*rf), (*lt).min(*rt));
    Some(if lower < upper { Value::TimestampTzRange { lower, upper } } else { Value::Null })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PeriodPredicate {
    Contains,
    StrictlyContains,
    Overlaps,
    StrictlyOverlaps,
    Equals,
    Precedes,
    StrictlyPrecedes,
    ImmediatelyPrecedes,
    Succeeds,
    StrictlySucceeds,
    ImmediatelySucceeds,
    Leads,
    StrictlyLeads,
    ImmediatelyLeads,
    Lags,
    StrictlyLags,
    ImmediatelyLags,
}

impl PeriodPredicate {

    pub(crate) fn builtin(self, question: bool) -> BuiltinFunction {
        match (self, question) {
            (Self::Contains, false) => BuiltinFunction::Contains,
            (Self::Contains, true) => BuiltinFunction::ContainsQuestion,
            (Self::StrictlyContains, false) => BuiltinFunction::StrictlyContains,
            (Self::StrictlyContains, true) => BuiltinFunction::StrictlyContainsQuestion,
            (Self::Overlaps, false) => BuiltinFunction::Overlaps,
            (Self::Overlaps, true) => BuiltinFunction::OverlapsQuestion,
            (Self::StrictlyOverlaps, false) => BuiltinFunction::StrictlyOverlaps,
            (Self::StrictlyOverlaps, true) => BuiltinFunction::StrictlyOverlapsQuestion,
            (Self::Equals, false) => BuiltinFunction::Equals,
            (Self::Equals, true) => BuiltinFunction::EqualsQuestion,
            (Self::Precedes, false) => BuiltinFunction::Precedes,
            (Self::Precedes, true) => BuiltinFunction::PrecedesQuestion,
            (Self::StrictlyPrecedes, false) => BuiltinFunction::StrictlyPrecedes,
            (Self::StrictlyPrecedes, true) => BuiltinFunction::StrictlyPrecedesQuestion,
            (Self::ImmediatelyPrecedes, false) => BuiltinFunction::ImmediatelyPrecedes,
            (Self::ImmediatelyPrecedes, true) => BuiltinFunction::ImmediatelyPrecedesQuestion,
            (Self::Succeeds, false) => BuiltinFunction::Succeeds,
            (Self::Succeeds, true) => BuiltinFunction::SucceedsQuestion,
            (Self::StrictlySucceeds, false) => BuiltinFunction::StrictlySucceeds,
            (Self::StrictlySucceeds, true) => BuiltinFunction::StrictlySucceedsQuestion,
            (Self::ImmediatelySucceeds, false) => BuiltinFunction::ImmediatelySucceeds,
            (Self::ImmediatelySucceeds, true) => BuiltinFunction::ImmediatelySucceedsQuestion,
            (Self::Leads, false) => BuiltinFunction::Leads,
            (Self::Leads, true) => BuiltinFunction::LeadsQuestion,
            (Self::StrictlyLeads, false) => BuiltinFunction::StrictlyLeads,
            (Self::StrictlyLeads, true) => BuiltinFunction::StrictlyLeadsQuestion,
            (Self::ImmediatelyLeads, false) => BuiltinFunction::ImmediatelyLeads,
            (Self::ImmediatelyLeads, true) => BuiltinFunction::ImmediatelyLeadsQuestion,
            (Self::Lags, false) => BuiltinFunction::Lags,
            (Self::Lags, true) => BuiltinFunction::LagsQuestion,
            (Self::StrictlyLags, false) => BuiltinFunction::StrictlyLags,
            (Self::StrictlyLags, true) => BuiltinFunction::StrictlyLagsQuestion,
            (Self::ImmediatelyLags, false) => BuiltinFunction::ImmediatelyLags,
            (Self::ImmediatelyLags, true) => BuiltinFunction::ImmediatelyLagsQuestion,
        }
    }

    pub(crate) fn canonical_name(self, question: bool) -> &'static str { self.builtin(question).name() }

    pub(crate) fn eval(self, question: bool, args: &[Value], context: &EvalContext<'_>) -> Result<Value> {
        let name = self.canonical_name(question);
        if args.iter().any(nullish) { return Ok(Value::Null); }
        let Value::TimestampTzRange { lower: lf, upper: lt } = &args[0] else { return Err(inapplicable(name, &[&args[0], &args[1]])); };
        let (rf, rt) = match &args[1] {
            Value::TimestampTzRange { lower, upper } => (*lower, *upper),
            point if self == Self::Contains && question => {
                let point = match point {
                    Value::Timestamp { value, timezone: Some(_), .. } => *value,
                    Value::Timestamp { unit, .. } => {
                        let Value::Timestamp { value, .. } = cast(point, &LogicalType::Scalar(ScalarType::Timestamp { unit: *unit, timezone: Some(context.timezone_str().into()) }), context.timezone_str())? else { return Err(inapplicable(name, &[point])); };
                        value
                    }
                    Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) => {
                        let Value::Timestamp { value, .. } = cast(point, &LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(context.timezone_str().into()) }), context.timezone_str())? else { return Err(inapplicable(name, &[point])); };
                        value
                    }
                    _ => return Err(inapplicable(name, &[point])),
                };
                return Ok(Value::Bool(*lf <= point && point < *lt));
            }
            point => return Err(inapplicable(name, &[&args[0], point])),
        };
        let (lf, lt) = (*lf, *lt);
        Ok(Value::Bool(match self {
            Self::Contains => lf <= rf && lt >= rt,
            Self::StrictlyContains => lf < rf && lt > rt,
            Self::Overlaps => lf < rt && lt > rf,
            Self::StrictlyOverlaps => lf > rf && lt < rt,
            Self::Equals => lf == rf && lt == rt,
            Self::Precedes => lt <= rf,
            Self::StrictlyPrecedes => lt < rf,
            Self::ImmediatelyPrecedes => lt == rf,
            Self::Succeeds => lf >= rt,
            Self::StrictlySucceeds => lf > rt,
            Self::ImmediatelySucceeds => lf == rt,
            Self::Leads => lf < rf && rf < lt && lt <= rt,
            Self::StrictlyLeads => lf < rf && rf < lt && lt < rt,
            Self::ImmediatelyLeads => lf < rf && lt == rt,
            Self::Lags => lf >= rf && rf < lt && lt > rt,
            Self::StrictlyLags => lf > rf && rf < lt && lt > rt,
            Self::ImmediatelyLags => lf == rf && lt > rt,
        }))
    }
}
