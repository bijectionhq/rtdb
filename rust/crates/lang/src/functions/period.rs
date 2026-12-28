//! SQL:2011 temporal period constructor and predicate callables (Pass I §3.2).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod period_step;

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub(super) use execution::{eval_period_lower, eval_period_upper, eval_intersection};
#[cfg(feature = "eval")]
use execution::{
    eval_period, eval_lower_inf, eval_upper_inf, period_pair, eval_contains, eval_overlaps,
};
#[cfg(feature = "eval")]
use rtdb_storage_encoding::period_relation::Relation;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType, TimeUnit, ListKind};
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::Kernel;
use crate::volatility::Volatility;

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
                kernel: Kernel::Elementwise(callback!(eval_period)),
                volatility: Volatility::Stable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PeriodLower,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: period_bound_type(),
                kernel: Kernel::Elementwise(callback!(eval_period_lower)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::PeriodUpper,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: period_bound_type(),
                kernel: Kernel::Elementwise(callback!(eval_period_upper)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::LowerInf,
            names: Nameable::named("lower_inf"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: bool_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_lower_inf)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::UpperInf,
            names: Nameable::named("upper_inf"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Period]),
                result: bool_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_upper_inf)),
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
                    kernel: Kernel::Elementwise(callback!(eval_contains)),
                    volatility: Volatility::Immutable,
                },
                ComputeOverload {
                    params: Params::fixed([TypePattern::Period, TypePattern::Timestamp]),
                    result: bool_nullable(),
                    kernel: Kernel::Elementwise(callback!(eval_contains)),
                    volatility: Volatility::Stable,
                },
            ]),
        },
        period_pred_def(ScalarId::PeriodEquals, "equals", &["equals?"], callback!(|args, _| period_pair(args, Relation::Equals))),
        FunctionDef {
            id: ScalarId::PeriodOverlaps,
            names: Nameable::with_aliases("overlaps", &["overlaps?"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 2, pattern: TypePattern::Period },
                result: bool_nullable(),
                kernel: Kernel::Elementwise(callback!(eval_overlaps)),
                volatility: Volatility::Immutable,
            }]),
        },
        period_pred_def(ScalarId::PeriodStrictlyContains, "strictly_contains", &["strictly_contains?"], callback!(|args, _| period_pair(args, Relation::StrictlyContains))),
        period_pred_def(ScalarId::PeriodStrictlyOverlaps, "strictly_overlaps", &["strictly_overlaps?"], callback!(|args, _| period_pair(args, Relation::StrictlyOverlaps))),
        period_pred_def(ScalarId::PeriodPrecedes, "precedes", &["precedes?"], callback!(|args, _| period_pair(args, Relation::Precedes))),
        period_pred_def(ScalarId::PeriodStrictlyPrecedes, "strictly_precedes", &["strictly_precedes?"], callback!(|args, _| period_pair(args, Relation::StrictlyPrecedes))),
        period_pred_def(ScalarId::PeriodImmediatelyPrecedes, "immediately_precedes", &["immediately_precedes?"], callback!(|args, _| period_pair(args, Relation::ImmediatelyPrecedes))),
        period_pred_def(ScalarId::PeriodSucceeds, "succeeds", &["succeeds?"], callback!(|args, _| period_pair(args, Relation::Succeeds))),
        period_pred_def(ScalarId::PeriodStrictlySucceeds, "strictly_succeeds", &["strictly_succeeds?"], callback!(|args, _| period_pair(args, Relation::StrictlySucceeds))),
        period_pred_def(ScalarId::PeriodImmediatelySucceeds, "immediately_succeeds", &["immediately_succeeds?"], callback!(|args, _| period_pair(args, Relation::ImmediatelySucceeds))),
        period_pred_def(ScalarId::PeriodLags, "lags", &["lags?"], callback!(|args, _| period_pair(args, Relation::Lags))),
        period_pred_def(ScalarId::PeriodStrictlyLags, "strictly_lags", &["strictly_lags?"], callback!(|args, _| period_pair(args, Relation::StrictlyLags))),
        period_pred_def(ScalarId::PeriodImmediatelyLags, "immediately_lags", &["immediately_lags?"], callback!(|args, _| period_pair(args, Relation::ImmediatelyLags))),
        period_pred_def(ScalarId::PeriodLeads, "leads", &["leads?"], callback!(|args, _| period_pair(args, Relation::Leads))),
        period_pred_def(ScalarId::PeriodStrictlyLeads, "strictly_leads", &["strictly_leads?"], callback!(|args, _| period_pair(args, Relation::StrictlyLeads))),
        period_pred_def(ScalarId::PeriodImmediatelyLeads, "immediately_leads", &["immediately_leads?"], callback!(|args, _| period_pair(args, Relation::ImmediatelyLeads))),
    ]
}
