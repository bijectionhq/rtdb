//! Decisions that lower percentile arguments, mixed SUM inputs and DATE_TRUNC zones.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::expression_step::{AggregateForm, SumInputs};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OrdinaryAggregate {
    Count, Sum, Average, Min, Max, Array, Every, Any, StExtent, StCollect, StUnion, StMakeLine,
    VariancePopulation, VarianceSample, StddevPopulation, StddevSample,
}

/// The unqualified SQL aggregate vocabulary, after folding case.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "count"@ { Some(OrdinaryAggregate::Count) }
        else if name@ == "sum"@ { Some(OrdinaryAggregate::Sum) }
        else if name@ == "avg"@ { Some(OrdinaryAggregate::Average) }
        else if name@ == "min"@ { Some(OrdinaryAggregate::Min) }
        else if name@ == "max"@ { Some(OrdinaryAggregate::Max) }
        else if name@ == "st_extent"@ { Some(OrdinaryAggregate::StExtent) }
        else if name@ == "st_collect"@ { Some(OrdinaryAggregate::StCollect) }
        else if name@ == "st_union"@ { Some(OrdinaryAggregate::StUnion) }
        else if name@ == "st_makeline"@ { Some(OrdinaryAggregate::StMakeLine) }
        else if name@ == "array_agg"@ { Some(OrdinaryAggregate::Array) }
        else if name@ == "every"@ || name@ == "bool_and"@ { Some(OrdinaryAggregate::Every) }
        else if name@ == "bool_or"@ { Some(OrdinaryAggregate::Any) }
        else if name@ == "var_pop"@ { Some(OrdinaryAggregate::VariancePopulation) }
        else if name@ == "var_samp"@ { Some(OrdinaryAggregate::VarianceSample) }
        else if name@ == "stddev_pop"@ { Some(OrdinaryAggregate::StddevPopulation) }
        else if name@ == "stddev_samp"@ { Some(OrdinaryAggregate::StddevSample) }
        else { None },
))]
pub(super) fn aggregate_named(name: &str) -> Option<OrdinaryAggregate> {
    if name == "count" { return Some(OrdinaryAggregate::Count); }
    if name == "sum" { return Some(OrdinaryAggregate::Sum); }
    if name == "avg" { return Some(OrdinaryAggregate::Average); }
    if name == "min" { return Some(OrdinaryAggregate::Min); }
    if name == "max" { return Some(OrdinaryAggregate::Max); }
    if name == "st_extent" { return Some(OrdinaryAggregate::StExtent); }
    if name == "st_collect" { return Some(OrdinaryAggregate::StCollect); }
    if name == "st_union" { return Some(OrdinaryAggregate::StUnion); }
    if name == "st_makeline" { return Some(OrdinaryAggregate::StMakeLine); }
    if name == "array_agg" { return Some(OrdinaryAggregate::Array); }
    if name == "every" || name == "bool_and" { return Some(OrdinaryAggregate::Every); }
    if name == "bool_or" { return Some(OrdinaryAggregate::Any); }
    if name == "var_pop" { return Some(OrdinaryAggregate::VariancePopulation); }
    if name == "var_samp" { return Some(OrdinaryAggregate::VarianceSample); }
    if name == "stddev_pop" { return Some(OrdinaryAggregate::StddevPopulation); }
    if name == "stddev_samp" { return Some(OrdinaryAggregate::StddevSample); }
    None
}

/// Only the two overloaded spatial functions have a scalar form among the ordinary aggregates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match ordinary {
        None => out == percentile,
        Some(kind) => !out <==> ((kind is StUnion || kind is StMakeLine) && arity == 2 && !modified),
    },
))]
pub(super) fn aggregate_dispatch_step(
    ordinary: Option<OrdinaryAggregate>, percentile: bool, arity: usize, modified: bool,
) -> bool {
    match ordinary {
        Some(OrdinaryAggregate::StUnion | OrdinaryAggregate::StMakeLine) => arity != 2 || modified,
        Some(_) => true,
        None => percentile,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_unmodified_binary_spatial_overloads_bind_as_scalars() {
    use OrdinaryAggregate::*;
    for kind in [StUnion, StMakeLine] {
        assert!(!aggregate_dispatch_step(Some(kind), false, 2, false));
        assert!(aggregate_dispatch_step(Some(kind), false, 2, true));
        assert!(aggregate_dispatch_step(Some(kind), false, 1, false));
        assert!(aggregate_dispatch_step(Some(kind), false, 3, false));
    }
    assert!(aggregate_dispatch_step(Some(StCollect), false, 2, false));
    assert!(aggregate_dispatch_step(None, true, 1, false));
    assert!(!aggregate_dispatch_step(None, false, 1, true));
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Operand<T> { Expression(T), Star, OtherArity }

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OperandVerdict<T> {
    WithinGroup,
    Invalid,
    CountStar,
    ExactSum(T),
    Bind(T, AggregateForm),
}

/// Only COUNT takes a star. Only SUM promotes its input before projection.
/// A misplaced WITHIN GROUP has priority over the operand diagnostic.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if within_group {
        OperandVerdict::WithinGroup
    } else {
        match operand {
            Operand::OtherArity => OperandVerdict::Invalid,
            Operand::Star => if kind is Count { OperandVerdict::CountStar } else { OperandVerdict::Invalid },
            Operand::Expression(expr) => match kind {
                OrdinaryAggregate::StCollect | OrdinaryAggregate::StMakeLine => OperandVerdict::Bind(expr,
                    if ordered { AggregateForm::OrderedCollect } else { AggregateForm::SupportsDistinct }),
                OrdinaryAggregate::StExtent | OrdinaryAggregate::StUnion | OrdinaryAggregate::Count | OrdinaryAggregate::Average | OrdinaryAggregate::Min | OrdinaryAggregate::Max =>
                    OperandVerdict::Bind(expr, AggregateForm::SupportsDistinct),
                OrdinaryAggregate::Array => OperandVerdict::Bind(expr, AggregateForm::Array),
                OrdinaryAggregate::Sum => OperandVerdict::ExactSum(expr),
                OrdinaryAggregate::Every | OrdinaryAggregate::Any | OrdinaryAggregate::VariancePopulation
                | OrdinaryAggregate::VarianceSample | OrdinaryAggregate::StddevPopulation | OrdinaryAggregate::StddevSample =>
                    OperandVerdict::Bind(expr, AggregateForm::AllOnly),
            },
        }
    },
))]
pub(super) fn aggregate_operand<T>(kind: OrdinaryAggregate, within_group: bool, ordered: bool, operand: Operand<T>) -> OperandVerdict<T> {
    if within_group {
        return OperandVerdict::WithinGroup;
    }
    match (kind, operand) {
        (OrdinaryAggregate::Count, Operand::Star) => OperandVerdict::CountStar,
        (_, Operand::Star | Operand::OtherArity) => OperandVerdict::Invalid,
        (OrdinaryAggregate::Sum, Operand::Expression(value)) => OperandVerdict::ExactSum(value),
        (OrdinaryAggregate::StCollect | OrdinaryAggregate::StMakeLine, Operand::Expression(value)) => OperandVerdict::Bind(value,
            if ordered { AggregateForm::OrderedCollect } else { AggregateForm::SupportsDistinct }),
        (OrdinaryAggregate::Array, Operand::Expression(value)) => OperandVerdict::Bind(value, AggregateForm::Array),
        (OrdinaryAggregate::Every | OrdinaryAggregate::Any | OrdinaryAggregate::VariancePopulation
        | OrdinaryAggregate::VarianceSample | OrdinaryAggregate::StddevPopulation | OrdinaryAggregate::StddevSample,
            Operand::Expression(value)) => OperandVerdict::Bind(value, AggregateForm::AllOnly),
        (OrdinaryAggregate::StExtent | OrdinaryAggregate::StUnion | OrdinaryAggregate::Count | OrdinaryAggregate::Average | OrdinaryAggregate::Min | OrdinaryAggregate::Max, Operand::Expression(value)) =>
            OperandVerdict::Bind(value, AggregateForm::SupportsDistinct),
    }
}

/// An ordered-set aggregate takes precisely the one key written in WITHIN GROUP.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(key) => keys@.len() == 1 && *key == keys@[0],
        None => keys@.len() != 1,
    },
))]
#[allow(clippy::indexing_slicing, reason = "The key is read only after checking for exactly one.")]
pub(super) fn percentile_order<T>(keys: &[T]) -> Option<&T> {
    if keys.len() == 1 { Some(&keys[0]) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn ordinary_aggregate_arguments_select_their_projection_and_quantifier_form() {
    use Operand::*;
    use OperandVerdict::*;
    use OrdinaryAggregate::*;
    assert_eq!(aggregate_named("bool_and"), Some(Every));
    assert_eq!(aggregate_named("every"), Some(Every));
    assert_eq!(aggregate_named("bool_or"), Some(Any));
    assert_eq!(aggregate_named("stddev_samp"), Some(StddevSample));
    assert_eq!(aggregate_named("var_pop"), Some(VariancePopulation));
    assert_eq!(aggregate_named("st_union"), Some(StUnion));
    assert_eq!(aggregate_named("st_makeline"), Some(StMakeLine));
    assert_eq!(aggregate_named("percentile_disc"), None);
    assert_eq!(aggregate_operand::<u8>(Count, true, false, Star), WithinGroup);
    assert_eq!(aggregate_operand::<u8>(Count, false, false, Star), CountStar);
    assert_eq!(aggregate_operand::<u8>(Sum, false, false, Star), Invalid);
    assert_eq!(aggregate_operand::<u8>(Array, false, false, OtherArity), Invalid);
    assert_eq!(aggregate_operand(StCollect, false, true, Expression(7)), Bind(7, AggregateForm::OrderedCollect));
    assert_eq!(aggregate_operand(StMakeLine, false, true, Expression(7)), Bind(7, AggregateForm::OrderedCollect));
    assert_eq!(aggregate_operand(Sum, false, false, Expression(7)), ExactSum(7));
    for (kind, form) in [
        (StExtent, AggregateForm::SupportsDistinct),
        (StCollect, AggregateForm::SupportsDistinct),
        (StUnion, AggregateForm::SupportsDistinct),
        (StMakeLine, AggregateForm::SupportsDistinct),
        (Count, AggregateForm::SupportsDistinct),
        (Average, AggregateForm::SupportsDistinct),
        (Array, AggregateForm::Array),
        (Every, AggregateForm::AllOnly),
    ] {
        assert_eq!(aggregate_operand(kind, false, false, Expression(7)), Bind(7, form));
    }
    assert_eq!(percentile_order::<u8>(&[]), None);
    assert_eq!(percentile_order(&[7]), Some(&7));
    assert_eq!(percentile_order(&[7, 8]), None);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fraction<T> {
    Number(T),
    Parameter(T),
    Signed(T, bool),
    Other,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FractionVerdict<T> {
    Modifiers,
    Arity,
    NonNumeric,
    Bind(T),
}

/// A sign applies to a literal number only.
/// Report forbidden argument modifiers before checking count and syntax.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if quantified || ordered {
        FractionVerdict::Modifiers
    } else {
        match candidate {
            None => FractionVerdict::Arity,
            Some(Fraction::Number(value)) => FractionVerdict::Bind(value),
            Some(Fraction::Parameter(value)) => FractionVerdict::Bind(value),
            Some(Fraction::Signed(value, numeric)) =>
                if numeric { FractionVerdict::Bind(value) } else { FractionVerdict::NonNumeric },
            Some(Fraction::Other) => FractionVerdict::NonNumeric,
        }
    },
))]
pub(super) fn fraction_fits<T>(
    quantified: bool,
    ordered: bool,
    candidate: Option<Fraction<T>>,
) -> FractionVerdict<T> {
    if quantified || ordered {
        return FractionVerdict::Modifiers;
    }
    match candidate {
        None => FractionVerdict::Arity,
        Some(Fraction::Number(expr)) => FractionVerdict::Bind(expr),
        Some(Fraction::Parameter(expr)) => FractionVerdict::Bind(expr),
        Some(Fraction::Signed(expr, true)) => FractionVerdict::Bind(expr),
        Some(Fraction::Signed(_, false)) | Some(Fraction::Other) => FractionVerdict::NonNumeric,
    }
}

/// Pass through the exact promoted precision and scale only when the input contains both numeric kinds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (inputs is Mixed && decimal is Some),
    out is Some ==> out == decimal,
))]
pub(super) fn mixes_exact(inputs: SumInputs, decimal: Option<(i32, i32)>) -> Option<(i32, i32)> {
    match inputs {
        SumInputs::Mixed => decimal,
        SumInputs::Decimals | SumInputs::Integers => None,
    }
}

/// COUNT(*) has no input expression. All other aggregates use the bound operand's type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires argument matches Some(expr) ==> call_requires(data_type, (expr,)),
    ensures match argument {
        None => out == nothing,
        Some(expr) => call_ensures(data_type, (expr,), out),
    },
))]
pub(super) fn aggregate_input_step<A, T, F: FnOnce(A) -> T>(argument: Option<A>, nothing: T, data_type: F) -> T {
    match argument {
        Some(expr) => data_type(expr),
        None => nothing,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TruncField { Literal, Identifier { quoted: bool } }

/// String literals defer precision validation. Only unquoted keywords stand alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match syntax {
        TruncField::Literal => true,
        TruncField::Identifier { quoted } => !quoted && (
            field@ == "MILLENNIUM"@ || field@ == "CENTURY"@ || field@ == "DECADE"@
            || field@ == "YEAR"@ || field@ == "QUARTER"@ || field@ == "MONTH"@
            || field@ == "WEEK"@ || field@ == "DAY"@ || field@ == "HOUR"@
            || field@ == "MINUTE"@ || field@ == "SECOND"@ || field@ == "MILLISECOND"@
            || field@ == "MICROSECOND"@ || field@ == "NANOSECOND"@
        ),
    },
))]
pub(super) fn trunc_field_step(syntax: TruncField, field: &str) -> bool {
    match syntax {
        TruncField::Literal => true,
        TruncField::Identifier { quoted: true } => false,
        TruncField::Identifier { quoted: false } =>
            field == "MILLENNIUM" || field == "CENTURY" || field == "DECADE"
            || field == "YEAR" || field == "QUARTER" || field == "MONTH"
            || field == "WEEK" || field == "DAY" || field == "HOUR"
            || field == "MINUTE" || field == "SECOND" || field == "MILLISECOND"
            || field == "MICROSECOND" || field == "NANOSECOND",
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_absent_aggregate_arguments_use_the_empty_type() {
    assert_eq!(aggregate_input_step(None::<u8>, 0, |_| panic!()), 0);
    assert_eq!(aggregate_input_step(Some(3), 0, |n| n + 1), 4);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn truncation_defers_literal_fields_and_restricts_identifiers() {
    use TruncField::*;
    assert!(trunc_field_step(Literal, "OTHER"));
    assert!(!trunc_field_step(Identifier { quoted: false }, "OTHER"));
    for field in ["MILLENNIUM", "WEEK", "NANOSECOND"] {
        assert!(trunc_field_step(Identifier { quoted: false }, field));
        assert!(!trunc_field_step(Identifier { quoted: true }, field));
    }
}

/// The third DATE_TRUNC argument, when present, must be a character string literal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (literal is None || literal == Some(true)),
))]
pub(super) fn zone_fits(literal: Option<bool>) -> bool {
    match literal {
        Some(valid) => valid,
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn percentile_preserves_the_expression_and_reports_modifiers_first() {
    use Fraction::*;
    use FractionVerdict::*;
    assert_eq!(fraction_fits::<u8>(true, false, None), Modifiers);
    assert_eq!(fraction_fits(false, true, Some(Signed(1, false))), Modifiers);
    assert_eq!(fraction_fits::<u8>(false, false, None), Arity);
    assert_eq!(fraction_fits::<u8>(false, false, Some(Other)), NonNumeric);
    assert_eq!(fraction_fits(false, false, Some(Signed(1, false))), NonNumeric);
    for expr in [Number(7), Parameter(7), Signed(7, true)] {
        assert_eq!(fraction_fits(false, false, Some(expr)), Bind(7));
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn mixed_inputs_preserve_scale_and_zones_require_literal_syntax() {
    let decimal = Some((38, -3));
    assert_eq!(mixes_exact(SumInputs::Mixed, decimal), decimal);
    assert_eq!(mixes_exact(SumInputs::Mixed, None), None);
    assert_eq!(mixes_exact(SumInputs::Decimals, decimal), None);
    assert_eq!(mixes_exact(SumInputs::Integers, decimal), None);
    assert!(zone_fits(None));
    assert!(zone_fits(Some(true)));
    assert!(!zone_fits(Some(false)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match verdict {
        FractionVerdict::Modifiers => Err("Percentile does not accept argument modifiers"),
        FractionVerdict::Arity => Err("Percentile requires one fraction"),
        FractionVerdict::NonNumeric => Err("Percentile fraction must be a numeric literal or parameter"),
        FractionVerdict::Bind(expr) => Ok(expr),
    },
))]
pub(super) fn fraction_input<T>(verdict: FractionVerdict<T>) -> Result<T, &'static str> {
    match verdict {
        FractionVerdict::Bind(expr) => Ok(expr),
        FractionVerdict::Modifiers => Err("Percentile does not accept argument modifiers"),
        FractionVerdict::Arity => Err("Percentile requires one fraction"),
        FractionVerdict::NonNumeric => Err("Percentile fraction must be a numeric literal or parameter"),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum OperandIssue { WithinGroup, Invalid }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match verdict {
        OperandVerdict::WithinGroup => Err(OperandIssue::WithinGroup),
        OperandVerdict::Invalid => Err(OperandIssue::Invalid),
        OperandVerdict::CountStar => Ok(None),
        OperandVerdict::ExactSum(expr) => Ok(Some((expr, AggregateForm::SupportsDistinct, true))),
        OperandVerdict::Bind(expr, form) => Ok(Some((expr, form, false))),
    },
))]
pub(super) fn aggregate_binding<T>(verdict: OperandVerdict<T>) -> Result<Option<(T, AggregateForm, bool)>, OperandIssue> {
    match verdict {
        OperandVerdict::CountStar => Ok(None),
        OperandVerdict::ExactSum(expr) => Ok(Some((expr, AggregateForm::SupportsDistinct, true))),
        OperandVerdict::Bind(expr, form) => Ok(Some((expr, form, false))),
        OperandVerdict::WithinGroup => Err(OperandIssue::WithinGroup),
        OperandVerdict::Invalid => Err(OperandIssue::Invalid),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn star_has_no_input_and_sum_requires_exact_promotion() {
    assert_eq!(aggregate_binding::<u8>(OperandVerdict::CountStar), Ok(None));
    assert_eq!(aggregate_binding(OperandVerdict::ExactSum(4)), Ok(Some((4, AggregateForm::SupportsDistinct, true))));
    assert_eq!(aggregate_binding::<u8>(OperandVerdict::WithinGroup), Err(OperandIssue::WithinGroup));
    assert_eq!(fraction_input(FractionVerdict::Bind(3)), Ok(3));
    assert_eq!(fraction_input::<u8>(FractionVerdict::Arity), Err("Percentile requires one fraction"));
}
