//! Decisions that lower percentile arguments, mixed SUM inputs and DATE_TRUNC zones.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::expression_step::SumInputs;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Fraction<T> {
    Number(T),
    Parameter(T),
    Signed(T, bool),
    Other,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
