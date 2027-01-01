//! Pure verified decision steps and state machines for `lang::functions::collection`.
//!
//! Covers `NTH` type derivation, array bound validation and SQL empty-array rules,
//! `TRIM_ARRAY` count validation, i32 length bounds, and element buffer sizing,
//! `NULLIF` evaluation and type rules, `KEYWORD` arity routing, `PATCH` null
//! absorption, and `SET` declared-integer strategy selection.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/lang` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// List sources carry their declared element so an accepted index cannot lose it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NthSourceTag<T> {
    Null,
    Nothing,
    FixedSizeList(T),
    List(T),
    Other,
}

/// Pure tag for the index operand type of `NTH`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NthIndexTag {
    Null,
    Nothing,
    SignedInt,
    Other,
}

/// Outcome of `NTH` result-type derivation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NthTypeDecision<T> {
    ReturnNull,
    ReturnNothing,
    RejectNonIntIndex,
    RejectFixedSizeList,
    ReturnElementMaybe(T),
}

/// Outcome of computing an ordinary array's lower or upper bound.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArrayBoundAction {
    Null,
    InvalidDimension,
    LowerOne,
    UpperLength(i32),
    Overflow,
}

/// Outcome of evaluating `NULLIF(a, b)` once equality is known.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NullifAction {
    ReturnNull,
    ReturnLeft,
}

/// Arity dispatch for `KEYWORD`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeywordArityAction {
    Unary,
    Binary,
    Invalid,
}

/// Null-handling dispatch for `PATCH(base, patch)`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PatchAction {
    ReturnPatch,
    ReturnBase,
    MergeStructs,
}

/// Result-type rule for `NULLIF` after equality type validation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NullifTypeRule {
    ReturnNull,
    ReturnLeftMaybe,
}

/// Element-type rule for `SET(...)`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SetElementRule {
    EmptyNothing,
    JoinArgs,
}

/// Evaluation strategy for `SET(...)` depending on declared short integer types.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EvalSetStrategy {
    DirectSet,
    WithDeclaredIntegers,
}

/// Derives the `NTH` type outcome from tagged source and index operand types.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (source is Null || index is Null) ==> (out is ReturnNull),
        (!(source is Null || index is Null) && (source is Nothing || index is Nothing)) ==> (out is ReturnNothing),
        (!(source is Null || index is Null || source is Nothing || index is Nothing) && !(index is SignedInt)) ==> (out is RejectNonIntIndex),
        (!(source is Null || index is Null || source is Nothing || index is Nothing) && (index is SignedInt) && (source is FixedSizeList)) ==> (out is RejectFixedSizeList),
        (!(source is Null || index is Null || source is Nothing || index is Nothing) && (index is SignedInt) && (source is List)) ==> (out is ReturnElementMaybe),
        (!(source is Null || index is Null || source is Nothing || index is Nothing) && (index is SignedInt) && (source is Other)) ==> (out is ReturnNull),
        out matches NthTypeDecision::ReturnElementMaybe(element) ==> (
            index is SignedInt && source == NthSourceTag::List(element)
        ),
))]
pub(crate) fn nth_type_decision<T>(source: NthSourceTag<T>, index: NthIndexTag) -> NthTypeDecision<T> {
    match (source, index) {
        (NthSourceTag::Null, _) | (_, NthIndexTag::Null) => NthTypeDecision::ReturnNull,
        (NthSourceTag::Nothing, _) | (_, NthIndexTag::Nothing) => NthTypeDecision::ReturnNothing,
        (_, NthIndexTag::Other) => NthTypeDecision::RejectNonIntIndex,
        (NthSourceTag::FixedSizeList(_), NthIndexTag::SignedInt) => NthTypeDecision::RejectFixedSizeList,
        (NthSourceTag::List(element), NthIndexTag::SignedInt) => NthTypeDecision::ReturnElementMaybe(element),
        (NthSourceTag::Other, NthIndexTag::SignedInt) => NthTypeDecision::ReturnNull,
    }
}

/// Computes the ordinary array lower/upper bound outcome from length, dimension, and bound side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (length is None || !dim_present) ==> (out is Null),
        (length is Some && dim_present && dimension != 1i64) ==> (out is InvalidDimension),
        (length is Some && dim_present && dimension == 1i64 && lower) ==> (out is LowerOne),
        length matches Some(n) ==> (
            dim_present && dimension == 1i64 && !lower && n <= i32::MAX as usize
                ==> (out == ArrayBoundAction::UpperLength(n as i32))
        ),
        length matches Some(n) ==> (
            dim_present && dimension == 1i64 && !lower && n > i32::MAX as usize
                ==> (out is Overflow)
        ),
))]
pub(crate) fn array_bound_action(
    length: Option<usize>,
    dim_present: bool,
    dimension: i64,
    lower: bool,
) -> ArrayBoundAction {
    if !dim_present {
        return ArrayBoundAction::Null;
    }
    let len = match length {
        Some(v) => v,
        None => return ArrayBoundAction::Null,
    };
    if dimension != 1 {
        return ArrayBoundAction::InvalidDimension;
    }
    if lower {
        return ArrayBoundAction::LowerOne;
    }
    if len <= i32::MAX as usize {
        ArrayBoundAction::UpperLength(len as i32)
    } else {
        ArrayBoundAction::Overflow
    }
}

/// Whether SQL array bounds return `NULL` because the array is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty <==> (length == Some(0usize)),
))]
pub(crate) fn sql_array_bound_is_empty(length: Option<usize>) -> bool {
    matches!(length, Some(0))
}

/// Whether a SQL `TRIM_ARRAY` count is non-negative.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid <==> (count >= 0i128),
))]
pub(crate) fn sql_trim_count_valid(count: i128) -> bool {
    count >= 0
}

/// Whether a trimmed array length fits in signed 32-bit SQL cardinality bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(fits =>
    ensures
        fits <==> (keep <= i32::MAX as usize),
))]
pub(crate) fn trim_keep_fits_i32(keep: usize) -> bool {
    keep <= i32::MAX as usize
}

/// Computes checked allocation bytes `keep * elem_size` for `TRIM_ARRAY`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> (bytes as int == keep as int * elem_size as int),
        out is None ==> (keep as int * elem_size as int > usize::MAX as int),
))]
pub(crate) fn trim_reservation_bytes(keep: usize, elem_size: usize) -> Option<usize> {
    keep.checked_mul(elem_size)
}

/// Decides whether `NULLIF(a, b)` returns `NULL` or returns `a`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (left_null || (!right_null && sql_eq_true)) ==> (out is ReturnNull),
        (!left_null && (right_null || !sql_eq_true)) ==> (out is ReturnLeft),
))]
pub(crate) fn nullif_action(left_null: bool, right_null: bool, sql_eq_true: bool) -> NullifAction {
    if left_null || (!right_null && sql_eq_true) {
        NullifAction::ReturnNull
    } else {
        NullifAction::ReturnLeft
    }
}

/// Dispatches `KEYWORD` by argument count (`1` = unary, `2` = binary, else invalid).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (arg_count == 1) ==> (out is Unary),
        (arg_count == 2) ==> (out is Binary),
        (arg_count != 1 && arg_count != 2) ==> (out is Invalid),
))]
pub(crate) fn keyword_arity_action(arg_count: usize) -> KeywordArityAction {
    if arg_count == 1 {
        KeywordArityAction::Unary
    } else if arg_count == 2 {
        KeywordArityAction::Binary
    } else {
        KeywordArityAction::Invalid
    }
}

/// Dispatches `PATCH(base, patch)` null absorption before struct merging.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        base_null ==> (out is ReturnPatch),
        (!base_null && patch_null) ==> (out is ReturnBase),
        (!base_null && !patch_null) ==> (out is MergeStructs),
))]
pub(crate) fn patch_action(base_null: bool, patch_null: bool) -> PatchAction {
    if base_null {
        PatchAction::ReturnPatch
    } else if patch_null {
        PatchAction::ReturnBase
    } else {
        PatchAction::MergeStructs
    }
}

/// Derives `NULLIF` result type rule from whether the left operand is statically `Null`.
#[cfg_attr(verus_keep_ghost, verus_spec(rule =>
    ensures
        left_is_null ==> (rule is ReturnNull),
        !left_is_null ==> (rule is ReturnLeftMaybe),
))]
pub(crate) fn nullif_type_rule(left_is_null: bool) -> NullifTypeRule {
    if left_is_null {
        NullifTypeRule::ReturnNull
    } else {
        NullifTypeRule::ReturnLeftMaybe
    }
}

/// Selects element type derivation for `SET(...)` based on argument count.
#[cfg_attr(verus_keep_ghost, verus_spec(rule =>
    ensures
        (arg_count == 0) ==> (rule is EmptyNothing),
        (arg_count > 0) ==> (rule is JoinArgs),
))]
pub(crate) fn set_element_rule(arg_count: usize) -> SetElementRule {
    if arg_count == 0 {
        SetElementRule::EmptyNothing
    } else {
        SetElementRule::JoinArgs
    }
}

/// Selects direct set construction vs declared-integer coercion in `eval_set`.
#[cfg_attr(verus_keep_ghost, verus_spec(strategy =>
    ensures
        !has_short_integer ==> (strategy is DirectSet),
        has_short_integer ==> (strategy is WithDeclaredIntegers),
))]
pub(crate) fn eval_set_strategy(has_short_integer: bool) -> EvalSetStrategy {
    if !has_short_integer {
        EvalSetStrategy::DirectSet
    } else {
        EvalSetStrategy::WithDeclaredIntegers
    }
}

/// A missing array or dimension masks a malformed dimension. Otherwise None signals a type refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires null_dimension ==> index is None,
    ensures
        (out is None) <==> (length is Some && !null_dimension && index is None),
        (length is None || null_dimension) ==> out == Some(ArrayBoundAction::Null),
        (length is Some && index is Some && index != Some(1i64)) ==> out == Some(ArrayBoundAction::InvalidDimension),
        (length is Some && index == Some(1i64) && lower) ==> out == Some(ArrayBoundAction::LowerOne),
        length matches Some(n) ==> (index == Some(1i64) && !lower && n <= i32::MAX as usize
            ==> out == Some(ArrayBoundAction::UpperLength(n as i32))),
        length matches Some(n) ==> (index == Some(1i64) && !lower && n > i32::MAX as usize
            ==> out == Some(ArrayBoundAction::Overflow)),
))]
pub(crate) fn bound_input(
    length: Option<usize>, null_dimension: bool, index: Option<i64>, lower: bool,
) -> Option<ArrayBoundAction> {
    match (length, null_dimension, index) {
        (None, _, _) | (_, true, _) => Some(ArrayBoundAction::Null),
        (Some(_), false, None) => None,
        (Some(n), false, Some(d)) => Some(array_bound_action(Some(n), true, d, lower)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn null_arrays_mask_a_wrong_dimension_type() {
    assert_eq!(bound_input(None, false, None, true), Some(ArrayBoundAction::Null));
    assert_eq!(bound_input(Some(2), true, None, true), Some(ArrayBoundAction::Null));
    assert_eq!(bound_input(Some(2), false, None, true), None);
    assert_eq!(bound_input(Some(2), false, Some(1), false), Some(ArrayBoundAction::UpperLength(2)));
}
