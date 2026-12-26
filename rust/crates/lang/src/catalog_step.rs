//! Pure verified decision steps and state machines for `lang::catalog`.
//!
//! Covers callable name capacity, parameter arity matching, `ResultRule` derivation
//! dispatch (`FixedNullable`, `SameAsArg`, `PromoteArgs`, `PromotePresent`),
//! single-vs-per-leg scalar dispatch, `OverloadIndex` width checking, arity-vs-type
//! mismatch classification, planned row-leg fit checks, and union-combination sizing.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/lang` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure arity specification mirrored from `Params`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ParamsArity {
    Fixed(usize),
    Variadic { min: usize },
    Optional { min: usize, max: usize },
}

/// Action for `ResultRule::FixedNullable`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FixedNullableAction {
    ReturnNothing,
    ReturnNull,
    ReturnMaybe,
    ReturnExact,
}

/// Action for `ResultRule::SameAsArg`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SameAsArgAction {
    ReturnNothing,
    ReturnNull,
    ReturnArgMaybe,
    ReturnArgExact,
}

/// Action for `ResultRule::PromoteArgs` and `ResultRule::PromotePresent`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PromoteAction {
    ReturnNothing,
    ReturnNull,
    Promote,
}

/// Whether `select_scalar` builds a single handle or expands union legs.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DispatchShape {
    Single,
    PerLeg,
}

/// Computes `1 + alias_count` capacity for `Nameable::all_names`, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(cap) ==> (cap as int == alias_count as int + 1),
        out is None ==> (alias_count as int + 1 > usize::MAX as int),
))]
pub(crate) fn all_names_capacity(alias_count: usize) -> Option<usize> {
    alias_count.checked_add(1)
}

/// Checks whether argument count `len` satisfies a `ParamsArity` shape.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        (arity matches ParamsArity::Fixed(n)) ==> (ok <==> (len == n)),
        (arity matches ParamsArity::Variadic { min }) ==> (ok <==> (len >= min)),
        (arity matches ParamsArity::Optional { min, max }) ==> (ok <==> (min <= len && len <= max)),
))]
pub(crate) fn params_arity_matches(arity: ParamsArity, len: usize) -> bool {
    match arity {
        ParamsArity::Fixed(n) => len == n,
        ParamsArity::Variadic { min } => len >= min,
        ParamsArity::Optional { min, max } => min <= len && len <= max,
    }
}

/// Decides `ResultRule::FixedNullable` result shape from argument nullness flags.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        has_nothing ==> (action is ReturnNothing),
        (!has_nothing && has_null) ==> (action is ReturnNull),
        (!has_nothing && !has_null && any_nullable) ==> (action is ReturnMaybe),
        (!has_nothing && !has_null && !any_nullable) ==> (action is ReturnExact),
))]
pub(crate) fn fixed_nullable_action(
    has_nothing: bool,
    has_null: bool,
    any_nullable: bool,
) -> FixedNullableAction {
    if has_nothing {
        FixedNullableAction::ReturnNothing
    } else if has_null {
        FixedNullableAction::ReturnNull
    } else if any_nullable {
        FixedNullableAction::ReturnMaybe
    } else {
        FixedNullableAction::ReturnExact
    }
}

/// Decides `ResultRule::SameAsArg` result shape from argument nullness flags.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        has_nothing ==> (action is ReturnNothing),
        (!has_nothing && has_null) ==> (action is ReturnNull),
        (!has_nothing && !has_null && any_nullable) ==> (action is ReturnArgMaybe),
        (!has_nothing && !has_null && !any_nullable) ==> (action is ReturnArgExact),
))]
pub(crate) fn same_as_arg_action(
    has_nothing: bool,
    has_null: bool,
    any_nullable: bool,
) -> SameAsArgAction {
    if has_nothing {
        SameAsArgAction::ReturnNothing
    } else if has_null {
        SameAsArgAction::ReturnNull
    } else if any_nullable {
        SameAsArgAction::ReturnArgMaybe
    } else {
        SameAsArgAction::ReturnArgExact
    }
}

/// Decides `ResultRule::PromoteArgs` action from whether `Nothing` or `Null` is present.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        has_nothing ==> (action is ReturnNothing),
        (!has_nothing && has_null) ==> (action is ReturnNull),
        (!has_nothing && !has_null) ==> (action is Promote),
))]
pub(crate) fn promote_args_action(has_nothing: bool, has_null: bool) -> PromoteAction {
    if has_nothing {
        PromoteAction::ReturnNothing
    } else if has_null {
        PromoteAction::ReturnNull
    } else {
        PromoteAction::Promote
    }
}

/// Decides `ResultRule::PromotePresent` action from whether `Nothing` is present or all args are `Null`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        has_nothing ==> (action is ReturnNothing),
        (!has_nothing && all_null) ==> (action is ReturnNull),
        (!has_nothing && !all_null) ==> (action is Promote),
))]
pub(crate) fn promote_present_action(has_nothing: bool, all_null: bool) -> PromoteAction {
    if has_nothing {
        PromoteAction::ReturnNothing
    } else if all_null {
        PromoteAction::ReturnNull
    } else {
        PromoteAction::Promote
    }
}

/// Selects single vs per-leg dispatch depending on whether any argument is a union type.
#[cfg_attr(verus_keep_ghost, verus_spec(shape =>
    ensures
        !has_union ==> (shape is Single),
        has_union ==> (shape is PerLeg),
))]
pub(crate) fn dispatch_shape(has_union: bool) -> DispatchShape {
    if !has_union {
        DispatchShape::Single
    } else {
        DispatchShape::PerLeg
    }
}

/// Narrowing check converting an overload position `usize` into `u16`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(idx) ==> (idx as usize == pos),
        out is None ==> (pos > u16::MAX as usize),
))]
pub(crate) fn overload_index_u16(pos: usize) -> Option<u16> {
    if pos <= u16::MAX as usize {
        Some(pos as u16)
    } else {
        None
    }
}

/// Whether a failed compute overload lookup reports `INVALID_FUNCTION_ARITY` instead of type mismatch.
#[cfg_attr(verus_keep_ghost, verus_spec(is_arity =>
    ensures
        is_arity <==> (!is_like_regex && all_arity_mismatch),
))]
pub(crate) fn compute_mismatch_is_arity_error(
    is_like_regex: bool,
    all_arity_mismatch: bool,
) -> bool {
    !is_like_regex && all_arity_mismatch
}

/// Whether one actual argument value's logical type fits a planned union leg's slot.
#[cfg_attr(verus_keep_ghost, verus_spec(fits =>
    ensures
        fits <==> (got_null_or_nothing || expected_contains || (got_signed_int && expected_has_signed_int)),
))]
pub(crate) fn planned_leg_arg_fits(
    got_null_or_nothing: bool,
    expected_contains: bool,
    got_signed_int: bool,
    expected_has_signed_int: bool,
) -> bool {
    got_null_or_nothing || expected_contains || (got_signed_int && expected_has_signed_int)
}

/// Whether a planned leg matches the actual argument slice in both length and elementwise fit.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches <==> (planned_len == actual_len && all_args_fit),
))]
pub(crate) fn planned_leg_matches_row(
    planned_len: usize,
    actual_len: usize,
    all_args_fit: bool,
) -> bool {
    planned_len == actual_len && all_args_fit
}

/// Computes `combos_len * legs_len` capacity for expanding union argument combinations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(cap) ==> (cap as int == combos_len as int * legs_len as int),
        out is None ==> (combos_len as int * legs_len as int > usize::MAX as int),
))]
pub(crate) fn union_combo_next_capacity(combos_len: usize, legs_len: usize) -> Option<usize> {
    combos_len.checked_mul(legs_len)
}
