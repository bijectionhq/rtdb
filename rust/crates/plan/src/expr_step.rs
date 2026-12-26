//! Pure expression call-normalization, type-nullability, traversal-stack, and operator-validation
//! state machines carved from `plan::expr`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/plan` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Specialized integer-series rewrite selected for `Cardinality` or `Nth` over `GenerateSeries`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeriesIndexRewrite {
    None,
    Cardinality,
    Nth,
}

/// Nullability outcome for unary/binary predicate typing.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NullabilityOutcome {
    NullOnly,
    Bool { nullable: bool },
}

/// Push decision for the inline-plus-spill pre-order expression traversal stack.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum VisitStackPush {
    Inline { next_len: usize },
    Spill,
}

/// Pop decision for the inline-plus-spill pre-order expression traversal stack.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum VisitStackPop {
    FromSpill,
    FromInline { next_len: usize },
    Done,
}

/// Whether a 2-argument `LIKE_REGEX` call with a null/undefined literal requires an empty flags argument.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_like_regex && arg_count == 2 && any_null_or_undef),
))]
pub(crate) fn like_regex_needs_empty_flags(
    is_like_regex: bool,
    arg_count: usize,
    any_null_or_undef: bool,
) -> bool {
    is_like_regex && arg_count == 2 && any_null_or_undef
}

/// Selects whether `cardinality(generate_series(..))` or `nth(generate_series(..), i)` lowers
/// to its specialized integer-series scalar.
#[cfg_attr(verus_keep_ghost, verus_spec(rewrite =>
    ensures
        (is_cardinality && arg_count == 1 && is_i64_series && !is_nothing_type) ==> (rewrite is Cardinality),
        (!is_cardinality && is_nth && arg_count == 2 && is_i64_series && !is_nothing_type) ==> (rewrite is Nth),
        (!(is_cardinality && arg_count == 1 && is_i64_series && !is_nothing_type)
            && !(!is_cardinality && is_nth && arg_count == 2 && is_i64_series && !is_nothing_type)) ==> (rewrite is None),
))]
pub(crate) fn series_index_rewrite(
    is_cardinality: bool,
    is_nth: bool,
    arg_count: usize,
    is_i64_series: bool,
    is_nothing_type: bool,
) -> SeriesIndexRewrite {
    if is_cardinality && arg_count == 1 && is_i64_series && !is_nothing_type {
        SeriesIndexRewrite::Cardinality
    } else if !is_cardinality && is_nth && arg_count == 2 && is_i64_series && !is_nothing_type {
        SeriesIndexRewrite::Nth
    } else {
        SeriesIndexRewrite::None
    }
}

/// Arrow bit width (`32` or `64`) for a `TIME` result unit (`Second`/`Millisecond` vs finer units).
#[cfg_attr(verus_keep_ghost, verus_spec(bits =>
    ensures
        is_second_or_milli ==> bits == 32u8,
        !is_second_or_milli ==> bits == 64u8,
))]
pub(crate) fn clock_time_bit_width(is_second_or_milli: bool) -> u8 {
    if is_second_or_milli { 32 } else { 64 }
}

/// Whether `EXTRACT(EPOCH FROM ...)` is refused because the source contains a date leg.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (is_epoch && has_date_leg),
))]
pub(crate) fn extract_epoch_on_date_refused(is_epoch: bool, has_date_leg: bool) -> bool {
    is_epoch && has_date_leg
}

/// Whether an `EXTRACT` field narrows its result to `I32` (every field except `EPOCH` and `NANOSECOND(S)`).
#[cfg_attr(verus_keep_ghost, verus_spec(narrow =>
    ensures
        narrow == (!is_epoch && !is_nanosecond),
))]
pub(crate) fn extract_casts_to_i32(is_epoch: bool, is_nanosecond: bool) -> bool {
    !is_epoch && !is_nanosecond
}

/// Whether `ROUND` over exact numeric legs computes an explicit decimal cast target rather than
/// delegating directly to the catalog result rule.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (shape_count > 0 && !(arg_count == 1 && decimal_count == shape_count)),
))]
pub(crate) fn decimal_round_needs_target(
    shape_count: usize,
    arg_count: usize,
    decimal_count: usize,
) -> bool {
    shape_count > 0 && !(arg_count == 1 && decimal_count == shape_count)
}

/// Decimal digit count required to represent every value of an integer scalar width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        bits == 8 ==> out == Some(3i32),
        bits == 16 ==> out == Some(5i32),
        bits == 32 ==> out == Some(10i32),
        (bits == 64 && signed) ==> out == Some(19i32),
        (bits == 64 && !signed) ==> out == Some(20i32),
        (bits != 8 && bits != 16 && bits != 32 && bits != 64) ==> (out is None),
))]
pub(crate) fn exact_integer_decimal_precision(bits: u8, signed: bool) -> Option<i32> {
    if bits == 8 {
        Some(3)
    } else if bits == 16 {
        Some(5)
    } else if bits == 32 {
        Some(10)
    } else if bits == 64 {
        if signed { Some(19) } else { Some(20) }
    } else {
        None
    }
}

/// Whether a `BETWEEN` expression can be lowered inline into comparisons without re-evaluating complex operands.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (operand_inline && low_inline && high_inline),
))]
pub(crate) fn between_inline_eligible(
    operand_inline: bool,
    low_inline: bool,
    high_inline: bool,
) -> bool {
    operand_inline && low_inline && high_inline
}

/// Left subtree size when balancing `count >= 2` disjuncts in `Expr::any_of`.
#[cfg_attr(verus_keep_ghost, verus_spec(left =>
    requires
        count >= 2,
    ensures
        left == count / 2,
        1 <= left && left < count,
))]
pub(crate) fn any_of_split_left(count: usize) -> usize {
    count / 2
}

/// Computes the boolean/null result nullability of a binary comparison or `LIKE`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (left_null_only || right_null_only) ==> (out is NullOnly),
        (!left_null_only && !right_null_only) ==> (out matches NullabilityOutcome::Bool { nullable: n } && n == nullable),
))]
pub(crate) fn binary_comparison_result_nullability(
    left_null_only: bool,
    right_null_only: bool,
    nullable: bool,
) -> NullabilityOutcome {
    if left_null_only || right_null_only {
        NullabilityOutcome::NullOnly
    } else {
        NullabilityOutcome::Bool { nullable }
    }
}

/// Computes the boolean/null result nullability of unary `NOT`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_null_only ==> (out is NullOnly),
        !is_null_only ==> (out matches NullabilityOutcome::Bool { nullable: n } && n == nullable),
))]
pub(crate) fn not_result_nullability(is_null_only: bool, nullable: bool) -> NullabilityOutcome {
    if is_null_only {
        NullabilityOutcome::NullOnly
    } else {
        NullabilityOutcome::Bool { nullable }
    }
}

#[cfg(verus_keep_ghost)]
use crate::relation_step::relation_parameter_count_spec;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: plan_parameters = RTDB.Query.Parameters.afterIndex
pub(crate) open spec fn parameter_count_after_spec(current: usize, index: usize) -> nat {
    let needed = relation_parameter_count_spec(Some(index));
    if current < needed { needed } else { current as nat }
}

}

/// Updates the running parameter count upon observing zero-based parameter `param_index`.
#[cfg_attr(verus_keep_ghost, verus_spec(next =>
    ensures
        next == parameter_count_after_spec(current_count, param_index),
        next >= current_count,
        (param_index < usize::MAX) ==> (next >= param_index + 1),
        (param_index == usize::MAX) ==> (next == usize::MAX),
))]
pub(crate) fn parameter_count_after(current_count: usize, param_index: usize) -> usize {
    let needed = param_index.saturating_add(1);
    if current_count >= needed { current_count } else { needed }
}

/// Decides whether pushing a child during `Expr::visit` stores it in the inline stack or spills to heap.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (spill_empty && inline_len < inline_cap) ==> (step matches VisitStackPush::Inline { next_len } && next_len == inline_len + 1),
        (!spill_empty || inline_len >= inline_cap) ==> (step is Spill),
))]
pub(crate) fn visit_push_action(
    spill_empty: bool,
    inline_len: usize,
    inline_cap: usize,
) -> VisitStackPush {
    if spill_empty && inline_len < inline_cap {
        VisitStackPush::Inline { next_len: inline_len + 1 }
    } else {
        VisitStackPush::Spill
    }
}

/// Decides which stack `Expr::visit` pops next (spill first, then inline stack, else termination).
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        !spill_empty ==> (step is FromSpill),
        (spill_empty && inline_len > 0) ==> (step matches VisitStackPop::FromInline { next_len } && next_len + 1 == inline_len),
        (spill_empty && inline_len == 0) ==> (step is Done),
))]
pub(crate) fn visit_pop_action(spill_empty: bool, inline_len: usize) -> VisitStackPop {
    if !spill_empty {
        VisitStackPop::FromSpill
    } else if inline_len > 0 {
        VisitStackPop::FromInline { next_len: inline_len - 1 }
    } else {
        VisitStackPop::Done
    }
}

/// Whether `||` (`Concat`) refuses its operand types because at least one pair was refused and no non-null pair succeeded.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (has_refused && all_types_null),
))]
pub(crate) fn concat_all_refused(has_refused: bool, all_types_null: bool) -> bool {
    has_refused && all_types_null
}

/// Whether arithmetic type-checking refuses the operator because at least one leg pair failed and none computed.
#[cfg_attr(verus_keep_ghost, verus_spec(refused =>
    ensures
        refused == (has_refused && !any_computed),
))]
pub(crate) fn arithmetic_check_refused(has_refused: bool, any_computed: bool) -> bool {
    has_refused && !any_computed
}

/// Whether the left operand of a bit-shift must be cast to its single narrow signed integer leg (`I8`/`I16`/`I32`).
#[cfg_attr(verus_keep_ghost, verus_spec(cast =>
    ensures
        cast == (!is_literal_param_or_cast && non_null_leg_count == 1 && is_narrow_signed),
))]
pub(crate) fn shifted_operand_needs_cast(
    is_literal_param_or_cast: bool,
    non_null_leg_count: usize,
    is_narrow_signed: bool,
) -> bool {
    !is_literal_param_or_cast && non_null_leg_count == 1 && is_narrow_signed
}
