//! Pure expression call-normalization, type-nullability, traversal-stack, and operator-validation
//! state machines carved from `plan::expr`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/plan` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Specialized integer-series rewrite selected for `Cardinality` or `Nth` over `GenerateSeries`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SeriesIndexRewrite {
    None,
    Cardinality,
    Nth,
}

/// Nullability outcome for unary/binary predicate typing.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NullabilityOutcome {
    NullOnly,
    Bool { nullable: bool },
}

/// Local references always count. Outer references count only for a cross-scope walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!correlated || include_correlated),
))]
pub(crate) fn visits_column(correlated: bool, include_correlated: bool) -> bool {
    !correlated || include_correlated
}

/// Only split a matching operator, visiting the left operand before the saved right operand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same { Some((left, right)) } else { None },
))]
pub(crate) fn boolean_step<T>(same: bool, left: T, right: T) -> Option<(T, T)> {
    if same { Some((left, right)) } else { None }
}

/// Push decision for the inline-plus-spill pre-order expression traversal stack.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VisitStackPush {
    Inline { next_len: usize },
    Spill,
}

/// Pop decision for the inline-plus-spill pre-order expression traversal stack.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// Only two non-null composite operands need a pairwise leg search.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if left_nullable || right_nullable { Some(true) }
        else if left_scalar || right_scalar { Some(false) }
        else { None },
))]
pub(crate) fn equality_nullability(
    left_nullable: bool, right_nullable: bool, left_scalar: bool, right_scalar: bool,
) -> Option<bool> {
    if left_nullable || right_nullable { Some(true) }
    else if left_scalar || right_scalar { Some(false) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (left_null || right_null),
))]
pub(crate) fn propagates_null(left_null: bool, right_null: bool) -> bool {
    left_null || right_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if computed { Some(true) } else if left_numeric && right_numeric { None } else { Some(false) },
))]
pub(crate) fn scalar_arithmetic(computed: bool, left_numeric: bool, right_numeric: bool) -> Option<bool> {
    if computed { Some(true) }
    else if left_numeric && right_numeric { None }
    else { Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !computed { refusal } else { None },
))]
pub(crate) fn arithmetic_failure<T>(refusal: Option<T>, computed: bool) -> Option<T> {
    if arithmetic_check_refused(refusal.is_some(), computed) { refusal } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if all_null { refusal } else { None },
))]
pub(crate) fn concat_failure<E>(refusal: Option<E>, all_null: bool) -> Option<E> {
    if concat_all_refused(refusal.is_some(), all_null) { refusal } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count == 1 && narrow { first } else { None },
))]
pub(crate) fn shift_target<T>(first: Option<T>, count: usize, narrow: bool) -> Option<T> {
    if shifted_operand_needs_cast(false, count, narrow) { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    computed matches Some(ty) ==> out == ty,
    computed is None ==> out == bottom,
))]
pub(crate) fn compute_type<T>(computed: Option<T>, bottom: T) -> T {
    match computed {
        Some(ty) => ty,
        None => bottom,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    refused is None ==> out == Ok(()),
    refused matches Some(error) ==> out == Err(error),
))]
pub(crate) fn negation_result<E>(refused: Option<E>) -> Result<(), E> {
    match refused {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum ArithPairCheck { Skip, Computed, Refused }

/// Keep the last refusal for diagnostics, even if an earlier pair computed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires check is Refused ==> call_requires(pair, ()),
    ensures
        out.0 == (state.0 || check is Computed),
        !(check is Refused) ==> out.1 == state.1,
        check is Refused ==> match out.1 {
            Some(value) => call_ensures(pair, (), value),
            None => false,
        },
))]
pub(crate) fn arithmetic_progress<T, F: FnOnce() -> T>(
    state: (bool, Option<T>), check: ArithPairCheck, pair: F,
) -> (bool, Option<T>) {
    match check {
        ArithPairCheck::Skip => state,
        ArithPairCheck::Computed => (true, state.1),
        ArithPairCheck::Refused => (state.0, Some(pair())),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (null || list_of_i64),
))]
pub(crate) fn integer_series_leg(null: bool, list_of_i64: bool) -> bool {
    null || list_of_i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    rewrite is None ==> out is None,
    rewrite is Cardinality ==> out == Some(cardinality),
    rewrite is Nth ==> out == Some(nth),
))]
pub(crate) fn series_target<T>(rewrite: SeriesIndexRewrite, cardinality: T, nth: T) -> Option<T> {
    match rewrite {
        SeriesIndexRewrite::None => None,
        SeriesIndexRewrite::Cardinality => Some(cardinality),
        SeriesIndexRewrite::Nth => Some(nth),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((left || right) && arity == 2),
))]
pub(crate) fn normalize_shift(left: bool, right: bool, arity: usize) -> bool {
    (left || right) && arity == 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_precision && (timestamp || local_timestamp || time || local_time)),
))]
pub(crate) fn clock_precision(has_precision: bool, timestamp: bool, local_timestamp: bool, time: bool, local_time: bool) -> bool {
    has_precision && (timestamp || local_timestamp || time || local_time)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if current { unit } else { None },
))]
pub(crate) fn clock_zone_unit<T>(current: bool, unit: Option<T>) -> Option<T> {
    if current { unit } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (round || sql_round) && !null { first } else { None },
))]
pub(crate) fn round_source<T>(round: bool, sql_round: bool, null: bool, first: Option<T>) -> Option<T> {
    if (round || sql_round) && !null { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (epoch && date),
    out == Some(true) <==> (!epoch && !nanos),
))]
pub(crate) fn extract_narrowing(epoch: bool, nanos: bool, date: bool) -> Option<bool> {
    if extract_epoch_on_date_refused(epoch, date) { None }
    else { Some(extract_casts_to_i32(epoch, nanos)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == right, out.1 == left,
))]
pub(crate) fn stack_pair<T>(left: T, right: T) -> (T, T) {
    (right, left)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == high, out.1 == low, out.2 == operand,
))]
pub(crate) fn between_stack<T>(operand: T, low: T, high: T) -> (T, T, T) {
    (high, low, operand)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !left ==> call_requires(right, ()),
    ensures
        left ==> out,
        !left ==> call_ensures(right, (), out),
))]
pub(crate) fn nullable_pair<F: FnOnce() -> bool>(left: bool, right: F) -> bool {
    if left { true } else { right() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires previous is None ==> call_requires(inspect, ()),
    ensures
        previous is Some ==> out == previous,
        previous is None ==> call_ensures(inspect, (), out),
))]
pub(crate) fn first_missing<T, F: FnOnce() -> Option<T>>(previous: Option<T>, inspect: F) -> Option<T> {
    match previous {
        Some(id) => Some(id),
        None => inspect(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if previous.0 >= next.0 { previous.0 } else { next.0 },
    out.1 == if previous.1 >= next.1 { previous.1 } else { next.1 },
))]
pub(crate) fn round_extent(previous: (i32, u16), next: (i32, u16)) -> (i32, u16) {
    let digits = if previous.0 >= next.0 { previous.0 } else { next.0 };
    let width = if previous.1 >= next.1 { previous.1 } else { next.1 };
    (digits, width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if insensitive { ilike } else { like },
))]
pub(crate) fn pattern_operator<T>(insensitive: bool, like: T, ilike: T) -> T {
    if insensitive { ilike } else { like }
}
