//! Pure conjunction error-absorption, literal-null short-circuiting, operand-order,
//! static-predicate, subscript, LIKE-negation, and output-type state machines carved from `eval::run`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const CANCEL_CHECK_MASK: usize = 0x3ff;

/// Outcome of evaluating the left side of a conjunction in `ProgramRun::passes`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConjunctOutcome {
    True,
    False,
    RowError,
    FatalError,
}

/// Action after evaluating the left conjunct in `ProgramRun::passes`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConjunctStep {
    EvalRightDirect,
    EvalRightAbsorbIfFalse,
    ReturnFalse,
    PropagateLeftError,
}

/// Resolution of a left row-level error after inspecting the right conjunct.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConjunctErrorResolution {
    ReturnFalse,
    PropagateRightError,
    PropagateLeftError,
}

/// Classification of a unary operator for static predicate short-circuiting.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnaryPredKind {
    IsNullOrUnknown,
    IsNotNull,
    IsTrueOrFalse,
    Other,
}

/// Output type normalization decision for `normalize_output_type`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OutputTypeChoice {
    Null,
    Declared,
    Observed,
    Joined,
}

/// Decides how `ProgramRun::passes` proceeds after evaluating the left side of a conjunction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is EvalRightDirect <==> left is True,
    out is EvalRightAbsorbIfFalse <==> left is RowError,
    out is ReturnFalse <==> left is False,
    out is PropagateLeftError <==> left is FatalError,
))]
pub(crate) fn conjunct_after_left(left: ConjunctOutcome) -> ConjunctStep {
    match left {
        ConjunctOutcome::True => ConjunctStep::EvalRightDirect,
        ConjunctOutcome::RowError => ConjunctStep::EvalRightAbsorbIfFalse,
        ConjunctOutcome::False => ConjunctStep::ReturnFalse,
        ConjunctOutcome::FatalError => ConjunctStep::PropagateLeftError,
    }
}

/// Resolves a left row-error against the right conjunct's outcome: a definite `False` absorbs
/// the row error, a non-row fatal error supersedes it, and otherwise the left error propagates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ReturnFalse <==> right is False,
    out is PropagateRightError <==> right is FatalError,
    out is PropagateLeftError <==> (right is True || right is RowError),
))]
pub(crate) fn conjunct_resolve_row_error(right: ConjunctOutcome) -> ConjunctErrorResolution {
    match right {
        ConjunctOutcome::False => ConjunctErrorResolution::ReturnFalse,
        ConjunctOutcome::FatalError => ConjunctErrorResolution::PropagateRightError,
        ConjunctOutcome::True | ConjunctOutcome::RowError => {
            ConjunctErrorResolution::PropagateLeftError
        }
    }
}

/// Whether a comparison or concatenation is unknown as written because one side is a literal NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (left_null || (right_null && !left_selects)),
))]
pub(crate) fn unknown_as_written_decision(
    left_null: bool,
    right_null: bool,
    left_selects: bool,
) -> bool {
    left_null || (right_null && !left_selects)
}

/// Whether a comparison reads its right operand first because only the right operand selects a payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (right_selects && !left_selects),
))]
pub(crate) fn asks_right_first_decision(left_selects: bool, right_selects: bool) -> bool {
    right_selects && !left_selects
}

/// Whether a binary operator short-circuits directly to NULL based on literal-NULL operands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (
        (is_arith && ((left_null && right_scalar) || (right_null && left_scalar)))
        || (is_rel_or_concat && (left_null || (right_null && !left_selects)))
        || (is_bitwise && (left_null || right_null))
    ),
))]
pub(crate) fn binary_literal_null_short_circuit(
    is_arith: bool,
    is_rel_or_concat: bool,
    is_bitwise: bool,
    left_null: bool,
    right_null: bool,
    left_scalar: bool,
    right_scalar: bool,
    left_selects: bool,
) -> bool {
    (is_arith && ((left_null && right_scalar) || (right_null && left_scalar)))
        || (is_rel_or_concat && unknown_as_written_decision(left_null, right_null, left_selects))
        || (is_bitwise && (left_null || right_null))
}

/// Returns the non-null comparison sign (`-1` or `+1`) when one operand of `NullOrdering` is NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (null_is_left == nulls_first) ==> out == -1i32,
    (null_is_left != nulls_first) ==> out == 1i32,
))]
pub(crate) fn null_ordering_nonnull_sign(null_is_left: bool, nulls_first: bool) -> i32 {
    if null_is_left == nulls_first { -1 } else { 1 }
}

/// Whether the other operand of `NullOrdering` is statically known to be non-null without payload selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!other_selects && !other_nullable && !other_is_nothing),
))]
pub(crate) fn null_ordering_static_known(
    other_selects: bool,
    other_nullable: bool,
    other_is_nothing: bool,
) -> bool {
    !other_selects && !other_nullable && !other_is_nothing
}

/// Whether `NullEquality` against a literal NULL is statically `true` without evaluating the other side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (nil_is_null && !other_is_nothing && !other_nullable && !other_selects),
))]
pub(crate) fn null_equality_static_true(
    nil_is_null: bool,
    other_is_nothing: bool,
    other_nullable: bool,
    other_selects: bool,
) -> bool {
    nil_is_null && !other_is_nothing && !other_nullable && !other_selects
}

/// Whether `ArgumentOrder::DeferNonNullCast` evaluates the left argument before the right.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!left_deferred || right_deferred),
))]
pub(crate) fn defer_nonnull_cast_left_first(left_deferred: bool, right_deferred: bool) -> bool {
    !left_deferred || right_deferred
}

/// Evaluates a unary predicate statically when operand type and nullability determine its boolean result.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (kind is IsNullOrUnknown && !is_nothing && !nullable && !selects) ==> out == Some(false),
    (kind is IsNotNull && !is_nothing && !nullable && !selects) ==> out == Some(true),
    (kind is IsTrueOrFalse && !contains_bool && !is_nothing && !selects) ==> out == Some(false),
    (
        !(kind is IsNullOrUnknown && !is_nothing && !nullable && !selects)
        && !(kind is IsNotNull && !is_nothing && !nullable && !selects)
        && !(kind is IsTrueOrFalse && !contains_bool && !is_nothing && !selects)
    ) ==> out is None,
))]
pub(crate) fn unary_static_result(
    kind: UnaryPredKind,
    is_nothing: bool,
    nullable: bool,
    selects: bool,
    contains_bool: bool,
) -> Option<bool> {
    let present = !is_nothing && !nullable && !selects;
    match kind {
        UnaryPredKind::IsNullOrUnknown if present => Some(false),
        UnaryPredKind::IsNotNull if present => Some(true),
        UnaryPredKind::IsTrueOrFalse if !contains_bool && !is_nothing && !selects => Some(false),
        _ => None,
    }
}

/// Returns the integer origin offset (`0` for 0-based, `1` for 1-based) of a subscript expression.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    one_based ==> out == 1i128,
    !one_based ==> out == 0i128,
))]
pub(crate) fn subscript_offset_for(one_based: bool) -> i128 {
    if one_based { 1 } else { 0 }
}

/// Whether a subscript expression statically evaluates to NULL without demanding its input.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((out_of_bounds || input_is_scalar) && !input_selects),
))]
pub(crate) fn subscript_static_null(
    out_of_bounds: bool,
    input_is_scalar: bool,
    input_selects: bool,
) -> bool {
    (out_of_bounds || input_is_scalar) && !input_selects
}

/// Whether a dynamic LIKE pattern that is a literal NULL short-circuits directly to NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (pattern_is_null && !input_selects),
))]
pub(crate) fn like_dynamic_null_short_circuit(
    pattern_is_null: bool,
    input_selects: bool,
) -> bool {
    pattern_is_null && !input_selects
}

/// Applies the `NOT LIKE` negation flag to a boolean match result.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (matched != negated),
))]
pub(crate) fn like_apply_negation(matched: bool, negated: bool) -> bool {
    matched != negated
}

/// Whether a row is active for `ArgumentOrder::IntervalOriginSource`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!stride_null && !origin_null),
))]
pub(crate) fn interval_origin_row_active(stride_null: bool, origin_null: bool) -> bool {
    !stride_null && !origin_null
}

/// Whether a per-row evaluation loop should poll cancellation at row index `index` (every 1024 rows).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((index & CANCEL_CHECK_MASK) == 0usize),
))]
pub(crate) fn cancellation_check_due(index: usize) -> bool {
    (index & CANCEL_CHECK_MASK) == 0
}

/// Selects how `normalize_output_type` derives the result logical type from declared and observed types.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Null <==> (values_empty && declared_is_nothing),
    out is Declared <==> ((values_empty && !declared_is_nothing) || (!values_empty && !declared_is_nothing && observed_eq_declared)),
    out is Observed <==> (!values_empty && declared_is_nothing),
    out is Joined <==> (!values_empty && !declared_is_nothing && !observed_eq_declared),
))]
pub(crate) fn normalize_output_choice(
    values_empty: bool,
    declared_is_nothing: bool,
    observed_eq_declared: bool,
) -> OutputTypeChoice {
    if values_empty {
        if declared_is_nothing {
            OutputTypeChoice::Null
        } else {
            OutputTypeChoice::Declared
        }
    } else if declared_is_nothing {
        OutputTypeChoice::Observed
    } else if observed_eq_declared {
        OutputTypeChoice::Declared
    } else {
        OutputTypeChoice::Joined
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if skip { 0usize } else { first },
))]
pub(crate) fn payload_limit(skip: bool, first: usize) -> usize {
    if skip { 0 } else { first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (selecting || !input_null),
))]
pub(crate) fn needs_pattern(selecting: bool, input_null: bool) -> bool {
    selecting || !input_null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named || !list),
))]
pub(crate) fn reads_patch_member(named: bool, list: bool) -> bool {
    named || !list
}

/// A present update wins even when its value is SQL NULL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if members.1 is Some { members.1 } else { members.0 },
))]
pub(crate) fn patched_member<T>(members: (Option<T>, Option<T>)) -> Option<T> {
    let (base, update) = members;
    match update {
        Some(value) => Some(value),
        None => base,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (row ==> out is True), (!row ==> out is False),
))]
pub(crate) fn conjunct_value(row: bool) -> ConjunctOutcome {
    if row { ConjunctOutcome::True } else { ConjunctOutcome::False }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (row ==> out is RowError), (!row ==> out is FatalError),
))]
pub(crate) fn conjunct_failure(row: bool) -> ConjunctOutcome {
    if row { ConjunctOutcome::RowError } else { ConjunctOutcome::FatalError }
}

/// Only eager calls over values can bypass special operand access.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (eager && values),
))]
pub(crate) fn plain_row_inputs(eager: bool, values: bool) -> bool {
    eager && values
}
