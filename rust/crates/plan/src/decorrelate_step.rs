//! Pure decorrelation-guard, small-literal-bound, unnest-predicate and lift-safety
//! decision steps for `rules::decorrelate`.

#![allow(unexpected_cfgs)]

use crate::AggregateOp;
use crate::binary_op::BinaryOp;
use crate::join_push::JoinKind;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_SMALL_LITERAL_COLS: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_SMALL_LITERAL_ROWS: usize = 256;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MAX_SINGLETON_PRODUCT: usize = 4096;

/// Rewrite mode for a filtered left unnest (`filtered_left_unnest`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum LeftUnnestMode {
    /// Inline the outer-only predicate via `CASE` and unnest directly.
    InlineCase,
    /// Keep as a dedicated `ApplyKind::LeftUnnest` node.
    LeftUnnestApply,
}

/// How an expression's type is widened to match an output column type.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WidenAction {
    /// Expression already has the target type.
    Keep,
    /// Wrap in a nullable-widening `CASE` expression.
    WrapNullable,
    /// Incompatible types; reject the rewrite.
    Reject,
}

/// Polarity of the `CASE` guard around a computed column in `outer_column_table`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ComputedGuardPolarity {
    /// Fallible expression: evaluate only when `present` is true, else `NULL`.
    GuardWhenPresent,
    /// Infallible expression: return `NULL` when `missing` is true, else evaluate.
    GuardWhenMissing,
}

/// Whether a relation schema fits the small-literal fast-path column limit and scalar types.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (column_count <= MAX_SMALL_LITERAL_COLS && all_allowed_types),
))]
pub(crate) fn small_literal_schema_ok(column_count: usize, all_allowed_types: bool) -> bool {
    column_count <= MAX_SMALL_LITERAL_COLS && all_allowed_types
}

/// Whether a `Values` node's row count is within the small-literal cap (`<= 256`).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> row_count <= MAX_SMALL_LITERAL_ROWS,
))]
pub(crate) fn small_literal_row_count_ok(row_count: usize) -> bool {
    row_count <= MAX_SMALL_LITERAL_ROWS
}

/// Whether `outer_count * max(inner_count, 1) <= 4096` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((outer_count as int) * (if inner_count >= 1 { inner_count as int } else { 1int }) <= MAX_SINGLETON_PRODUCT as int),
))]
pub(crate) fn singleton_outer_product_ok(outer_count: usize, inner_count: usize) -> bool {
    let eff: usize = if inner_count >= 1 { inner_count } else { 1 };
    let cap: usize = MAX_SINGLETON_PRODUCT / eff;
    if outer_count > cap {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (o, e, q) = (outer_count as int, eff as int, cap as int);
            assert(o * e > 4096int) by (nonlinear_arith)
                requires e >= 1int, q == 4096int / e, o > q;
        }
        false
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            let (o, e, q) = (outer_count as int, eff as int, cap as int);
            assert(o * e <= 4096int) by (nonlinear_arith)
                requires e >= 1int, q == 4096int / e, 0 <= o <= q;
        }
        outer_count * eff <= MAX_SINGLETON_PRODUCT
    }
}

/// Put the preserved input first for the singleton rewrite and keep the original ON condition.
/// A full join keeps both sides and a single join also checks match multiplicity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (kind is Left || kind is Right),
    kind is Left ==> out == Some((left, right, condition)),
    kind is Right ==> out == Some((right, left, condition)),
))]
pub(crate) fn singleton_outer_inputs<R, C>(kind: JoinKind, left: R, right: R, condition: C) -> Option<(R, R, C)> {
    match kind {
        JoinKind::Left => Some((left, right, condition)),
        JoinKind::Right => Some((right, left, condition)),
        JoinKind::Inner | JoinKind::Full | JoinKind::Semi | JoinKind::Anti
        | JoinKind::Cross | JoinKind::Single => None,
    }
}

/// What a projected collector returns when the dependent key has no group.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EmptyCollection { Null, EmptyList }

/// Only an ungrouped collector copied into the projection can take the keyed rewrite.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(EmptyCollection::Null) <==> ((*op) is ArrayAgg
        && groups_empty && !has_filter && !distinct && projected == output),
    out == Some(EmptyCollection::EmptyList) <==> ((*op) is VecAgg
        && order_by_empty && groups_empty && !has_filter && !distinct && projected == output),
))]
pub(crate) fn keyed_collection_empty<F>(
    op: &AggregateOp<F>,
    groups_empty: bool,
    order_by_empty: bool,
    has_filter: bool,
    distinct: bool,
    projected: u32,
    output: u32,
) -> Option<EmptyCollection> {
    if !groups_empty || has_filter || distinct || projected != output { return None; }
    match op {
        AggregateOp::ArrayAgg => Some(EmptyCollection::Null),
        AggregateOp::VecAgg => if order_by_empty { Some(EmptyCollection::EmptyList) } else { None },
        AggregateOp::Count | AggregateOp::CountStar | AggregateOp::Sum | AggregateOp::SqlSum
        | AggregateOp::Average | AggregateOp::Min | AggregateOp::Max | AggregateOp::Every | AggregateOp::Any
        | AggregateOp::VariancePopulation | AggregateOp::VarianceSample | AggregateOp::StddevPopulation
        | AggregateOp::StExtent | AggregateOp::StCollect | AggregateOp::StUnion | AggregateOp::StMakeLine
        | AggregateOp::StddevSample | AggregateOp::Percentile { .. } => None,
    }
}

/// Interprets a conjunct testing a mark column: `Some(false)` keeps true marks, `Some(true)` keeps false marks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(false) <==> (is_plain_or_is_true && !is_not_or_is_false),
    out == Some(true) <==> (!is_plain_or_is_true && is_not_or_is_false),
    out is None <==> (is_plain_or_is_true == is_not_or_is_false),
))]
pub(crate) fn mark_test_polarity(
    is_plain_or_is_true: bool,
    is_not_or_is_false: bool,
) -> Option<bool> {
    if is_plain_or_is_true && !is_not_or_is_false {
        Some(false)
    } else if !is_plain_or_is_true && is_not_or_is_false {
        Some(true)
    } else {
        None
    }
}

/// The UNNEST rewrite admits only equality tests on booleans or two untyped NULLs.
/// Ordering requires integer operands with at least one non-NULL type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (
        ((op is Eq || op is NotEq || op is IsDistinctFrom || op is IsNotDistinctFrom)
            && (both_bool_or_null || all_int_or_null))
        || ((op is Lt || op is LtEq || op is Gt || op is GtEq)
            && !both_bool_or_null && all_int_or_null)
    ),
))]
pub(crate) fn unnest_comparison_allowed(
    op: BinaryOp,
    both_bool_or_null: bool,
    all_int_or_null: bool,
) -> bool {
    match op {
        BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::IsDistinctFrom | BinaryOp::IsNotDistinctFrom =>
            both_bool_or_null || all_int_or_null,
        BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq =>
            !both_bool_or_null && all_int_or_null,
        BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo
        | BinaryOp::And | BinaryOp::Or | BinaryOp::Concat | BinaryOp::BitAnd | BinaryOp::BitOr
        | BinaryOp::BitXor | BinaryOp::ShiftLeft | BinaryOp::ShiftRight => false,
    }
}

/// Selects whether `filtered_left_unnest` can inline an outer-only predicate or must emit `LeftUnnest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InlineCase <==> (is_plain_literals && !inner_is_filter && is_plain_list && outer_pred_ok),
    out is LeftUnnestApply <==> !(is_plain_literals && !inner_is_filter && is_plain_list && outer_pred_ok),
))]
pub(crate) fn filtered_left_unnest_mode(
    is_plain_literals: bool,
    inner_is_filter: bool,
    is_plain_list: bool,
    outer_pred_ok: bool,
) -> LeftUnnestMode {
    if is_plain_literals && !inner_is_filter && is_plain_list && outer_pred_ok {
        LeftUnnestMode::InlineCase
    } else {
        LeftUnnestMode::LeftUnnestApply
    }
}

/// Whether every open column reference in a filter over grouped columns is closed by an equality/order test.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> open_count == closed_count,
))]
pub(crate) fn respects_groups_balanced(open_count: usize, closed_count: usize) -> bool {
    open_count == closed_count
}

/// Whether `settle` can keep computed columns below an operator whose correlated selections lift above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!any_computed_correlated && (!has_correlated_filter || !any_computed_fallible)),
))]
pub(crate) fn settle_lifted_allowed(
    any_computed_correlated: bool,
    has_correlated_filter: bool,
    any_computed_fallible: bool,
) -> bool {
    !any_computed_correlated && (!has_correlated_filter || !any_computed_fallible)
}

/// Whether an integer literal `FETCH` count is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> rows > 0i64,
))]
pub(crate) fn positive_fetch_rows(rows: i64) -> bool {
    rows > 0
}

/// Whether a literal list's element count fits in `i32` for unnest ordinality.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> len <= i32::MAX as usize,
))]
pub(crate) fn unnest_list_len_fits_i32(len: usize) -> bool {
    len <= i32::MAX as usize
}

/// Selects the `CASE` guard polarity for a computed column in `outer_column_table`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is GuardWhenPresent <==> !is_infallible,
    out is GuardWhenMissing <==> is_infallible,
))]
pub(crate) fn outer_computed_guard_polarity(is_infallible: bool) -> ComputedGuardPolarity {
    if is_infallible {
        ComputedGuardPolarity::GuardWhenMissing
    } else {
        ComputedGuardPolarity::GuardWhenPresent
    }
}

/// Whether uncorrelated join conjuncts can stay in an inner join beneath lifted filters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!has_prior_filters || !any_uncorrelated_may_fail),
))]
pub(crate) fn lift_join_uncorrelated_safe(
    has_prior_filters: bool,
    any_uncorrelated_may_fail: bool,
) -> bool {
    !has_prior_filters || !any_uncorrelated_may_fail
}

/// Chooses how to align a projected expression's type with the target field type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Keep <==> exact_match,
    out is WrapNullable <==> (!exact_match && maybe_match),
    out is Reject <==> (!exact_match && !maybe_match),
))]
pub(crate) fn widen_nullable_action(exact_match: bool, maybe_match: bool) -> WidenAction {
    if exact_match {
        WidenAction::Keep
    } else if maybe_match {
        WidenAction::WrapNullable
    } else {
        WidenAction::Reject
    }
}

/// After correlated tests lift, a cross join is valid exactly when no condition remains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (if kept is None { JoinKind::Cross } else { JoinKind::Inner }),
    out.1 == kept,
))]
pub(crate) fn lifted_join<C>(kept: Option<C>) -> (JoinKind, Option<C>) {
    let kind = if kept.is_none() { JoinKind::Cross } else { JoinKind::Inner };
    (kind, kept)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn decorrelation_preserves_the_outer_input_and_the_retained_condition() {
    use JoinKind::{Anti, Cross, Full, Inner, Left, Right, Semi, Single};
    assert_eq!(singleton_outer_inputs(Left, 3, 5, Some(7)), Some((3, 5, Some(7))));
    assert_eq!(singleton_outer_inputs(Right, 3, 5, Some(7)), Some((5, 3, Some(7))));
    for kind in [Inner, Cross, Full, Single, Semi, Anti] {
        assert_eq!(singleton_outer_inputs(kind, 3, 5, Some(7)), None);
    }
    assert_eq!(lifted_join(None::<u32>), (Cross, None));
    assert_eq!(lifted_join(Some(false)), (Inner, Some(false)));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_missing_group_produces_the_empty_result_of_the_projected_collector() {
    let empty = |op: AggregateOp<()>, ordered: bool, filtered, distinct, column| {
        keyed_collection_empty(&op, true, !ordered, filtered, distinct, column, 17)
    };
    assert_eq!(empty(AggregateOp::StExtent, false, false, false, 17), None);
    assert_eq!(empty(AggregateOp::StCollect, true, false, false, 17), None);
    assert_eq!(empty(AggregateOp::StUnion, false, false, false, 17), None);
    assert_eq!(empty(AggregateOp::StMakeLine, true, false, false, 17), None);
    assert_eq!(empty(AggregateOp::ArrayAgg, true, false, false, 17), Some(EmptyCollection::Null));
    assert_eq!(empty(AggregateOp::VecAgg, false, false, false, 17), Some(EmptyCollection::EmptyList));
    assert_eq!(empty(AggregateOp::VecAgg, true, false, false, 17), None);
    assert_eq!(empty(AggregateOp::ArrayAgg, false, false, true, 17), None);
    assert_eq!(empty(AggregateOp::ArrayAgg, false, true, false, 17), None);
    assert_eq!(empty(AggregateOp::ArrayAgg, false, false, false, 18), None);
    assert_eq!(empty(AggregateOp::Count, false, false, false, 17), None);
}
