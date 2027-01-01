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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeftUnnestMode {
    /// Inline the outer-only predicate via `CASE` and unnest directly.
    InlineCase,
    /// Keep as a dedicated `ApplyKind::LeftUnnest` node.
    LeftUnnestApply,
}

/// How an expression's type is widened to match an output column type.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WidenAction {
    /// Expression already has the target type.
    Keep,
    /// Wrap in a nullable-widening `CASE` expression.
    WrapNullable,
    /// Incompatible types; reject the rewrite.
    Reject,
}

/// Polarity of the `CASE` guard around a computed column in `outer_column_table`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_output && same_input),
))]
pub(crate) fn plain_copy(same_output: bool, same_input: bool) -> bool {
    same_output && same_input
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (index == parameter && signed_64 && column),
))]
pub(crate) fn captured_key(index: usize, parameter: usize, signed_64: bool, column: bool) -> bool {
    index == parameter && signed_64 && column
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((!left_nullable || !right_nullable)
        && ((left_preserved && right_supplied) || (right_preserved && left_supplied))),
))]
pub(crate) fn singleton_equality(
    left_nullable: bool, right_nullable: bool, left_preserved: bool, right_supplied: bool,
    right_preserved: bool, left_supplied: bool,
) -> bool {
    let crosses = (left_preserved && right_supplied) || (right_preserved && left_supplied);
    crosses && !(left_nullable && right_nullable)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_type && ordered_by_keys),
))]
pub(crate) fn collection_shape(same_type: bool, ordered_by_keys: bool) -> bool {
    same_type && ordered_by_keys
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if numbers_rows { None } else { Some(projection) },
))]
pub(crate) fn liftable_projection<T>(projection: T, numbers_rows: bool) -> Option<T> {
    if numbers_rows { None } else { Some(projection) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (fits && same_input && if slot == list_slot { same_list } else { scalar }),
))]
pub(crate) fn unnest_argument(
    slot: usize, list_slot: usize, fits: bool, same_input: bool, same_list: bool, scalar: bool,
) -> bool {
    fits && same_input && if slot == list_slot { same_list } else { scalar }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((!truth_test || boolean_or_null) && captured),
))]
pub(crate) fn outer_parameter(truth_test: bool, boolean_or_null: bool, captured: bool) -> bool {
    captured && (!truth_test || boolean_or_null)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (has_list && all_supported),
))]
pub(crate) fn mixed_list_legs(has_list: bool, all_supported: bool) -> bool {
    has_list && all_supported
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if plain { Some(source) } else { None },
))]
pub(crate) fn literal_unnest<T>(plain: bool, source: T) -> Option<T> {
    if plain { Some(source) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first ==> call_requires(second, ()),
    ensures
        !first ==> !out,
        first ==> call_ensures(second, (), out),
))]
pub(crate) fn total_pair<F: FnOnce() -> bool>(first: bool, second: F) -> bool {
    if first { second() } else { false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if forward { Some(second) } else if reverse { Some(first) } else { None },
))]
pub(crate) fn right_key<T>(first: T, second: T, forward: bool, reverse: bool) -> Option<T> {
    if forward { Some(second) } else if reverse { Some(first) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if available { match replacement { Some(value) => value, None => original } } else { original },
))]
pub(crate) fn staged_expression<T>(available: bool, replacement: Option<T>, original: T) -> T {
    match replacement {
        Some(value) if available => value,
        Some(_) | None => original,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!numbered && !guarded),
))]
pub(crate) fn unnest_projection(numbered: bool, guarded: bool) -> bool {
    !numbered && !guarded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires outer ==> call_requires(nullable, (ty,)),
    ensures
        !outer ==> out == ty,
        outer ==> call_ensures(nullable, (ty,), out),
))]
pub(crate) fn unnest_result_type<T, F: FnOnce(T) -> T>(outer: bool, ty: T, nullable: F) -> T {
    if outer { nullable(ty) } else { ty }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn singleton_keys_cross_schemas_and_have_a_non_nullable_side() {
    assert!(singleton_equality(false, true, true, true, false, false));
    assert!(singleton_equality(true, false, false, false, true, true));
    assert!(!singleton_equality(true, true, true, true, false, false));
    assert!(!singleton_equality(false, false, true, false, true, false));
    assert_eq!(right_key(1, 2, false, true), Some(1));
    assert_eq!(right_key(1, 2, true, true), Some(2));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn list_capture_needs_an_exact_type_and_other_slots_need_scalars() {
    assert!(unnest_argument(2, 2, true, true, true, false));
    assert!(!unnest_argument(2, 2, true, true, false, true));
    assert!(!unnest_argument(1, 2, true, true, true, false));
    assert!(unnest_argument(1, 2, true, true, false, true));
    assert!(!unnest_argument(1, 2, false, true, false, true));
    assert!(!unnest_argument(1, 2, true, false, false, true));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if disjoint { Some(lifted) } else { None },
))]
pub(crate) fn independent_columns<T>(lifted: T, disjoint: bool) -> Option<T> {
    if disjoint { Some(lifted) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if literal_true { None } else { Some(comparison) },
))]
pub(crate) fn mark_comparison<T>(literal_true: bool, comparison: T) -> Option<T> {
    if literal_true { None } else { Some(comparison) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if boolean { Some((base, condition, comparison)) } else { None },
))]
pub(crate) fn mark_inputs<B, E>(boolean: bool, base: B, condition: Option<E>, comparison: E) -> Option<(B, Option<E>, E)> {
    if boolean { Some((base, condition, comparison)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        bound ==> call_requires(movable, ()),
        bound && call_ensures(movable, (), true) ==> call_requires(steady, ()),
    ensures
        !bound ==> !out,
        out ==> call_ensures(movable, (), true) && call_ensures(steady, (), true),
        bound && !out ==> call_ensures(movable, (), false)
            || (call_ensures(movable, (), true) && call_ensures(steady, (), false)),
))]
pub(crate) fn correlated_mark<M: FnOnce() -> bool, S: FnOnce() -> bool>(bound: bool, movable: M, steady: S) -> bool {
    bound && movable() && steady()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (grouped && !correlated_fraction && comparable),
))]
pub(crate) fn lateral_group(grouped: bool, correlated_fraction: bool, comparable: bool) -> bool {
    grouped && !correlated_fraction && comparable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if left { (base, other) } else { (other, base) },
))]
pub(crate) fn preserved_order<T>(left: bool, base: T, other: T) -> (T, T) {
    if left { (base, other) } else { (other, base) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires eligible ==> call_requires(test, ()),
    ensures
        !eligible ==> out is None,
        eligible ==> call_ensures(test, (), out),
))]
pub(crate) fn eligible_test<T, F: FnOnce() -> Option<T>>(eligible: bool, test: F) -> Option<T> {
    if eligible { test() } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (scalar || disjoint),
))]
pub(crate) fn uncorrelated_columns(scalar: bool, disjoint: bool) -> bool {
    scalar || disjoint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if semi || anti { existence } else { rows },
))]
pub(crate) fn lateral_need<T>(semi: bool, anti: bool, existence: T, rows: T) -> T {
    if semi || anti { existence } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (inner || !empty),
))]
pub(crate) fn lateral_condition(inner: bool, empty: bool) -> bool {
    inner || !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (infallible && !seen),
))]
pub(crate) fn fresh_key(infallible: bool, seen: bool) -> bool {
    infallible && !seen
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (scalar && output is Some && count == 1 || relational && output is None),
    out matches Some(target) ==> target == output,
))]
pub(crate) fn ungrouped_output<T>(scalar: bool, relational: bool, output: Option<T>, count: usize) -> Option<Option<T>> {
    match output {
        Some(field) if scalar && count == 1 => Some(Some(field)),
        None if relational => Some(None),
        Some(_) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if numeric { one } else { mixed },
))]
pub(crate) fn union_order<T>(numeric: bool, one: T, mixed: T) -> T {
    if numeric { one } else { mixed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (kind is Inner || kind is Cross),
))]
pub(crate) fn inner_lift(kind: JoinKind) -> bool {
    match kind {
        JoinKind::Inner | JoinKind::Cross => true,
        JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single | JoinKind::Semi | JoinKind::Anti => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scalar_aggregation_requires_one_result_and_a_target() {
    assert_eq!(ungrouped_output(true, false, Some(4), 1), Some(Some(4)));
    assert_eq!(ungrouped_output(true, false, Some(4), 2), None);
    assert_eq!(ungrouped_output(true, false, None::<u8>, 1), None);
    assert_eq!(ungrouped_output(false, true, None::<u8>, 2), Some(None));
    assert_eq!(ungrouped_output(false, true, Some(4), 1), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn mark_selection_retains_the_comparison_unless_it_is_true() {
    assert_eq!(mark_comparison(true, 5), None);
    assert_eq!(mark_comparison(false, 5), Some(5));
    assert_eq!(mark_inputs(true, 4, Some(5), 6), Some((4, Some(5), 6)));
    assert_eq!(mark_inputs(false, 4, Some(5), 6), None);
    assert!(!correlated_mark(false, || true, || true));
    assert!(!correlated_mark(true, || false, || true));
    assert!(!correlated_mark(true, || true, || false));
    assert!(correlated_mark(true, || true, || true));
}
