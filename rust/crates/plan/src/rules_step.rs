//! Pure optimizer rewrite-guard, projection-shape, and join-reordering decision steps
//! carved from `plan::rules`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/plan` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One result of a child rewrite, with the pointer comparison against that child.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Mapped<T> {
    pub(crate) child: T,
    pub(crate) reused: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if input.reused { None } else { Some(input.child) },
))]
pub(crate) fn changed_child<T>(input: Mapped<T>) -> Option<T> {
    if input.reused { None } else { Some(input.child) }
}

/// A change on either side keeps both children in their original positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (left.reused && right.reused),
    out is Some ==> out == Some((left.child, right.child)),
))]
pub(crate) fn changed_pair<T>(left: Mapped<T>, right: Mapped<T>) -> Option<(T, T)> {
    if left.reused && right.reused { return None; }
    Some((left.child, right.child))
}

/// Every field or expression reference raises the lower bound for fresh identifiers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= prior && out >= seen,
    out == prior || out == seen,
))]
pub(crate) fn highest_column(prior: u32, seen: u32) -> u32 {
    if seen > prior { seen } else { prior }
}

/// Classification of a relational node's projection shape.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProjectionShape {
    None,
    Replacing,
    Extending,
}

/// Whether a rewrite answers the exact query it was constructed for.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == same_ptr,
))]
pub(crate) fn rewrite_identity_matches(same_ptr: bool) -> bool {
    same_ptr
}

/// Whether a filter node's predicate is eligible to move across relational operators.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_filter && !is_volatile),
))]
pub(crate) fn selection_movable(is_filter: bool, is_volatile: bool) -> bool {
    is_filter && !is_volatile
}

/// Classifies a relation node as non-projection, replacing projection (`Project`/`Rename`),
/// or extending projection (`Extend`).
#[cfg_attr(verus_keep_ghost, verus_spec(shape =>
    ensures
        is_project_or_rename ==> (shape is Replacing),
        (!is_project_or_rename && is_extend) ==> (shape is Extending),
        (!is_project_or_rename && !is_extend) ==> (shape is None),
))]
pub(crate) fn classify_projection(is_project_or_rename: bool, is_extend: bool) -> ProjectionShape {
    if is_project_or_rename {
        ProjectionShape::Replacing
    } else if is_extend {
        ProjectionShape::Extending
    } else {
        ProjectionShape::None
    }
}

/// Whether a predicate reads at least one column and every referenced column lies on the given side.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (ref_count > 0 && all_in_side),
))]
pub(crate) fn reads_only_side(ref_count: usize, all_in_side: bool) -> bool {
    ref_count > 0 && all_in_side
}

/// Evaluates whether a literal predicate is a constant truth outcome (`Bool(b)` or `Null` -> `false`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_bool ==> (out matches Some(b) && b == bool_val),
        (!is_bool && is_null) ==> (out matches Some(b) && !b),
        (!is_bool && !is_null) ==> (out is None),
))]
pub(crate) fn constant_predicate_outcome(
    is_bool: bool,
    bool_val: bool,
    is_null: bool,
) -> Option<bool> {
    if is_bool {
        Some(bool_val)
    } else if is_null {
        Some(false)
    } else {
        None
    }
}

/// Whether a filter predicate qualifies for splitting into ordered total and partial conjuncts.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!is_volatile && conjunct_count >= 2 && total_count > 0),
))]
pub(crate) fn split_selection_eligible(
    is_volatile: bool,
    conjunct_count: usize,
    total_count: usize,
) -> bool {
    !is_volatile && conjunct_count >= 2 && total_count > 0
}

/// Whether a selection predicate may be pushed or weakened below a projection node.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!is_volatile && is_copying),
))]
pub(crate) fn select_below_projection_eligible(is_volatile: bool, is_copying: bool) -> bool {
    !is_volatile && is_copying
}

/// Whether derived constant equalities may be inferred and pushed below an inner join.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_inner && !pred_volatile && !cond_volatile && compares_constant && pred_decides && input_fixed),
))]
pub(crate) fn constants_below_join_eligible(
    is_inner: bool,
    pred_volatile: bool,
    cond_volatile: bool,
    compares_constant: bool,
    pred_decides: bool,
    input_fixed: bool,
) -> bool {
    is_inner && !pred_volatile && !cond_volatile && compares_constant && pred_decides && input_fixed
}

/// Whether a join condition pass may derive further constant equalities from both inputs.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_steady && is_inner && left_fixed && right_fixed),
))]
pub(crate) fn condition_below_join_further_eligible(
    is_steady: bool,
    is_inner: bool,
    left_fixed: bool,
    right_fixed: bool,
) -> bool {
    is_steady && is_inner && left_fixed && right_fixed
}

/// Whether an existing scan predicate already holds the incoming predicate over identical columns.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_columns && contains_predicate),
))]
pub(crate) fn scan_predicate_holds_test(same_columns: bool, contains_predicate: bool) -> bool {
    same_columns && contains_predicate
}

/// Whether a scan predicate references exactly one column.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (col_count == 1),
))]
pub(crate) fn scan_test_reads_one(col_count: usize) -> bool {
    col_count == 1
}

/// Whether a filter directly tests an unparameterized mark output column.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (args_empty && col_id == output_id),
))]
pub(crate) fn mark_predicate_matches_output(args_empty: bool, col_id: u32, output_id: u32) -> bool {
    args_empty && col_id == output_id
}

/// Whether a reordered join run preserves steadiness, implication of further tests, and output schema.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!any_volatile && all_further_implied && schema_equal),
))]
pub(crate) fn joins_reordered_admissible(
    any_volatile: bool,
    all_further_implied: bool,
    schema_equal: bool,
) -> bool {
    !any_volatile && all_further_implied && schema_equal
}

/// Whether an inner or cross join's condition is steady and total so the join may be reordered.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_inner_or_cross && !cond_volatile && cond_decides),
))]
pub(crate) fn reorderable_join_eligible(
    is_inner_or_cross: bool,
    cond_volatile: bool,
    cond_decides: bool,
) -> bool {
    is_inner_or_cross && !cond_volatile && cond_decides
}

/// Whether a filter node may be absorbed into an encoded join run.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!is_volatile && pred_decides),
))]
pub(crate) fn encode_filter_in_join_run(is_volatile: bool, pred_decides: bool) -> bool {
    !is_volatile && pred_decides
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stage matches Some(test) ==> call_requires(filter, (plan, test)),
    ensures
        stage is None ==> out == Ok(plan),
        stage matches Some(test) ==> call_ensures(filter, (plan, test), out),
))]
pub(crate) fn apply_stage<P, T, E, F: FnOnce(P, T) -> Result<P, E>>(plan: P, stage: Option<T>, filter: F) -> Result<P, E> {
    match stage {
        Some(test) => filter(plan, test),
        None => Ok(plan),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires decision matches Some(shape) ==> call_requires(build, (shape,)),
    ensures
        decision is None ==> out == Ok(None),
        decision matches Some(shape) ==> match out {
            Ok(Some(plan)) => call_ensures(build, (shape,), Result::<P, E>::Ok(plan)),
            Err(error) => call_ensures(build, (shape,), Result::<P, E>::Err(error)),
            Ok(None) => false,
        },
))]
pub(crate) fn realize_rule<S, P, E, F: FnOnce(S) -> Result<P, E>>(decision: Option<S>, build: F) -> Result<Option<P>, E> {
    match decision {
        None => Ok(None),
        Some(shape) => match build(shape) {
            Ok(plan) => Ok(Some(plan)),
            Err(error) => Err(error),
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same ==> call_requires(includes, ()),
    ensures
        !same ==> !out,
        same ==> call_ensures(includes, (), out),
))]
pub(crate) fn holds_scan_predicate<F: FnOnce() -> bool>(same: bool, includes: F) -> bool {
    if !same { return false; }
    scan_predicate_holds_test(same, includes())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if replacing { Some((input, expressions, false)) }
        else if extending { Some((input, expressions, true)) } else { None },
))]
pub(crate) fn projection_parts<P, X>(input: P, expressions: X, replacing: bool, extending: bool) -> Option<(P, X, bool)> {
    match classify_projection(replacing, extending) {
        ProjectionShape::Replacing => Some((input, expressions, false)),
        ProjectionShape::Extending => Some((input, expressions, true)),
        ProjectionShape::None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires eligible ==> call_requires(derive, ()),
    ensures
        eligible ==> call_ensures(derive, (), out),
        !eligible ==> match out { Ok(tests) => tests@.len() == 0, Err(_) => false },
))]
pub(crate) fn derive_tests<T, E, F: FnOnce() -> Result<Vec<T>, E>>(eligible: bool, derive: F) -> Result<Vec<T>, E> {
    if eligible { derive() } else { Ok(Vec::new()) }
}
