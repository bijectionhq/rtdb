//! Pure XTQL binding-arity, unify-ordering, expression-demand, sleep-effect, and real-widening
//! state machines carved from `xtql::bind`.
//!
//! `verification/verus/w10_plsx_steps` mounts this file and `rust/crates/xtql` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure expression demand kind propagated through XTQL scalar arguments.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArgDemandKind {
    Value,
    Projection,
    NullOnly,
    Coalesce,
}

/// Action selected when binding `ScalarId::Sleep` under a given expression demand.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SleepDemandAction {
    HoistEffect,
    FoldNull,
    FallbackCall,
}

/// Whether a top-level XTQL function's parameter vector matches supplied `parameter_indices` and `parameter_types`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        indices_len matches Some(n) ==> (ok == (n == param_count)),
        (indices_len is None && types_len > 0) ==> (ok == (types_len == param_count)),
        (indices_len is None && types_len == 0) ==> ok,
))]
pub(crate) fn fn_arity_valid(
    param_count: usize,
    indices_len: Option<usize>,
    types_len: usize,
) -> bool {
    match indices_len {
        Some(n) => n == param_count,
        None => types_len == 0 || types_len == param_count,
    }
}

/// Whether `compile_query_in` received the exact number of arguments declared by a query function.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (param_count == arg_count),
))]
pub(crate) fn compile_query_arity_valid(param_count: usize, arg_count: usize) -> bool {
    param_count == arg_count
}

/// Whether a subquery call's argument count matches a function query or non-function query.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        (args_len is None) ==> ok,
        is_fn ==> (args_len matches Some(n) ==> (ok == (n == param_count))),
        !is_fn ==> (args_len matches Some(n) ==> (ok == (n == 0))),
))]
pub(crate) fn subquery_arity_valid(
    is_fn: bool,
    param_count: usize,
    args_len: Option<usize>,
) -> bool {
    match args_len {
        None => true,
        Some(n) => if is_fn { n == param_count } else { n == 0 },
    }
}

/// Whether a `LIMIT` or `OFFSET` expression is a parameter or non-negative `I64` literal.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_param || (is_i64_literal && value >= 0)),
))]
pub(crate) fn limit_offset_bound_valid(
    is_param: bool,
    is_i64_literal: bool,
    value: i64,
) -> bool {
    is_param || (is_i64_literal && value >= 0)
}

/// Scheduling priority for pending clauses in `unify`: Where(0) < With(1) < Join(2) < Unnest(3) < Source(4).
#[cfg_attr(verus_keep_ghost, verus_spec(prio =>
    ensures
        tag == 0 ==> prio == 0u8,
        tag == 1 ==> prio == 1u8,
        tag == 2 ==> prio == 2u8,
        tag == 3 ==> prio == 3u8,
        tag >= 4 ==> prio == 4u8,
        prio <= 4u8,
))]
pub(crate) fn unify_clause_priority(tag: u8) -> u8 {
    if tag < 4 { tag } else { 4 }
}

/// Whether the dependent side replaces unified outer variables (true for left-outer apply with arguments).
#[cfg_attr(verus_keep_ghost, verus_spec(wins =>
    ensures
        wins == (outer && has_apply_args),
))]
pub(crate) fn join_dependent_wins(outer: bool, has_apply_args: bool) -> bool {
    outer && has_apply_args
}

/// Whether a scalar subquery returns the required single column.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (col_count == 1),
))]
pub(crate) fn scalar_subquery_width_valid(col_count: usize) -> bool {
    col_count == 1
}

/// Computes the argument demand propagated to one operand of an XTQL scalar call.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (!reachable || is_null_only_fn) ==> (out is NullOnly),
        (reachable && !is_null_only_fn && is_coalesce && (parent is Projection || parent is Coalesce))
            ==> (out is Coalesce),
        (reachable && !is_null_only_fn && is_coalesce && !(parent is Projection || parent is Coalesce))
            ==> (out == parent),
        (reachable && !is_null_only_fn && !is_coalesce && is_nullif_first && (parent is Projection || parent is Coalesce))
            ==> (out is Projection),
        (reachable && !is_null_only_fn && !is_coalesce && !(is_nullif_first && (parent is Projection || parent is Coalesce)) && is_between_first)
            ==> (out == parent),
        (reachable && !is_null_only_fn && !is_coalesce && !(is_nullif_first && (parent is Projection || parent is Coalesce)) && !is_between_first)
            ==> (out is Value),
))]
pub(crate) fn scalar_argument_demand(
    reachable: bool,
    is_null_only_fn: bool,
    is_coalesce: bool,
    is_nullif_first: bool,
    is_between_first: bool,
    parent: ArgDemandKind,
) -> ArgDemandKind {
    if !reachable || is_null_only_fn {
        ArgDemandKind::NullOnly
    } else if is_coalesce {
        match parent {
            ArgDemandKind::Projection | ArgDemandKind::Coalesce => ArgDemandKind::Coalesce,
            other => other,
        }
    } else if is_nullif_first && matches!(parent, ArgDemandKind::Projection | ArgDemandKind::Coalesce) {
        ArgDemandKind::Projection
    } else if is_between_first {
        parent
    } else {
        ArgDemandKind::Value
    }
}

/// Decides how `ScalarId::Sleep` lowers under the surrounding expression demand.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        (demand is Projection) ==> (action is HoistEffect),
        ((demand is NullOnly || demand is Coalesce) && result_is_null) ==> (action is FoldNull),
        (!(demand is Projection) && !((demand is NullOnly || demand is Coalesce) && result_is_null))
            ==> (action is FallbackCall),
))]
pub(crate) fn sleep_demand_action(
    demand: ArgDemandKind,
    result_is_null: bool,
) -> SleepDemandAction {
    match demand {
        ArgDemandKind::Projection => SleepDemandAction::HoistEffect,
        ArgDemandKind::NullOnly | ArgDemandKind::Coalesce => {
            if result_is_null {
                SleepDemandAction::FoldNull
            } else {
                SleepDemandAction::FallbackCall
            }
        }
        _ => SleepDemandAction::FallbackCall,
    }
}

/// Whether `row-count` (`CountStar`) received its required zero arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (arg_count == 0),
))]
pub(crate) fn count_star_args_valid(arg_count: usize) -> bool {
    arg_count == 0
}

/// Whether a non-`CountStar` XTQL aggregate received its required single argument.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (arg_count == 1),
))]
pub(crate) fn unary_aggregate_args_valid(arg_count: usize) -> bool {
    arg_count == 1
}

/// Whether `truth(expr)` can statically fold a non-nullable, non-boolean, non-payload-selecting
/// expression to `Value::Bool(true)`.
#[cfg_attr(verus_keep_ghost, verus_spec(folds =>
    ensures
        folds == (!demand_payload && !selects_payload && !is_nothing && !nullable && !has_bool_leg),
))]
pub(crate) fn truth_folds_to_true(
    demand_payload: bool,
    selects_payload: bool,
    is_nothing: bool,
    nullable: bool,
    has_bool_leg: bool,
) -> bool {
    !demand_payload && !selects_payload && !is_nothing && !nullable && !has_bool_leg
}

/// Whether one operand can hold `F32` while the other can hold a short signed integer (`I8`/`I16`/`I32`).
#[cfg_attr(verus_keep_ghost, verus_spec(meets =>
    ensures
        meets == ((left_real && right_short) || (left_short && right_real)),
))]
pub(crate) fn meets_short_integer_pair(
    left_real: bool,
    left_short: bool,
    right_real: bool,
    right_short: bool,
) -> bool {
    (left_real && right_short) || (left_short && right_real)
}

/// Whether a `REAL` expression planned beside a short integer must wrap `DoubleAsReal`.
#[cfg_attr(verus_keep_ghost, verus_spec(wrap =>
    ensures
        wrap == (rounds && has_f32 && !has_f64),
))]
pub(crate) fn planned_real_needs_round(rounds: bool, has_f32: bool, has_f64: bool) -> bool {
    rounds && has_f32 && !has_f64
}

/// Resolves `nulls_first` for XTQL `ORDER BY` (defaults to `descending` when omitted).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        explicit matches Some(v) ==> (out == v),
        (explicit is None) ==> (out == descending),
))]
pub(crate) fn sort_nulls_first_default(explicit: Option<bool>, descending: bool) -> bool {
    match explicit {
        Some(v) => v,
        None => descending,
    }
}

pub(crate) enum BinaryFold { Empty, Unary, Compare, Logical, Arithmetic }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if count == 0 { BinaryFold::Empty }
        else if count == 1 { BinaryFold::Unary }
        else if comparison { BinaryFold::Compare }
        else if logical { BinaryFold::Logical }
        else { BinaryFold::Arithmetic }),
))]
pub(crate) fn binary_fold(count: usize, comparison: bool, logical: bool) -> BinaryFold {
    if count == 0 { BinaryFold::Empty }
    else if count == 1 { BinaryFold::Unary }
    else if comparison { BinaryFold::Compare }
    else if logical { BinaryFold::Logical }
    else { BinaryFold::Arithmetic }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> plain || symmetric,
))]
pub(crate) fn between_call(plain: bool, symmetric: bool) -> bool {
    plain || symmetric
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !predicate && !excluded_alias,
))]
pub(crate) fn catalog_allowed(predicate: bool, excluded_alias: bool) -> bool {
    !predicate && !excluded_alias
}

pub(crate) enum NamedCall { Boolean, Field, Series, Catalog }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if boolean && count == 1 { NamedCall::Boolean }
        else if field { NamedCall::Field }
        else if series { NamedCall::Series }
        else { NamedCall::Catalog }),
))]
pub(crate) fn named_call(boolean: bool, field: bool, series: bool, count: usize) -> NamedCall {
    if boolean && count == 1 { NamedCall::Boolean }
    else if field { NamedCall::Field }
    else if series { NamedCall::Series }
    else { NamedCall::Catalog }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match mapped { Some(index) => index, None => Some(position) },
))]
pub(crate) fn parameter_position(position: usize, mapped: Option<Option<usize>>) -> Option<usize> {
    match mapped {
        None => Some(position),
        Some(index) => index,
    }
}

pub(crate) enum OutputAction<T> { Insert, Reuse, Constrain(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match previous {
        None => OutputAction::Insert,
        Some((expr, equal)) => if equal { OutputAction::Reuse } else { OutputAction::Constrain(expr) },
    },
))]
pub(crate) fn output_action<T>(previous: Option<(T, bool)>) -> OutputAction<T> {
    match previous {
        None => OutputAction::Insert,
        Some((_, true)) => OutputAction::Reuse,
        Some((expr, false)) => OutputAction::Constrain(expr),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if unify { existing } else { None }),
))]
pub(crate) fn projection_source<T>(unify: bool, existing: Option<T>) -> Option<T> {
    if unify { existing } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> index == 0 && applies,
))]
pub(crate) fn first_argument(index: usize, applies: bool) -> bool {
    index == 0 && applies
}

pub(crate) enum Scope { Missing, Ungrouped, Valid }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if missing { Scope::Missing }
        else if ungrouped { Scope::Ungrouped }
        else { Scope::Valid }),
))]
pub(crate) fn aggregate_scope(missing: bool, ungrouped: bool) -> Scope {
    if missing { Scope::Missing }
    else if ungrouped { Scope::Ungrouped }
    else { Scope::Valid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !aggregate && !grouped,
))]
pub(crate) fn needs_group(aggregate: bool, grouped: bool) -> bool {
    !aggregate && !grouped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> grouped && array,
))]
pub(crate) fn grouped_array(grouped: bool, array: bool) -> bool {
    grouped && array
}
