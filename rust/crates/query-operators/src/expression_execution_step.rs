//! Pure verified decision steps and state machines for `query-operators::expression_execution`.
//!
//! Covers dual-token cancellation checks, constant-evaluation error routing,
//! vectorized-vs-fallback dispatch, numeric-list operand validation, outer-row
//! frame length/reservation arithmetic, column bounds checks, and correlated
//! lookup step routing and typed sleep bounds.
//!
//! `verification/verus/w12_qtqtls_steps` mounts this file and `rust/crates/query-operators` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How `constants_have_values` handles an evaluation error on a constant expression.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ConstantErrorAction {
    ReturnFalse,
    PropagateError,
}

/// Action for appending items from a numeric list constructor operand.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NumericListItemAction {
    AppendItems,
    RejectNonList,
}

/// Routing decision for `ExpressionInputs::correlated_value`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CorrelatedLookupStep {
    Missing,
    ReadColumn(usize),
}

/// Whether either the query or owner cancellation token is cancelled.
#[cfg_attr(verus_keep_ghost, verus_spec(cancelled =>
    ensures
        cancelled <==> (query_cancelled || owner_cancelled),
))]
pub(crate) fn token_cancellation_active(query_cancelled: bool, owner_cancelled: bool) -> bool {
    query_cancelled || owner_cancelled
}

/// Typed durations arrive as exact signed nanoseconds from TimeUnit::nanos.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> nanos < 0,
    out matches Some(count) ==> count == (if nanos > u64::MAX { u64::MAX as int } else { nanos as int }),
))]
pub(crate) fn sleep_nanos(nanos: i128) -> Option<u64> {
    if nanos < 0 { None }
    else if nanos > u64::MAX as i128 { Some(u64::MAX) }
    else { Some(nanos as u64) }
}

/// Whether `constants_have_values` has any constant expressions to evaluate.
#[cfg_attr(verus_keep_ghost, verus_spec(has_work =>
    ensures
        has_work <==> (count > 0),
))]
pub(crate) fn constants_have_work(count: usize) -> bool {
    count > 0
}

/// Decides whether a constant-evaluation error indicates an absent row value or must propagate.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        is_of_a_row ==> (action is ReturnFalse),
        !is_of_a_row ==> (action is PropagateError),
))]
pub(crate) fn constant_error_action(is_of_a_row: bool) -> ConstantErrorAction {
    if is_of_a_row {
        ConstantErrorAction::ReturnFalse
    } else {
        ConstantErrorAction::PropagateError
    }
}

/// Only an unsupported predicate permits row execution. A vectorized error is final.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match attempt {
        Ok(Some(value)) => out == Some(Ok::<T, E>(value)),
        Ok(None) => out is None,
        Err(error) => out == Some(Err::<T, E>(error)),
    },
))]
pub(crate) fn vector_eval_outcome<T, E>(attempt: Result<Option<T>, E>) -> Option<Result<T, E>> {
    match attempt {
        Ok(Some(value)) => Some(Ok(value)),
        Ok(None) => None,
        Err(error) => Some(Err(error)),
    }
}

/// Decides whether a value evaluated for a numeric list constructor is an admitted list variant.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        is_list_or_fixed ==> (action is AppendItems),
        !is_list_or_fixed ==> (action is RejectNonList),
))]
pub(crate) fn numeric_list_item_action(is_list_or_fixed: bool) -> NumericListItemAction {
    if is_list_or_fixed {
        NumericListItemAction::AppendItems
    } else {
        NumericListItemAction::RejectNonList
    }
}

/// Checks whether a column index is within the batch column count.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (index < col_count),
))]
pub(crate) fn outer_column_in_bounds(index: usize, col_count: usize) -> bool {
    index < col_count
}

/// Computes `frames * 256` bytes to reserve for `OuterRows` frame metadata, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> (bytes as int == frames as int * 256),
        out is None ==> (frames as int * 256 > usize::MAX as int),
))]
pub(crate) fn outer_rows_reservation_bytes(frames: usize) -> Option<usize> {
    frames.checked_mul(256)
}

/// Computes checked `current_len + 1` when prepending an `OuterRows` frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(next) ==> (next > current_len && next as int == current_len as int + 1),
        out is None ==> (current_len == usize::MAX),
))]
pub(crate) fn outer_rows_next_len(current_len: usize) -> Option<usize> {
    current_len.checked_add(1)
}

/// Checks whether a correlated lookup `depth` lies within the `outer_len` frame stack.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (depth < outer_len),
))]
pub(crate) fn correlated_depth_in_bounds(depth: usize, outer_len: usize) -> bool {
    depth < outer_len
}

/// Routes a correlated column lookup given frame presence and resolved schema column position.
#[cfg_attr(verus_keep_ghost, verus_spec(step =>
    ensures
        (!has_frame || position is None) ==> (step is Missing),
        has_frame ==> (position matches Some(pos) ==> (step == CorrelatedLookupStep::ReadColumn(pos))),
))]
pub(crate) fn correlated_lookup_step(
    has_frame: bool,
    position: Option<usize>,
) -> CorrelatedLookupStep {
    if !has_frame {
        return CorrelatedLookupStep::Missing;
    }
    match position {
        Some(pos) => CorrelatedLookupStep::ReadColumn(pos),
        None => CorrelatedLookupStep::Missing,
    }
}

/// A timed effect completes only when both the owner and the query permit it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match completion { None => None, Some(inner) => inner },
))]
pub(crate) fn sleep_step<T>(completion: Option<Option<T>>) -> Option<T> {
    match completion {
        Some(inner) => inner,
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_unsupported_vector_evaluation_falls_back() {
    assert_eq!(vector_eval_outcome::<usize, u8>(Ok(None)), None);
    assert_eq!(vector_eval_outcome::<usize, u8>(Ok(Some(0))), Some(Ok(0)));
    assert_eq!(vector_eval_outcome::<usize, u8>(Err(7)), Some(Err(7)));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn either_cancellation_aborts_a_timed_effect() {
    assert_eq!(sleep_step::<u8>(None), None);
    assert_eq!(sleep_step::<u8>(Some(None)), None);
    assert_eq!(sleep_step(Some(Some(5))), Some(5));
}
