//! Pure decisions of a columnar call whose policy looks at its arguments before the kernel does.
//!
//! The rules that the evaluation by rows takes as well are in `run_step`.
//!
//! `verification/verus/w28_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn in_order<T>(left_first: bool, left: T, right: T) -> (T, T) {
    if left_first { (left, right) } else { (right, left) }
}

pub open spec fn sign_at(present: bool, sign: i32) -> i32 {
    if present { sign } else { 0 }
}

}

/// Whether the operand of an ordering that is written as NULL is the left one. `None` if neither is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> !left_null && !right_null,
        out == Some(true) <==> left_null,
))]
pub(super) fn null_on_left(left_null: bool, right_null: bool) -> Option<bool> {
    if left_null {
        Some(true)
    } else if right_null {
        Some(false)
    } else {
        None
    }
}

/// How a row orders against NULL: by `sign` if it holds a value, and equal if it is NULL too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sign_at(present, sign)))]
pub(super) fn ordering_at(present: bool, sign: i32) -> i32 {
    if present { sign } else { 0 }
}

/// How many leading arguments a call that is NULL as written still evaluates. `None` if its kernel decides.
///
/// `before_null` is what the rule of the literal NULLs says, and it goes first. A call that is always NULL, or one that
/// any NULL makes NULL, evaluates all of its `count` arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        before_null is Some ==> out == before_null,
        before_null is None && (always_null || (selects_all && any_null)) ==> out == Some(count),
        before_null is None && !always_null && !(selects_all && any_null) ==> out is None,
))]
pub(super) fn evaluated_for_null(
    before_null: Option<usize>, always_null: bool, selects_all: bool, any_null: bool, count: usize,
) -> Option<usize> {
    match before_null {
        Some(end) => Some(end),
        None if always_null || (selects_all && any_null) => Some(count),
        None => None,
    }
}

/// Two arguments in the order of their evaluation. The same call puts their values back in the order of the arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_order(left_first, left, right)))]
pub(super) fn evaluation_order<T>(left_first: bool, left: T, right: T) -> (T, T) {
    if left_first { (left, right) } else { (right, left) }
}
