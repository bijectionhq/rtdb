//! Pure verified decision steps for `workspace.rs`.
//!
//! Covers hierarchical account admission/release short-circuits, speculative hold
//! adjustment (`Hold::set`), overflow-checked byte arithmetic, hold absorption,
//! and over-limit checks.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Action taken by `Hold::set` to adjust a speculative byte lease to `actual`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HoldSetAction {
    Shrink(u64),
    Grow(u64),
}

/// Checks whether a hierarchical admit/release walk is a no-op at the current node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes == 0u64 || at_stop),
))]
pub fn hierarchy_walk_noop(bytes: u64, at_stop: bool) -> bool {
    bytes == 0 || at_stop
}

/// Decides whether `Hold::set` shrinks or grows the lease and returns the exact unsigned delta.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        actual <= held ==> out == HoldSetAction::Shrink((held - actual) as u64),
        actual > held ==> out == HoldSetAction::Grow((actual - held) as u64),
))]
pub fn hold_set_action(actual: u64, held: u64) -> HoldSetAction {
    if actual <= held {
        HoldSetAction::Shrink(held - actual)
    } else {
        HoldSetAction::Grow(actual - held)
    }
}

/// Overflow-checked addition of two byte counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (a as int + b as int <= u64::MAX as int) ==> out == Some((a + b) as u64),
        (a as int + b as int > u64::MAX as int) ==> out is None,
))]
pub fn checked_add_u64(a: u64, b: u64) -> Option<u64> {
    if a <= u64::MAX - b {
        Some(a + b)
    } else {
        None
    }
}

/// Overflow-checked multiplication of a byte count by a factor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(v) ==> (v as int == a as int * b as int),
        out is None ==> (a as int * b as int > u64::MAX as int),
))]
pub fn checked_mul_u64(a: u64, b: u64) -> Option<u64> {
    match a.checked_mul(b) {
        Some(v) => Some(v),
        None => None,
    }
}

/// Checks whether a hold merge from `other` into `self` succeeds and returns the combined bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !same_account ==> out is None,
        (same_account && current as int + incoming as int <= u64::MAX as int)
            ==> out == Some((current + incoming) as u64),
        (same_account && current as int + incoming as int > u64::MAX as int)
            ==> out is None,
))]
pub fn try_absorb_checked(same_account: bool, current: u64, incoming: u64) -> Option<u64> {
    if !same_account {
        None
    } else {
        checked_add_u64(current, incoming)
    }
}

/// Checks whether an account or ancestor is currently over its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> excess > 0u64,
))]
pub fn is_over_limit(excess: u64) -> bool {
    excess > 0
}

/// Checks whether a release of `released` bytes should propagate upward to a parent node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (released > 0u64 && has_parent),
))]
pub fn should_propagate_release(released: u64, has_parent: bool) -> bool {
    released > 0 && has_parent
}

/// Checks whether dropping a `Hold` must release a nonzero byte count back to its account.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0u64,
))]
pub fn should_drop_release(bytes: u64) -> bool {
    bytes > 0
}
