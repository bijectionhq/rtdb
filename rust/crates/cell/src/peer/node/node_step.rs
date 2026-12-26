//! How old a probe of the keepers is, and to whom a node offers its adapter.
//!
//! `verification/verus/w18_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whole milliseconds, where a part of one counts as one.
pub(super) open spec fn millis_up(nanos: u128) -> int {
    nanos as int / 1_000_000 + if nanos as int % 1_000_000 == 0 { 0int } else { 1int }
}

}

/// An age in milliseconds, rounded up, so that no probe looks younger than it is. One too long for the number stays at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if millis_up(nanos) <= u64::MAX { millis_up(nanos) } else { u64::MAX as int },
))]
pub(super) fn age_millis(nanos: u128) -> u64 {
    let whole = nanos / 1_000_000;
    let millis = if nanos % 1_000_000 == 0 { whole } else { whole + 1 };
    if millis <= u64::MAX as u128 { millis as u64 } else { u64::MAX }
}

/// The adapter that a sender may use: what the node serves, where the sender stands as a node of the pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures stands ==> out == served, !stands ==> out is None,
))]
pub(super) fn offered<T>(stands: bool, served: Option<T>) -> Option<T> {
    if stands { served } else { None }
}
