//! Who may enter a gate, how many it holds after one leaves, and when it has drained.
//!
//! `verification/verus/w37_c10_steps` mounts this file and `rust/crates/flight-sql` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn entry(closed: bool, inside: u64) -> Option<u64> {
    if !closed && inside < u64::MAX { Some((inside + 1) as u64) } else { None }
}

pub(super) open spec fn empty_for_good(closed: bool, inside: u64) -> bool {
    closed && inside == 0
}

}

/// How many are inside after one more, or `None` where the gate refuses it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == entry(closed, inside),
))]
pub(super) fn entered(closed: bool, inside: u64) -> Option<u64> {
    if closed || inside == u64::MAX { None } else { Some(inside + 1) }
}

/// How many are inside after one of them has left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires inside > 0,
    ensures out == inside - 1,
))]
pub(super) fn after_leaving(inside: u64) -> u64 {
    inside - 1
}

/// Whether the gate is closed and nobody is inside.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> empty_for_good(closed, inside),
))]
pub(super) fn is_drained(closed: bool, inside: u64) -> bool {
    closed && inside == 0
}
