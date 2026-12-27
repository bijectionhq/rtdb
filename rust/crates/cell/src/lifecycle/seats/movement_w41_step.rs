//! Where the source of a move finds the head of its database.
//!
//! `verification/verus/w41_c10_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a head that selects no move stands for the pool that asks.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stay {
    Ended,
    /// Another pool holds it.
    Elsewhere,
    Hot,
    Parked,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An ended head has no pool any more, so its end is told before its owner is asked for.
pub(super) open spec fn stay(ended: bool, held: bool, open: bool) -> Stay {
    if ended {
        Stay::Ended
    } else if !held {
        Stay::Elsewhere
    } else if open {
        Stay::Hot
    } else {
        Stay::Parked
    }
}

}

/// `held` says that the pool that asks owns the head, and `open` that a writer has a segment there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stay(ended, held, open)))]
pub(super) fn found_at(ended: bool, held: bool, open: bool) -> Stay {
    match (ended, held, open) {
        (true, _, _) => Stay::Ended,
        (false, false, _) => Stay::Elsewhere,
        (false, true, true) => Stay::Hot,
        (false, true, false) => Stay::Parked,
    }
}
