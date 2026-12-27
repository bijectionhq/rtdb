//! Which root a replay may start from while uploads for the same cut are pending.
//!
//! `verification/verus/w33_c02_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `winner` says whether the root published at this cut is this one, and `pending` how many uploads are pending at the cut of a
/// root that is itself pending. A published winner decides alone. Without one, a pending root needs to be the only one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    winner matches Some(same) ==> out == same,
    winner is None && pending is None ==> out,
    winner is None ==> (pending matches Some(uploads) ==> out == (uploads == 1)),
))]
pub(super) fn is_replay_base(winner: Option<bool>, pending: Option<usize>) -> bool {
    match (winner, pending) {
        (Some(same), _) => same,
        (None, Some(uploads)) => uploads == 1,
        (None, None) => true,
    }
}
