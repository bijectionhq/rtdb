//! How long the upkeep of an embedded database waits before it tries again.
//!
//! `verification/verus/w39_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn twice(pause: u64, last: u64) -> int {
    if 2 * pause < last { 2 * pause } else { last as int }
}

}

/// The pause after one that did not help. It doubles up to the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == twice(pause, last),
        out <= last,
))]
pub(super) fn doubled(pause: u64, last: u64) -> u64 {
    if pause <= last / 2 { pause * 2 } else { last }
}

/// The pause before the next try. None where nothing is left to do, so that only a wake starts the work again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> failed,
        failed && held is None ==> out == Some(first),
        failed && held is Some ==> out->Some_0 == twice(held->Some_0, last),
))]
pub(super) fn next_pause(failed: bool, held: Option<u64>, first: u64, last: u64) -> Option<u64> {
    if !failed { return None; }
    match held {
        Some(pause) => Some(doubled(pause, last)),
        None => Some(first),
    }
}
