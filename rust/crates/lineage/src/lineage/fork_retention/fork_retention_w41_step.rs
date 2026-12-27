//! How the retention floor of a parent moves, and which floor a new branch takes over.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/lineage` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The floor after a fence at `asked`.
pub(super) open spec fn floor_after(held: u64, asked: u64) -> u64 { if asked > held { asked } else { held } }

}

/// The floor that a fence at `asked` writes, and `None` where the one `held` already covers it. A floor never falls.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> asked <= held,
        out matches Some(floor) ==> floor == asked && floor == floor_after(held, asked),
))]
pub(super) fn raised(held: u64, asked: u64) -> Option<u64> {
    if asked > held { Some(asked) } else { None }
}

/// The floor that a child must have before its parent names it. A parent at zero is not fenced and hands on none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> floor == 0,
        out matches Some(taken) ==> taken == floor,
))]
pub(super) fn handed_on(floor: u64) -> Option<u64> {
    if floor != 0 { Some(floor) } else { None }
}
