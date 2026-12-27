//! When the certified writers are forgotten, and under which length a part of a question is hashed.
//!
//! `verification/verus/w37_c10_steps` mounts this file and `rust/crates/identity` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// How many verdicts are held after one more. All are forgotten first where the room is used up.
pub(super) open spec fn held_after(held: int, limit: int) -> int {
    if held >= limit { 1 } else { held + 1 }
}

}

/// Whether the verdicts make room before another one is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out ==> held_after(held as int, limit as int) == 1,
        !out ==> held < limit && held_after(held as int, limit as int) == held + 1,
))]
pub(super) fn forgets(held: usize, limit: usize) -> bool {
    held >= limit
}

/// The length under which a part is hashed. It is that of the part on every machine.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == length as int,
))]
pub(super) fn part_length(length: usize) -> u64 {
    length as u64
}
