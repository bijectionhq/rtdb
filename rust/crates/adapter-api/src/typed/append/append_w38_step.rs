//! The erases of an append: what they come to together, and whether the piece that they share takes them.
//!
//! `verification/verus/w38_c03_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A sum that stops at the greatest number of the machine.
pub open spec fn capped(sum: int) -> int {
    if sum > usize::MAX { usize::MAX as int } else { sum }
}

/// The number and the bytes of the erases, with one more.
pub open spec fn drawn(held: (usize, usize), bytes: usize) -> (int, int) {
    (capped(held.0 + 1), capped(held.1 + bytes))
}

}

/// Counts one more erase of `bytes`. Neither sum wraps, so erases past the range still exceed every limit below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out.0 as int, out.1 as int) == drawn(held, bytes)))]
pub(super) fn with_erase(held: (usize, usize), bytes: usize) -> (usize, usize) {
    let count = if held.0 < usize::MAX { held.0 + 1 } else { usize::MAX };
    let total = if bytes <= usize::MAX - held.1 { held.1 + bytes } else { usize::MAX };
    (count, total)
}

/// Whether the one piece takes all the erases: their `records` fit it, and so do their bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> records && bytes <= limit))]
pub(super) fn piece_fits(records: bool, bytes: usize, limit: usize) -> bool {
    records && bytes <= limit
}
