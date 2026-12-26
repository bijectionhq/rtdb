//! When a place block may grow to the next width, and what that width is.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A block sixteen times as wide still begins at `start` and ends by `end`.
pub open spec fn may_widen(start: u64, end: u64, places: u64, suffix_bits: u32) -> bool {
    suffix_bits < 32 && start as int % (places * 16) == 0 && places * 16 <= end - start
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end, 1 <= places <= 0x1_0000_0000,
    ensures out == may_widen(start, end, places, suffix_bits),
))]
pub(super) fn widens(start: u64, end: u64, places: u64, suffix_bits: u32) -> bool {
    suffix_bits < 32 && start % (places * 16) == 0 && places * 16 <= end - start
}

/// The places and the suffix bits of the next width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires places <= 0x1_0000_0000, suffix_bits <= 28,
    ensures out.0 == places * 16, out.1 == suffix_bits + 4,
))]
pub(super) fn widened(places: u64, suffix_bits: u32) -> (u64, u32) {
    (places * 16, suffix_bits + 4)
}
