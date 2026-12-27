//! The sums of the resident series budget. A sum past the range of the machine stays at its end, so it exceeds every limit below.
//!
//! `verification/verus/w39_c07_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn capped(sum: int, most: int) -> int {
    if sum > most { most } else { sum }
}

/// The first `count` parts together.
pub open spec fn sum(parts: Seq<usize>, count: int) -> int
    decreases count,
{
    if count <= 0 { 0 } else { sum(parts, count - 1) + parts[count - 1] }
}

/// Every page of a value, the last one as well if it is not full.
pub open spec fn pages(full: u64, rest: bool) -> int {
    if rest { full + 1 } else { full as int }
}

}

/// `held` with every part, as if each were added in turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(held + sum(parts@, parts@.len() as int), usize::MAX as int)))]
pub(super) fn total(held: usize, parts: &[usize]) -> usize {
    let mut total = held;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= parts@.len(),
            total == capped(held + sum(parts@, at as int), usize::MAX as int),
        decreases parts@.len() - at,
    ))]
    while at < parts.len() {
        let part = parts[at];
        total = if part <= usize::MAX - total { total + part } else { usize::MAX };
        at += 1;
    }
    total
}

/// What the directory of a value holds: 128 bytes, and 96 for each of its pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(128 + 96 * pages(full, rest), u64::MAX as int)))]
pub(super) fn directory_bytes(full: u64, rest: bool) -> u64 {
    let most = (u64::MAX - 128) / 96;
    if full > most || (rest && full == most) {
        return u64::MAX;
    }
    let count = if rest { full + 1 } else { full };
    128 + 96 * count
}

/// Whether the values of the version `at` stand beside the manifest, which then holds only references to them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at <= value_through))]
pub(super) fn is_projected(at: u64, value_through: u64) -> bool {
    at <= value_through
}
