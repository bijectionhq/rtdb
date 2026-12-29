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
#[verifier::opaque]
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
    #[cfg(verus_keep_ghost)]
    proof! { assert(sum(parts@, 0) == 0) by { reveal(sum); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= parts@.len(),
            total == capped(held + sum(parts@, at as int), usize::MAX as int),
        decreases parts@.len() - at,
    ))]
    while at < parts.len() {
        let part = parts[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(sum(parts@, at + 1) == sum(parts@, at as int) + part) by { reveal(sum); } }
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

/// Charge the directory and its inverse allocation index once per occurrence, even for a shared value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0,
    ensures out as int == capped(
        128 + route + 5 * (128 + 96 * pages((length / width) as u64, length % width != 0)),
        usize::MAX as int,
    ),
))]
pub(super) fn sample_storage(length: u64, width: u64, route: usize) -> usize {
    let directory = directory_bytes(length / width, length % width != 0);
    if directory > usize::MAX as u64 { return usize::MAX; }
    let indexes = (directory as usize).saturating_mul(5);
    route.saturating_add(128).saturating_add(indexes)
}

/// Whether the values of the version `at` stand beside the manifest, which then holds only references to them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at <= value_through))]
pub(super) fn is_projected(at: u64, value_through: u64) -> bool {
    at <= value_through
}
