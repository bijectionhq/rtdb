//! Enrollment, layout and sorted interest decisions for a reaction batch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_advance(registered: bool) -> bool { !registered }

pub open spec fn can_edit_lanes(registered: bool, again: bool) -> bool {
    can_advance(registered) && !again
}

pub open spec fn current(generation: u64, enrolled: u64) -> bool {
    enrolled <= generation && generation > 0
}

pub open spec fn moves(same_count: bool, expected: u64, at: u64) -> bool {
    !same_count && expected < at
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_advance(registered),
))]
pub(crate) fn advance_allowed(registered: bool) -> bool {
    !registered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_edit_lanes(registered, again),
))]
pub(crate) fn lanes_allowed(registered: bool, again: bool) -> bool {
    advance_allowed(registered) && !again
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == current(generation, enrolled),
))]
pub(crate) fn generation_valid(generation: u64, enrolled: u64) -> bool {
    generation != 0 && enrolled <= generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (keyed && current(generation, enrolled)),
))]
pub(crate) fn layout_allowed(keyed: bool, generation: u64, enrolled: u64) -> bool {
    keyed && generation_valid(generation, enrolled)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (expected < at),
))]
pub(crate) fn later_generation(expected: u64, at: u64) -> bool {
    at > expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == moves(same_count, expected, at),
))]
pub(crate) fn layout_moves(same_count: bool, expected: u64, at: u64) -> bool {
    !same_count && later_generation(expected, at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (hash < start),
))]
pub(crate) fn below_start(hash: u32, start: u32) -> bool {
    hash < start
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires next <= hashes@.len(),
    ensures next <= out <= hashes@.len(),
        forall|i: int| next <= i < out ==> #[trigger] hashes@[i] < start,
        out < hashes@.len() ==> start <= hashes@[out as int],
))]
pub(crate) fn lower_bound(hashes: &[u32], next: usize, start: u32) -> usize {
    let mut at = next;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= at <= hashes@.len(),
            forall|i: int| next <= i < at ==> #[trigger] hashes@[i] < start,
        decreases hashes@.len() - at,
    ))]
    while at < hashes.len() && below_start(hashes[at], start) {
        at += 1;
    }
    at
}
