//! Count-row framing, group sentinels and continuity of a counting epoch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn live(dropped: bool, named: bool) -> bool { !dropped && named }

pub open spec fn continues(dropped: bool, before: u64, after: u64, rule: Option<bool>) -> bool {
    before == after && live(dropped, rule == Some(true))
}

pub open spec fn epoch(carried: Option<u64>, basis: u64) -> u64 {
    match carried { Some(start) => start, None => basis }
}
}

#[allow(clippy::indexing_slicing, reason = "The loop guard proves the byte index is in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (forall|i: int| 0 <= i < bytes@.len() ==> #[trigger] bytes@[i] == 0u8),
))]
pub(crate) fn unplaced(bytes: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] bytes@[i] == 0u8,
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        if bytes[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[at as int] != 0u8); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count <= limit),
))]
pub(crate) fn steps_fit(count: usize, limit: usize) -> bool {
    count <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 16 * count <= usize::MAX,
    ensures out == 16 * count,
))]
pub(crate) fn step_bytes(count: usize) -> usize {
    count * 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes == 0 && words == 0),
))]
pub(crate) fn complete_pairs(bytes: usize, words: usize) -> bool {
    bytes == 0 && words == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> live(dropped, named),
))]
pub(crate) fn counts_rule(dropped: bool, named: bool) -> bool {
    !dropped && named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == epoch(carried, basis),
))]
pub(crate) fn epoch_start(carried: Option<u64>, basis: u64) -> u64 {
    match carried {
        Some(start) => start,
        None => basis,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before == after),
))]
pub(crate) fn same_generation(before: u64, after: u64) -> bool {
    before == after
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> continues(dropped, before, after, rule),
))]
pub(crate) fn keeps_epoch(dropped: bool, before: u64, after: u64, rule: Option<bool>) -> bool {
    let unchanged = match rule { Some(equal) => equal, None => false };
    same_generation(before, after) && counts_rule(dropped, unchanged)
}
