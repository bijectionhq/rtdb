//! Which vote sets fit the ledger and which of two sets for the same segment stays.
//!
//! `verification/verus/kept_votes` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a set that ends at `next` adds to the kept one, which also holds every batch before its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (kept matches Some(kept) ==> kept < next)))]
pub(super) fn reaches_past(kept: Option<u64>, next: u64) -> bool {
    match kept {
        Some(kept) => kept < next,
        None => true,
    }
}

/// A full ledger is complete only at the end of the bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> count < limit && remaining > 0,
        out == Some(false) <==> count <= limit && remaining == 0,
        out is None <==> count > limit || (count == limit && remaining > 0),
))]
pub(super) fn next_set(count: usize, limit: usize, remaining: usize) -> Option<bool> {
    if count > limit { return None; }
    if remaining == 0 { return Some(false); }
    if count == limit { return None; }
    Some(true)
}

/// The byte budget and the ledger's wire length must both fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (bytes <= budget && bytes <= u32::MAX),
        out ==> (bytes as u32) as int == bytes as int,
))]
pub(super) fn storable(bytes: usize, budget: usize) -> bool {
    bytes <= budget && bytes <= u32::MAX as usize
}
