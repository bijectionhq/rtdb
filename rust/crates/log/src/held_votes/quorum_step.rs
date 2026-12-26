//! Which of two sets of votes for the same segment stays.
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
