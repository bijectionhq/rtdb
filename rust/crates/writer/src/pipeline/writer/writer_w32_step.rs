//! When a table is crowded, and which epoch an answer is of.
//!
//! `verification/verus/w32_c08_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a table has so many level-0 files that writes to it are refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> files < limit))]
pub(super) fn is_crowded(files: u32, limit: u32) -> bool {
    files >= limit
}

/// Whether a seat has the epoch that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == asked))]
pub(super) fn has_epoch(held: u64, asked: u64) -> bool {
    held == asked
}

/// Whether the settled prefix is known to have enough bytes for a flush.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> due == Some(true)))]
pub(super) fn bytes_due(due: Option<bool>) -> bool {
    match due {
        Some(due) => due,
        None => false,
    }
}
