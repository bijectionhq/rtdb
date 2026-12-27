//! Which router serves the index of a table, and which stored version an erase names.
//!
//! `verification/verus/w41_c05_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only a private locality with no corrected checkpoint loses its epoch history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (covered || shared),
))]
pub(super) fn clear_local(covered: bool, shared: bool) -> bool {
    !covered && !shared
}

/// Whether a committed router was built for this table as it is now, and not for a dropped one of the same name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_table && routed == current))]
pub(super) fn serves(same_table: bool, routed: u64, current: u64) -> bool {
    same_table && routed == current
}

/// Whether an erase names the stored version. Versions of one instant differ in their ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> marked == stored))]
pub(super) fn is_named(marked: (i64, u64), stored: (i64, u64)) -> bool {
    marked.0 == stored.0 && marked.1 == stored.1
}
