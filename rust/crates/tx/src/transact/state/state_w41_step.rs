//! Which restore a version stands on, and whether a record keeps the time that it was granted.
//!
//! `verification/verus/w41_c10_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The restore marked at `marker` lies in the history of `version`. The marker is the first version that stands on it.
pub(super) open spec fn under(marker: u64, version: u64) -> bool { marker <= version }

}

/// Whether `version` was written over the restore marked at `marker`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> under(marker, version)))]
pub(super) fn stands_on(marker: u64, version: u64) -> bool {
    marker <= version
}

/// Whether the receipt of a decision tells the time that its grant assigned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told == granted))]
pub(super) fn keeps_grant(told: i64, granted: i64) -> bool {
    told == granted
}
