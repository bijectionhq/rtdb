//! By what a replayed page of a spatial read goes on after its cursor.
//!
//! `verification/verus/w40_c04_steps` mounts this file and `rust/crates/typed-engine` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Only a table with valid time, read at no one instant, shows several versions of a row.
pub(super) open spec fn shows_versions(valid_time: bool, at_instant: bool) -> bool { valid_time && !at_instant }
}

/// Whether a replayed page goes on after a version and not after a row. `at_instant` says that the read names one valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> shows_versions(valid_time, at_instant)))]
pub(super) fn resumes_at_version(valid_time: bool, at_instant: bool) -> bool {
    valid_time && !at_instant
}
