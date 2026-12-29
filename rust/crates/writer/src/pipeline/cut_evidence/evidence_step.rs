//! Which cuts a reader may ask evidence of, and whose log is trimmed,
//! for `writer/src/pipeline/cut_evidence.rs`.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a requested version lies strictly below the database's own birth version (inherited history).
#[cfg_attr(verus_keep_ghost, verus_spec(inherited =>
    ensures
        inherited == (version < birth_version),
))]
pub fn born_above_version(version: u64, birth_version: u64) -> bool {
    version < birth_version
}

/// Whether the record at `at` is within the applied `head` prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(within =>
    ensures
        within == (at <= head),
))]
pub fn within_head(at: u64, head: u64) -> bool {
    at <= head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (cursor == database),
))]
pub(super) fn trim_owner(cursor: u128, database: u128) -> bool {
    cursor == database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!has_birth && replaced),
))]
pub(super) fn unknown_predecessor(has_birth: bool, replaced: bool) -> bool {
    !has_birth && replaced
}

/// Whether a version lies where the history was collected.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version < floor)))]
pub(super) fn below_floor(version: u64, floor: u64) -> bool {
    version < floor
}
