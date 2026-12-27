//! When an installed session owes a rotation, and when a probed collection is worth its WAL entry.
//!
//! `verification/verus/w29_c11_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn due(since: u64, limit: u64, erase_owed: bool) -> bool {
    since >= limit || erase_owed
}

pub(crate) open spec fn moves(raised: u64, floor: u64, frees_keys: bool) -> bool {
    raised > floor || frees_keys
}
}

/// A physical erase obligation is owed at any length of the WAL.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == due(since, limit, erase_owed),
))]
pub(super) fn rotation_due(since: u64, limit: u64, erase_owed: bool) -> bool {
    since >= limit || erase_owed
}

/// A released cursor can free keys at an unchanged floor. A probe that does neither must leave no entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == moves(raised, floor, frees_keys),
))]
pub(super) fn retention_moves(raised: u64, floor: u64, frees_keys: bool) -> bool {
    raised > floor || frees_keys
}
