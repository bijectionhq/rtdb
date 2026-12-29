//! Pure Verus-verified ledger-preload and fork-basis decisions for `writer/src/pipeline/seat.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a clean cold wake may preload its own erase ledgers in parallel (depth 0, no declared loss).
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (depth == 0 && !has_lost),
))]
pub fn preload_own_ledgers_eligible(depth: u32, has_lost: bool) -> bool {
    depth == 0 && !has_lost
}

/// Whether the decoded parent root image matches the fork child's inherited publication coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (through == fork_at && frontier == fork_frontier && same_root),
))]
pub fn fork_inherited_root_matches(
    through: u64,
    fork_at: u64,
    frontier: u64,
    fork_frontier: u64,
    same_root: bool,
) -> bool {
    through == fork_at && frontier == fork_frontier && same_root
}

/// Whether a fork birth's staged filter opening is consistent (present whenever a staged filter exists).
#[cfg_attr(verus_keep_ghost, verus_spec(consistent =>
    ensures
        consistent == (has_opening || !has_staged),
))]
pub fn birth_filter_consistent(has_opening: bool, has_staged: bool) -> bool {
    has_opening || !has_staged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(root >= end || !retained_only),
))]
pub(super) fn missing_closing_root(root: u64, end: u64, retained_only: bool) -> bool {
    root < end && retained_only
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> end == applied,
))]
pub(super) fn terminal_complete(applied: u64, end: u64) -> bool {
    applied == end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> root == through,
))]
pub(super) fn at_opening_root(through: u64, root: u64) -> bool {
    through == root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    through < u64::MAX ==> out == through + 1,
    through == u64::MAX ==> out == through,
))]
pub(super) fn birth_position(through: u64) -> u64 {
    through.saturating_add(1)
}
