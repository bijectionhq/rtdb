//! Pure Verus-verified seat-open, cold-put, ledger-preload, fork-basis, parked-drop, and reseal
//! decisions for `writer/src/pipeline/seat.rs`.
//!
//! `verification/verus/w10_wte_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `SeatLifecycle::look` must catch up its installed prefix to `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (prefix_head < through),
))]
pub fn look_needs_catch_up(prefix_head: u64, through: u64) -> bool {
    prefix_head < through
}

/// Whether opening a writer requires persisting the cold checkpoint root object if missing.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (is_root && is_checkpoint_basis),
))]
pub fn open_writer_needs_cold_put(is_root: bool, is_checkpoint_basis: bool) -> bool {
    is_root && is_checkpoint_basis
}

/// Whether a clean cold wake may preload its own erase ledgers in parallel (depth 0, no declared loss).
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (depth == 0 && !has_lost),
))]
pub fn preload_own_ledgers_eligible(depth: u32, has_lost: bool) -> bool {
    depth == 0 && !has_lost
}

/// Whether an undropped parked segment is still current and may be dropped immediately on wake.
#[cfg_attr(verus_keep_ghost, verus_spec(current =>
    ensures
        current == (!walked_unretired && !older_outstanding && seal_selected && has_archive),
))]
pub fn parked_drop_is_current(
    walked_unretired: bool,
    older_outstanding: bool,
    seal_selected: bool,
    has_archive: bool,
) -> bool {
    !walked_unretired && !older_outstanding && seal_selected && has_archive
}

/// Whether a fork child's `RootBasis::Fork` parent database and cap LSN agree with its `ForkRoot`.
#[cfg_attr(verus_keep_ghost, verus_spec(matches =>
    ensures
        matches == (parent_matches && cap == parent_through),
))]
pub fn fork_basis_matches(parent_matches: bool, cap: u64, parent_through: u64) -> bool {
    parent_matches && cap == parent_through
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

/// Whether the seat requires a reseal (either quarantined locally or flagged by its seated writer).
#[cfg_attr(verus_keep_ghost, verus_spec(needs =>
    ensures
        needs == (quarantined || seat_needs_reseal),
))]
pub fn needs_reseal_flags(quarantined: bool, seat_needs_reseal: bool) -> bool {
    quarantined || seat_needs_reseal
}

/// Whether a fork birth's staged filter opening is consistent (present whenever a staged filter exists).
#[cfg_attr(verus_keep_ghost, verus_spec(consistent =>
    ensures
        consistent == (has_opening || !has_staged),
))]
pub fn birth_filter_consistent(has_opening: bool, has_staged: bool) -> bool {
    has_opening || !has_staged
}

/// Whether an unwritten empty birth must write its birth root object before appending genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (is_empty_cold && unwritten),
))]
pub fn empty_birth_needs_put(is_empty_cold: bool, unwritten: bool) -> bool {
    is_empty_cold && unwritten
}

/// Whether the non-clean-cold path must execute the deferred cold root object put.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (!clean_cold && needs_cold_put),
))]
pub fn fallback_cold_put_needed(clean_cold: bool, needs_cold_put: bool) -> bool {
    !clean_cold && needs_cold_put
}
