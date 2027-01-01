//! Pure Verus-verified wire request validation and boundary checks
//! for `adapter-services/src/protocol/decode/cell.rs`.
//!
//! `verification/verus/w10_admr_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `WriterContinuationRequest.restored_at` is absent or strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (!has_restored || restored_at > 0),
))]
pub fn writer_continuation_restored_valid(has_restored: bool, restored_at: u64) -> bool {
    !has_restored || restored_at > 0
}

/// Whether the position that a seal history goes on from does not exceed the cut it is asked through.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (after <= through),
))]
pub fn seal_history_within(after: u64, through: u64) -> bool {
    after <= through
}

/// Whether `RestoreChainRequest.from_marker` is absent or nonzero.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (!has_marker || marker > 0),
))]
pub fn restore_chain_marker_valid(has_marker: bool, marker: u64) -> bool {
    !has_marker || marker > 0
}

/// Whether the number of databases followed by id stays within `max_followed`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (count <= max_followed),
))]
pub fn pool_watch_follow_within(count: usize, max_followed: usize) -> bool {
    count <= max_followed
}

/// Whether a confirm-scopes batch is nonempty (`count > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (count > 0),
))]
pub fn confirm_scopes_nonempty(count: usize) -> bool {
    count > 0
}

/// Clamps a route-changes wait duration in milliseconds to `max_wait_millis`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= max_wait_millis,
        out <= wait_millis as u64,
        out == wait_millis as u64 || out == max_wait_millis,
))]
pub fn route_wait_clamped(wait_millis: u32, max_wait_millis: u64) -> u64 {
    let w = wait_millis as u64;
    if w <= max_wait_millis { w } else { max_wait_millis }
}

/// Whether a decoded `LifecycleMode` wire tag represents an explicit (non-unspecified) mode.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (known_variant && !is_unspecified),
))]
pub fn lifecycle_mode_admitted(known_variant: bool, is_unspecified: bool) -> bool {
    known_variant && !is_unspecified
}

/// Each watched database must have its own head evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if fresh { Some(cursor) } else { None },
))]
pub(super) fn fresh_cursor<T>(fresh: bool, cursor: T) -> Option<T> {
    if fresh { Some(cursor) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_duplicate_cursor_never_replaces_the_first() {
    assert_eq!(fresh_cursor(false, 8), None);
    assert_eq!(fresh_cursor(true, 7), Some(7));
}
