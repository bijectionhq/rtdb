//! Pure Verus-verified wire request validation and boundary checks
//! for `adapter-services/src/protocol/decode/cell.rs`.
//!
//! `verification/verus/w10_admr_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Structural check on the place list of a wire `Selector::Places`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SelectorPlacesCheck {
    Valid,
    TooMany,
    Duplicate,
}

/// Checks place count and uniqueness for `Selector::Places`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is TooMany <==> (count > max_places),
        out is Duplicate <==> (count <= max_places && unique_count != count),
        out is Valid <==> (count <= max_places && unique_count == count),
))]
pub fn check_selector_places(
    count: usize,
    unique_count: usize,
    max_places: usize,
) -> SelectorPlacesCheck {
    if count > max_places {
        SelectorPlacesCheck::TooMany
    } else if unique_count != count {
        SelectorPlacesCheck::Duplicate
    } else {
        SelectorPlacesCheck::Valid
    }
}

/// Whether `WriterContinuationRequest.restored_at` is absent or strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (!has_restored || restored_at > 0),
))]
pub fn writer_continuation_restored_valid(has_restored: bool, restored_at: u64) -> bool {
    !has_restored || restored_at > 0
}

/// Whether a seal-history genesis anchor position does not exceed `through_pos`.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (genesis_pos <= through_pos),
))]
pub fn seal_history_genesis_within(genesis_pos: u64, through_pos: u64) -> bool {
    genesis_pos <= through_pos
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

/// Whether a fired-deadlines request carries a narrowing purpose or row-key prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(narrowed =>
    ensures
        narrowed == (purpose_nonempty || prefix_nonempty),
))]
pub fn fired_deadline_narrowed(purpose_nonempty: bool, prefix_nonempty: bool) -> bool {
    purpose_nonempty || prefix_nonempty
}

/// Whether a wire table reference is present with nonempty schema and table name.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (has_table && schema_nonempty && name_nonempty),
))]
pub fn due_table_valid(has_table: bool, schema_nonempty: bool, name_nonempty: bool) -> bool {
    has_table && schema_nonempty && name_nonempty
}

/// Whether a confirm-scopes batch is nonempty (`count > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (count > 0),
))]
pub fn confirm_scopes_nonempty(count: usize) -> bool {
    count > 0
}

/// Whether an optional explicit attach route name is absent or nonempty.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (!has_name || name_nonempty),
))]
pub fn attach_route_name_valid(has_name: bool, name_nonempty: bool) -> bool {
    !has_name || name_nonempty
}

/// Whether `seal_terminal` rejects a nil successor id in `LifecycleMode::Order`.
#[cfg_attr(verus_keep_ghost, verus_spec(reject =>
    ensures
        reject == (successor_is_nil && is_order_mode),
))]
pub fn seal_terminal_successor_nil_order(successor_is_nil: bool, is_order_mode: bool) -> bool {
    successor_is_nil && is_order_mode
}

/// Whether a split child database is distinct from the parent and not previously listed.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (differs_from_parent && newly_inserted),
))]
pub fn split_child_distinct(differs_from_parent: bool, newly_inserted: bool) -> bool {
    differs_from_parent && newly_inserted
}

/// Whether a serving scope reference names an installed writer epoch (`> 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (writer_epoch > 0),
))]
pub fn scope_writer_epoch_valid(writer_epoch: u64) -> bool {
    writer_epoch > 0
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

/// Whether `ListForksRequest.after` carries a continuation database id.
#[cfg_attr(verus_keep_ghost, verus_spec(has_after =>
    ensures
        has_after == (after_len > 0),
))]
pub fn list_forks_has_after(after_len: usize) -> bool {
    after_len > 0
}

/// Whether a decoded `LifecycleMode` wire tag represents an explicit (non-unspecified) mode.
#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures
        admitted == (known_variant && !is_unspecified),
))]
pub fn lifecycle_mode_admitted(known_variant: bool, is_unspecified: bool) -> bool {
    known_variant && !is_unspecified
}
