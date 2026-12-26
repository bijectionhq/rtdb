//! Pure Verus-verified conditional write, byte-range, listing bound, staged upload,
//! fork transfer, and retention-hold state transitions for `blob/src/memory.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/blob` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure outcome of `MemoryBlobStore::delete_tagged`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DeleteAction {
    Missing,
    Delete,
    Conflict,
}

/// Pure transition of `MemoryBlobStore::complete` for a staged upload.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CompleteAction {
    Missing,
    Aborted,
    AlreadyCompleted,
    Occupied,
    Create,
}

/// Pure transition of `MemoryBlobStore::abort` for a staged upload.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AbortAction {
    Revoke,
    CheckCompleted,
    AlreadyEnded,
}

/// Pure transition of `MemoryBlobStore::transfer_fork`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkTransferAction {
    Closed,
    Occupied,
    Create,
}

/// Pure transition of `MemoryBlobStore::cancel_fork`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkCancelAction {
    RemoveAndFence,
    InvalidKey,
    AlreadyGone,
}

/// Whether an exclusive byte range `start..end` lies within an object of length `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (start <= end && end <= len),
))]
pub fn read_range_valid(start: u64, end: u64, len: u64) -> bool {
    start <= end && end <= len
}

/// Whether `create` may insert a new object (admitted only when no object occupies the key).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == !occupied,
))]
pub fn create_admitted(occupied: bool) -> bool {
    !occupied
}

/// Whether `replace` succeeds (target key exists and its current tag equals the expected tag).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (exists && tag_matches),
))]
pub fn replace_tag_matches(exists: bool, tag_matches: bool) -> bool {
    exists && tag_matches
}

/// Classifies `delete_tagged` into `Missing`, `Delete`, or `Conflict`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is Missing <==> !exists,
        action is Delete <==> (exists && tag_matches),
        action is Conflict <==> (exists && !tag_matches),
))]
pub fn delete_tagged_action(exists: bool, tag_matches: bool) -> DeleteAction {
    if !exists {
        DeleteAction::Missing
    } else if tag_matches {
        DeleteAction::Delete
    } else {
        DeleteAction::Conflict
    }
}

/// Whether an active retention hold blocks `erase` at clock time `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(held =>
    ensures
        held == (has_entry && has_hold && hold_until > now),
))]
pub fn hold_blocks_erase(has_entry: bool, has_hold: bool, hold_until: i64, now: i64) -> bool {
    has_entry && has_hold && hold_until > now
}

/// Decides the transition for `MemoryBlobStore::complete`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is Missing <==> !exists,
        action is Aborted <==> (exists && aborted),
        action is AlreadyCompleted <==> (exists && !aborted && completed),
        action is Occupied <==> (exists && !aborted && !completed && occupied),
        action is Create <==> (exists && !aborted && !completed && !occupied),
))]
pub fn staged_complete_action(
    exists: bool,
    aborted: bool,
    completed: bool,
    occupied: bool,
) -> CompleteAction {
    if !exists {
        CompleteAction::Missing
    } else if aborted {
        CompleteAction::Aborted
    } else if completed {
        CompleteAction::AlreadyCompleted
    } else if occupied {
        CompleteAction::Occupied
    } else {
        CompleteAction::Create
    }
}

/// Decides the transition for `MemoryBlobStore::abort`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is Revoke <==> (exists && !aborted && !completed),
        action is CheckCompleted <==> (exists && completed),
        action is AlreadyEnded <==> ((!exists) || (aborted && !completed)),
))]
pub fn staged_abort_action(exists: bool, aborted: bool, completed: bool) -> AbortAction {
    if exists && !aborted && !completed {
        AbortAction::Revoke
    } else if exists && completed {
        AbortAction::CheckCompleted
    } else {
        AbortAction::AlreadyEnded
    }
}

/// Whether an observed object matches a completed staged upload's creator and payload bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (exists && completed && creator_matches && bytes_match),
))]
pub fn staged_completed_matches(
    exists: bool,
    completed: bool,
    creator_matches: bool,
    bytes_match: bool,
) -> bool {
    exists && completed && creator_matches && bytes_match
}

/// Decides the transition for `MemoryBlobStore::transfer_fork`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is Closed <==> !allocation_matches,
        action is Occupied <==> (allocation_matches && key_occupied),
        action is Create <==> (allocation_matches && !key_occupied),
))]
pub fn fork_transfer_action(allocation_matches: bool, key_occupied: bool) -> ForkTransferAction {
    if !allocation_matches {
        ForkTransferAction::Closed
    } else if key_occupied {
        ForkTransferAction::Occupied
    } else {
        ForkTransferAction::Create
    }
}

/// Decides the transition for `MemoryBlobStore::cancel_fork`.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is AlreadyGone <==> !has_allocation,
        action is RemoveAndFence <==> (has_allocation && token_matches),
        action is InvalidKey <==> (has_allocation && !token_matches),
))]
pub fn fork_cancel_action(has_allocation: bool, token_matches: bool) -> ForkCancelAction {
    if !has_allocation {
        ForkCancelAction::AlreadyGone
    } else if token_matches {
        ForkCancelAction::RemoveAndFence
    } else {
        ForkCancelAction::InvalidKey
    }
}

/// Whether an observed object matches a completed fork transfer's creator and expected digest/length.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (creator_matches && expected_ok),
))]
pub fn fork_completed_matches(creator_matches: bool, expected_ok: bool) -> bool {
    creator_matches && expected_ok
}

/// Whether `list_children` has hit its page limit and must emit `ChildTail::More`.
#[cfg_attr(verus_keep_ghost, verus_spec(full =>
    ensures
        full == (index == limit),
))]
pub fn child_page_reached_limit(index: usize, limit: usize) -> bool {
    index == limit
}

/// Whether `State::listing` should use `Bound::Excluded(after)` as its range lower bound.
#[cfg_attr(verus_keep_ghost, verus_spec(use_after =>
    ensures
        use_after == (has_after && (!has_dir || after_ge_dir)),
))]
pub fn listing_use_after_bound(has_after: bool, has_dir: bool, after_ge_dir: bool) -> bool {
    has_after && (!has_dir || after_ge_dir)
}

/// Whether `State::listing` should include the exact `prefix` key ahead of its descendants.
#[cfg_attr(verus_keep_ghost, verus_spec(include =>
    ensures
        include == (include_exact && (!has_after || prefix_gt_after)),
))]
pub fn listing_exact_admitted(
    include_exact: bool,
    has_after: bool,
    prefix_gt_after: bool,
) -> bool {
    include_exact && (!has_after || prefix_gt_after)
}

/// Whether `place_hold` targets the exact physical version currently stored at the key.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == same_version,
))]
pub fn hold_version_matches(same_version: bool) -> bool {
    same_version
}
