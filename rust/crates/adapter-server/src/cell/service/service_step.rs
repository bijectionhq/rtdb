//! Pure Verus-verified dispatch, request validation, rotation, and watch-session decisions
//! for `adapter-server/src/cell/service.rs`.
//!
//! `verification/verus/w12_ta_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Overhead bytes added to every watch-session reply reservation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WATCH_REPLY_RESERVE_OVERHEAD: usize = 512;

/// Dispatch group partitioning the 35 `CellCall` RPCs into bounded routing tables.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CellDispatchGroup {
    PublicAndWatch,
    DirectoryCore,
    DirectoryControl,
    DirectoryRouting,
    LifecycleCore,
    LifecycleControl,
}

/// Outcome class for a `RotateGrantRoot` cancellation race.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RotationCancelOutcome {
    LostAfterHandoff,
    CancelledBeforeHandoff,
}

/// Whether a `WatchFrame` carries a release gate that must be spent before returning.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WatchFrameDelivery {
    Immediate,
    Released,
}

/// Maps a dense `CellCall` ordinal (`0..35`) to its bounded dispatch group.
#[cfg_attr(verus_keep_ghost, verus_spec(group =>
    ensures
        group is PublicAndWatch <==> ordinal <= 2u8,
        group is DirectoryCore <==> (ordinal >= 3u8 && ordinal <= 9u8),
        group is DirectoryControl <==> (ordinal >= 10u8 && ordinal <= 15u8),
        group is DirectoryRouting <==> (ordinal >= 16u8 && ordinal <= 21u8),
        group is LifecycleCore <==> (ordinal >= 22u8 && ordinal <= 28u8),
        group is LifecycleControl <==> ordinal >= 29u8,
))]
pub fn call_dispatch_group(ordinal: u8) -> CellDispatchGroup {
    if ordinal <= 2 {
        CellDispatchGroup::PublicAndWatch
    } else if ordinal <= 9 {
        CellDispatchGroup::DirectoryCore
    } else if ordinal <= 15 {
        CellDispatchGroup::DirectoryControl
    } else if ordinal <= 21 {
        CellDispatchGroup::DirectoryRouting
    } else if ordinal <= 28 {
        CellDispatchGroup::LifecycleCore
    } else {
        CellDispatchGroup::LifecycleControl
    }
}

/// Whether `PendingOwnerCounterWakesRequest` carries a non-zero writer epoch and bounded cursor.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (writer_epoch > 0u64 && continuation_len <= max_cursor_bytes),
))]
pub fn owner_counter_wakes_valid(
    writer_epoch: u64,
    continuation_len: usize,
    max_cursor_bytes: usize,
) -> bool {
    writer_epoch > 0 && continuation_len <= max_cursor_bytes
}

/// Whether `RotateGrantRootRequest.from_version` is strictly positive.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (from_version > 0u64),
))]
pub fn rotation_from_version_valid(from_version: u64) -> bool {
    from_version > 0
}

/// Classifies cancellation of `rotate_grant_root` based on whether the call already handed off to the control desk.
#[cfg_attr(verus_keep_ghost, verus_spec(outcome =>
    ensures
        outcome is LostAfterHandoff <==> handed_off,
        outcome is CancelledBeforeHandoff <==> !handed_off,
))]
pub fn rotation_cancel_outcome(handed_off: bool) -> RotationCancelOutcome {
    if handed_off {
        RotationCancelOutcome::LostAfterHandoff
    } else {
        RotationCancelOutcome::CancelledBeforeHandoff
    }
}

/// Whether a watch-session command error indicates the command exceeded the size limit (`OutOfRange`).
#[cfg_attr(verus_keep_ghost, verus_spec(too_large =>
    ensures
        too_large == is_out_of_range,
))]
pub fn watch_command_is_too_large(is_out_of_range: bool) -> bool {
    is_out_of_range
}

/// Whether a watch subscription presents its own capability chain rather than reusing the connection principal.
#[cfg_attr(verus_keep_ghost, verus_spec(own_chain =>
    ensures
        own_chain == (chain_len > 0usize),
))]
pub fn watch_uses_own_chain(chain_len: usize) -> bool {
    chain_len > 0
}

/// Computes the saturating memory reservation charged for an encoded watch-session reply.
#[cfg_attr(verus_keep_ghost, verus_spec(bytes =>
    ensures
        encoded_len + WATCH_REPLY_RESERVE_OVERHEAD <= usize::MAX ==> bytes == encoded_len + WATCH_REPLY_RESERVE_OVERHEAD,
        encoded_len + WATCH_REPLY_RESERVE_OVERHEAD > usize::MAX ==> bytes == usize::MAX,
        bytes >= encoded_len,
        bytes >= WATCH_REPLY_RESERVE_OVERHEAD,
))]
pub fn watch_reply_reserve_bytes(encoded_len: usize) -> usize {
    encoded_len.saturating_add(WATCH_REPLY_RESERVE_OVERHEAD)
}

/// Whether a `WatchFrame` needs a read-release spend (`Event` or `Page`) or replies immediately.
#[cfg_attr(verus_keep_ghost, verus_spec(delivery =>
    ensures
        delivery is Released <==> has_release,
        delivery is Immediate <==> !has_release,
))]
pub fn watch_frame_delivery(has_release: bool) -> WatchFrameDelivery {
    if has_release {
        WatchFrameDelivery::Released
    } else {
        WatchFrameDelivery::Immediate
    }
}

/// Whether an admitted principal carries a capability that requires per-call authorization checks.
#[cfg_attr(verus_keep_ghost, verus_spec(check =>
    ensures
        check == has_capability,
))]
pub fn capability_check_needed(has_capability: bool) -> bool {
    has_capability
}

/// Whether a refusal path corresponds to a mutating `Verb` (wrapping before-handler status) or a read call.
#[cfg_attr(verus_keep_ghost, verus_spec(has_verb =>
    ensures
        has_verb == verb_known,
))]
pub fn refusal_wraps_write_verb(verb_known: bool) -> bool {
    verb_known
}

/// Whether a rotation desk error produced an explicit refusal reason rather than falling back to `Unavailable`.
#[cfg_attr(verus_keep_ghost, verus_spec(fallback =>
    ensures
        fallback == !has_mapped_reason,
))]
pub fn rotation_error_falls_back_unavailable(has_mapped_reason: bool) -> bool {
    !has_mapped_reason
}
