//! Pure Verus-verified request validation and watch-session decisions
//! for `adapter-services/src/cell/service.rs`.
//!
//! `verification/verus/w12_ta_steps` mounts this file and `rust/crates/adapter-server` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Overhead bytes added to every watch-session reply reservation.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WATCH_REPLY_RESERVE_OVERHEAD: usize = 512;

/// Whether a `WatchFrame` carries a release gate that must be spent before returning.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WatchFrameDelivery {
    Immediate,
    Released,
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

/// Whether a `WatchFrame` needs a read-release spend (`Event`) or replies immediately.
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
