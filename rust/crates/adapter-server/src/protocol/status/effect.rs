//! Whether a refusal must answer `MAY_HAVE_APPLIED`.
//!
//! A refusal answers `NOT_APPLIED` only when no attempt it speaks for can have applied: the pin register frees a
//! request's refusal-armed pins on that answer (RTDB.Core.PinSettlement `refuse`), so a wrong `NOT_APPLIED` lets a later
//! applying retry hold a pin nobody keeps. Three situations leave an attempt possibly applied:
//!
//! - a Submit whose speculative basis ended: its key is unresolved at every boundary;
//! - a keyed write refused before hand-off: nothing compared its key's receipt, so an earlier attempt under the key may
//!   have applied;
//! - a mutating verb refused after hand-off with a reason that leaves the backend's outcome unknown.
//!
//! `verification/verus/refusal_effect` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the refusal may have applied. `ended_submit`: a Submit refused because its basis generation ended;
/// `unknown_outcome`: the reason leaves a backend's outcome unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ended_submit || (keyed_write && !after_handoff) || (after_handoff && mutating && unknown_outcome)),
))]
pub(crate) fn may_have_applied(
    ended_submit: bool, keyed_write: bool, mutating: bool, after_handoff: bool, unknown_outcome: bool,
) -> bool {
    if ended_submit {
        return true;
    }
    if !after_handoff {
        return keyed_write;
    }
    mutating && unknown_outcome
}
