//! What the messages count of their own lists, and what a refusal says of durable state.
//!
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A count that stops at its greatest value.
pub(crate) open spec fn capped(count: int) -> u64 {
    if count <= u64::MAX { count as u64 } else { u64::MAX }
}
}

/// The entries of a message after one more of its lists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(entries + list), out >= entries,
))]
pub(crate) fn with_list(entries: u64, list: usize) -> u64 {
    let more = list as u64;
    if more <= u64::MAX - entries { entries + more } else { u64::MAX }
}

/// The conditions that a write states: its guards, its fence claims and its global expectations.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(guards + claims + expectations),
))]
pub(crate) fn conditions(guards: usize, claims: usize, expectations: usize) -> u64 {
    with_list(with_list(guards as u64, claims), expectations)
}

/// Whether an operation that was refused may still have changed durable state. A recorded refusal is final: it applied nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (uncertain && !recorded),
))]
// lean-link: write_told = RTDB.Core.WriteTold.refusalOpen
pub(crate) fn may_have_applied(recorded: bool, uncertain: bool) -> bool {
    uncertain && !recorded
}

/// The two non-default tags of Refusal.Effect.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if uncertain && !recorded { 2i32 } else { 1i32 }),
))]
pub(crate) fn effect_tag(recorded: bool, uncertain: bool) -> i32 {
    if may_have_applied(recorded, uncertain) { 2 } else { 1 }
}

/// An unknown tag cannot settle a write, even on a refusal with a readable reason.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> (reason && tag == 1),
        out == Some(true) <==> (reason && tag == 2),
        out is None <==> (!reason || (tag != 1 && tag != 2)),
))]
pub(crate) fn status_effect(reason: bool, tag: i32) -> Option<bool> {
    match (reason, tag) {
        (true, 1) => Some(false),
        (true, 2) => Some(true),
        _ => None,
    }
}
