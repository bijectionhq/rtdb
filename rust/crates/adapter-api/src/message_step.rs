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
    ensures
        recorded ==> !out,
        !recorded ==> out == uncertain,
))]
pub(crate) fn may_have_applied(recorded: bool, uncertain: bool) -> bool {
    uncertain && !recorded
}

/// Charge the retained frame alongside the decoded message, its allocation overhead and the field walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        walked + frame + message + overhead <= usize::MAX ==> out == walked + frame + message + overhead,
        walked + frame + message + overhead > usize::MAX ==> out == usize::MAX,
))]
pub(crate) fn request_charge(walked: usize, frame: usize, message: usize, overhead: usize) -> usize {
    walked.saturating_add(frame).saturating_add(message).saturating_add(overhead)
}

/// Where a message is read determines when its evidence is admitted and what an unread field means.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Check {
    Request,
    Refusal,
    Reply,
}

/// A status relay reads the shape of a refusal. Its eventual reader admits the evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> mode is Reply,
))]
pub(crate) fn admit_during_walk(mode: Check) -> bool {
    match mode {
        Check::Reply => true,
        Check::Request | Check::Refusal => false,
    }
}

/// Only a rejected request is known to have been stopped before execution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mode is Reply || mode is Refusal),
))]
pub(crate) fn unread_effect_unknown(mode: Check) -> bool {
    match mode {
        Check::Request => false,
        Check::Reply | Check::Refusal => true,
    }
}
