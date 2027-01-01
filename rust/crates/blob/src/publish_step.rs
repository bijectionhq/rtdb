//! Immutable retry limits, error precedence and evidence for upload settlement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_resend(sent: u32, limit: u32) -> bool { sent < limit }

pub open spec fn longer(pause_ms: u64) -> int {
    if pause_ms * 4 <= u64::MAX { pause_ms * 4 } else { u64::MAX as int }
}

pub open spec fn preserves(settling: bool, conflict: bool) -> bool {
    settling && !conflict
}

pub open spec fn observation(content: Option<bool>) -> (bool, bool) {
    (content is Some, content == Some(true))
}

pub open spec fn rival(won: bool, conflict: bool) -> Option<bool> {
    if won { Some(true) } else if conflict { Some(false) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> can_resend(sent, limit),
        out matches Some(next) ==> next == sent + 1 && next <= limit,
))]
pub(crate) fn next_send(sent: u32, limit: u32) -> Option<u32> {
    if sent < limit { Some(sent + 1) } else { None }
}

/// The sends so far, and the pause before the next one.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Resend {
    pub(crate) sent: u32,
    pub(crate) pause_ms: u64,
}

/// The state after one more send, whose pause is four times longer. `None` where the limit admits no further send.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> can_resend(turn.sent, limit),
        out matches Some(next) ==> next.sent == turn.sent + 1 && next.sent <= limit
            && next.pause_ms == longer(turn.pause_ms),
))]
pub(crate) fn next_resend(turn: Resend, limit: u32) -> Option<Resend> {
    let Some(sent) = next_send(turn.sent, limit) else { return None; };
    let pause_ms = if turn.pause_ms <= u64::MAX / 4 { turn.pause_ms * 4 } else { u64::MAX };
    Some(Resend { sent, pause_ms })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> preserves(settling, conflict),
))]
pub(crate) fn keep_prior(settling: bool, conflict: bool) -> bool {
    settling && !conflict
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match prior {
        Some(earlier) => if preserves(settling, conflict) { earlier } else { current },
        None => current,
    },
))]
pub(crate) fn failure<T>(settling: bool, conflict: bool, prior: Option<T>, current: T) -> T {
    match prior {
        Some(earlier) if keep_prior(settling, conflict) => earlier,
        Some(_) | None => current,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual == expected),
))]
pub(crate) fn source_size(actual: u64, expected: u64) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == observation(content),
))]
pub(crate) fn observed(content: Option<bool>) -> (bool, bool) {
    match content {
        Some(same) => (true, same),
        None => (false, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rival(won, conflict),
))]
pub(crate) fn rival_content(won: bool, conflict: bool) -> Option<bool> {
    if won { Some(true) } else if conflict { Some(false) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_tag { Some(bytes) } else { None },
))]
pub(crate) fn stable_read<T>(same_tag: bool, bytes: T) -> Option<T> {
    if same_tag { Some(bytes) } else { None }
}
