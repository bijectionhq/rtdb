//! How long the key of a write without a client key is good for, and how a commit ends that nobody decided.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a commit ends undecided.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ending {
    /// Cancelled, and nothing was sent that can still apply.
    Cancelled,
    /// The budget ran out, and nothing was sent that can still apply.
    Lapsed,
    /// Cancelled while an earlier send can still apply.
    CancelledInDoubt,
    /// The budget ran out while an earlier send can still apply.
    LapsedInDoubt,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the write may have been applied.
pub(super) open spec fn unknown(end: Ending) -> bool {
    end is CancelledInDoubt || end is LapsedInDoubt
}

pub open spec fn window(statement: Option<u128>, usual: u128, most: u128) -> u128 {
    let asked = match statement {
        Some(timeout) => if timeout == 0 { usual } else { timeout },
        None => usual,
    };
    if asked < most { asked } else { most }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        unknown(out) <==> in_doubt,
        (out is Lapsed || out is LapsedInDoubt) <==> lapsed,
))]
pub(super) fn ending(in_doubt: bool, lapsed: bool) -> Ending {
    match (in_doubt, lapsed) {
        (false, false) => Ending::Cancelled,
        (false, true) => Ending::Lapsed,
        (true, false) => Ending::CancelledInDoubt,
        (true, true) => Ending::LapsedInDoubt,
    }
}

/// Whether the last wait that a reply asked for is told. A caller that cancelled before a send asks for no other try.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> end is Cancelled,
))]
pub(super) fn tells_wait(end: Ending) -> bool {
    match end {
        Ending::Cancelled => false,
        Ending::Lapsed | Ending::CancelledInDoubt | Ending::LapsedInDoubt => true,
    }
}

/// How long a minted key is good for, in nanoseconds: the timeout of the statement, or `usual` without one. A timeout of zero
/// is none. No key outlives `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == window(statement, usual, most), out <= most,
))]
pub(super) fn minted_window(statement: Option<u128>, usual: u128, most: u128) -> u128 {
    let asked = match statement {
        Some(timeout) => if timeout == 0 { usual } else { timeout },
        None => usual,
    };
    if asked < most { asked } else { most }
}

/// The horizon of a minted key. No key has one before the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 0, out >= end, out == end || out == 0,
))]
pub(super) fn minted_horizon(end: i64) -> i64 {
    if end < 0 { 0 } else { end }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    end is Cancelled ==> out is None,
    !(end is Cancelled) ==> out == hint,
))]
pub(super) fn retry_hint<T>(end: Ending, hint: Option<T>) -> Option<T> {
    if tells_wait(end) { hint } else { None }
}

/// A regressing clock consumes the entire remaining retry budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    measured matches Some(delta) ==> out == delta,
    measured is None ==> out == maximum,
))]
pub(super) fn elapsed_or_max<T>(measured: Option<T>, maximum: T) -> T {
    match measured {
        Some(delta) => delta,
        None => maximum,
    }
}

/// A missing retry hint adds no minimum charge to a completed wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    hint matches Some(ns) ==> out == ns,
    hint is None ==> out == 0,
))]
pub(super) fn wait_floor_ns(hint: Option<u128>) -> u128 {
    match hint {
        Some(ns) => ns,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    allowed ==> out == Some(wait),
    !allowed ==> out is None,
))]
pub(super) fn retry_wait<T>(allowed: bool, wait: T) -> Option<T> {
    if allowed { Some(wait) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    end is Cancelled ==> out == cancelled,
    end is Lapsed ==> out == deadline,
    unknown(end) ==> out == uncertain,
))]
pub(super) fn ending_code<T>(end: Ending, cancelled: T, deadline: T, uncertain: T) -> T {
    match end {
        Ending::Cancelled => cancelled,
        Ending::Lapsed => deadline,
        Ending::CancelledInDoubt | Ending::LapsedInDoubt => uncertain,
    }
}

/// The two uncertain endings share a code but retain their distinct causes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    end is Cancelled ==> out == cancelled,
    end is Lapsed ==> out == lapsed,
    end is CancelledInDoubt ==> out == cancelled_unknown,
    end is LapsedInDoubt ==> out == lapsed_unknown,
))]
pub(super) fn ending_message<T>(end: Ending, cancelled: T, lapsed: T, cancelled_unknown: T, lapsed_unknown: T) -> T {
    match end {
        Ending::Cancelled => cancelled,
        Ending::Lapsed => lapsed,
        Ending::CancelledInDoubt => cancelled_unknown,
        Ending::LapsedInDoubt => lapsed_unknown,
    }
}

/// Only a resumable submission uses the client ledger namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    resumable ==> out == client,
    !resumable ==> out == session,
))]
pub(super) fn ledger_kind<T>(resumable: bool, client: T, session: T) -> T {
    if resumable { client } else { session }
}

/// A missing statement timeout leaves the key horizon as the only deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    timeout matches Some(ns) ==> out == ns,
    timeout is None ==> out == 0,
))]
pub(super) fn statement_budget_ns(timeout: Option<u128>) -> u128 {
    match timeout {
        Some(duration_ns) => duration_ns,
        None => 0,
    }
}

/// Only a bounded identity can become a session retry key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match bounded {
        Err(error) => out == Err(Some(error)),
        Ok(Some(identity)) => out == Ok(identity),
        Ok(None) => out == Err(None),
    },
))]
pub(super) fn client_identity<T, E>(bounded: Result<Option<T>, E>) -> Result<T, Option<E>> {
    match bounded {
        Err(error) => Err(Some(error)),
        Ok(Some(identity)) => Ok(identity),
        Ok(None) => Err(None),
    }
}

/// A completed send keeps its outcome, including a non-deciding reply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match reply {
        Some(outcome) => out == Ok(outcome),
        None => out is Err,
    },
))]
pub(super) fn send_result<T>(reply: Option<T>) -> Result<T, ()> {
    match reply {
        Some(outcome) => Ok(outcome),
        None => Err(()),
    }
}

/// Only a sleep that won the race may charge a completed retry wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> slept,
    out is Err <==> !slept,
))]
pub(super) fn wait_completed(slept: bool) -> Result<(), ()> {
    if slept { Ok(()) } else { Err(()) }
}

/// Only a clean cancellation suppresses the writer's last retry hint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 is Cancelled <==> !in_doubt && !lapsed,
    out.0 is Lapsed <==> !in_doubt && lapsed,
    out.0 is CancelledInDoubt <==> in_doubt && !lapsed,
    out.0 is LapsedInDoubt <==> in_doubt && lapsed,
    out.1 == if in_doubt || lapsed { hint } else { None },
))]
pub(super) fn terminal_reply<T>(in_doubt: bool, lapsed: bool, hint: Option<T>) -> (Ending, Option<T>) {
    let end = ending(in_doubt, lapsed);
    (end, retry_hint(end, hint))
}

/// Replace even an earlier, longer hint when the newest reply carries no delay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == hint,
    *final(last) == match hint { Some((_, wait)) => Some(wait), None => None },
))]
pub(super) fn remember_hint<T: Copy>(last: &mut Option<T>, hint: Option<(u128, T)>) -> Option<(u128, T)> {
    *last = match hint { Some((_, wait)) => Some(wait), None => None };
    hint
}

/// Keep the terminal code, explanation and delay consistent with the same send history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if in_doubt { codes.2 } else if lapsed { codes.1 } else { codes.0 },
    out.1 == if in_doubt {
        if lapsed { messages.3 } else { messages.2 }
    } else if lapsed { messages.1 } else { messages.0 },
    out.2 == if in_doubt || lapsed { hint } else { None },
))]
pub(super) fn terminal_details<C, M, T>(
    in_doubt: bool, lapsed: bool, hint: Option<T>, codes: (C, C, C), messages: (M, M, M, M),
) -> (C, M, Option<T>) {
    let (end, delay) = terminal_reply(in_doubt, lapsed, hint);
    let code = ending_code(end, codes.0, codes.1, codes.2);
    let message = ending_message(end, messages.0, messages.1, messages.2, messages.3);
    (code, message, delay)
}
