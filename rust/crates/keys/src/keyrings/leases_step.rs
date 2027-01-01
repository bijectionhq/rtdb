//! Cache eviction, shared renewal and the result of a lease attempt.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a slot of a key medium held.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Held<R> {
    Absent,
    Destroyed,
    Live(R),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum ReadFailure<E> {
    Punctured,
    Other(E),
}

/// A tombstone is conclusive even though the key home reports it as a refusal.
/// Only a successful empty read can authorize a search for a lost primary key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(Held::Absent) <==> read == Ok(None),
        out == Ok(Held::Destroyed) <==> read == Err(ReadFailure::Punctured),
        read matches Ok(Some(stored)) ==> out == Ok(Held::Live(stored)),
        read matches Err(ReadFailure::Other(error)) ==> out == Err(error),
))]
pub(crate) fn read_slot<T, E>(read: Result<Option<T>, ReadFailure<E>>) -> Result<Held<T>, E> {
    match read {
        Ok(Some(stored)) => Ok(Held::Live(stored)),
        Ok(None) => Ok(Held::Absent),
        Err(ReadFailure::Punctured) => Ok(Held::Destroyed),
        Err(ReadFailure::Other(error)) => Err(error),
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn reusable(short_term: bool, attempted: bool) -> bool {
    short_term ==> attempted
}

pub open spec fn short(opening: Option<bool>) -> bool { opening == Some(false) }

pub open spec fn retryable(failed: bool, late: bool) -> bool { failed || late }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first_running == Some(false)),
))]
pub(crate) fn evict_due(first_running: Option<bool>) -> bool {
    match first_running { None => false, Some(live) => !live }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 is None, out.1 <==> (users == 0),
))]
pub(crate) fn after_eviction<T>(users: usize) -> (Option<T>, bool) {
    (None, users == 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == short(opening),
))]
pub(crate) fn needs_attempt(opening: Option<bool>) -> bool {
    match opening { None => false, Some(enough) => !enough }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reusable(short_term, attempted),
))]
pub(crate) fn can_reuse(short_term: bool, attempted: bool) -> bool {
    !short_term || attempted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retryable(failed, late),
))]
pub(crate) fn unanswered(failed: bool, late: bool) -> bool {
    failed || late
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if live is Some { Ok(live.unwrap()) } else { Err(refusal) },
))]
pub(crate) fn fallback<T, E>(live: Option<T>, refusal: E) -> Result<T, E> {
    match live { Some(value) => Ok(value), None => Err(refusal) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if key is Some { Some((key.unwrap(), until)) } else { None },
))]
pub(crate) fn filled<V, D>(key: Option<V>, until: D) -> Option<(V, D)> {
    match key { Some(value) => Some((value, until)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if lease is Some { Some(lease.unwrap().1) } else { None },
))]
pub(crate) fn cleared_deadline<V, D>(lease: Option<(V, D)>) -> Option<D> {
    match lease { Some((_, until)) => Some(until), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if kept { Some(remaining) } else { None },
))]
pub(crate) fn release_slot(remaining: usize, kept: bool) -> Option<usize> {
    if kept { Some(remaining) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if present is None { absent } else if present == Some(true) { live } else { destroyed },
))]
pub(crate) fn take_state<S>(present: Option<bool>, absent: S, destroyed: S, live: S) -> S {
    match present {
        None => absent,
        Some(false) => destroyed,
        Some(true) => live,
    }
}

/// A conclusive empty read clears a previously held envelope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> held is Live,
        held matches Held::Live(value) ==> out == Some(value),
))]
pub(crate) fn envelope<T>(held: Held<T>) -> Option<T> {
    match held {
        Held::Live(value) => Some(value),
        Held::Absent | Held::Destroyed => None,
    }
}
