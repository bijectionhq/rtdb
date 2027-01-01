//! Session credential conflicts in refusal order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Bearer {
    Absent,
    Login,
    Session,
}

pub(super) enum Conflict {
    Ambiguous,
    Mismatch,
    Forwarded,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn refusal(bearer: Bearer, cookie: bool, mismatch: bool, forwarded: bool) -> Option<Conflict> {
    if bearer == Bearer::Login && (cookie || forwarded) {
        Some(Conflict::Ambiguous)
    } else if bearer == Bearer::Session && cookie && mismatch {
        Some(Conflict::Mismatch)
    } else if forwarded && (cookie || bearer == Bearer::Session) {
        Some(Conflict::Forwarded)
    } else {
        None
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refusal(bearer, cookie, mismatch, forwarded),
))]
pub(super) fn conflict(bearer: Bearer, cookie: bool, mismatch: bool, forwarded: bool) -> Option<Conflict> {
    match bearer {
        Bearer::Login => {
            if cookie || forwarded { return Some(Conflict::Ambiguous); }
        }
        Bearer::Session => {
            if cookie && mismatch { return Some(Conflict::Mismatch); }
            if forwarded { return Some(Conflict::Forwarded); }
        }
        Bearer::Absent => {
            if cookie && forwarded { return Some(Conflict::Forwarded); }
        }
    }
    None
}

/// What a bearer token claims, and the session that it names. A token without the shape of a session name is a login.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        named is None ==> out.0 == Bearer::Absent && out.1 is None,
        named is Some && session_shaped ==> out.0 == Bearer::Session && out.1 == named,
        named is Some && !session_shaped ==> out.0 == Bearer::Login && out.1 is None,
))]
pub(super) fn claimed<T>(named: Option<T>, session_shaped: bool) -> (Bearer, Option<T>) {
    match named {
        None => (Bearer::Absent, None),
        Some(id) => if session_shaped { (Bearer::Session, Some(id)) } else { (Bearer::Login, None) },
    }
}
