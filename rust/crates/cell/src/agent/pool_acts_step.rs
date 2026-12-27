//! Pool membership, read forwarding and writer answer transitions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reply<A, R, E> {
    Acted(A),
    Read(R),
    Refused(E),
    Other,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Missing { Expired, Unlisted }

/// A seat loss can follow an attempted write, so the caller retains its anomaly.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Sent<A, E> {
    Acted(A),
    NotHere(E),
    NoWriter,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn absence(expired: bool) -> Missing {
    if !expired { Missing::Unlisted } else { Missing::Expired }
}

pub open spec fn refusal<A, E>(error: E, not_here: bool) -> Result<Sent<A, E>, E> {
    if !not_here { Err(error) } else { Ok(Sent::NotHere(error)) }
}

pub open spec fn act_result<A, R, E>(reply: Reply<A, R, E>, not_here: bool) -> Option<Result<Sent<A, E>, E>> {
    match reply {
        Reply::Acted(a) => Some(Ok(Sent::Acted(a))),
        Reply::Refused(e) => Some(refusal(e, not_here)),
        _ => None,
    }
}

pub open spec fn read_result<A, R, E>(reply: Reply<A, R, E>) -> Option<Result<R, E>> {
    match reply {
        Reply::Read(r) => Some(Ok(r)),
        Reply::Refused(e) => Some(Err(e)),
        _ => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_pool { Some((acts, presence)) } else { None },
))]
pub(crate) fn local_pair<A, P>(same_pool: bool, acts: A, presence: P) -> Option<(A, P)> {
    if same_pool { Some((acts, presence)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if not_here { db } else { None },
))]
pub(crate) fn read_target<D>(not_here: bool, db: Option<D>) -> Option<D> {
    if not_here { db } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match writer { Some(w) => out == Ok::<W, E>(w), None => out == Err::<W, E>(local) },
))]
pub(crate) fn read_writer<W, E>(writer: Option<W>, local: E) -> Result<W, E> {
    match writer { Some(key) => Ok(key), None => Err(local) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == absence(expired),
))]
pub(crate) fn missing(expired: bool) -> Missing {
    if expired { Missing::Expired } else { Missing::Unlisted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match peer {
        Some(w) => out == Ok::<W, Missing>(w),
        None => out == Err::<W, Missing>(absence(expired)),
    },
))]
pub(crate) fn resolve<W>(peer: Option<W>, expired: bool) -> Result<W, Missing> {
    match peer { Some(member) => Ok(member), None => Err(missing(expired)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refusal(error, not_here),
))]
pub(crate) fn refused<A, E>(error: E, not_here: bool) -> Result<Sent<A, E>, E> {
    if not_here { Ok(Sent::NotHere(error)) } else { Err(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == act_result(reply, not_here),
))]
pub(crate) fn act_answer<A, R, E>(reply: Reply<A, R, E>, not_here: bool) -> Option<Result<Sent<A, E>, E>> {
    match reply {
        Reply::Acted(outcome) => Some(Ok(Sent::Acted(outcome))),
        Reply::Refused(error) => Some(refused(error, not_here)),
        Reply::Read(_) | Reply::Other => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == read_result(reply),
))]
pub(crate) fn read_answer<A, R, E>(reply: Reply<A, R, E>) -> Option<Result<R, E>> {
    match reply {
        Reply::Read(answer) => Some(Ok(answer)),
        Reply::Refused(error) => Some(Err(error)),
        Reply::Acted(_) | Reply::Other => None,
    }
}

/// Only a local miss on a writer-following, named act can spend a forwarding attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if not_here && follows { db } else { None },
))]
pub(super) fn forward_target<D>(not_here: bool, follows: bool, db: Option<D>) -> Option<D> {
    if follows && not_here { db } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 3))]
pub(super) fn writer_attempts() -> usize { 3 }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Forward<A, E> {
    Done(Result<A, E>),
    Refused { prior: E, cause: E, again: bool },
}

/// Only a writer that has moved can be followed again. Both refusal paths retain the cause.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match sent {
        Ok(Sent::Acted(answer)) => Forward::Done(Ok(answer)),
        Ok(Sent::NoWriter) => Forward::Done(Err(prior)),
        Ok(Sent::NotHere(cause)) => Forward::Refused { prior, cause, again: true },
        Err(cause) => Forward::Refused { prior, cause, again: false },
    },
))]
pub(super) fn forwarded<A, E>(prior: E, sent: Result<Sent<A, E>, E>) -> Forward<A, E> {
    match sent {
        Ok(Sent::Acted(answer)) => Forward::Done(Ok(answer)),
        Ok(Sent::NoWriter) => Forward::Done(Err(prior)),
        Ok(Sent::NotHere(cause)) => Forward::Refused { prior, cause, again: true },
        Err(cause) => Forward::Refused { prior, cause, again: false },
    }
}
