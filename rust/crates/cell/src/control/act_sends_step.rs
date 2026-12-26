//! Doubt and retry evidence carried between lifecycle sends.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Trail<E> {
    pub(crate) doubtful: bool,
    pub(crate) last: Option<E>,
}

pub(crate) enum Delivery { Unsent, Unanswered }
pub(crate) enum Retry { Stop, Again, SameKey }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: given_back
pub open spec fn outstanding(prior: bool, unknown: bool) -> bool { prior || unknown }

// lean-link: given_back
pub open spec fn mark(prior: bool, marked: bool) -> bool { prior && !marked }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out.doubtful, out.last is None,
))]
pub(crate) fn fresh<E>() -> Trail<E> {
    Trail { doubtful: false, last: None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Unanswered <==> marked,
))]
pub(crate) fn delivery(marked: bool) -> Delivery {
    if marked { Delivery::Unanswered } else { Delivery::Unsent }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == outstanding(prior, unknown),
))]
// lean-link: given_back = RTDB.Cell.StandingActs.sendOutstanding
pub(crate) fn after(prior: bool, unknown: bool) -> bool {
    prior || unknown
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mark(prior, marked),
))]
// lean-link: given_back = RTDB.Cell.StandingActs.markRefusal
pub(crate) fn needs_mark(prior: bool, marked: bool) -> bool {
    prior && !marked
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match turn {
        Retry::Stop => Err(error),
        Retry::Again | Retry::SameKey => Ok(error),
    },
))]
pub(crate) fn route<E>(turn: Retry, error: E) -> Result<E, E> {
    match turn {
        Retry::Stop => Err(error),
        Retry::Again | Retry::SameKey => Ok(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.doubtful == doubtful, out.last == Some(error),
))]
pub(crate) fn remember<E>(doubtful: bool, error: E) -> Trail<E> {
    Trail { doubtful, last: Some(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match trail.last {
        Some(error) => match out { Some(e) => *e == error, None => false },
        None => out is None,
    },
))]
pub(crate) fn last<E>(trail: &Trail<E>) -> Option<&E> {
    match &trail.last {
        Some(error) => Some(error),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == trail.last,
))]
pub(crate) fn exhausted<E>(trail: Trail<E>) -> Option<E> {
    trail.last
}
