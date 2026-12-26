//! The three read-only desk requests and their matching optional answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Query<D> {
    Suspension(D),
    Forks(D, Option<D>),
    LossHolds(D),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reply<H, F, L> {
    Head(Option<H>),
    Forks(Option<F>),
    LossHolds(Option<L>),
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn head<H, F, L>(reply: Reply<H, F, L>) -> Option<Option<H>> {
    match reply { Reply::Head(value) => Some(value), _ => None }
}

pub(crate) open spec fn page<H, F, L>(reply: Reply<H, F, L>) -> Option<Option<F>> {
    match reply { Reply::Forks(value) => Some(value), _ => None }
}

pub(crate) open spec fn holds<H, F, L>(reply: Reply<H, F, L>) -> Option<Option<L>> {
    match reply { Reply::LossHolds(value) => Some(value), _ => None }
}

pub(crate) open spec fn checked<T>(answer: Option<Option<T>>) -> Result<Option<T>, ()> {
    match answer { Some(value) => Ok(value), None => Err(()) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Query::Suspension(db),
))]
pub(crate) fn suspension<D>(db: D) -> Query<D> {
    Query::Suspension(db)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Query::Forks(db, after),
))]
pub(crate) fn forks<D>(db: D, after: Option<D>) -> Query<D> {
    Query::Forks(db, after)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Query::LossHolds(db),
))]
pub(crate) fn loss_holds<D>(db: D) -> Query<D> {
    Query::LossHolds(db)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pool, query),
))]
pub(crate) fn request<P, D>(pool: P, query: Query<D>) -> (P, Query<D>) {
    (pool, query)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == head(reply),
))]
pub(crate) fn take_head<H, F, L>(reply: Reply<H, F, L>) -> Option<Option<H>> {
    match reply {
        Reply::Head(value) => Some(value),
        Reply::Forks(_) | Reply::LossHolds(_) | Reply::Other => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page(reply),
))]
pub(crate) fn take_page<H, F, L>(reply: Reply<H, F, L>) -> Option<Option<F>> {
    match reply {
        Reply::Forks(value) => Some(value),
        Reply::Head(_) | Reply::LossHolds(_) | Reply::Other => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == holds(reply),
))]
pub(crate) fn take_holds<H, F, L>(reply: Reply<H, F, L>) -> Option<Option<L>> {
    match reply {
        Reply::LossHolds(value) => Some(value),
        Reply::Head(_) | Reply::Forks(_) | Reply::Other => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checked(answer),
))]
pub(crate) fn accept<T>(answer: Option<Option<T>>) -> Result<Option<T>, ()> {
    match answer { None => Err(()), Some(value) => Ok(value) }
}
