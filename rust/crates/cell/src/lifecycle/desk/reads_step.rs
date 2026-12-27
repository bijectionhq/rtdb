//! The two read-only desk requests and their matching optional answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Query<D> {
    Suspension(D),
    Forks(D, Option<D>),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Reply<H, F> {
    Head(Option<H>),
    Forks(Option<F>),
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn head<H, F>(reply: Reply<H, F>) -> Option<Option<H>> {
    match reply { Reply::Head(value) => Some(value), _ => None }
}

pub(crate) open spec fn page<H, F>(reply: Reply<H, F>) -> Option<Option<F>> {
    match reply { Reply::Forks(value) => Some(value), _ => None }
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
    ensures out == (pool, query),
))]
pub(crate) fn request<P, D>(pool: P, query: Query<D>) -> (P, Query<D>) {
    (pool, query)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == head(reply),
))]
pub(crate) fn take_head<H, F>(reply: Reply<H, F>) -> Option<Option<H>> {
    match reply {
        Reply::Head(value) => Some(value),
        Reply::Forks(_) | Reply::Other => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == page(reply),
))]
pub(crate) fn take_page<H, F>(reply: Reply<H, F>) -> Option<Option<F>> {
    match reply {
        Reply::Forks(value) => Some(value),
        Reply::Head(_) | Reply::Other => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == checked(answer),
))]
pub(crate) fn accept<T>(answer: Option<Option<T>>) -> Result<Option<T>, ()> {
    match answer { None => Err(()), Some(value) => Ok(value) }
}
