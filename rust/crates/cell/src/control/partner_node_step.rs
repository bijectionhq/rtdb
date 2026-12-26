//! A recovery dispatch has one target and accepts only its own reply.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Failure<E> {
    Integrity(E),
    Unavailable(E),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reply<C, E, B, O, D, N> {
    Certificate(Result<C, Failure<E>>),
    Born(B),
    Opened(O),
    Destroyed(D),
    Spent(bool),
    GivenUp(Option<N>),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn unique(count: int) -> bool {
    1 == count
}

pub open spec fn classified<E>(integrity: bool, error: E) -> Failure<E> {
    if integrity { Failure::Integrity(error) } else { Failure::Unavailable(error) }
}

pub open spec fn take_certificate<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<Result<C, Failure<E>>> {
    match reply { Reply::Certificate(item) => Some(item), _ => None }
}

pub open spec fn take_born<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<B> {
    match reply { Reply::Born(item) => Some(item), _ => None }
}

pub open spec fn take_opened<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<O> {
    match reply { Reply::Opened(item) => Some(item), _ => None }
}

pub open spec fn take_destroyed<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<D> {
    match reply { Reply::Destroyed(item) => Some(item), _ => None }
}

pub open spec fn take_spent<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<bool> {
    match reply { Reply::Spent(item) => Some(item), _ => None }
}

pub open spec fn take_given_up<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<Option<N>> {
    match reply { Reply::GivenUp(item) => Some(item), _ => None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> unique(targets@.len() as int),
        out matches Some(target) ==> *target == targets@[0],
))]
#[allow(clippy::indexing_slicing, reason = "The target is indexed only at length one.")]
pub(crate) fn sole_target<T>(targets: &[T]) -> Option<&T> {
    if targets.len() == 1 { Some(&targets[0]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == classified(integrity, error),
))]
pub(crate) fn refused<E>(integrity: bool, error: E) -> Failure<E> {
    if integrity {
        Failure::Integrity(error)
    } else {
        Failure::Unavailable(error)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_certificate(reply),
))]
pub(crate) fn certificate<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<Result<C, Failure<E>>> {
    match reply {
        Reply::Certificate(item) => Some(item),
        Reply::Born(_) | Reply::Opened(_) | Reply::Destroyed(_) | Reply::Spent(_) | Reply::GivenUp(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_born(reply),
))]
pub(crate) fn born<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<B> {
    match reply {
        Reply::Born(item) => Some(item),
        Reply::Certificate(_) | Reply::Opened(_) | Reply::Destroyed(_) | Reply::Spent(_) | Reply::GivenUp(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_opened(reply),
))]
pub(crate) fn opened<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<O> {
    match reply {
        Reply::Opened(item) => Some(item),
        Reply::Certificate(_) | Reply::Born(_) | Reply::Destroyed(_) | Reply::Spent(_) | Reply::GivenUp(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_destroyed(reply),
))]
pub(crate) fn destroyed<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<D> {
    match reply {
        Reply::Destroyed(item) => Some(item),
        Reply::Certificate(_) | Reply::Born(_) | Reply::Opened(_) | Reply::Spent(_) | Reply::GivenUp(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_spent(reply),
))]
pub(crate) fn spent<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<bool> {
    match reply {
        Reply::Spent(item) => Some(item),
        Reply::Certificate(_) | Reply::Born(_) | Reply::Opened(_) | Reply::Destroyed(_) | Reply::GivenUp(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_given_up(reply),
))]
pub(crate) fn given_up<C, E, B, O, D, N>(reply: Reply<C, E, B, O, D, N>) -> Option<Option<N>> {
    match reply {
        Reply::GivenUp(item) => Some(item),
        Reply::Certificate(_) | Reply::Born(_) | Reply::Opened(_) | Reply::Destroyed(_) | Reply::Spent(_) => None,
    }
}
