//! Partition search shapes and the distinction between an absent definition and a failed catalog read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Search {
    Empty,
    Only,
    Ordered(usize),
}

pub(crate) enum Reply<E> {
    Failed(E),
    Missing,
    Defined(u32),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn plan(count: usize) -> Search {
    if count == 0 { Search::Empty }
    else if count == 1 { Search::Only }
    else { Search::Ordered(count) }
}

pub(crate) open spec fn result_of<E>(reply: Reply<E>) -> Result<Option<u32>, E> {
    match reply {
        Reply::Failed(error) => Err(error),
        Reply::Missing => Ok(None),
        Reply::Defined(n) => Ok(Some(n)),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0,
    ensures out == plan(count),
))]
pub(crate) fn nonempty(count: usize) -> Search {
    if count == 1 { Search::Only } else { Search::Ordered(count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(count),
))]
pub(crate) fn search(count: usize) -> Search {
    if count == 0 { Search::Empty } else { nonempty(count) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reply::<E>::Failed(error),
))]
pub(crate) fn failed<E>(error: E) -> Reply<E> {
    Reply::Failed(error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reply::<E>::Missing,
))]
pub(crate) fn missing<E>() -> Reply<E> {
    Reply::Missing
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Reply::<E>::Defined(n),
))]
pub(crate) fn defined<E>(n: u32) -> Reply<E> {
    Reply::Defined(n)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures result_of(out) == Ok(value),
))]
pub(crate) fn resolved<E>(value: Option<u32>) -> Reply<E> {
    match value {
        None => missing(),
        Some(n) => defined(n),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == result_of(reply),
))]
pub(crate) fn answer<E>(reply: Reply<E>) -> Result<Option<u32>, E> {
    match reply {
        Reply::Failed(error) => Err(error),
        Reply::Missing => Ok(None),
        Reply::Defined(n) => Ok(Some(n)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Ok(value),
))]
pub(crate) fn complete<E>(value: Option<u32>) -> Result<Option<u32>, E> {
    answer(resolved(value))
}
