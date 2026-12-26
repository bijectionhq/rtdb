//! One answer for every shape of a definition search: the first partition, in order, that names the definition.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::definition_step::{exclusive, first_ordinal};
#[cfg(verus_keep_ghost)]
use super::definition_step::{first, missed};
#[cfg(verus_keep_ghost)]
use super::registry_step::plan;
use super::registry_step::{Reply, Search, complete, failed, search};

/// What the holder of a charge may do with it.
pub(crate) enum Lease<T> {
    Sole(T),
    Shared,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn asks<F: Fn(usize) -> Option<u32>>(lookup: F, count: usize) -> bool {
    forall|i: usize| i < count ==> #[trigger] call_requires(lookup, (i,))
}

pub(crate) open spec fn answers<F: Fn(usize) -> Option<u32>>(lookup: F, count: usize, out: Option<u32>) -> bool {
    match out {
        None => missed(lookup, count),
        Some(n) => exists|i: usize| #[trigger] first(lookup, count, i, n),
    }
}

pub(crate) open spec fn opening<D, E>(database: Result<D, E>) -> Result<D, Reply<E>> {
    match database {
        Ok(held) => Ok(held),
        Err(error) => Err(Reply::Failed(error)),
    }
}

pub(crate) open spec fn leased<T>(owned: Option<T>) -> Lease<T> {
    match owned {
        Some(charge) => Lease::Sole(charge),
        None => Lease::Shared,
    }
}
}

/// A catalog that cannot be read is a failure, never an absent definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opening(database),
))]
pub(crate) fn opened<D, E>(database: Result<D, E>) -> Result<D, Reply<E>> {
    match database {
        Ok(held) => Ok(held),
        Err(error) => Err(failed(error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None,
))]
pub(crate) fn unnamed() -> Option<u32> {
    None
}

/// The only partition is asked once, and its answer stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(lookup, (0usize,)),
    ensures call_ensures(lookup, (0usize,), out),
))]
pub(crate) fn sole<F: Fn(usize) -> Option<u32>>(lookup: F) -> Option<u32> {
    lookup(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires asks(lookup, count),
    ensures answers(lookup, count, out),
))]
pub(crate) fn ordered<F: Fn(usize) -> Option<u32>>(count: usize, lookup: F) -> Option<u32> {
    first_ordinal(count, lookup)
}

/// The shape saves work and never changes the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shape == plan(count), asks(lookup, count),
    ensures answers(lookup, count, out),
))]
pub(crate) fn shaped<F: Fn(usize) -> Option<u32>>(shape: Search, count: usize, lookup: F) -> Option<u32> {
    match shape {
        Search::Empty => unnamed(),
        Search::Only => {
            let out = sole(lookup);
            #[cfg(verus_keep_ghost)]
            proof! {
                match out {
                    None => {
                        assert forall|i: usize| i < count implies #[trigger] call_ensures(lookup, (i,), None::<u32>) by {
                            assert(i == 0);
                        }
                    },
                    Some(n) => { assert(first(lookup, count, 0usize, n)); },
                }
            }
            out
        }
        Search::Ordered(_) => ordered(count, lookup),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires asks(lookup, count),
    ensures answers(lookup, count, out),
))]
pub(crate) fn ordinal<F: Fn(usize) -> Option<u32>>(count: usize, lookup: F) -> Option<u32> {
    shaped(search(count), count, lookup)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires asks(lookup, count),
    ensures match out { Ok(found) => answers(lookup, count, found), Err(_) => false },
))]
pub(crate) fn definition<E, F: Fn(usize) -> Option<u32>>(count: usize, lookup: F) -> Result<Option<u32>, E> {
    complete(ordinal(count, lookup))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == leased(owned),
))]
pub(crate) fn lease<T>(owned: Option<T>) -> Lease<T> {
    match exclusive(owned) {
        Ok(charge) => Lease::Sole(charge),
        Err(()) => Lease::Shared,
    }
}
