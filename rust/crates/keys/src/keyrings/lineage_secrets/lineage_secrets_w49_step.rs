//! Which failures of a secondary lookup leave the primary absence decisive.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Failure<E> {
    Busy,
    Unavailable,
    Unsettled,
    Other(E),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn after_failure<E, T>(failure: Failure<E>, absent: T) -> Result<T, E> {
    match failure {
        Failure::Other(cause) => Err(cause),
        _ => Ok(absent),
    }
}

}

/// Called only after the primary read found no key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after_failure(failure, absent),
))]
pub(super) fn resolve<E, T>(failure: Failure<E>, absent: T) -> Result<T, E> {
    match failure {
        Failure::Busy | Failure::Unavailable | Failure::Unsettled => Ok(absent),
        Failure::Other(error) => Err(error),
    }
}
