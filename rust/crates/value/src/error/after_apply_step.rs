//! Partition completed work by whether a failure follows a standing write.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Write { Skipped, Applied }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Failure<E> { Direct(E), Behind(E) }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn failed<E>(write: Write, error: E) -> Failure<E> {
    match write {
        Write::Skipped => Failure::Direct(error),
        Write::Applied => Failure::Behind(error),
    }
}

pub(crate) open spec fn classified<T, E>(write: Write, ended: Result<T, E>) -> Result<T, Failure<E>> {
    match ended {
        Ok(value) => Ok(value),
        Err(error) => Err(failed(write, error)),
    }
}

pub(crate) open spec fn partition<T, E>(stands: bool, ended: Result<T, E>) -> Result<Result<T, E>, E> {
    match ended {
        Err(error) if stands => Err(error),
        _ => Ok(ended),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if stands { Write::Applied } else { Write::Skipped },
))]
pub(crate) fn write(stands: bool) -> Write {
    if stands { Write::Applied } else { Write::Skipped }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failed(Write::Skipped, error),
))]
pub(crate) fn direct<E>(error: E) -> Failure<E> {
    Failure::Direct(error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failed(Write::Applied, error),
))]
pub(crate) fn behind<E>(error: E) -> Failure<E> {
    Failure::Behind(error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failed(phase, error),
))]
pub(crate) fn failure<E>(phase: Write, error: E) -> Failure<E> {
    match phase {
        Write::Skipped => direct(error),
        Write::Applied => behind(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == classified(phase, ended),
))]
pub(crate) fn classify<T, E>(phase: Write, ended: Result<T, E>) -> Result<T, Failure<E>> {
    match ended {
        Ok(value) => Ok(value),
        Err(error) => Err(failure(phase, error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match error {
        Failure::Direct(e) => Ok(Err(e)),
        Failure::Behind(e) => Err(e),
    },
))]
pub(crate) fn separate<T, E>(error: Failure<E>) -> Result<Result<T, E>, E> {
    match error {
        Failure::Direct(e) => Ok(Err(e)),
        Failure::Behind(e) => Err(e),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match outcome {
        Ok(value) => Ok(Ok(value)),
        Err(Failure::Direct(e)) => Ok(Err(e)),
        Err(Failure::Behind(e)) => Err(e),
    },
))]
pub(crate) fn report<T, E>(outcome: Result<T, Failure<E>>) -> Result<Result<T, E>, E> {
    match outcome {
        Ok(value) => Ok(Ok(value)),
        Err(error) => separate(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == partition(stands, ended),
))]
pub(crate) fn to_mark<T, E>(stands: bool, ended: Result<T, E>) -> Result<Result<T, E>, E> {
    report(classify(write(stands), ended))
}
