//! Which part of the installation administration is absent, and how a handed-on call ended.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The part that the listener does not serve.
#[derive(Clone, Copy)]
pub(super) enum Absent {
    Authority,
    Lifecycle,
}

/// How a call that was handed to the cell ended.
pub(super) enum Ending<T, E> {
    Done(T),
    /// The cell answered with an error.
    Refused(E),
    /// The caller left first, so nobody knows whether the write stands.
    Lost,
}

/// Both parts, or the first one that is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match (authority, lifecycle) {
        (Some(authority), Some(lifecycle)) => out == Ok::<(A, L), Absent>((authority, lifecycle)),
        (Some(_), None) => out == Err::<(A, L), Absent>(Absent::Lifecycle),
        (None, _) => out == Err::<(A, L), Absent>(Absent::Authority),
    },
))]
pub(super) fn both_parts<A, L>(authority: Option<A>, lifecycle: Option<L>) -> Result<(A, L), Absent> {
    match (authority, lifecycle) {
        (Some(authority), Some(lifecycle)) => Ok((authority, lifecycle)),
        (Some(_), None) => Err(Absent::Lifecycle),
        (None, _) => Err(Absent::Authority),
    }
}

/// `answer` is absent where the call was cancelled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match answer {
        Some(Ok(done)) => out == Ending::<T, E>::Done(done),
        Some(Err(error)) => out == Ending::<T, E>::Refused(error),
        None => out == Ending::<T, E>::Lost,
    },
))]
pub(super) fn ending<T, E>(answer: Option<Result<T, E>>) -> Ending<T, E> {
    match answer {
        Some(Ok(done)) => Ending::Done(done),
        Some(Err(error)) => Ending::Refused(error),
        None => Ending::Lost,
    }
}
