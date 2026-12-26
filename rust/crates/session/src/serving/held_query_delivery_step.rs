//! Whether a held read can consult the newest root, and what its answer establishes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Action<A, L, E> {
    Inspect(A, L),
    Report(Finding<E>),
}

pub(crate) enum Finding<E> {
    NotHeld(E),
    LookupFailed(E),
    Known(Use),
}

pub(crate) enum Use {
    Reads,
    Replaced,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn request<A, L, E>(held: Result<A, E>, lost: L) -> Action<A, L, E> {
    match held {
        Ok(attachment) => Action::Inspect(attachment, lost),
        Err(error) => Action::Report(Finding::NotHeld(error)),
    }
}

pub(crate) open spec fn evidence<E>(result: Result<bool, E>) -> Finding<E> {
    match result {
        Ok(true) => Finding::Known(Use::Reads),
        Ok(false) => Finding::Known(Use::Replaced),
        Err(error) => Finding::LookupFailed(error),
    }
}

pub(crate) open spec fn answer<E>(finding: Finding<E>) -> Result<bool, E> {
    match finding {
        Finding::NotHeld(error) => Err(error),
        Finding::LookupFailed(error) => Err(error),
        Finding::Known(usage) => Ok(usage is Reads),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Action::<A, L, E>::Inspect(attachment, lost),
))]
pub(crate) fn inspect<A, L, E>(attachment: A, lost: L) -> Action<A, L, E> {
    Action::Inspect(attachment, lost)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Finding::NotHeld(error),
))]
pub(crate) fn not_held<E>(error: E) -> Finding<E> {
    Finding::NotHeld(error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == request(held, lost),
))]
pub(crate) fn plan<A, L, E>(held: Result<A, E>, lost: L) -> Action<A, L, E> {
    match held {
        Ok(attachment) => inspect(attachment, lost),
        Err(error) => Action::Report(not_held(error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Reads) <==> reads,
))]
pub(crate) fn file_use(reads: bool) -> Use {
    if reads { Use::Reads } else { Use::Replaced }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Finding::LookupFailed(error),
))]
pub(crate) fn lookup_failure<E>(error: E) -> Finding<E> {
    Finding::LookupFailed(error)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == evidence(result),
))]
pub(crate) fn observe<E>(result: Result<bool, E>) -> Finding<E> {
    match result {
        Ok(reads) => Finding::Known(file_use(reads)),
        Err(error) => lookup_failure(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (usage is Reads),
))]
pub(crate) fn still_used(usage: Use) -> bool {
    match usage { Use::Reads => true, Use::Replaced => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answer(finding),
))]
pub(crate) fn report<E>(finding: Finding<E>) -> Result<bool, E> {
    match finding {
        Finding::NotHeld(error) => Err(error),
        Finding::LookupFailed(error) => Err(error),
        Finding::Known(usage) => Ok(still_used(usage)),
    }
}
