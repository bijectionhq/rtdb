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

/// A stale producer or a replacement outside the held placement cannot deliver.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match candidate {
        Some((attachment, valid)) => if valid { Some(attachment) } else { None },
        None => None,
    },
))]
pub(super) fn delivery_candidate<A>(candidate: Option<(A, bool)>) -> Option<A> {
    match candidate {
        Some((attachment, true)) => Some(attachment),
        Some((_, false)) | None => None,
    }
}

/// A catalog miss and a different generation both leave delivery waiting for the producer's reopen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match lookup {
        Ok((attachment, true)) => Some(attachment),
        Ok((_, false)) | Err(_) => None,
    },
))]
pub(super) fn replacement<A, E>(lookup: Result<(A, bool), E>) -> Option<A> {
    match lookup {
        Ok(candidate) => delivery_candidate(Some(candidate)),
        Err(_) => None,
    }
}

#[cfg(test)]
#[test]
fn only_a_continuing_replacement_can_deliver() {
    assert_eq!(replacement::<u8, _>(Err(())), None);
    assert_eq!(replacement::<_, ()>(Ok((7, false))), None);
    assert_eq!(replacement::<_, ()>(Ok((7, true))), Some(7));
}

#[cfg(test)]
#[test]
fn delivery_keeps_only_a_valid_candidate() {
    assert_eq!(delivery_candidate::<u8>(None), None);
    assert_eq!(delivery_candidate(Some((7, false))), None);
    assert_eq!(delivery_candidate(Some((7, true))), Some(7));
}
