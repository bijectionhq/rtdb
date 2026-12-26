//! Database binding order, public names and secret read outcomes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn delivered<T, E>(answer: Result<T, Option<E>>) -> Result<Option<T>, E> {
    match answer {
        Ok(key) => Ok(Some(key)),
        Err(None) => Ok(None),
        Err(Some(error)) => Err(error),
    }
}

pub open spec fn completed<T, E>(end: Result<(), E>, opened: Option<T>) -> Result<T, Option<E>> {
    match end {
        Err(error) => Err(Some(error)),
        Ok(()) => match opened { Some(key) => Ok(key), None => Err(None) },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == purpose, out@[1] == database,
))]
pub(crate) fn derivation_parts<T>(purpose: T, database: T) -> [T; 2] {
    [purpose, database]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (database, record),
))]
pub(crate) fn wrapping_parts<T>(database: T, record: T) -> (T, T) {
    (database, record)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 16 ==> #[trigger] out@[i] == tag@[i],
))]
#[allow(clippy::indexing_slicing, reason = "Both arrays contain the entire prefix.")]
pub(crate) fn public_name(tag: &[u8; 32]) -> [u8; 16] {
    let mut name = [0u8; 16];
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] name@[j] == tag@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        name[i] = tag[i];
        i += 1;
    }
    name
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cached { Some((key, _)) => Some(key), None => None },
))]
pub(crate) fn cached_key<T, D>(cached: Option<(T, D)>) -> Option<T> {
    match cached { Some((held, _)) => Some(held), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == delivered::<T, E>(Err(failure)),
))]
pub(crate) fn absent_or_failed<T, E>(failure: Option<E>) -> Result<Option<T>, E> {
    match failure { Some(error) => Err(error), None => Ok(None) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match answer {
        Ok((key, _)) => Ok(Some(key)),
        Err(failure) => delivered::<T, E>(Err(failure)),
    },
))]
pub(crate) fn served<T, D, E>(answer: Result<(T, D), Option<E>>) -> Result<Option<T>, E> {
    match answer {
        Ok((key, _)) => Ok(Some(key)),
        Err(failure) => absent_or_failed(failure),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == completed(end, opened),
))]
pub(crate) fn finish<T, E>(end: Result<(), E>, opened: Option<T>) -> Result<T, Option<E>> {
    match end {
        Err(error) => Err(Some(error)),
        Ok(()) => match opened {
            Some(key) => Ok(key),
            None => Err(None),
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record {
        Ok(Some(bytes)) => Some(Ok(bytes)), Ok(None) => None, Err(error) => Some(Err(error)),
    },
))]
pub(crate) fn read_record<T, E>(record: Result<Option<T>, E>) -> Option<Result<T, E>> {
    match record {
        Ok(Some(bytes)) => Some(Ok(bytes)),
        Ok(None) => None,
        Err(error) => Some(Err(error)),
    }
}
