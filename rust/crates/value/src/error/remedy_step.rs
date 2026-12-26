//! Which remedy a refusal carries, and which one its reader takes from the context.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn accepted<T, E>(result: Result<T, E>) -> Option<T> {
    match result { Ok(value) => Some(value), Err(_) => None }
}

pub(super) open spec fn entry_of<K, V>(key: K, value: Option<V>) -> Option<(K, V)> {
    match value { Some(held) => Some((key, held)), None => None }
}

pub(super) open spec fn read<T, E>(entry: Option<Result<T, E>>) -> Option<T> {
    match entry { Some(result) => accepted(result), None => None }
}
}

/// A remedy that has no such form is left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(result),
))]
#[inline]
pub(super) fn formed<T, E>(result: Result<T, E>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == entry_of(key, value),
))]
#[inline]
pub(super) fn keyed<K, V>(key: K, value: Option<V>) -> Option<(K, V)> {
    match value {
        Some(held) => Some((key, held)),
        None => None,
    }
}

/// What a refusal adds to its context. A remedy that cannot be written adds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == entry_of(key, accepted(encoded)),
))]
#[inline]
pub(super) fn context_entry<K, V, E>(key: K, encoded: Result<V, E>) -> Option<(K, V)> {
    keyed(key, formed(encoded))
}

/// A refusal without the entry has no remedy, and one with an unknown entry has none that this node can name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == read(entry),
))]
#[inline]
pub(super) fn held_remedy<T, E>(entry: Option<Result<T, E>>) -> Option<T> {
    match entry {
        Some(result) => formed(result),
        None => None,
    }
}
