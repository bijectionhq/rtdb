//! Pool refusal context admission and the fields visible without database-list access.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Fields<W> = (W, Option<[u8; 16]>, Option<i64>, bool);

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn accepted<T, E>(result: Result<T, E>) -> Option<T> {
    match result { Ok(value) => Some(value), Err(_) => None }
}

pub(super) open spec fn stripped<W>(fields: Fields<W>) -> Fields<W> {
    (fields.0, None, fields.2, fields.3)
}

pub(super) open spec fn visible<W>(need: Option<Fields<W>>) -> Option<Fields<W>> {
    match need { Some(fields) => Some(stripped(fields)), None => None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(result),
))]
#[inline]
pub(super) fn successful<T, E>(result: Result<T, E>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match value { Some(v) => Some((key, v)), None => None },
))]
#[inline]
pub(super) fn named<K, V>(key: K, value: Option<V>) -> Option<(K, V)> {
    match value {
        Some(v) => Some((key, v)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match encoded { Ok(v) => Some((key, v)), Err(_) => None },
))]
#[inline]
pub(super) fn context_entry<K, V, E>(key: K, encoded: Result<V, E>) -> Option<(K, V)> {
    named(key, successful(encoded))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match entry { Some(result) => accepted(result), None => None },
))]
#[inline]
pub(super) fn decoded<T, E>(entry: Option<Result<T, E>>) -> Option<T> {
    match entry {
        Some(result) => successful(result),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None,
))]
#[inline]
pub(super) fn hide_database(_database: Option<[u8; 16]>) -> Option<[u8; 16]> {
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next, draining),
))]
#[inline]
pub(super) fn public_status(next: Option<i64>, draining: bool) -> (Option<i64>, bool) {
    (next, draining)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stripped(fields),
))]
#[inline]
pub(super) fn redact<W>(fields: Fields<W>) -> Fields<W> {
    let (work, database, next, draining) = fields;
    let status = public_status(next, draining);
    (work, hide_database(database), status.0, status.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visible(need),
))]
#[inline]
pub(super) fn redacted<W>(need: Option<Fields<W>>) -> Option<Fields<W>> {
    match need {
        Some(fields) => Some(redact(fields)),
        None => None,
    }
}
