//! Presence, order and pairing of persisted definitions and hold fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn named<S>(schema: S, table: S) -> (Option<S>, Option<S>) {
    (Some(schema), Some(table))
}

pub open spec fn clock(first: i64, second: i64) -> (i64, i64) { (first, second) }

pub open spec fn read_clock<E>(first: Result<i64, E>, second: Result<i64, E>) -> Result<(i64, i64), E> {
    match first {
        Err(e) => Err(e),
        Ok(a) => match second { Err(e) => Err(e), Ok(b) => Ok(clock(a, b)) },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(floor),
))]
pub(crate) fn definition_floor(floor: i64) -> Option<i64> {
    Some(floor)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(crate) fn has_definitions(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == named(schema, name),
))]
pub(crate) fn table_fields<S>(schema: S, name: S) -> (Option<S>, Option<S>) {
    (Some(schema), Some(name))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match catalog { Some(value) => Ok(value), None => Err(()) },
))]
pub(crate) fn retain_catalog<T>(catalog: Option<T>) -> Result<T, ()> {
    match catalog { Some(value) => Ok(value), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(table), Some(iid)),
))]
pub(crate) fn publication_fields<T>(table: u32, iid: T) -> (Option<u32>, Option<T>) {
    (Some(table), Some(iid))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock(observed_at, floor),
))]
pub(crate) fn edit_clock(observed_at: i64, floor: i64) -> (i64, i64) {
    (observed_at, floor)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock(valid_at, expires_at),
))]
pub(crate) fn retain_clock(valid_at: i64, expires_at: i64) -> (i64, i64) {
    (valid_at, expires_at)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == read_clock(first, second),
))]
pub(crate) fn read_times<E>(first: Result<i64, E>, second: Result<i64, E>) -> Result<(i64, i64), E> {
    match first {
        Err(e) => Err(e),
        Ok(a) => match second { Err(e) => Err(e), Ok(b) => Ok((a, b)) },
    }
}
