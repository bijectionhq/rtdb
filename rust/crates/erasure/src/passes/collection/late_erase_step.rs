//! Root selection and damage handling before a late erase.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn owned<T>(owner: u128, db: u128, root: T) -> Option<T> {
    if db == owner { Some(root) } else { None }
}

pub open spec fn newer(at: u64, next: u64, digest_ge: bool) -> bool {
    next > at || (next == at && digest_ge)
}

pub open spec fn outcome<E>(taken: Result<(), E>, damaged: bool) -> Result<Option<E>, E> {
    match taken { Ok(()) => Ok(None), Err(e) => if damaged { Ok(Some(e)) } else { Err(e) } }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner == db),
))]
pub(crate) fn same_database(owner: u128, db: u128) -> bool {
    owner == db
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owned(owner, db, root),
))]
pub(crate) fn kept_root<T>(owner: u128, db: u128, root: T) -> Option<T> {
    if same_database(owner, db) { Some(root) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at == next { None } else { Some(next > at) },
))]
pub(crate) fn by_position(at: u64, next: u64) -> Option<bool> {
    if at == next { None } else { Some(next > at) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> newer(at, next, digest_ge),
))]
pub(crate) fn prefer_next(at: u64, next: u64, digest_ge: bool) -> bool {
    match by_position(at, next) { Some(later) => later, None => digest_ge }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if newer(held.0, next.0, digest_ge) { next } else { held },
))]
pub(crate) fn newest_root<T>(held: (u64, T), next: (u64, T), digest_ge: bool) -> (u64, T) {
    if prefer_next(held.0, next.0, digest_ge) { next } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if damaged { Ok(Some(error)) } else { Err(error) },
))]
pub(crate) fn take_error<E>(error: E, damaged: bool) -> Result<Option<E>, E> {
    if damaged { Ok(Some(error)) } else { Err(error) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == outcome(taken, damaged),
))]
pub(crate) fn take_result<E>(taken: Result<(), E>, damaged: bool) -> Result<Option<E>, E> {
    match taken { Ok(()) => Ok(None), Err(error) => take_error(error, damaged) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (complete is None),
))]
pub(crate) fn point_lost<T>(complete: Option<T>) -> bool {
    match complete { Some(_) => false, None => true }
}
