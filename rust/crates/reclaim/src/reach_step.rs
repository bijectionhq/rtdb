//! Reader selection, projection bounds and stable ids for the lineage walk.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Readers {
    Any,
    OtherThan(u128),
    Live,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn excluded(scope: Readers, member: u128) -> bool {
    scope matches Readers::OtherThan(db) && db == member
}

pub open spec fn assigned(known: Option<u64>, next: usize) -> u64 {
    match known { Some(id) => id, None => next as u64 }
}

pub open spec fn bounds<T>(roots: Option<T>, births: Option<T>) -> Option<(T, T)> {
    match (roots, births) {
        (Some(a), Some(b)) => Some((a, b)),
        (Some(a), None) => Some((a, a)),
        (None, Some(b)) => Some((b, b)),
        (None, None) => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match scope { Readers::OtherThan(db) => Some(db), Readers::Any | Readers::Live => None },
))]
pub(crate) fn omitted(scope: Readers) -> Option<u128> {
    match scope {
        Readers::OtherThan(db) => Some(db),
        Readers::Any | Readers::Live => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == excluded(scope, member),
))]
pub(crate) fn exclude_member(scope: Readers, member: u128) -> bool {
    match omitted(scope) { Some(db) => db == member, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scope is Live),
))]
pub(crate) fn only_living(scope: Readers) -> bool {
    matches!(scope, Readers::Live)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounds(roots, births),
))]
pub(crate) fn reading_bounds<T: Copy>(roots: Option<T>, births: Option<T>) -> Option<(T, T)> {
    match (roots, births) {
        (None, None) => None,
        (Some(root), Some(birth)) => Some((root, birth)),
        (Some(one), None) | (None, Some(one)) => Some((one, one)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == next as int,
))]
pub(crate) fn fresh_id(next: usize) -> u64 {
    next as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == assigned(known, next),
))]
pub(crate) fn member_number(known: Option<u64>, next: usize) -> u64 {
    match known { Some(id) => id, None => fresh_id(next) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known is None { Some(member) } else { None },
))]
pub(crate) fn new_member<T>(known: Option<u64>, member: T) -> Option<T> {
    match known { None => Some(member), Some(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == assigned(known, next),
        out.1 == if known is None { Some(member) } else { None },
))]
pub(crate) fn assignment<T>(known: Option<u64>, next: usize, member: T) -> (u64, Option<T>) {
    (member_number(known, next), new_member(known, member))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match probe { None => Ok(true), Some(answer) => answer },
))]
pub(crate) fn follow_edge<E>(probe: Option<Result<bool, E>>) -> Result<bool, E> {
    match probe { Some(answer) => answer, None => Ok(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match first { Some(member) => member, None => start },
))]
pub(crate) fn missing_member<T>(first: Option<T>, start: T) -> T {
    match first { Some(member) => member, None => start }
}
