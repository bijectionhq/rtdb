//! Local grouped admissions, fork selection and checkpoint coverage.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::checkpoint;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn visible(at: (i64, u64), cut: (i64, u64)) -> bool {
    at.0 < cut.0 || (at.0 == cut.0 && at.1 <= cut.1)
}

pub(crate) open spec fn complete(count: usize, included: bool) -> bool {
    count > 0 && included
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 0,
))]
pub(crate) fn empty(count: usize) -> bool {
    count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (section, group, at, live, None),
))]
pub(crate) fn local_key<S, G, A>(section: S, group: G, at: A, live: bool) -> (S, G, A, bool, Option<(u32, u64)>) {
    (section, group, at, live, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures merged is None ==> out == Ok(added),
        merged matches Some(result) ==> out == result,
))]
pub(crate) fn accumulated<T, E>(merged: Option<Result<T, E>>, added: T) -> Result<T, E> {
    match merged {
        None => Ok(added),
        Some(result) => result,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures split is None ==> out == Err(()),
        split matches Some(pair) ==> out == Ok(pair.0),
))]
pub(crate) fn fork_place<T, G>(split: Option<(T, G)>) -> Result<T, ()> {
    match split {
        None => Err(()),
        Some((place, _)) => Ok(place),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admitted { Some(entry) } else { None },
))]
pub(crate) fn selected<T>(admitted: bool, entry: T) -> Option<T> {
    if admitted { Some(entry) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (micros, version),
))]
pub(crate) fn coordinate(micros: i64, version: u64) -> (i64, u64) {
    (micros, version)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if visible(at, cut) { Some(entry) } else { None },
))]
pub(crate) fn at_cut<T>(at: (i64, u64), cut: (i64, u64), entry: T) -> Option<T> {
    selected(checkpoint::included(at, cut), entry)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if complete(count, included) { Ok(()) } else { Err(()) },
))]
pub(crate) fn validate_checkpoint(count: usize, included: bool) -> Result<(), ()> {
    if checkpoint::admits_checkpoint(!empty(count), included) {
        Ok(())
    } else {
        Err(())
    }
}
