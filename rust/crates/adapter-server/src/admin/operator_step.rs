//! Operator target checks, edit replies and pool retirement admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn nonzero(id: u128) -> bool { id != 0 }

pub open spec fn canonical_node(id: u128, canonical: bool) -> bool {
    nonzero(id) && canonical
}

pub open spec fn edited<T>(result: Result<T, Option<T>>) -> (bool, Option<T>) {
    match result { Ok(value) => (true, Some(value)), Err(held) => (false, held) }
}

pub open spec fn revision_of(revision: Option<u64>) -> u64 {
    match revision { Some(value) => value, None => 0 }
}

pub open spec fn drain(mode: i32, empty: i32, begin: i32) -> Option<bool> {
    if mode == empty { Some(false) } else if mode == begin { Some(true) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nonzero(id)),
))]
pub(crate) fn database(id: u128) -> bool {
    id != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == canonical_node(id, canonical),
))]
pub(crate) fn node(id: u128, canonical: bool) -> bool {
    database(id) && canonical
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == edited(result),
))]
pub(crate) fn edit_reply<T>(result: Result<T, Option<T>>) -> (bool, Option<T>) {
    match result {
        Ok(value) => (true, Some(value)),
        Err(held) => (false, held),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == revision_of(revision),
))]
pub(crate) fn reply_revision(revision: Option<u64>) -> u64 {
    match revision { None => 0, Some(value) => value }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_writer_epoch),
))]
pub(crate) fn current_request(has_writer_epoch: bool) -> bool {
    !has_writer_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == drain(mode, empty, begin),
))]
pub(crate) fn begin_drain(mode: i32, empty: i32, begin: i32) -> Option<bool> {
    if mode == empty {
        Some(false)
    } else if mode == begin {
        Some(true)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!has_authorization),
))]
pub(crate) fn chain_only(has_authorization: bool) -> bool {
    !has_authorization
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded { Some(reason) => reason, None => fallback },
))]
pub(crate) fn refusal<T>(decoded: Option<T>, fallback: T) -> T {
    match decoded { None => fallback, Some(reason) => reason }
}
