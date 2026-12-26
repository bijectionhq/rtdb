//! Projection of stored positions and valid-time bounds into signed index events.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn positioned(at: Option<(i64, u64)>, commit: u32) -> (u64, u64) {
    match at {
        Some((tx, order)) => (if tx > 0 { tx as u64 } else { 0u64 }, order),
        None => (0u64, commit as u64),
    }
}

pub open spec fn replaced(erase: bool, valid: (i64, i64)) -> (i64, i64) {
    if erase { (i64::MIN, i64::MAX) } else { valid }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tx > 0,
    ensures out == tx,
))]
fn source_version(tx: i64) -> u64 {
    tx as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == positioned(at, 0).0,
))]
pub(crate) fn transaction(at: Option<(i64, u64)>) -> u64 {
    match at {
        Some((tx, _)) => if tx > 0 { source_version(tx) } else { 0 },
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == positioned(at, commit).1,
))]
pub(crate) fn ordinal(at: Option<(i64, u64)>, commit: u32) -> u64 {
    match at {
        Some((_, order)) => order,
        None => commit as u64,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == positioned(at, commit),
))]
pub(crate) fn coordinates(at: Option<(i64, u64)>, commit: u32) -> (u64, u64) {
    (transaction(at), ordinal(at, commit))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (system, positioned(at, commit).0, positioned(at, commit).1),
))]
pub(crate) fn version_fields(system: i64, at: Option<(i64, u64)>, commit: u32) -> (i64, u64, u64) {
    let (version, order) = coordinates(at, commit);
    (system, version, order)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if erase { i64::MIN } else { lower },
))]
pub(crate) fn lower_bound(erase: bool, lower: i64) -> i64 {
    if erase { i64::MIN } else { lower }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if erase { i64::MAX } else { upper },
))]
pub(crate) fn upper_bound(erase: bool, upper: i64) -> i64 {
    if erase { i64::MAX } else { upper }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == replaced(erase, valid),
))]
pub(crate) fn replacement(erase: bool, valid: (i64, i64)) -> (i64, i64) {
    (lower_bound(erase, valid.0), upper_bound(erase, valid.1))
}
