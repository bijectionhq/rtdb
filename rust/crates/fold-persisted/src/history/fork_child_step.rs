//! Birth edge coordinates, loss rebasing and fork cap identity.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The step contracts bound each index.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Root frontier, cut version, system time and optional valid-time ceiling.
pub type Cap = (u64, u64, i64, Option<i64>);

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn predecessor(edge: Option<(u64, u64)>) -> Option<u64> {
    match edge { Some(pair) => Some(pair.0), None => None }
}

pub open spec fn frontier(edge: Option<(u64, u64)>) -> Option<u64> {
    match edge { Some(pair) => Some(pair.1), None => None }
}

pub open spec fn equivalent(a: Cap, b: Cap) -> bool {
    a.0 == b.0 && a.1 == b.1 && a.2 == b.2 && a.3 == b.3
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == predecessor(edge),
))]
pub(crate) fn root_lsn(edge: Option<(u64, u64)>) -> Option<u64> {
    match edge { Some((through, _)) => Some(through), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frontier(edge),
))]
pub(crate) fn root_version(edge: Option<(u64, u64)>) -> Option<u64> {
    match edge { Some((_, version)) => Some(version), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ancestors@.len() == 0 ==> out is None,
        ancestors@.len() > 0 ==> (out matches Some(parent) && *parent == ancestors@[0]),
))]
pub(crate) fn immediate_parent<T>(ancestors: &[T]) -> Option<&T> {
    if ancestors.is_empty() { None } else { Some(&ancestors[0]) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == database, out.1 == position,
))]
pub(crate) fn rebased(database: [u8; 16], position: u64) -> ([u8; 16], u64) {
    (database, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (a.0 == b.0 && a.1 == b.1),
))]
pub(crate) fn same_basis(a: Cap, b: Cap) -> bool {
    a.0 == b.0 && a.1 == b.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (a == b),
))]
pub(crate) fn same_valid_time(a: Option<i64>, b: Option<i64>) -> bool {
    match (a, b) {
        (Some(left), Some(right)) => left == right,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (a.2 == b.2 && a.3 == b.3),
))]
pub(crate) fn same_times(a: Cap, b: Cap) -> bool {
    a.2 == b.2 && same_valid_time(a.3, b.3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == equivalent(a, b),
))]
pub(crate) fn same_cap(a: Cap, b: Cap) -> bool {
    same_basis(a, b) && same_times(a, b)
}
