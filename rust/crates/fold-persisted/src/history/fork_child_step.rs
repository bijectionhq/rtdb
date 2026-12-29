//! Birth edge coordinates, loss rebasing and fork cap identity.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The step contracts bound each index.")]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Root frontier, cut version, system time and optional valid-time ceiling.
pub type Cap = (u64, u64, i64, Option<i64>);

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn frontier(edge: Option<(u64, u64)>) -> Option<u64> {
    match edge { Some(pair) => Some(pair.1), None => None }
}

pub open spec fn equivalent(a: Cap, b: Cap) -> bool {
    a.0 == b.0 && a.1 == b.1 && a.2 == b.2 && a.3 == b.3
}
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

/// A replacement can keep a parent cut even after it loses the edge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match parent { Some(cut) if has_edge => cut, _ => 0u64 },
))]
pub(super) fn inherited_end(has_edge: bool, parent: Option<u64>) -> u64 {
    match (has_edge, parent) {
        (true, Some(cut)) => cut,
        _ => 0,
    }
}

/// The root's own batch is outside the inherited prefix only for a strictly earlier cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (root == Some(version) && (parent matches Some(cut) && cut < version)),
))]
pub(super) fn root_above_cut(root: Option<u64>, parent: Option<u64>, version: u64) -> bool {
    match (root, parent) {
        (Some(frontier), Some(cut)) => frontier == version && cut < version,
        _ => false,
    }
}

/// Preserve the exact inherited floor for the refusal, including on an edge-free replacement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (parent matches Some(floor) && position < floor),
    out is Some ==> out == parent,
))]
pub(super) fn blocking_birth(parent: Option<u64>, position: u64) -> Option<u64> {
    match parent {
        Some(floor) if position < floor => Some(floor),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (same_parent || in_ancestors),
))]
pub(super) fn fresh_child(same_parent: bool, in_ancestors: bool) -> bool {
    !same_parent && !in_ancestors
}

/// The log position and version can differ on a fork of a fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> edge == (through, version),
))]
pub(super) fn edge_matches(edge: (u64, u64), through: u64, version: u64) -> bool {
    edge.0 == through && edge.1 == version
}

/// A foreign database is incomparable, even at the same numeric position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (order == Some(Ordering::Less) || order == Some(Ordering::Equal)),
))]
pub(super) fn root_covers(order: Option<Ordering>) -> bool {
    match order {
        Some(Ordering::Less) | Some(Ordering::Equal) => true,
        None | Some(Ordering::Greater) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (order is Some && order != Some(Ordering::Greater) && time <= root_time),
))]
pub(super) fn cut_covered(order: Option<Ordering>, time: i64, root_time: i64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        match order {
            Some(Ordering::Less) | Some(Ordering::Equal) | Some(Ordering::Greater) | None => {}
        }
    }
    root_covers(order) && time <= root_time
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
