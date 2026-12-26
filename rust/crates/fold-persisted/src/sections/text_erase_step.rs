//! Text erase coverage, projection and mandatory wire fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded_revision(revision: u32) -> Option<u32> { Some(revision) }

pub open spec fn accepts(wire: Option<u32>, revision: u32) -> bool {
    wire == Some(revision)
}

pub open spec fn retains(leaves: bool) -> bool { !leaves }

pub open spec fn named(labels: Option<usize>) -> bool { labels is Some }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn has_sources(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> named(labels),
))]
pub(crate) fn covers_section(labels: Option<usize>) -> bool {
    labels.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (membership == Some(true)),
))]
pub(crate) fn covers_place(membership: Option<bool>) -> bool {
    matches!(membership, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retains(leaves),
))]
pub(crate) fn keep_place(leaves: bool) -> bool {
    !leaves
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(database),
))]
pub(crate) fn wire_database(database: [u8; 16]) -> Option<[u8; 16]> {
    Some(database)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires version > 0,
    ensures out == (Some(version), Some(clock)),
))]
pub(crate) fn wire_cut(version: u64, clock: i64) -> (Option<u64>, Option<i64>) {
    (Some(version), Some(clock))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == encoded_revision(revision),
))]
pub(crate) fn wire_revision(revision: u32) -> Option<u32> {
    Some(revision)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> accepts(wire, revision),
))]
pub(crate) fn accept_revision(wire: Option<u32>, revision: u32) -> bool {
    match wire { Some(id) => id == revision, None => false }
}
