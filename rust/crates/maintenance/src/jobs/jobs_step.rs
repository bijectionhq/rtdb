//! Planning coordinates, worker reply admission and frame sizes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded(frontier: u64, through: u64) -> Option<u64> {
    if frontier != through { Some(frontier) } else { None }
}

pub open spec fn decoded(wire: Option<u64>, through: u64) -> u64 {
    match wire { Some(version) => version, None => through }
}

pub open spec fn in_scope(database: bool, table: bool) -> bool { database && table }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if at > minimum { Some(at) } else { None },
))]
pub(super) fn compaction_horizon(at: i64, minimum: i64) -> Option<i64> {
    if at > minimum { Some(at) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decoded(wire, through),
))]
pub(super) fn read_frontier(wire: Option<u64>, through: u64) -> u64 {
    match wire {
        Some(version) => version,
        None => through,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == encoded(frontier, through),
))]
pub(super) fn write_frontier(frontier: u64, through: u64) -> Option<u64> {
    if frontier == through { None } else { Some(frontier) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (named == 0 && unusable),
))]
pub(super) fn refuse_inputs(named: usize, unusable: bool) -> bool {
    named == 0 && unusable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && kind && tries),
))]
pub(super) fn derived_match(table: bool, kind: bool, tries: bool) -> bool {
    table && kind && tries
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (in_scope(database, table)),
))]
pub(super) fn reply_scope(database: bool, table: bool) -> bool {
    database && table
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scope && operation && manifest && root),
))]
pub(super) fn successor_matches(scope: bool, operation: bool, manifest: bool, root: bool) -> bool {
    scope && operation && manifest && root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (replacement || successor),
))]
pub(super) fn unexpected_cold(replacement: bool, successor: bool) -> bool {
    replacement || successor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length <= limit),
))]
pub(super) fn frame_fits(length: usize, limit: u32) -> bool {
    length <= limit as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if length <= limit { Some(length as u32) } else { None },
))]
pub(super) fn frame_length(length: usize, limit: u32) -> Option<u32> {
    if frame_fits(length, limit) { Some(length as u32) } else { None }
}
