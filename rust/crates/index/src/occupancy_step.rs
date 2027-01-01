//! Which postings are occupancy, and how those of one place become its extent.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An extent that reaches from the first version to the last, with one more version in it.
pub open spec fn with_version(extent: (u64, u64), at: u64) -> (u64, u64) {
    (if at < extent.0 { at } else { extent.0 }, if at > extent.1 { at } else { extent.1 })
}

/// A payload of this length is the start of validity and then whole fingerprints of units.
pub open spec fn whole_units(payload: int) -> bool { payload >= 8 && (payload - 8) % 32 == 0 }

}

/// Whether a section key is that of a table's occupancy, which no declared projection generates anew.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> generation == 0 && same_identity))]
pub(super) fn is_family(generation: u64, same_identity: bool) -> bool {
    generation == 0 && same_identity
}

/// Whether a posting says that a put occupies its place. Occupancy is never retracted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> plus && whole_units(payload as int)))]
pub(super) fn is_put(plus: bool, payload: usize) -> bool {
    plus && payload >= 8 && (payload - 8) % 32 == 0
}

/// Whether a key names a place and nothing after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rest == 0))]
pub(super) fn ends_key(rest: usize) -> bool {
    rest == 0
}

/// Whether a put belongs to the selected generation of its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> generation <= at))]
pub(super) fn is_retained(at: u64, generation: u64) -> bool {
    generation <= at
}

/// Whether a frontier holds as many places as it may.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires held <= capacity,
    ensures out <==> held >= capacity,
))]
pub(super) fn is_full(held: usize, capacity: usize) -> bool {
    held == capacity
}

/// The extent of a place once one more of its versions is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == with_version(extent, at)))]
pub(super) fn widened(extent: (u64, u64), at: u64) -> (u64, u64) {
    let (first, last) = extent;
    (if at < first { at } else { first }, if at > last { at } else { last })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (full && beyond == Some(true)),
))]
pub(super) fn past_frontier(full: bool, beyond: Option<bool>) -> bool {
    full && matches!(beyond, Some(true))
}
