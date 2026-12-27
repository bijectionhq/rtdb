//! What serves a range whose caller restores the order, and which index is asked first.
//!
//! `verification/verus/w35_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a range is read through.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Course {
    Scan,
    PrimaryKeys,
    /// The first ordered index that admits a restricted page, if any.
    Indexes,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the index of rank `one` is asked before the one of rank `other`.
pub open spec fn outranks(one: (usize, bool, usize), other: (usize, bool, usize)) -> bool {
    one.0 > other.0 || (one.0 == other.0 && ((one.1 && !other.1) || (one.1 == other.1 && one.2 > other.2)))
}

pub open spec fn rank_of(pinned: usize, bounded: bool, columns: usize) -> (usize, bool, usize) {
    (pinned, bounded, (usize::MAX - columns) as usize)
}

pub open spec fn leading_of(pinned: usize, columns: usize) -> Option<usize> {
    if columns == 0 { None } else if pinned < columns { Some(pinned) } else { Some((columns - 1) as usize) }
}

}

/// `served` says that the table is that of the predicate and can be read in the order of its keys, and `restricted` that the
/// predicate narrows those keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Scan <==> !served,
    out is PrimaryKeys <==> served && restricted,
    out is Indexes <==> served && !restricted,
))]
pub fn course(served: bool, restricted: bool) -> Course {
    if !served {
        Course::Scan
    } else if restricted {
        Course::PrimaryKeys
    } else {
        Course::Indexes
    }
}

/// The rank of an index: more pinned fields first, then a bound on the next field, then a shorter key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == rank_of(pinned, bounded, columns)))]
pub fn range_rank(pinned: usize, bounded: bool, columns: usize) -> (usize, bool, usize) {
    (pinned, bounded, usize::MAX - columns)
}

/// How many fields of the key stand before the order that is asked for. A key that is fixed whole keeps its last field in
/// the order, so that it stays on the ordered path.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leading_of(pinned, columns)))]
pub fn leading_fields(pinned: usize, columns: usize) -> Option<usize> {
    if columns == 0 {
        None
    } else if pinned < columns {
        Some(pinned)
    } else {
        Some(columns - 1)
    }
}
