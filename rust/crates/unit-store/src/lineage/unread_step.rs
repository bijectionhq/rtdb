//! Disposal coverage, evidence and repeat-write decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn contains_range(low: u64, high: u64, from: u64, through: u64) -> bool {
    from >= low && high >= through
}

pub open spec fn same_pass(recorded: u64, end: u64, subset: bool) -> bool {
    subset && recorded == end
}

pub open spec fn needs_write(present: Option<bool>) -> bool {
    present != Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_pass(recorded, end, subset),
))]
pub(crate) fn covers_pass(recorded: u64, end: u64, subset: bool) -> bool {
    recorded == end && subset
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> contains_range(low, high, from, through),
))]
pub(crate) fn covers_range(low: u64, high: u64, from: u64, through: u64) -> bool {
    low <= from && through <= high
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stored == requested,
))]
pub(crate) fn names_database(stored: u128, requested: u128) -> bool {
    stored == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> member != database,
))]
pub(crate) fn is_ancestor(member: u128, database: u128) -> bool {
    member != database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unreadable > 0,
))]
pub(crate) fn carries_loss(unreadable: usize) -> bool {
    unreadable > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_write(equal),
))]
pub(crate) fn write_needed(equal: Option<bool>) -> bool {
    match equal {
        None => true,
        Some(same) => !same,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if database == stored { Some(record) } else { None },
))]
pub(crate) fn checked_record<T>(database: u128, stored: u128, record: T) -> Option<T> {
    if names_database(stored, database) { Some(record) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record {
        Some((n, incident)) => if n > 0 { Some(incident) } else { None },
        None => None,
    },
))]
pub(crate) fn loss_evidence<T>(record: Option<(usize, T)>) -> Option<T> {
    match record {
        Some((count, incident)) => if carries_loss(count) { Some(incident) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> stored,
))]
pub(crate) fn write_result(stored: bool) -> Option<()> {
    if stored { Some(()) } else { None }
}
