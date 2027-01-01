//! Page shape, predecessor linkage and admission at the retention floor.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn floor_only(ordinal: u64, floor: u64) -> bool {
    ordinal == 0 && floor > 0
}

pub open spec fn linked(ordinal: u64, zero_digest: bool) -> bool {
    (ordinal == 0) == zero_digest
}

pub open spec fn valid(ordinal: u64, floor: u64, children: usize, limit: usize, zero_digest: bool) -> bool {
    children <= limit && (children != 0 || floor_only(ordinal, floor)) && linked(ordinal, zero_digest)
}

pub open spec fn admitted(version: u64, floor: u64) -> bool {
    floor <= version
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordinal == 0,
))]
pub(super) fn first_page(ordinal: u64) -> bool {
    ordinal == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> floor_only(ordinal, floor),
))]
pub(super) fn can_be_empty(ordinal: u64, floor: u64) -> bool {
    first_page(ordinal) && floor != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> children <= limit,
))]
pub(super) fn within_capacity(children: usize, limit: usize) -> bool {
    children <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (children <= limit && (children > 0 || floor_only(ordinal, floor))),
))]
pub(super) fn valid_children(ordinal: u64, floor: u64, children: usize, limit: usize) -> bool {
    within_capacity(children, limit) && (children > 0 || can_be_empty(ordinal, floor))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> linked(ordinal, zero_digest),
))]
pub(super) fn valid_link(ordinal: u64, zero_digest: bool) -> bool {
    first_page(ordinal) == zero_digest
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> valid(ordinal, floor, children, limit, zero_digest),
))]
pub(super) fn page_shape(ordinal: u64, floor: u64, children: usize, limit: usize, zero_digest: bool) -> bool {
    valid_children(ordinal, floor, children, limit) && valid_link(ordinal, zero_digest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected == origin && shape),
))]
pub(super) fn accept_page(expected: u128, origin: u128, shape: bool) -> bool {
    shape && expected == origin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> admitted(version, floor),
))]
pub(super) fn allows_cut(version: u64, floor: u64) -> bool {
    version >= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> pending + visited < capacity,
))]
pub(crate) fn can_discover(pending: usize, visited: usize, capacity: usize) -> bool {
    visited < capacity && pending < capacity - visited
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if last == visit { None } else { Some(visit) },
))]
pub(crate) fn visit_stamp(last: usize, visit: usize) -> Option<usize> {
    if last == visit { None } else { Some(visit) }
}
