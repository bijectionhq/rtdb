//! Sort reservations, type cache eviction and total-order eligibility.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fits(bytes: int) -> Option<usize> {
    if bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn evicts(count: usize) -> bool {
    16 == count
}

pub open spec fn retained(bytes: int) -> int {
    if bytes * 17 > usize::MAX { usize::MAX as int } else { bytes * 17 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(count * width),
))]
pub(crate) fn array_bytes(count: usize, width: usize) -> Option<usize> {
    count.checked_mul(width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(2 * scratch + 256),
))]
pub(crate) fn ordinal_bytes(scratch: usize) -> Option<usize> {
    match scratch.checked_add(scratch) {
        Some(both) => both.checked_add(256),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(base + payload),
))]
pub(crate) fn retained_bytes(base: usize, payload: usize) -> Option<usize> {
    base.checked_add(payload)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(bytes as int),
))]
pub(crate) fn type_reservation(bytes: usize) -> usize {
    match bytes.checked_mul(17) { Some(total) => total, None => usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(16 * bound + 4096),
))]
pub(crate) fn join_bytes(bound: usize) -> Option<usize> {
    match bound.checked_mul(16) {
        Some(work) => work.checked_add(4096),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (observed == declared),
))]
pub(crate) fn same_width(observed: usize, declared: usize) -> bool {
    observed == declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == evicts(count),
))]
pub(crate) fn evict_oldest(count: usize) -> bool {
    count == 16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!may_refuse && (!exact || !inexact)),
))]
pub(crate) fn consistent(may_refuse: bool, exact: bool, inexact: bool) -> bool {
    !may_refuse && !(exact && inexact)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(capacity * width + 256),
))]
pub(crate) fn type_array_bytes(capacity: usize, width: usize) -> Option<usize> {
    match array_bytes(capacity, width) {
        Some(array) => array.checked_add(256),
        None => None,
    }
}
