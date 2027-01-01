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

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(held + extra),
))]
pub(crate) fn charge(held: usize, extra: usize) -> usize {
    match held.checked_add(extra) { Some(total) => total, None => usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(count * size),
))]
pub(crate) fn slots(count: usize, size: usize) -> usize {
    match count.checked_mul(size) { Some(total) => total, None => usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(width * capped(header + capped(rows * (if word >= bytes { word } else { bytes })))),
))]
pub(crate) fn flat_storage(rows: usize, width: usize, header: usize, word: usize, bytes: usize) -> usize {
    let slot = if word > bytes { word } else { bytes };
    slots(width, charge(header, slots(rows, slot)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == capped(capped(capped(held + keys) + capped(rows * capped(4 * index))) + scratch),
))]
pub(crate) fn block_storage(held: usize, keys: usize, rows: usize, index: usize, scratch: usize) -> usize {
    let ordering = slots(rows, slots(4, index));
    charge(charge(charge(held, keys), ordering), scratch)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns > 0 && columns == types && columns == expressions),
))]
pub(crate) fn flat_shape(columns: usize, types: usize, expressions: usize) -> bool {
    columns != 0 && columns == types && types == expressions
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows == 0 || rows == 1),
))]
pub(crate) fn already_ordered(rows: usize) -> bool {
    rows < 2
}

#[cfg(test)]
mod block_tests {
    use super::*;

    #[test]
    fn block_estimates_include_headers_widest_slots_and_four_indices() {
        assert_eq!(flat_storage(3, 2, 8, 16, 24), 160);
        assert_eq!(flat_storage(3, 2, 8, 24, 16), 160);
        assert_eq!(block_storage(10, 160, 3, 8, 7), 273);
        assert_eq!(flat_storage(usize::MAX, 0, 8, 16, 24), 0);
        assert_eq!(flat_storage(usize::MAX, 1, 8, 16, 24), usize::MAX);
        assert_eq!(block_storage(usize::MAX, 1, 0, 8, 0), usize::MAX);
    }

    #[test]
    fn flat_batches_require_nonempty_aligned_metadata() {
        assert!(flat_shape(2, 2, 2));
        assert!(!flat_shape(0, 0, 0));
        assert!(!flat_shape(2, 1, 2));
        assert!(!flat_shape(2, 2, 1));
        assert!(already_ordered(1));
        assert!(!already_ordered(2));
    }
}
