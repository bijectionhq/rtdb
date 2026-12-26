//! Pure catalog page and binding decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn nullable(declared: bool, null_count: usize) -> bool {
    declared || null_count > 0
}

pub(crate) open spec fn widen(actual: bool, declared: bool) -> bool {
    !declared && actual
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (part as int * 4 + 512 > usize::MAX as int),
        out matches Some(n) ==> n as int == part as int * 4 + 512,
))]
pub(crate) fn trie_scratch(part: usize) -> Option<usize> {
    let scaled = match part.checked_mul(4) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(512)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (retained as int * 32 + 512 > usize::MAX as int),
        out matches Some(n) ==> n as int == retained as int * 32 + 512,
))]
pub(crate) fn type_scratch(retained: usize) -> Option<usize> {
    let scaled = match retained.checked_mul(32) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(512)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (children as int * 9 + 1 > usize::MAX as int),
        out matches Some(n) ==> n as int == children as int * 9 + 1,
))]
pub(crate) fn struct_null_bytes(children: usize) -> Option<usize> {
    let scaled = match children.checked_mul(9) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (names as int * 16 + 1024 > usize::MAX as int),
        out matches Some(n) ==> n as int == names as int * 16 + 1024,
))]
pub(crate) fn key_scratch(names: usize) -> Option<usize> {
    let scaled = match names.checked_mul(16) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(1024)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (prior as int + buffer as int * 4 > usize::MAX as int),
        out matches Some(n) ==> n as int == prior as int + buffer as int * 4,
))]
pub(crate) fn buffer_bound(prior: usize, buffer: usize) -> Option<usize> {
    let growth = match buffer.checked_mul(4) {
        Some(bytes) => bytes,
        None => return None,
    };
    prior.checked_add(growth)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed { Some(n) => n, None => i64::MAX },
))]
pub(crate) fn temporal_min(observed: Option<i64>) -> i64 {
    match observed { Some(n) => n, None => i64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed { Some(n) => n, None => i64::MIN },
))]
pub(crate) fn temporal_max(observed: Option<i64>) -> i64 {
    match observed { Some(n) => n, None => i64::MIN }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable(declared, null_count)),
))]
pub(crate) fn actual_nullable(declared: bool, null_count: usize) -> bool {
    declared || null_count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_type && !bottom),
))]
pub(crate) fn keep_logical(same_type: bool, bottom: bool) -> bool {
    same_type && !bottom
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (widen(actual, declared)),
))]
pub(crate) fn widen_logical(actual: bool, declared: bool) -> bool {
    actual && !declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retained <= reserved),
))]
pub(crate) fn fits_reservation(retained: usize, reserved: usize) -> bool {
    retained <= reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows == limit),
))]
pub(crate) fn page_full(rows: usize, limit: usize) -> bool {
    rows == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stored && !explicit),
))]
pub(crate) fn supply_default(stored: bool, explicit: bool) -> bool {
    stored && !explicit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if index < i32::MAX as usize { Some((index + 1) as i32) } else { None },
))]
pub(crate) fn ordinal_number(index: usize) -> Option<i32> {
    if index < i32::MAX as usize { Some((index + 1) as i32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first != next),
))]
pub(crate) fn size_conflict(first: i64, next: i64) -> bool {
    first != next
}
