//! Saturating root accounting and the conditions for reporting a page or a memory shortage.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn total(left: usize, right: usize) -> usize {
    if left + right > usize::MAX { usize::MAX } else { (left + right) as usize }
}

pub open spec fn large(bytes: usize, threshold: usize) -> bool { bytes > threshold }

pub open spec fn shortage(room: bool, bytes: usize, threshold: usize) -> bool {
    !room && large(bytes, threshold)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sum + bytes <= usize::MAX,
))]
pub(crate) fn fits(sum: usize, bytes: usize) -> bool {
    bytes <= usize::MAX - sum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == total(sum, bytes),
))]
pub(crate) fn add_bytes(sum: usize, bytes: usize) -> usize {
    if fits(sum, bytes) { sum + bytes } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == total(total(schema, statistics), registers),
))]
pub(crate) fn root_bytes(schema: usize, statistics: usize, registers: usize) -> usize {
    add_bytes(add_bytes(schema, statistics), registers)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> large(bytes, threshold),
))]
pub(crate) fn large_page(bytes: usize, threshold: usize) -> bool {
    bytes > threshold
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if large(bytes, threshold) { largest } else { None },
))]
pub(crate) fn page_notice<T>(bytes: usize, threshold: usize, largest: Option<T>) -> Option<T> {
    if large_page(bytes, threshold) { largest } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> shortage(room, bytes, threshold),
))]
pub(crate) fn memory_notice(room: bool, bytes: usize, threshold: usize) -> bool {
    !room && large_page(bytes, threshold)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match error {
        Some((true, reason)) => Some(reason),
        Some((false, _)) | None => None,
    },
))]
pub(crate) fn unreadable<T>(error: Option<(bool, T)>) -> Option<T> {
    match error {
        Some((true, reason)) => Some(reason),
        Some((false, _)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> detail_bytes > 0,
))]
pub(crate) fn raise_incident(detail_bytes: usize) -> bool {
    detail_bytes != 0
}
