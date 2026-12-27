//! Framing and guard widths of authenticated conflict payloads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn payload(size: u64, limit: u64) -> bool { 0 < size && size <= limit }
pub open spec fn encodable(guard: usize, size: u64, limit: u64) -> bool {
    payload(size, limit) && guard <= u32::MAX
}
pub open spec fn restored(guard: u32, size: u64, limit: u64) -> Option<usize> {
    if payload(size, limit) { Some(guard as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 132,
))]
pub(crate) const fn header_bytes() -> usize {
    16 + 32 + 32 + 8 + 8 + 32 + 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1048576,
))]
pub(crate) const fn footprint_limit() -> u64 {
    1024 * 1024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size > 0),
))]
pub(crate) fn has_footprint(size: u64) -> bool {
    size != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (size <= limit),
))]
pub(crate) fn within_budget(size: u64, limit: u64) -> bool {
    size <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == payload(size, limit),
))]
pub(crate) fn valid_payload(size: u64, limit: u64) -> bool {
    has_footprint(size) && within_budget(size, limit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (guard <= u32::MAX),
))]
pub(crate) fn guard_fits(guard: usize) -> bool {
    guard <= u32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if guard <= u32::MAX { Some(guard as u32) } else { None },
))]
pub(crate) fn wire_guard(guard: usize) -> Option<u32> {
    if guard_fits(guard) { Some(guard as u32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == guard as usize,
))]
pub(crate) fn guard_index(guard: u32) -> usize {
    guard as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if encodable(guard, size, limit) { Some(guard as u32) } else { None },
))]
pub(crate) fn encode_guard(guard: usize, size: u64, limit: u64) -> Option<u32> {
    if valid_payload(size, limit) { wire_guard(guard) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == restored(guard, size, limit),
))]
pub(crate) fn decode_guard(guard: u32, size: u64, limit: u64) -> Option<usize> {
    if valid_payload(size, limit) { Some(guard_index(guard)) } else { None }
}

/// A failed preparation or row check cannot establish a definite miss.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> touched == Some(false)))]
pub(super) fn row_conflict(touched: Option<bool>) -> bool {
    !matches!(touched, Some(false))
}

/// Only a known expiry at or before the guard instant excludes a posting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> match (at, expires) {
        (Some(t), Some(end)) => end <= t,
        _ => false,
    },
))]
pub(super) fn posting_read(at: Option<i64>, expires: Option<i64>) -> bool {
    match (at, expires) {
        (Some(t), Some(end)) => t < end,
        _ => true,
    }
}

#[test]
fn unknown_evidence_cannot_clear_a_guard() {
    assert!(row_conflict(None));
    assert!(row_conflict(Some(true)));
    assert!(!row_conflict(Some(false)));
    assert!(posting_read(None, Some(1)));
    assert!(posting_read(Some(1), None));
    assert!(!posting_read(Some(1), Some(1)));
    assert!(posting_read(Some(1), Some(2)));
}
