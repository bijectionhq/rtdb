//! Canonical loss tags, ordering and bounded counts for one erase.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn code(removed: bool) -> u32 {
    if removed { 2 } else { 1 }
}

pub open spec fn kind(tag: u32) -> Option<bool> {
    if tag == 1 { Some(false) } else if tag == 2 { Some(true) } else { None }
}

pub open spec fn before(a: u32, b: u32, earlier_hold: bool) -> bool {
    a < b || (a == b && earlier_hold)
}

pub open spec fn accumulated(total: u64, more: u64) -> int {
    if total + more > u64::MAX { u64::MAX as int } else { total + more }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == code(removed),
))]
pub(crate) fn loss_number(removed: bool) -> u32 {
    if removed { 2 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kind(tag),
))]
pub(crate) fn removed_kind(tag: u32) -> Option<bool> {
    match tag { 1 => Some(false), 2 => Some(true), _ => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accumulated(total, more),
))]
pub(crate) fn add_versions(total: u64, more: u64) -> u64 {
    if more > u64::MAX - total { u64::MAX } else { total + more }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> before(a, b, earlier_hold),
))]
pub(crate) fn ordered_pair(a: u32, b: u32, earlier_hold: bool) -> bool {
    a < b || (a == b && earlier_hold)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (previous < next),
))]
pub(crate) fn ascending(previous: u32, next: u32) -> bool {
    previous < next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lines <= max_lines && bytes <= max_bytes),
))]
pub(crate) fn report_fits(lines: usize, bytes: usize, max_lines: usize, max_bytes: usize) -> bool {
    lines <= max_lines && bytes <= max_bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind != code(false) || same_hold),
))]
pub(crate) fn hold_matches(kind: u32, same_hold: bool) -> bool {
    kind != 1 || same_hold
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matched && omissions_fit),
))]
pub(crate) fn places_fit(matched: bool, omissions_fit: bool) -> bool {
    matched && omissions_fit
}
