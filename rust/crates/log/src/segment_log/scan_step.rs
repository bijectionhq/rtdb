//! Inclusive log scan bounds and page requests, including the full u64 range.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn span(start: u64, end: u64) -> int {
    if start <= end { end - start + 1 } else { 0 }
}

pub open spec fn width(start: u64, end: u64, capacity: usize) -> int {
    if span(start, end) < capacity { span(start, end) } else { capacity as int }
}

pub open spec fn request(start: u64, end: u64, from: u64, count: usize, capacity: usize) -> bool {
    start <= from && from <= end && count > 0 && count == width(from, end, capacity)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (span(start, end) > 0),
))]
pub(crate) fn ordered(start: u64, end: u64) -> bool {
    start <= end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end,
    ensures out == span(start, end),
))]
pub(crate) fn inclusive_count(start: u64, end: u64) -> u128 {
    end as u128 - start as u128 + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == span(start, end),
))]
pub(crate) fn positions(start: u64, end: u64) -> u128 {
    if ordered(start, end) { inclusive_count(start, end) } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if span(start, end) > 0 { Some(start) } else { None },
))]
pub(crate) fn first_position(start: u64, end: u64) -> Option<u64> {
    if positions(start, end) == 0 { None } else { Some(start) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start <= from && from <= end),
))]
pub(crate) fn within(start: u64, end: u64, from: u64) -> bool {
    start <= from && ordered(from, end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left < capacity { left as int } else { capacity as int },
))]
pub(crate) fn capped(left: u128, capacity: usize) -> usize {
    if left < capacity as u128 { left as usize } else { capacity }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width(from, end, capacity),
))]
pub(crate) fn page_width(from: u64, end: u64, capacity: usize) -> usize {
    capped(positions(from, end), capacity)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && count == width(from, end, capacity)),
))]
pub(crate) fn full_request(from: u64, end: u64, count: usize, capacity: usize) -> bool {
    count != 0 && count == page_width(from, end, capacity)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> request(start, end, from, count, capacity),
))]
pub(crate) fn request_matches(start: u64, end: u64, from: u64, count: usize, capacity: usize) -> bool {
    within(start, end, from) && full_request(from, end, count, capacity)
}
