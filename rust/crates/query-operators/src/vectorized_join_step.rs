//! Flat join eligibility, checked reservations and build-row chains.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Link { Start(u32), Extend(usize) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn allocation(size: int) -> Option<usize> {
    if 0 <= size <= usize::MAX { Some(size as usize) } else { None }
}

pub open spec fn buildable(boolean: bool, uniform: bool, rows: usize) -> bool {
    !boolean && uniform && rows <= 2147483647
}

pub open spec fn link(first: Option<usize>, row: usize) -> Link {
    match first {
        None => Link::Start(0),
        Some(head) => if row == head { Link::Start(1) } else { Link::Extend(head) },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0,
))]
pub(crate) fn nonempty(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if buildable(boolean, uniform, rows) { Some(rows as u32) } else { None },
))]
pub(crate) fn build_rows(boolean: bool, uniform: bool, rows: usize) -> Option<u32> {
    if boolean || !uniform || rows > i32::MAX as usize { None } else { Some(rows as u32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes { hashed } else { word },
))]
pub(crate) fn slot_width(bytes: bool, hashed: usize, word: usize) -> usize {
    if bytes { hashed } else { word }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(count * width),
))]
pub(crate) fn array_bytes(count: usize, width: usize) -> Option<usize> {
    count.checked_mul(width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allocation(rows + slots + 256),
))]
pub(crate) fn index_bytes(rows: usize, slots: usize) -> Option<usize> {
    match rows.checked_add(slots) {
        Some(total) => total.checked_add(256),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == link(first, row),
))]
pub(crate) fn row_link(first: Option<usize>, row: usize) -> Link {
    match first {
        None => Link::Start(0),
        Some(head) => if head == row { Link::Start(1) } else { Link::Extend(head) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < u32::MAX,
    ensures out == count + 1,
))]
pub(crate) fn next_count(count: u32) -> u32 {
    count + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if value { 1 } else { 0 },
))]
pub(crate) fn boolean_word(value: bool) -> u64 {
    if value { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same != Some(false),
))]
pub(crate) fn probe_kind(same: Option<bool>) -> bool {
    match same { None => true, Some(equal) => equal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> stored != probe,
))]
pub(crate) fn word_matches(stored: u64, probe: u64) -> bool {
    stored == probe
}
