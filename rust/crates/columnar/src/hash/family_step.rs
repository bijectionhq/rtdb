//! Map field ordinals and direct addressing for unsliced and singleton families.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn width(first: usize, end: usize) -> int {
    if first < end { end - first } else { 0 }
}

pub open spec fn absolute(first: usize, at: usize) -> int {
    first + at
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> index == 0,
))]
pub(crate) fn is_key(index: usize) -> bool {
    index == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> index == 1,
))]
pub(crate) fn is_value(index: usize) -> bool {
    index == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if index < 2 { Some(index as u8) } else { None },
))]
pub(crate) fn entry_slot(index: usize) -> Option<u8> {
    if is_key(index) { Some(0) } else if is_value(index) { Some(1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> first == 0,
))]
pub(crate) fn unshifted(first: usize) -> bool {
    first == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> width(first, end) == 1,
))]
pub(crate) fn singleton(first: usize, end: usize) -> bool {
    first < end && end - first == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(n) => n == width(first, end),
        None => first != 0 && width(first, end) != 1,
    },
))]
pub(crate) fn direct_count(first: usize, end: usize) -> Option<usize> {
    if unshifted(first) { Some(end) }
    else if singleton(first, end) { Some(1) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at == 0,
))]
pub(crate) fn first_child(at: usize) -> bool {
    at == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(position) => position == absolute(first, at),
        None => first != 0 && at != 0,
    },
))]
pub(crate) fn direct_position(first: usize, at: usize) -> Option<usize> {
    if unshifted(first) { Some(at) }
    else if first_child(at) { Some(first) }
    else { None }
}
