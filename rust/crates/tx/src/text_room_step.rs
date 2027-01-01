//! Saturating row and term charges, per-place totals and the largest outgrown place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn cap(bytes: int) -> usize {
    if bytes > usize::MAX { usize::MAX } else { bytes as usize }
}

pub closed spec fn count_size(count: i128) -> usize {
    if count < 0 || count > usize::MAX { usize::MAX } else { count as usize }
}

pub open spec fn larger(a: usize, b: usize) -> usize { if a > b { a } else { b } }

pub open spec fn over(size: usize, room: usize) -> bool { size > room }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 <= count <= usize::MAX),
))]
pub(super) fn representable(count: i128) -> bool {
    count >= 0 && count <= usize::MAX as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count_size(count),
))]
pub(super) fn quantity(count: i128) -> usize {
    if representable(count) { count as usize } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cap(count_size(count) * each),
))]
pub(super) fn part(count: i128, each: usize) -> usize {
    match quantity(count).checked_mul(each) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cap(total + more),
))]
pub(super) fn combined(total: usize, more: usize) -> usize {
    if more > usize::MAX - total { usize::MAX } else { total + more }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cap(cap(count_size(rows) * row) + cap(count_size(terms) * term)),
))]
pub(super) fn index_bytes(rows: i128, terms: i128, row: usize, term: usize) -> usize {
    combined(part(rows, row), part(terms, term))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if reserved <= stored { stored - reserved } else { 0int },
))]
pub(super) fn available(stored: usize, reserved: usize) -> usize {
    if reserved <= stored { stored - reserved } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == over(size, room),
))]
pub(super) fn outgrown(size: usize, room: usize) -> bool {
    size > room
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == larger(held, size),
))]
pub(super) fn largest(held: usize, size: usize) -> usize {
    if held > size { held } else { size }
}
