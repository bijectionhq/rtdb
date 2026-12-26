//! Where a contribution parts, and the ordinals that its parts keep.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many slots a named condition takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if present { 1usize } else { 0usize }))]
pub(super) fn occupancy(present: bool) -> usize {
    if present { 1 } else { 0 }
}

/// Both halves in order. The second one is the larger if the count is odd.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0@ == items@.subrange(0, (items@.len() / 2) as int),
        out.1@ == items@.subrange((items@.len() / 2) as int, items@.len() as int),
))]
pub(super) fn halves<T>(items: &[T]) -> (&[T], &[T]) {
    items.split_at(items.len() / 2)
}

/// The ordinal of the slot that has `before` slots between it and `first`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first + before <= usize::MAX,
    ensures out == first + before,
))]
pub(super) fn behind(first: usize, before: usize) -> usize {
    first + before
}

/// The greatest ordinal of a run of `width` slots, which no run without slots has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first + width <= usize::MAX,
    ensures
        out is None <==> width == 0,
        out matches Some(last) ==> last == first + width - 1,
))]
pub(super) fn last_ordinal(first: usize, width: usize) -> Option<usize> {
    if width == 0 { None } else { Some(behind(first, width - 1)) }
}
