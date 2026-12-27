//! A bounded walk over the partners of one ranked join row.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn take_count(available: usize, most: usize) -> usize {
    if available > most { most } else { available }
}

pub open spec fn has_rows(available: usize) -> bool {
    available > 0
}

pub open spec fn left_to_take(count: usize, limit: usize) -> int {
    if count < limit { limit - count } else { 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_rows(available),
))]
pub(super) fn has_partner_count(available: usize) -> bool {
    available != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == take_count(available, most),
))]
pub(super) fn prefix_length(available: usize, most: usize) -> usize {
    if available < most { available } else { most }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == left_to_take(count, limit),
))]
pub(super) fn remaining(count: usize, limit: usize) -> usize {
    if count >= limit { 0 } else { limit - count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count < limit),
))]
pub(super) fn needs_partner(count: usize, limit: usize) -> bool {
    remaining(count, limit) > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == found@ && !out.1,
))]
pub(super) fn exhausted<T>(found: Vec<T>) -> (Vec<T>, bool) {
    (found, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == found@.push(partner),
))]
pub(super) fn append<T>(found: Vec<T>, partner: T) -> Vec<T> {
    let mut extended = found;
    extended.push(partner);
    extended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left < lefts@.len(),
    ensures out == lefts@[left as int],
))]
pub(super) fn bucket_at<'a, T>(lefts: &[Option<&'a T>], left: usize) -> Option<&'a T> {
    lefts[left]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (limit > 0),
))]
pub(super) fn can_page(limit: usize) -> bool {
    limit != 0
}
