//! Inclusive IID intersections and the ordered head's read-ahead window.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn overlap(a: (u128, u128), b: (u128, u128)) -> Option<(u128, u128)> {
    let lo = if a.0 >= b.0 { a.0 } else { b.0 };
    let hi = if a.1 <= b.1 { a.1 } else { b.1 };
    if lo <= hi { Some((lo, hi)) } else { None }
}

pub open spec fn needs_lookahead(ended: bool, buffered: bool) -> bool { !ended && !buffered }

pub open spec fn drained(ended: bool, pending: bool) -> bool { ended && !pending }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if a >= b { a } else { b },
))]
pub(crate) fn lower(a: u128, b: u128) -> u128 {
    if a < b { b } else { a }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if a <= b { a } else { b },
))]
pub(crate) fn upper(a: u128, b: u128) -> u128 {
    if a > b { b } else { a }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == overlap(a, b),
))]
pub(crate) fn intersection(a: (u128, u128), b: (u128, u128)) -> Option<(u128, u128)> {
    let lo = lower(a.0, b.0);
    let hi = upper(a.1, b.1);
    if hi >= lo { Some((lo, hi)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (share, slice) {
        (Some(a), Some(b)) => match overlap(a, b) { Some(r) => Some(Some(r)), None => None },
        (Some(_), None) => Some(share),
        (None, _) => Some(slice),
    },
))]
pub(crate) fn confine(share: Option<(u128, u128)>, slice: Option<(u128, u128)>) -> Option<Option<(u128, u128)>> {
    match (share, slice) {
        (None, None) => Some(None),
        (Some(range), None) | (None, Some(range)) => Some(Some(range)),
        (Some(a), Some(b)) => match intersection(a, b) {
            Some(range) => Some(Some(range)),
            None => None,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct < limit),
))]
pub(crate) fn window_has_room(distinct: usize, limit: usize) -> bool {
    distinct < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_lookahead(ended, buffered),
))]
pub(crate) fn prefetch(ended: bool, buffered: bool) -> bool {
    !ended && !buffered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining > 0),
))]
pub(crate) fn keep_pending(remaining: usize) -> bool {
    remaining != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> drained(ended, pending),
))]
pub(crate) fn exhausted(ended: bool, pending: bool) -> bool {
    ended && !pending
}
