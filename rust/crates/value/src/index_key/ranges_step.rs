//! Where a range that starts at or after another one meets it, and what the two hold together.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs, clippy::len_zero)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use crate::lex;
use crate::lex_native;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// No key lies between a range that ends at `end` and one that starts at `lo`. An empty end is above every key.
pub open spec fn meets(end: Seq<u8>, lo: Seq<u8>) -> bool {
    end.len() == 0 || !lex::before(end, lo)
}

/// Some key lies below `hi` and not below `end`.
pub open spec fn passes(end: Seq<u8>, hi: Seq<u8>) -> bool {
    end.len() != 0 && (hi.len() == 0 || lex::before(end, hi))
}
}

/// Whether an end stands for no upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> end@.len() == 0,
))]
pub(super) fn is_unbounded(end: &[u8]) -> bool {
    end.len() == 0
}

/// Whether a range that ends at `end` leaves no gap before one that starts at `lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> meets(end@, lo@),
))]
pub(super) fn touches(end: &[u8], lo: &[u8]) -> bool {
    is_unbounded(end) || !matches!(lex_native::compare(end, lo), Ordering::Less)
}

/// Whether the end `hi` lies above the end `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> passes(end@, hi@),
))]
pub(super) fn ends_later(end: &[u8], hi: &[u8]) -> bool {
    !is_unbounded(end) && (is_unbounded(hi) || matches!(lex_native::compare(end, hi), Ordering::Less))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ranges@.len() == 0,
))]
pub(super) fn holds_none<T>(ranges: &[T]) -> bool {
    ranges.len() == 0
}

/// The one element, where there is no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(range) => ranges@.len() == 1 && *range == ranges@[0],
        None => ranges@.len() != 1,
    },
))]
pub(super) fn sole<T>(ranges: &[T]) -> Option<&T> {
    if ranges.len() == 1 { Some(&ranges[0]) } else { None }
}
