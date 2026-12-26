//! What the entries of an Arrow array are charged, and which rows of a nested array they reach.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What `count` entries of `width` bytes and the `held` bytes that they point at take together.
pub open spec fn charged(count: int, width: int, held: int) -> int { count * width + held }

/// The items of the rows from `start` up to `end`, where each row has `width` of them.
pub open spec fn items(start: int, end: int, width: int) -> (int, int) { (start * width, end * width) }

}

/// The declared width of a fixed-size cell. None is negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> width >= 0,
        out matches Some(cells) ==> cells as int == width as int,
))]
pub(super) fn declared_width(width: i32) -> Option<usize> {
    if width < 0 { None } else { Some(width as usize) }
}

/// The bytes of `count` entries of `width` bytes, and of what they point at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> charged(count as int, width as int, held as int) > usize::MAX as int,
        out matches Some(bytes) ==> bytes as int == charged(count as int, width as int, held as int),
))]
pub(super) fn entry_bytes(count: usize, width: usize, held: usize) -> Option<usize> {
    match count.checked_mul(width) {
        Some(entries) => entries.checked_add(held),
        None => None,
    }
}

/// The half-open span of the items that the rows from `start` up to `end` of a fixed-size list hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> start as int * width as int <= usize::MAX as int && end as int * width as int <= usize::MAX as int,
        out matches Some(span) ==> (span.0 as int, span.1 as int) == items(start as int, end as int, width as int),
))]
pub(super) fn item_span(start: usize, end: usize, width: usize) -> Option<(usize, usize)> {
    match (start.checked_mul(width), end.checked_mul(width)) {
        (Some(first), Some(past)) => Some((first, past)),
        _ => None,
    }
}

/// The half-open span from `first` to `last`, with both in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> last < usize::MAX,
        out matches Some(span) ==> span.0 == first && span.1 as int == last as int + 1,
))]
pub(super) fn through(first: usize, last: usize) -> Option<(usize, usize)> {
    if last == usize::MAX { None } else { Some((first, last + 1)) }
}
