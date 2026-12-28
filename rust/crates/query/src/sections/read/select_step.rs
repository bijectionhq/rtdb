//! Which rows a page selects, what it is charged for, and what a membership selector may name.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A count that stops at the memory that an address reaches.
pub(super) open spec fn capped(bytes: int) -> int {
    if bytes <= usize::MAX { bytes } else { usize::MAX as int }
}

/// Whether an end of a range that is given fits.
pub(super) open spec fn end_fits(end: Option<bool>) -> bool {
    end != Some(false)
}
}

/// Whether a page passes over a row, where `follows` says whether the row comes after the cursor that the page begins at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> follows == Some(false),
))]
pub(super) fn is_passed(follows: Option<bool>) -> bool {
    match follows {
        Some(follows) => !follows,
        None => false,
    }
}

/// The rows of a page and one more, which says whether the page ends the read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        limit < usize::MAX ==> out == limit + 1,
        limit == usize::MAX ==> out == limit,
))]
pub(super) fn with_next(limit: usize) -> usize {
    if limit < usize::MAX { limit + 1 } else { limit }
}

/// Two charges together. They stop at the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(one + other),
))]
pub(super) fn together(one: usize, other: usize) -> usize {
    if other > usize::MAX - one { usize::MAX } else { one + other }
}

/// Each retained registry interval owns the place, destination prefix and both ordered bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(header + place + prefix + lower + upper),
))]
pub(super) fn membership_bytes(header: usize, place: usize, prefix: usize, lower: usize, upper: usize) -> usize {
    let names = together(place, prefix);
    let bounds = together(lower, upper);
    together(header, together(names, bounds))
}

/// Whether a page goes on, so that it has a cursor: rows are left, and it has one to go on from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (left && taken > 0),
))]
pub(super) fn goes_on(left: bool, taken: usize) -> bool {
    left && taken > 0
}

/// Whether a selector of a whole key has a value for each column of its index, each of which `fits`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (values == columns && fits),
))]
pub(super) fn is_whole_key(values: usize, columns: usize, fits: bool) -> bool {
    values == columns && fits
}

/// Whether both ends of a range that are given fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (end_fits(lower) && end_fits(upper)),
))]
pub(super) fn ends_fit(lower: Option<bool>, upper: Option<bool>) -> bool {
    let low = match lower { Some(fits) => fits, None => true };
    let high = match upper { Some(fits) => fits, None => true };
    low && high
}

/// How many matches a page of pairs may still take. `None` where one read gave more than it was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> read <= left,
        out matches Some(rest) ==> rest + read == left,
))]
pub(super) fn pairs_left(left: usize, read: usize) -> Option<usize> {
    if read <= left { Some(left - read) } else { None }
}

/// The earlier of two instants at which an answer has to be read again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (one is None && other is None),
        out matches Some(first) ==> (one == Some(first) || other == Some(first)),
        one matches Some(at) ==> (out is Some && out->Some_0 <= at),
        other matches Some(at) ==> (out is Some && out->Some_0 <= at),
))]
pub(super) fn sooner(one: Option<i64>, other: Option<i64>) -> Option<i64> {
    match (one, other) {
        (Some(one), Some(other)) => if one <= other { Some(one) } else { Some(other) },
        (Some(one), None) => Some(one),
        (None, other) => other,
    }
}

/// What a scratch buffer still has to pay for before it holds `needed` bytes. `None` where it paid for them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> needed > paid,
        out matches Some(more) ==> paid + more == needed,
))]
pub(super) fn shortfall(paid: usize, needed: usize) -> Option<usize> {
    if needed > paid { Some(needed - paid) } else { None }
}

/// How many ranges a seek opens: each of its window at each place. They stop where no count reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(places * ranges),
))]
pub(super) fn seek_ranges(places: usize, ranges: usize) -> usize {
    match places.checked_mul(ranges) {
        Some(all) => all,
        None => usize::MAX,
    }
}

/// How many windows of a seek nobody counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        counted <= windows ==> out + counted == windows,
        counted > windows ==> out == 0,
))]
pub(super) fn uncounted(windows: usize, counted: usize) -> usize {
    if counted <= windows { windows - counted } else { 0 }
}
