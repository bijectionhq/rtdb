//! Which instants an edit of a series reaches, when a sample ends, and which edits stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an edit still displaces after an erase took its own sample.
#[derive(Clone, Copy)]
pub(super) enum Kept {
    Instant(i64),
    /// From the first instant to the second, which it doesn't hold. Without a second it has no end.
    Span(i64, Option<i64>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `at` lies in `[from, to)`.
pub open spec fn in_span(from: i64, to: Option<i64>, at: i64) -> bool { from <= at && (to matches Some(end) ==> at < end) }

pub(super) open spec fn keeps(kept: Kept, at: i64) -> bool {
    match kept {
        Kept::Instant(only) => at == only,
        Kept::Span(from, to) => in_span(from, to, at),
    }
}

/// A sum of two instants that an `i64` holds.
pub open spec fn is_instant(sum: int) -> bool { i64::MIN <= sum <= i64::MAX }

}

/// Whether `at` lies in the inclusive bounds of an edit. One without bounds holds no instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (extent matches Some(bounds) && bounds.0 <= at <= bounds.1),
))]
pub(super) fn reaches(extent: Option<(i64, i64)>, at: i64) -> bool {
    match extent {
        Some((first, last)) => first <= at && at <= last,
        None => false,
    }
}

/// The instant after `at`. The last instant has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(next) ==> next == at + 1, out is None <==> at == i64::MAX,
))]
pub(super) fn next_instant(at: i64) -> Option<i64> {
    if at < i64::MAX { Some(at + 1) } else { None }
}

/// The instant that lies `after` behind `time`, or `None` where there is no such instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(end) ==> end == time + after, out is None <==> !is_instant(time + after),
))]
pub(super) fn expiry_at(time: i64, after: i64) -> Option<i64> {
    if after >= 0 {
        if time <= i64::MAX - after { Some(time + after) } else { None }
    } else {
        if time >= i64::MIN - after { Some(time + after) } else { None }
    }
}

/// The expiry of a sample that commits at `time`: the one that it has, or the one that its offset gives. The outer `None`
/// refuses an offset that leads to no instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        after is None ==> out == Some(by),
        after matches Some(offset) ==> out == (if is_instant(time + offset) { Some(Some((time + offset) as i64)) } else { None }),
))]
pub(super) fn committed_expiry(by: Option<i64>, after: Option<i64>, time: i64) -> Option<Option<i64>> {
    match after {
        None => Some(by),
        Some(offset) => match expiry_at(time, offset) {
            Some(end) => Some(Some(end)),
            None => None,
        },
    }
}

/// Whether a key has a length that is admitted. An empty one names nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 1 <= length <= most))]
pub(super) fn key_fits(length: usize, most: usize) -> bool {
    length > 0 && length <= most
}

/// Whether an erase took the key of an edit: it took the series, or it `reached` an edit whose key is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !nameless && (reached ==> !empty)))]
pub(super) fn key_is_lost(nameless: bool, reached: bool, empty: bool) -> bool {
    nameless || (reached && empty)
}

/// Whether a span holds an instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> in_span(from, to, from),
))]
pub(super) fn span_stands(from: i64, to: Option<i64>) -> bool {
    match to {
        Some(end) => from < end,
        None => true,
    }
}

/// Whether a put has the label of its edit, and its expiry in one form at most.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_label && (after is Some ==> by is None),
))]
pub(super) fn put_stands(same_label: bool, after: Option<i64>, by: Option<i64>) -> bool {
    same_label && (after.is_none() || by.is_none())
}

/// Whether a client may name a unit. The names of holds, of their preparations and of their sources are the system's.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits && !(hold || preparation || source),
))]
pub(super) fn unit_stands(fits: bool, hold: bool, preparation: bool, source: bool) -> bool {
    fits && !hold && !preparation && !source
}

/// What an edit keeps that still ends samples from `first` to `last`: these instants and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Instant <==> first == last,
        first <= last ==> forall|at: i64| #[trigger] keeps(out, at) == (first <= at <= last),
))]
pub(super) fn kept_extent(first: i64, last: i64) -> Kept {
    if first == last { Kept::Instant(first) } else { Kept::Span(first, next_instant(last)) }
}
