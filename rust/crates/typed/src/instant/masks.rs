//! Which instants of a series the staged edits displaced.
//!
//! An edit displaces every start in its extent, whatever became of the edit itself. A read shows no committed sample that
//! starts at a displaced instant: the writer would otherwise see the value that it has replaced or removed. The ranges stand
//! apart, so only the last one that begins by an instant can hold it.
//!
//! [`Reduction`](super::Reduction) keeps the ranges in a map and finds the neighbours here named. The decisions over them
//! hold for all ranges that stand apart. `verification/verus/staged_masks` mounts this file.

#![allow(unexpected_cfgs)]

use super::displaced::{joined, past};
#[cfg(verus_keep_ghost)]
use super::displaced::within;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first instant and the last.
pub(crate) type Range = (i64, i64);

/// What a walk does with a committed start.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Start {
    Shown,
    /// An edit displaced it. The walk goes on in what is left of its window.
    Displaced(Option<(i64, i64)>),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The displaced ranges.
pub(crate) type Ranges = spec_fn((i64, i64)) -> bool;

pub(crate) open spec fn clear(a: (i64, i64), b: (i64, i64)) -> bool { a.1 < b.0 || b.1 < a.0 }

/// Each range is one, and no two share an instant.
pub(crate) open spec fn apart(ranges: Ranges) -> bool {
    &&& forall|a: (i64, i64)| #[trigger] ranges(a) ==> a.0 <= a.1
    &&& forall|a: (i64, i64), b: (i64, i64)| #[trigger] ranges(a) && #[trigger] ranges(b) && a != b ==> clear(a, b)
}

pub(crate) open spec fn held(ranges: Ranges, at: i64) -> bool {
    exists|a: (i64, i64)| #[trigger] ranges(a) && within(Some(a), at)
}

/// The last range that begins at `at` or before it.
pub(crate) open spec fn last_begun(ranges: Ranges, at: i64, found: Option<(i64, i64)>) -> bool {
    match found {
        Some(last) => ranges(last) && last.0 <= at && forall|a: (i64, i64)| #[trigger] ranges(a) && a.0 <= at ==> a.0 <= last.0,
        None => forall|a: (i64, i64)| #[trigger] ranges(a) ==> at < a.0,
    }
}

/// The first range that begins behind `at`.
pub(crate) open spec fn first_behind(ranges: Ranges, at: i64, found: Option<(i64, i64)>) -> bool {
    match found {
        Some(first) => ranges(first) && at < first.0 && forall|a: (i64, i64)| #[trigger] ranges(a) && at < a.0 ==> first.0 <= a.0,
        None => forall|a: (i64, i64)| #[trigger] ranges(a) ==> a.0 <= at,
    }
}

/// The walk comes to `a` before `b`.
pub(crate) open spec fn sooner(reverse: bool, a: i64, b: i64) -> bool { if reverse { b < a } else { a < b } }

}

/// The range that a new one becomes together with `nearest`, the last that begins by its end. None where the two are clear of
/// each other: then every other range is clear of the new one too, and it is put down as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires range.0 <= range.1, nearest matches Some(last) ==> last.0 <= last.1 && last.0 <= range.1,
    ensures
        out matches Some(whole) ==> {
            &&& nearest is Some
            &&& whole.0 <= whole.1
            &&& forall|at: i64| #[trigger] within(out, at) == (within(Some(range), at) || within(nearest, at))
        },
        out is None ==> forall|ranges: Ranges| apart(ranges) && #[trigger] last_begun(ranges, range.1, nearest)
            ==> forall|a: (i64, i64)| #[trigger] ranges(a) ==> clear(a, range),
))]
pub(super) fn taken_in(range: Range, nearest: Option<Range>) -> Option<Range> {
    let Some(last) = nearest else { return None };
    if last.1 < range.0 { return None; }
    Some(joined(range, last))
}

/// The range that holds `at`, of which `nearest` is the last that begins by it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nearest matches Some(last) ==> last.0 <= last.1 && last.0 <= at,
    ensures
        out matches Some(range) ==> out == nearest && range.0 <= at <= range.1,
        forall|ranges: Ranges| apart(ranges) && #[trigger] last_begun(ranges, at, nearest) ==> out is Some == held(ranges, at),
))]
fn holding(nearest: Option<Range>, at: i64) -> Option<Range> {
    let out = match nearest { Some(last) => if at <= last.1 { Some(last) } else { None }, None => None };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|ranges: Ranges| apart(ranges) && #[trigger] last_begun(ranges, at, nearest) implies out is Some == held(ranges, at) by {
            if let Some(last) = nearest { assert(ranges(last)); }
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nearest matches Some(last) ==> last.0 <= last.1 && last.0 <= at,
    ensures forall|ranges: Ranges| apart(ranges) && #[trigger] last_begun(ranges, at, nearest) ==> out == held(ranges, at),
))]
pub(super) fn masked(nearest: Option<Range>, at: i64) -> bool { holding(nearest, at).is_some() }

/// Judges the committed start `at`, the first that a walk meets in `lo..=hi`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires lo <= at <= hi, nearest matches Some(last) ==> last.0 <= last.1 && last.0 <= at,
    ensures
        forall|ranges: Ranges| apart(ranges) && #[trigger] last_begun(ranges, at, nearest) ==> out is Shown == !held(ranges, at),
        out matches Start::Displaced(rest) ==> {
            &&& (rest matches Some(left) ==> left.0 <= left.1)
            &&& forall|other: i64| #[trigger] within(rest, other) ==> lo <= other <= hi && sooner(reverse, at, other)
            // Nothing behind it is lost that no edit displaced.
            &&& forall|ranges: Ranges, other: i64| #[trigger] last_begun(ranges, at, nearest) && !#[trigger] held(ranges, other)
                && lo <= other <= hi && sooner(reverse, at, other) ==> within(rest, other)
        },
))]
pub(super) fn judge(nearest: Option<Range>, at: i64, lo: i64, hi: i64, reverse: bool) -> Start {
    let Some(range) = holding(nearest, at) else { return Start::Shown };
    let rest = past(lo, hi, range, reverse);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|ranges: Ranges, other: i64| #[trigger] last_begun(ranges, at, nearest) && !#[trigger] held(ranges, other)
            && lo <= other <= hi && sooner(reverse, at, other) implies within(rest, other) by {
            assert(ranges(range));
            assert(!within(Some(range), other));
        }
    }
    Start::Displaced(rest)
}

/// Where the run of instants ends that begins at `from`, which no range holds. `next` is the first range behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= hi, next matches Some(first) ==> from < first.0,
    ensures
        from <= out <= hi,
        forall|ranges: Ranges| apart(ranges) && #[trigger] first_behind(ranges, from, next) && !held(ranges, from) ==> {
            &&& forall|at: i64| from <= at <= out ==> !#[trigger] held(ranges, at)
            &&& (out < hi ==> held(ranges, (out + 1) as i64))
        },
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
pub(super) fn gap_end(next: Option<Range>, from: i64, hi: i64) -> i64 {
    let out = match next { Some(first) => if first.0 <= hi { first.0 - 1 } else { hi }, None => hi };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|ranges: Ranges| apart(ranges) && #[trigger] first_behind(ranges, from, next) && !held(ranges, from) implies
            (forall|at: i64| from <= at <= out ==> !#[trigger] held(ranges, at)) && (out < hi ==> held(ranges, (out + 1) as i64)) by {
            assert forall|at: i64| from <= at <= out implies !#[trigger] held(ranges, at) by {
                if held(ranges, at) {
                    let a = choose|a: (i64, i64)| #[trigger] ranges(a) && within(Some(a), at);
                    // It begins behind `from`, since it would hold that one otherwise.
                    if a.0 <= from { assert(within(Some(a), from)); }
                }
            }
            if out < hi {
                let first = next->Some_0;
                assert(ranges(first) && within(Some(first), (out + 1) as i64));
            }
        }
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const MIN: i64 = i64::MIN;
    const MAX: i64 = i64::MAX;

    #[test]
    fn a_range_takes_in_what_it_shares_an_instant_with() {
        assert_eq!([taken_in((3, 5), None), taken_in((3, 5), Some((1, 2))), taken_in((3, 5), Some((1, 3)))], [None, None, Some((1, 5))]);
        assert_eq!([taken_in((3, 5), Some((4, 9))), taken_in((MIN, MAX), Some((4, 9)))], [Some((3, 9)), Some((MIN, MAX))]);
    }

    #[test]
    fn a_displaced_start_leaves_what_lies_behind_its_range() {
        let range = Some((3, 5));
        assert_eq!([judge(None, 2, 0, 9, false), judge(range, 6, 0, 9, false), judge(range, 3, 0, 9, false), judge(range, 5, 0, 9, true)],
            [Start::Shown, Start::Shown, Start::Displaced(Some((6, 9))), Start::Displaced(Some((0, 2)))]);
        assert_eq!([judge(range, 4, 3, 5, false), judge(Some((MAX, MAX)), MAX, 0, MAX, false)], [Start::Displaced(None); 2]);
        assert!(masked(range, 5) && !masked(range, 6) && !masked(None, 5));
    }

    #[test]
    fn a_run_ends_ahead_of_the_next_range() {
        assert_eq!([gap_end(None, 1, 9), gap_end(Some((4, 5)), 1, 9), gap_end(Some((9, 9)), 1, 9), gap_end(Some((10, 12)), 1, 9)], [9, 3, 8, 9]);
    }
}
