//! How ranges of instants lie to each other, and where an instant goes in the radix tree over them.
//!
//! A node splits its instants at the highest bit in which they differ, so all of them share the `depth` bits above it. Two
//! instants that share fewer bits than that do not both lie below the node.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where an instant lies to a node.
#[derive(Clone, Copy)]
pub(super) enum Place {
    Before,
    After,
    /// It shares the bits that all instants of the node share.
    Below,
}

/// Whose label says whether a reader sees a run of samples.
#[allow(dead_code)]
#[derive(Clone, Copy)]
pub(super) enum Asked {
    /// No label is declared, and the access is asked for a row without one.
    Nobody,
    /// The place of the series is the label.
    Place,
    /// The samples differ in what they say, so each is asked.
    Each,
    /// The label that all samples of the run have.
    Run,
}

#[cfg(verus_keep_ghost)]
verus! {
/// `at` is an instant of the inclusive `range`.
pub(super) open spec fn within(range: (i64, i64), at: i64) -> bool { range.0 <= at <= range.1 }

/// No instant of two ranges that hold any is in both.
pub(super) open spec fn apart(one: (i64, i64), other: (i64, i64)) -> bool { other.1 < one.0 || one.1 < other.0 }

/// Every instant of `inner` is one of `outer`.
pub(super) open spec fn covers(outer: (i64, i64), inner: (i64, i64)) -> bool { outer.0 <= inner.0 && inner.1 <= outer.1 }
}

/// Whether the ends of a range hold an instant between them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> within((lo, hi), lo),
))]
pub(super) fn is_range(lo: i64, hi: i64) -> bool {
    lo <= hi
}

/// The end of the left part of a range whose right part begins at `right`. `None` where a part would be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> lo < right <= hi,
        out matches Some(end) ==> end + 1 == right,
))]
pub(super) fn left_end(lo: i64, hi: i64, right: i64) -> Option<i64> {
    if right <= lo || right > hi { return None; }
    Some(right - 1)
}

/// Whether a range that begins at `next` goes on right behind the end `hi` of another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (hi + 1 == next),
))]
pub(super) fn adjoins(hi: i64, next: i64) -> bool {
    hi < next && next - 1 == hi
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> apart(one, other),
))]
pub(super) fn excludes(one: (i64, i64), other: (i64, i64)) -> bool {
    other.1 < one.0 || one.1 < other.0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers(outer, inner),
))]
pub(super) fn contains(outer: (i64, i64), inner: (i64, i64)) -> bool {
    outer.0 <= inner.0 && inner.1 <= outer.1
}

/// Whether an instant that shares `shared` bits with a node of `depth` splits off above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (shared < depth),
))]
pub(super) fn splits_off(shared: u32, depth: u32) -> bool {
    shared < depth
}

/// Whether an instant below a node goes to its left child, with whose first instant it shares `shared` bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (shared > depth),
))]
pub(super) fn goes_left(shared: u32, depth: u32) -> bool {
    shared > depth
}

/// Where the instant `at` lies to a node of `depth` that begins at `lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Below <==> shared >= depth,
        out is Before <==> shared < depth && at < lo,
))]
pub(super) fn place(shared: u32, depth: u32, at: i64, lo: i64) -> Place {
    if !splits_off(shared, depth) {
        Place::Below
    } else if at < lo {
        Place::Before
    } else {
        Place::After
    }
}

/// Whether an instant comes strictly before the start of a run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at < start),
))]
pub(super) fn precedes(at: i64, start: i64) -> bool {
    at < start
}

/// Where the walk of a window that ends at `hi` goes on behind a gap that ends at `last`. `None` at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> last < hi,
        out matches Some(next) ==> next == last + 1,
))]
pub(super) fn behind(last: i64, hi: i64) -> Option<i64> {
    if last < hi { Some(last + 1) } else { None }
}

/// Who is asked whether a reader sees a run. `named` says that the declaration names a column, `placed` that it names the
/// place, `uniform` that the run has one label, and `listed` that the access lists the labels it admits.
#[allow(dead_code)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nobody <==> !named,
        out is Place <==> named && placed,
        out is Each <==> named && !placed && !uniform && listed,
))]
pub(super) fn asked(named: bool, placed: bool, uniform: bool, listed: bool) -> Asked {
    if !named {
        Asked::Nobody
    } else if placed {
        Asked::Place
    } else if !uniform && listed {
        Asked::Each
    } else {
        Asked::Run
    }
}

/// Whether the units of a run matter. Those of a run that is withheld as a whole do not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> admitted == Some(false),
))]
pub(super) fn asks_units(admitted: Option<bool>) -> bool {
    match admitted { Some(admitted) => admitted, None => true }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum RunVisit<T> { Skip, Offer(T), Split }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Skip) == (excluded || !alive),
    (out is Split) == (!excluded && alive && (!intact || units is None)),
    out matches RunVisit::Offer(held) ==> !excluded && alive && intact && units == Some(held),
))]
pub(super) fn visit_run<T>(excluded: bool, alive: bool, intact: bool, units: Option<T>) -> RunVisit<T> {
    if excluded || !alive { return RunVisit::Skip; }
    match units {
        Some(held) if intact => RunVisit::Offer(held),
        Some(_) | None => RunVisit::Split,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match children { None => None, Some(pair) => Some((common > depth, pair)) },
))]
pub(super) fn insert_left<T>(common: u32, depth: u32, children: Option<T>) -> Option<(bool, T)> {
    match children {
        Some(pair) => Some((goes_left(common, depth), pair)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == !retained,
))]
pub(super) fn check_closed(retained: bool) -> bool {
    !retained
}
