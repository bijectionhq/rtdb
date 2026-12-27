//! Bounds of typed pages, learned routers and costed seeks.
//!
//! `verification/verus/w29_c17_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// One more than a count, held at the largest one.
pub open spec fn one_more(count: usize) -> usize {
    if count < usize::MAX { (count + 1) as usize } else { usize::MAX }
}

/// The sum of a window so far. A part that no count shows leaves it unknown for good.
pub open spec fn summed(total: Option<u64>, part: Option<u64>) -> Option<u64> {
    match (total, part) {
        (Some(held), Some(more)) => if held as nat + more as nat <= u64::MAX as nat { Some((held + more) as u64) } else { None },
        _ => None,
    }
}
}

/// How many entries a page asks for: one past its limit shows whether more are left.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == one_more(limit),
))]
pub(super) fn page_lookahead(limit: usize) -> usize {
    if limit < usize::MAX { limit + 1 } else { usize::MAX }
}

/// Whether a text read asks for published statistics: it has terms, and its window holds an instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!no_terms && from < to),
))]
pub(super) fn reads_epochs(no_terms: bool, from: i64, to: i64) -> bool {
    to > from && !no_terms
}

/// Whether the calibrated recall of a router needs the cell at `index` of its order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> index < calibrated,
))]
pub(super) fn cell_is_required(index: usize, calibrated: usize) -> bool {
    calibrated > index
}

/// Whether a population past the small bound waits for the first calibration of its router.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (awaiting && past_small_bound),
))]
pub(super) fn refuses_uncalibrated(awaiting: bool, past_small_bound: bool) -> bool {
    past_small_bound && awaiting
}

/// How many windows a seek can choose from: its static one and the alternatives.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == one_more(alternatives), out >= 1,
))]
pub(super) fn seek_candidates(alternatives: usize) -> usize {
    if alternatives < usize::MAX { alternatives + 1 } else { usize::MAX }
}

/// Whether a window holds no key at any place, which answers the seek without a read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> ranges == 0,
))]
pub(super) fn window_is_contradictory(ranges: usize) -> bool {
    ranges == 0
}

/// Adds one range to the count of a window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == summed(total, part),
))]
pub(super) fn seek_total(total: Option<u64>, part: Option<u64>) -> Option<u64> {
    match (total, part) {
        (Some(held), Some(more)) => if more <= u64::MAX - held { Some(held + more) } else { None },
        _ => None,
    }
}

/// Whether the count of a window ends early: it has lost, or its total is unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (loses || !counted),
))]
pub(super) fn stops_measuring(loses: bool, counted: bool) -> bool {
    if counted { loses } else { true }
}

/// Only staged rows in both the requested place and the valid slice count as examined.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !place || !valid))]
pub(super) fn counts_addition(place: bool, valid: bool) -> bool {
    place && valid
}

/// Both ordered comparisons must hold. An unordered bound satisfies neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !nonnegative || !within_diameter))]
pub(super) fn cosine_bound(nonnegative: bool, within_diameter: bool) -> bool {
    nonnegative && within_diameter
}

#[cfg(test)]
#[test]
fn vector_work_and_bounds_require_both_checks() {
    for pair in [(true, false), (false, true), (false, false), (true, true)] {
        assert_eq!(counts_addition(pair.0, pair.1), pair == (true, true));
    }
    for distance in [0.0_f64, 2.0, -0.5, 2.5, f64::NAN] {
        assert_eq!(cosine_bound(distance >= 0.0, distance <= 2.0), (0.0..=2.0).contains(&distance));
    }
}

/// A score must be ordered and finite before cursor pruning can hide any hit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !finite || !nonnegative))]
pub(super) fn text_score(finite: bool, nonnegative: bool) -> bool {
    finite && nonnegative
}

/// A temporal ordering needs slice starts except at a single valid instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !temporal || point))]
pub(super) fn ranks_slices(temporal: bool, point: bool) -> bool {
    temporal && !point
}

#[cfg(test)]
#[test]
fn text_scores_reject_infinity_and_temporal_ranges_bind_slices() {
    assert!(!text_score(false, true));
    assert!(!text_score(true, false));
    assert!(text_score(true, true));
    assert!(ranks_slices(true, false));
    assert!(!ranks_slices(true, true));
    assert!(!ranks_slices(false, false));
}
