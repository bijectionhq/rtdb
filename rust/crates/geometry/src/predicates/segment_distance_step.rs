//! Where a fraction lies on an arc, when two arcs meet, and how a golden-section search narrows to the nearest point.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, lowered, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, less, more, product};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a fraction lies on its arc. The ends are given back exactly.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Place {
    Start,
    End,
    Within,
}

/// The next probe to measure and the other probe's retained (fraction, distance) pair.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refinement {
    Resolved,
    MeasureLower { interval: (f64, f64), kept: (f64, f64) },
    MeasureUpper { interval: (f64, f64), kept: (f64, f64) },
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn fraction_of(fraction: f64) -> bool { 0.0f64.ieee_le(fraction) && fraction.ieee_le(1.0f64) }

pub(super) open spec fn placed(fraction: f64) -> Place {
    if fraction.ieee_le(0.0f64) { Place::Start } else if 1.0f64.ieee_le(fraction) { Place::End } else { Place::Within }
}

/// `out` is `ratio` of the width of the interval.
pub open spec fn inset_by(lo: f64, hi: f64, ratio: f64, out: f64) -> bool {
    exists|width: f64| #[trigger] less(hi, lo, width) && product(ratio, width, out)
}

/// `out` is what the interval measures on an arc of `length`.
pub open spec fn measures(lo: f64, hi: f64, length: f64, out: f64) -> bool {
    exists|width: f64| #[trigger] less(hi, lo, width) && product(width, length, out)
}

/// The interval that is left when the search goes on in its lower or its upper part.
pub open spec fn part(cuts: (f64, f64, f64, f64), lower: bool) -> (f64, f64) {
    if lower { (cuts.0, cuts.2) } else { (cuts.1, cuts.3) }
}

}

/// Whether the fraction lies in [0, 1]. NaN does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == fraction_of(fraction)))]
pub(super) fn is_fraction(fraction: f64) -> bool {
    at_most(0.0, fraction) && at_most(fraction, 1.0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == placed(fraction)))]
pub(super) fn place_on(fraction: f64) -> Place {
    if at_most(fraction, 0.0) {
        Place::Start
    } else if at_most(1.0, fraction) {
        Place::End
    } else {
        Place::Within
    }
}

/// The place on a geodesic. None for a fraction off it, and its start where both ends are one point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out is None <==> !fraction_of(fraction),
        out matches Some(place) ==> place == (if one_point { Place::Start } else { placed(fraction) }),
))]
pub(super) fn geodesic_place(fraction: f64, one_point: bool) -> Option<Place> {
    if !is_fraction(fraction) {
        None
    } else if one_point {
        Some(Place::Start)
    } else {
        Some(place_on(fraction))
    }
}

/// Whether two ends are too far apart to have one geodesic.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == limit.ieee_le(distance)))]
pub(super) fn is_antipodal(distance: f64, limit: f64) -> bool {
    at_most(limit, distance)
}

/// Whether an end of one arc, told by its equality with each end of the other, is a vertex of both.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first.0 || first.1 || second.0 || second.1),
))]
pub(super) fn shares_vertex(first: (bool, bool), second: (bool, bool)) -> bool {
    first.0 || first.1 || second.0 || second.1
}

/// Whether the sign of a crossing says that the arcs cross inside both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sign > 0))]
pub(super) fn crosses(sign: i8) -> bool {
    sign > 0
}

/// How far the probes of an interval lie from its ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures inset_by(lo, hi, ratio, out)))]
pub(super) fn inset(lo: f64, hi: f64, ratio: f64) -> f64 {
    let width = lowered(hi, lo);
    times(ratio, width)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|step: f64| #[trigger] inset_by(lo, hi, ratio, step) && less(hi, step, out),
))]
pub(super) fn lower_probe(lo: f64, hi: f64, ratio: f64) -> f64 {
    let step = inset(lo, hi, ratio);
    lowered(hi, step)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|step: f64| #[trigger] inset_by(lo, hi, ratio, step) && more(lo, step, out),
))]
pub(super) fn upper_probe(lo: f64, hi: f64, ratio: f64) -> f64 {
    let step = inset(lo, hi, ratio);
    raised(lo, step)
}

/// What is left of the search, on an arc of `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures measures(lo, hi, length, out)))]
pub(super) fn left_to_search(lo: f64, hi: f64, length: f64) -> f64 {
    let width = lowered(hi, lo);
    times(width, length)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == left.ieee_le(resolution)))]
pub(super) fn is_resolved(left: f64, resolution: f64) -> bool {
    at_most(left, resolution)
}

/// Whether the least distance lies in the lower part: the lower probe is no farther than the upper one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == at_lower.ieee_le(at_upper)))]
pub(super) fn keeps_lower(at_lower: f64, at_upper: f64) -> bool {
    at_most(at_lower, at_upper)
}

/// The interval that the search goes on in. `cuts` are its start, its two probes and its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == part(cuts, lower)))]
pub(super) fn narrowed(cuts: (f64, f64, f64, f64), lower: bool) -> (f64, f64) {
    let (start, at_lower, at_upper, end) = cuts;
    if lower { (start, at_upper) } else { (at_lower, end) }
}

/// Stop at the resolution boundary. A tie keeps the lower probe as the new upper probe.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == if left.ieee_le(resolution) {
        Refinement::Resolved
    } else if distances.0.ieee_le(distances.1) {
        Refinement::MeasureLower { interval: (cuts.0, cuts.2), kept: (cuts.1, distances.0) }
    } else {
        Refinement::MeasureUpper { interval: (cuts.1, cuts.3), kept: (cuts.2, distances.1) }
    },
))]
pub(super) fn refine(
    cuts: (f64, f64, f64, f64), distances: (f64, f64), left: f64, resolution: f64,
) -> Refinement {
    if is_resolved(left, resolution) {
        return Refinement::Resolved;
    }
    let lower = keeps_lower(distances.0, distances.1);
    let interval = narrowed(cuts, lower);
    if lower {
        Refinement::MeasureLower { interval, kept: (cuts.1, distances.0) }
    } else {
        Refinement::MeasureUpper { interval, kept: (cuts.2, distances.1) }
    }
}
