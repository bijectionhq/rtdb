//! How far from a region an index seeks the rows that a test by distance can accept.
//!
//! The tests take a computed distance with its slack, and a cover has to reach as far as they accept. Both rest on one slack,
//! which stands here alone. `verification/verus/cover_reach` mounts this file.

#![allow(unexpected_cfgs)]

use super::places;
use crate::float::{greatest, lowered, over, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, less, margin, more, number, ordered_are_numbers, product};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The longest WGS84 geodesic: half a meridian, between antipodes.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const MAX_POINT_DISTANCE_METRES: f64 = 20_003_931.458_625_447;

/// PREMISE of every answer by a distance, stated here alone: a computed distance is off by no more than [`distance_slack`] of
/// itself. It rests on libm and on the series of the geodesic, and is tested, not proved.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const SLACK_METRES: f64 = 1e-3;
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const SLACK_RATIO: f64 = 1e-7;

/// An indexable predicate as a candidate cover sees it. A cover keeps every row that the predicate can accept, and refinement
/// still evaluates the predicate.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CoverPredicate {
    /// `intersects`, `covered_by` or `covers` against the region.
    Touches,
    /// `classify(position, region)` is "inside" or "uncertain", for a geometry or box region.
    Classify,
    /// A confidently inside position must have its reported centre inside.
    ClassifyInside,
    /// `distance(row, region)` is at most `distance_m`.
    Within { distance_m: f64 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The slack of a distance as it is rounded.
pub open spec fn slack_of(distance: f64, slack: f64) -> bool {
    exists|part: f64| #[trigger] product(SLACK_RATIO, distance, part) && more(SLACK_METRES, part, slack)
}

/// The distance less its slack is `nearest`.
pub open spec fn eased(distance: f64, slack: f64, nearest: f64) -> bool { slack_of(distance, slack) && less(distance, slack, nearest) }

/// The distance less its slack is within the limit.
pub open spec fn taken(distance: f64, limit: f64) -> bool {
    exists|slack: f64, nearest: f64| #[trigger] eased(distance, slack, nearest) && nearest.ieee_le(limit)
}

/// The distance less its slack is past the limit.
pub open spec fn refused(distance: f64, limit: f64) -> bool {
    exists|slack: f64, nearest: f64| #[trigger] eased(distance, slack, nearest) && !nearest.ieee_le(limit)
}

/// The farthest distance on the earth, or one from the least slack on that the test by `limit` refuses.
pub open spec fn past(limit: f64, reach: f64) -> bool {
    reach == MAX_POINT_DISTANCE_METRES || SLACK_METRES.ieee_le(reach) && refused(reach, limit)
}

}

/// The profile's distance tolerance: one millimetre plus 1e-7 of distance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures slack_of(distance, out)))]
pub fn distance_slack(distance: f64) -> f64 { raised(SLACK_METRES, times(SLACK_RATIO, distance)) }

/// Whether a computed boundary distance reaches `limit` metres under the profile's tolerance. [`distance_reach`] is its
/// inverse.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures if out { taken(distance, limit) } else { refused(distance, limit) },
))]
pub(crate) fn within_slack(distance: f64, limit: f64) -> bool {
    let slack = distance_slack(distance);
    let out = places::reaches(distance, slack, limit);
    #[cfg(verus_keep_ghost)]
    proof! {
        if out {
            let nearest = choose|o: f64| #[trigger] less(distance, slack, o) && o.ieee_le(limit);
            assert(eased(distance, slack, nearest));
        } else {
            let nearest = choose|o: f64| #[trigger] less(distance, slack, o) && !o.ieee_le(limit);
            assert(eased(distance, slack, nearest));
        }
    }
    out
}

/// A distance that no boundary has which [`within_slack`] accepts for `limit`: `d - (a + r * d) <= limit` exactly when
/// `d <= (limit + a) / (1 - r)`, and that is rounded, so it gets a millimetre more and is put to the test itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures past(limit, out)))]
pub fn distance_reach(limit: f64) -> f64 {
    let guess = raised(over(raised(limit, SLACK_METRES), lowered(1.0, SLACK_RATIO)), SLACK_METRES);
    #[cfg(verus_keep_ghost)]
    proof! { assert(1e-3f64.ieee_le(1e-3f64)) by (bit_vector); assert(number(SLACK_METRES)); }
    let guess = greatest(guess, SLACK_METRES);
    let slack = distance_slack(guess);
    let out = places::sought_to(guess, slack, limit, MAX_POINT_DISTANCE_METRES);
    #[cfg(verus_keep_ghost)]
    proof! {
        if out != MAX_POINT_DISTANCE_METRES {
            let nearest = choose|o: f64| #[trigger] less(guess, slack, o) && !o.ieee_le(limit);
            assert(eased(guess, slack, nearest));
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CoverPredicate {
    /// Equality uses the topology cover even when both shapes have no cells.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (empty && self is Touches)))]
    pub(crate) fn seeks_empty(self, empty: bool) -> bool {
        empty && matches!(self, Self::Touches)
    }

    /// The unknown-accuracy class contributes to topology and distance, never to positive classifications.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Touches || self is Within)))]
    pub(crate) fn seeks_unknown_accuracy(self) -> bool {
        matches!(self, Self::Touches | Self::Within { .. })
    }

    /// Metres beyond the region's bounds that hold every row that this predicate accepts when the row's accuracy is at most
    /// `accuracy_m` (zero for a shape). The rounding of a direction to its cell is held by the padding of each cell, not by
    /// these metres.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ieee(),
        ensures match self {
            CoverPredicate::Touches | CoverPredicate::ClassifyInside => out == 0.0f64,
            CoverPredicate::Classify => past(accuracy_m, out),
            CoverPredicate::Within { distance_m } => {
                &&& exists|slack: f64| #[trigger] slack_of(distance_m, slack) && more(distance_m, slack, out)
                &&& number(distance_m) && (forall|slack: f64| #[trigger] slack_of(distance_m, slack) ==> margin(slack))
                        ==> distance_m.ieee_le(out)
            },
        },
    ))]
    pub fn reach(self, accuracy_m: f64) -> f64 {
        match self {
            // Membership and touching are decided exactly on the directions, and a position that is told as inside has its
            // centre inside.
            Self::Touches | Self::ClassifyInside => 0.0,
            // `classify` and `classify_box` report "uncertain" through `within_slack(boundary, accuracy)`, and a position
            // outside the region is no farther from its bounds than from its boundary.
            Self::Classify => distance_reach(accuracy_m),
            // `distance` is attained by points of both operands, so it never reports under their separation; the slack absorbs
            // rounding.
            Self::Within { distance_m } => raised(distance_m, distance_slack(distance_m)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_distance_that_the_test_accepts_is_past_the_reach() {
        for limit in [0.0, 5e-324, 1e-3, 1.0, 10.0, 1e3, 1e6, 1.9e7, MAX_POINT_DISTANCE_METRES] {
            let reach = distance_reach(limit);
            assert!(reach == MAX_POINT_DISTANCE_METRES || !within_slack(reach, limit), "{limit}");
            assert!(limit <= reach && reach <= limit * (1.0 + 2e-7) + 3e-3, "{limit} {reach}");
            assert!(limit <= CoverPredicate::Within { distance_m: limit }.reach(0.0));
        }
    }

    /// The premise of the law `what_is_accepted_is_in_reach`, on neighbours at every scale.
    #[test]
    fn a_greater_distance_less_its_slack_is_no_smaller() {
        let mut distance = SLACK_METRES;
        while distance < 4e7 {
            let mut one = distance;
            for _ in 0..64 {
                let next = f64::from_bits(one.to_bits() + 1);
                assert!(one - distance_slack(one) <= next - distance_slack(next), "{one}");
                one = next;
            }
            distance *= 1.01;
        }
    }
}
