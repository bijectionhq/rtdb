use crate::float::{ieee, in_order, less, margin, number, one_is_at_most, ordered_are_numbers};
use crate::reach::{CoverPredicate, MAX_POINT_DISTANCE_METRES, eased, past, refused, slack_of, taken, within_slack};
use crate::matrix::{Predicate as TopologyPredicate, apart_cells, evaluate_matrix};
use crate::selection::{Predicate, rankable, within_radius};
use vstd::prelude::*;

verus! {

/// A matching pair of nonempty shapes with no common point cannot be filtered by touching cells.
fn apart_matches_scan_the_place(left: (i8, i8), right: (i8, i8), outside: i8, operation: TopologyPredicate)
    requires left.0 >= 0, right.0 >= 0,
{
    let cells = apart_cells(left, right, outside);
    let accepted = evaluate_matrix(cells, left.0, right.0, operation);
    let apart = operation.apart(false, false);
    assert(operation.says(cells, left.0, right.0) == accepted);
    assert(accepted == apart);
    let cover = Predicate::Topology(operation).cover_predicate();
    assert(accepted == (cover is None));
    if let Some(predicate) = cover {
        let sought = predicate.seeks_unknown_accuracy();
        assert(sought);
        let empty = predicate.seeks_empty(true);
        assert(empty);
    }
}

/// Ordering by a reported centre affects refinement, never the reach of a bounded nearest search.
fn bounded_nearest_seeks_the_distance_cover(radius: f64, reported_center: bool) {
    let nearest = Predicate::Nearest { radius_m: Some(radius), reported_center };
    let within = Predicate::WithinDistance(radius);
    let cover = nearest.cover_predicate();
    let distance = within.cover_predicate();
    assert(cover == distance && cover is Some);
    let sought = cover.unwrap().seeks_unknown_accuracy();
    let indexes = nearest.reference_indexes();
    assert(sought && indexes.0 && indexes.1);
}

/// A returned score lies inside the reach actually selected by a bounded nearest query.
/// A reported position can contribute it only when the query ranks reported centres.
fn ranked_score_is_in_reach(
    measured: Option<f64>, radius: f64, accuracy: Option<Option<f64>>, reported_center: bool,
)
    requires ieee(), forall|slack: f64| #[trigger] slack_of(radius, slack) ==> margin(slack),
{
    let nearest = Predicate::Nearest { radius_m: Some(radius), reported_center };
    let cover = nearest.cover_predicate();
    if rankable(accuracy, reported_center) {
        assert(accuracy is Some ==> reported_center);
        if let Some(score) = within_radius(measured, Some(radius)) {
            assert(measured == Some(score));
            assert(score.ieee_le(radius));
            proof { ordered_are_numbers(score, radius); }
            let reach = cover.unwrap().reach(0.0);
            proof { in_order(score, radius, reach); }
            assert(score.ieee_le(reach));
        }
    }
}

/// PREMISE on two distances: the greater one less its slack is no smaller. It holds from a millimetre on, where a step of the
/// distance is at least as long as one of its slack. A test tries it on neighbours.
pub open spec fn slack_grows_slower(distance: f64, farther: f64) -> bool {
    forall|s: f64, p: f64, t: f64, q: f64| #[trigger] eased(distance, s, p) && #[trigger] eased(farther, t, q) ==> p.ieee_le(q)
}

/// What the test by a limit accepts lies no farther than any distance past that limit.
proof fn what_is_taken_is_not_past(distance: f64, limit: f64, reach: f64)
    requires
        number(distance), distance.ieee_le(MAX_POINT_DISTANCE_METRES), taken(distance, limit), past(limit, reach),
        reach.ieee_le(distance) ==> slack_grows_slower(reach, distance),
    ensures distance.ieee_le(reach),
{
    if reach != MAX_POINT_DISTANCE_METRES {
        ordered_are_numbers(1e-3f64, reach);
        one_is_at_most(distance, reach);
        if reach.ieee_le(distance) {
            let (s, p) = choose|s: f64, p: f64| #[trigger] eased(reach, s, p) && !p.ieee_le(limit);
            let (t, q) = choose|t: f64, q: f64| #[trigger] eased(distance, t, q) && q.ieee_le(limit);
            in_order(p, q, limit);
        }
    }
}

/// A greater limit takes what a smaller one does.
proof fn a_greater_limit_takes_more(distance: f64, limit: f64, greater: f64)
    requires taken(distance, limit), limit.ieee_le(greater),
    ensures taken(distance, greater),
{
    let (s, p) = choose|s: f64, p: f64| #[trigger] eased(distance, s, p) && p.ieee_le(limit);
    in_order(p, limit, greater);
    assert(eased(distance, s, p) && p.ieee_le(greater));
}

/// A position that is told as near a boundary is sought under the class of its accuracy: `bound` is the greatest accuracy of
/// that class, and the reach is computed from it.
fn an_uncertain_position_is_in_reach(distance: f64, accuracy: f64, bound: f64)
    requires
        ieee(), number(distance), distance.ieee_le(MAX_POINT_DISTANCE_METRES), accuracy.ieee_le(bound),
        forall|reach: f64| #[trigger] past(bound, reach) && reach.ieee_le(distance) ==> slack_grows_slower(reach, distance),
{
    let reach = CoverPredicate::Classify.reach(bound);
    let near = within_slack(distance, accuracy);
    proof {
        if near {
            a_greater_limit_takes_more(distance, accuracy, bound);
            assert(past(bound, reach));
            what_is_taken_is_not_past(distance, bound, reach);
        }
    }
    assert(near ==> distance.ieee_le(reach));
}

/// A row within a distance is in the reach of that distance. PREMISE: its slack is neither negative nor infinite.
fn a_row_within_a_distance_is_in_reach(distance: f64, distance_m: f64)
    requires ieee(), distance.ieee_le(distance_m), forall|slack: f64| #[trigger] slack_of(distance_m, slack) ==> margin(slack),
{
    let reach = CoverPredicate::Within { distance_m }.reach(0.0);
    proof {
        ordered_are_numbers(distance, distance_m);
        in_order(distance, distance_m, reach);
    }
    assert(distance.ieee_le(reach));
}

}
