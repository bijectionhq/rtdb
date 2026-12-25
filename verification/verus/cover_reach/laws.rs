use crate::float::{ieee, in_order, less, margin, number, one_is_at_most, ordered_are_numbers};
use crate::reach::{CoverPredicate, MAX_POINT_DISTANCE_METRES, eased, past, refused, slack_of, taken, within_slack};
use vstd::prelude::*;

verus! {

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
