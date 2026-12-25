use crate::float::{ieee, in_order, number, ordered_are_numbers};
use crate::latitudes::{between, higher, holds, lower, meridian_meets, meridian_within, overlap, shared, told, under, upper};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// What the ends and the summit of a part of an edge say about a box: whether they have a latitude in common, and whether the
/// part is in the box. PREMISE: the highest latitude of the part is that of an end or of the summit, and so is the lowest.
fn a_part_is_judged_by_its_ends_and_its_summit(
    to_south: [Ordering; 3], to_north: [Ordering; 3], Ghost(at): Ghost<Seq<real>>, Ghost(south): Ghost<real>, Ghost(north): Ghost<real>,
)
    requires
        south <= north, at.len() == 3,
        forall|i: int| 0 <= i < 3 ==> told(#[trigger] to_south@[i], at[i], south) && told(to_north@[i], at[i], north),
{
    proof {
        assert(told(to_south@[0], at[0], south) && told(to_south@[1], at[1], south) && told(to_south@[2], at[2], south));
        assert(told(to_north@[0], at[0], north) && told(to_north@[1], at[1], north) && told(to_north@[2], at[2], north));
    }
    let (ends_high, ends_low) = (higher(to_south[0], to_south[1]), lower(to_north[0], to_north[1]));
    let (highest, lowest) = (higher(ends_high, to_south[2]), lower(ends_low, to_north[2]));
    let ghost high = upper(upper(at[0], at[1]), at[2]);
    let ghost low = under(under(at[0], at[1]), at[2]);
    proof {
        assert(told(ends_high, upper(at[0], at[1]), south) && told(ends_low, under(at[0], at[1]), north));
        assert(told(highest, high, south) && told(lowest, low, north));
    }
    let met = overlap(highest, lowest);
    assert(met == (upper(low, south) <= under(high, north)));
    let (ends_low, ends_high) = (lower(to_south[0], to_south[1]), higher(to_north[0], to_north[1]));
    let (lowest, highest) = (lower(ends_low, to_south[2]), higher(ends_high, to_north[2]));
    proof {
        assert(told(ends_low, under(at[0], at[1]), south) && told(ends_high, upper(at[0], at[1]), north));
        assert(told(lowest, low, south) && told(highest, high, north));
    }
    let within = holds(lowest, highest);
    assert(within == (south <= low && high <= north));
    assert(within ==> met);
}

/// An edge along a meridian that is in the box meets it.
fn what_is_within_is_met(abreast: bool, from: f64, to: f64, south: f64, north: f64)
    requires ieee(), abreast,
{
    let within = meridian_within(abreast, from, to, south, north);
    if within {
        proof {
            in_order(south, from, north);
            ordered_are_numbers(south, from);
            ordered_are_numbers(south, to);
            crate::float::one_is_at_most(from, to);
            assert(between(from, to, from));
            assert(shared(from, to, south, north));
        }
        let met = meridian_meets(abreast, from, to, south, north);
        assert(met);
    }
}

}
