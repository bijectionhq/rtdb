use crate::regions::{ComparesRings, Rel, RingInfo, apart, bounds, defect, fills, holes_apart, merged, polygon_relation, region_relation, some, union_relation};
use vstd::prelude::*;

verus! {

/// The order in which the parts of a union are named changes nothing.
fn a_union_has_no_order(a: &[Rel], b: &[Rel])
    requires forall|sought: Rel| #[trigger] some(a@, sought) == some(b@, sought),
{
    let one = union_relation(a);
    let other = union_relation(b);
    proof {
        assert(some(a@, Rel::Inside) == some(b@, Rel::Inside));
        assert(some(a@, Rel::Boundary) == some(b@, Rel::Boundary));
    }
    assert((one is Inside) == (other is Inside));
    assert((one is Boundary) == (other is Boundary));
}

/// A part that is added to a union takes no point away from it.
fn a_part_takes_nothing_away(parts: &[Rel], more: &[Rel])
    requires parts@.len() <= more@.len(), forall|i: int| 0 <= i < parts@.len() ==> #[trigger] parts@[i] == more@[i],
{
    let before = union_relation(parts);
    let after = union_relation(more);
    proof {
        if some(parts@, Rel::Inside) {
            let i = choose|i: int| 0 <= i < parts@.len() && #[trigger] parts@[i] == Rel::Inside;
            assert(more@[i] == Rel::Inside);
        }
        if some(parts@, Rel::Boundary) {
            let i = choose|i: int| 0 <= i < parts@.len() && #[trigger] parts@[i] == Rel::Boundary;
            assert(more@[i] == Rel::Boundary);
        }
    }
    assert(before is Inside ==> after is Inside);
    assert(after is Outside ==> before is Outside);
}

/// The two sides of a ring share no point, and what is on neither is on the ring.
fn a_ring_parts_the_points(side: Rel)
{
    let left = region_relation(side, true);
    let right = region_relation(side, false);
    assert(!(left is Inside && right is Inside));
    assert((left is Boundary) == (right is Boundary));
    assert(!(left is Boundary) ==> left is Inside || right is Inside);
}

/// A ring that is written the other way round bounds the same region.
proof fn the_way_round_changes_nothing(ring: RingInfo, turned: RingInfo, k: int, flips: bool)
    requires
        0 <= k < 2, turned.region_left == !ring.region_left, turned.left@[k] == !ring.left@[k],
    ensures bounds(turned, k, flips) == bounds(ring, k, flips),
{
}

/// A point in a hole is not in the polygon, and one in the shell is, if no hole has it.
fn a_hole_takes_its_points_away(rings: &[RingInfo], flips: &[bool], k: usize, hole: usize)
    requires 0 < hole < rings@.len(), flips@.len() == rings@.len(), k < 2, bounds(rings@[hole as int], k as int, flips@[hole as int]),
{
    let without = polygon_relation(rings, 0, hole, k, flips, false);
    let holed = polygon_relation(rings, 0, rings.len(), k, flips, false);
    assert(holed is Outside) by {
        assert(!fills(rings@, 0, rings@.len() as int, k as int, flips@));
    }
    assert((without is Inside) == fills(rings@, 0, hole as int, k as int, flips@));
}

/// The holes of a polygon that is admitted have no common point, whichever of them is named first.
fn admitted_holes_are_apart<E, R: ComparesRings<E>>(count: usize, rings: &mut R, Ghost(i): Ghost<int>, Ghost(j): Ghost<int>) -> (out: Result<bool, E>)
    requires 1 <= i < count, 1 <= j < count, i != j,
    ensures out matches Ok(true) ==> holes_apart(*old(rings), i, j) || holes_apart(*old(rings), j, i),
{
    match defect(count, rings) {
        Ok(None) => Ok(true),
        Ok(Some(_)) => Ok(false),
        Err(error) => Err(error),
    }
}

/// A place on a trajectory is in at most one of the merged spans.
fn a_place_is_in_one_span(ranges: &[(usize, usize)], Ghost(place): Ghost<int>, Ghost(i): Ghost<int>, Ghost(j): Ghost<int>) -> (out: Vec<(usize, usize)>)
    requires
        forall|i: int| 0 <= i < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= ranges@[i].1,
        forall|i: int, j: int| 0 <= i < j < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= (#[trigger] ranges@[j]).0,
    ensures
        0 <= i < out@.len() && 0 <= j < out@.len() && out@[i].0 <= place <= out@[i].1 && out@[j].0 <= place <= out@[j].1 ==> i == j,
{
    let out = merged(ranges);
    assert(apart(out@));
    out
}

}
