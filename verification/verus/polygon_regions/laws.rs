use crate::regions::{Lie, PolygonCheck, Rel, RingCheck, RingInfo, apart, bounds, fills, lying, merged, polygon_relation, region_relation, rises, rising, some, spans_of, union_relation};
use crate::float::{above, ieee, in_order, ordered_are_numbers};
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
fn admitted_holes_are_apart<E>(
    count: usize,
    in_shell: impl Fn(usize) -> Result<bool, E>,
    near: impl Fn(usize, usize) -> Result<bool, E>,
    apart_check: impl Fn(usize, usize) -> Result<bool, E>,
    cuts_shell: Ghost<spec_fn(int) -> bool>,
    holes_apart: Ghost<spec_fn(int, int) -> bool>,
    Ghost(i): Ghost<int>,
    Ghost(j): Ghost<int>,
) -> (out: Result<bool, E>)
    requires
        1 <= i < count, 1 <= j < count, i != j,
        forall|h: usize| 1 <= h < count ==> #[trigger] call_requires(in_shell, (h,)),
        forall|h: usize, r: Result<bool, E>| 1 <= h < count && #[trigger] call_ensures(in_shell, (h,), r)
            ==> (r matches Ok(ok) ==> ok == cuts_shell@(h as int)),
        forall|h: usize, g: usize| 1 <= g < h < count ==> #[trigger] call_requires(near, (h, g)),
        forall|h: usize, g: usize, r: Result<bool, E>| 1 <= g < h < count && #[trigger] call_ensures(near, (h, g), r)
            ==> (r matches Ok(n) ==> (!n ==> holes_apart@(h as int, g as int))),
        forall|h: usize, g: usize| 1 <= g < h < count ==> #[trigger] call_requires(apart_check, (h, g)),
        forall|h: usize, g: usize, r: Result<bool, E>| 1 <= g < h < count && #[trigger] call_ensures(apart_check, (h, g), r)
            ==> (r matches Ok(ok) ==> ok == holes_apart@(h as int, g as int)),
    ensures out matches Ok(true) ==> holes_apart@(i, j) || holes_apart@(j, i),
{
    let mut check = PolygonCheck::new(count);
    loop
        invariant
            1 <= i < count, 1 <= j < count, i != j,
            check.valid(),
            check.count() == count,
            forall|h: int| #[trigger] check.shell_checked(h) ==> cuts_shell@(h),
            forall|h: int, g: int| #[trigger] check.pair_checked(h, g) ==> holes_apart@(h, g),
            forall|h: usize| 1 <= h < count ==> #[trigger] call_requires(in_shell, (h,)),
            forall|h: usize, r: Result<bool, E>| 1 <= h < count && #[trigger] call_ensures(in_shell, (h,), r)
                ==> (r matches Ok(ok) ==> ok == cuts_shell@(h as int)),
            forall|h: usize, g: usize| 1 <= g < h < count ==> #[trigger] call_requires(near, (h, g)),
            forall|h: usize, g: usize, r: Result<bool, E>| 1 <= g < h < count && #[trigger] call_ensures(near, (h, g), r)
                ==> (r matches Ok(n) ==> (!n ==> holes_apart@(h as int, g as int))),
            forall|h: usize, g: usize| 1 <= g < h < count ==> #[trigger] call_requires(apart_check, (h, g)),
            forall|h: usize, g: usize, r: Result<bool, E>| 1 <= g < h < count && #[trigger] call_ensures(apart_check, (h, g), r)
                ==> (r matches Ok(ok) ==> ok == holes_apart@(h as int, g as int)),
        decreases check.remaining(),
    {
        let answer = match check.next() {
            RingCheck::InShell(h) => match in_shell(h) { Ok(v) => v, Err(e) => return Err(e) },
            RingCheck::Near(h, g) => match near(h, g) { Ok(v) => v, Err(e) => return Err(e) },
            RingCheck::Apart(h, g) => match apart_check(h, g) { Ok(v) => v, Err(e) => return Err(e) },
            RingCheck::Done(None) => {
                proof {
                    if j < i { assert(check.pair_checked(i, j)); } else { assert(check.pair_checked(j, i)); }
                }
                return Ok(true);
            }
            RingCheck::Done(Some(_)) => return Ok(false),
        };
        check.advance(answer);
    }
}

/// The points of a ring, and those of the region that it bounds, which are never on the ring.
pub ghost struct Drawn<P> {
    pub rim: Set<P>,
    pub region: Set<P>,
}

pub open spec fn closed<P>(ring: Drawn<P>) -> Set<P> { ring.region.union(ring.rim) }

/// Points that hang together lie all in a region or all off it, unless one is on its rim.
pub open spec fn hangs_together<P>(points: Set<P>, ring: Drawn<P>) -> bool {
    points.disjoint(ring.rim) ==> points.subset_of(ring.region) || points.disjoint(closed(ring))
}

/// PREMISES on two rings, which their being closed curves without a crossing gives: a rim hangs together, and so does a region.
/// A rim is the edge of its region, so it leaves neither what the region lies in nor what the region has nothing of.
pub open spec fn drawn<P>(a: Drawn<P>, b: Drawn<P>) -> bool {
    &&& hangs_together(a.rim, b) && hangs_together(a.region, b)
    &&& a.region.subset_of(b.region) ==> a.rim.subset_of(closed(b))
    &&& a.region.disjoint(closed(b)) ==> a.rim.disjoint(b.region)
}

/// `relation` is where the point lies.
pub open spec fn located<P>(relation: Rel, point: P, ring: Drawn<P>) -> bool {
    &&& relation is Inside <==> ring.region.contains(point) && !ring.rim.contains(point)
    &&& relation is Outside <==> !closed(ring).contains(point)
}

/// Neither ring starts in the region of the other, so no point is in both.
proof fn rings_that_start_apart_are_apart<P>(a: Drawn<P>, b: Drawn<P>, start: P, other: P)
    requires
        drawn(a, b), drawn(b, a), a.rim.disjoint(b.rim), a.rim.contains(start), b.rim.contains(other),
        !closed(b).contains(start), !closed(a).contains(other),
    ensures closed(a).disjoint(closed(b)),
{
    assert(b.rim.disjoint(a.rim));
    assert(!a.rim.subset_of(b.region)) by { assert(!b.region.contains(start)); }
    assert(!b.rim.subset_of(a.region)) by { assert(!a.region.contains(other)); }
    assert(a.rim.disjoint(closed(b)) && b.rim.disjoint(closed(a)));
    assert(a.region.disjoint(b.rim)) by {
        assert forall|p: P| !(a.region.contains(p) && b.rim.contains(p)) by { assert(closed(a).contains(p) || !a.region.contains(p)); }
    }
    if a.region.subset_of(b.region) {
        assert(closed(b).contains(start));
    }
    assert(a.region.disjoint(closed(b)));
}

/// A hole that starts in the shell's region, where the shell starts off the hole's, lies in that region with all its points.
proof fn a_hole_that_starts_inside_is_inside<P>(hole: Drawn<P>, shell: Drawn<P>, start: P, other: P)
    requires
        drawn(hole, shell), drawn(shell, hole), hole.rim.disjoint(shell.rim), hole.rim.contains(start), shell.rim.contains(other),
        shell.region.contains(start), !closed(hole).contains(other),
    ensures closed(hole).subset_of(shell.region),
{
    assert(shell.rim.disjoint(hole.rim));
    assert(!hole.rim.disjoint(closed(shell))) by { assert(closed(shell).contains(start)); }
    assert(hole.rim.subset_of(shell.region));
    assert(!shell.rim.subset_of(hole.region)) by { assert(!hole.region.contains(other)); }
    assert(shell.rim.disjoint(closed(hole)));
    assert(hole.region.disjoint(shell.rim)) by {
        assert forall|p: P| !(hole.region.contains(p) && shell.rim.contains(p)) by { assert(closed(hole).contains(p) || !hole.region.contains(p)); }
    }
    if hole.region.disjoint(closed(shell)) {
        assert(!shell.region.contains(start));
    }
    assert(hole.region.subset_of(shell.region));
}

/// Rings that are told as lying so do, with every point of theirs, though only one point of each was looked at.
fn one_point_of_each_ring_tells_all<P>(touch: bool, first: Rel, other: Rel, inside: bool, a: Ghost<Drawn<P>>, b: Ghost<Drawn<P>>, start: Ghost<P>, start_of_other: Ghost<P>)
    requires
        drawn(a@, b@), drawn(b@, a@), !touch ==> a@.rim.disjoint(b@.rim), a@.rim.contains(start@), b@.rim.contains(start_of_other@),
        located(first, start@, b@), located(other, start_of_other@, a@),
{
    let told = lying(touch, Some(first), Some(other), inside);
    proof {
        assert(crate::regions::fits(Some(first), first) && crate::regions::fits(Some(other), other));
        if told matches crate::regions::Lie::Told(true) {
            if inside {
                a_hole_that_starts_inside_is_inside(a@, b@, start@, start_of_other@);
            } else {
                rings_that_start_apart_are_apart(a@, b@, start@, start_of_other@);
            }
        }
    }
    assert(told is Told && (told matches crate::regions::Lie::Told(true) ==> if inside { closed(a@).subset_of(b@.region) } else { closed(a@).disjoint(closed(b@)) }));
}

/// A place on a trajectory is in at most one of the merged spans.
#[verifier::rlimit(15)]
fn a_place_is_in_one_span(ranges: &[(usize, usize)], Ghost(place): Ghost<int>, Ghost(i): Ghost<int>, Ghost(j): Ghost<int>) -> (out: Vec<(usize, usize)>)
    requires
        forall|i: int| 0 <= i < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= ranges@[i].1,
        forall|i: int, j: int| 0 <= i < j < ranges@.len() ==> (#[trigger] ranges@[i]).0 <= (#[trigger] ranges@[j]).0,
    ensures
        0 <= i < out@.len() && 0 <= j < out@.len() && out@[i].0 <= place <= out@[i].1 && out@[j].0 <= place <= out@[j].1 ==> i == j,
{
    let out = merged(ranges);
    proof {
        assert(apart(out@));
        if 0 <= i < out@.len() && 0 <= j < out@.len() {
            if i < j { assert(out@[i].1 < out@[j].0); }
            else if j < i { assert(out@[j].1 < out@[i].0); }
        }
    }
    out
}

/// In spans that rise, whatever ends earlier has the lower fraction.
proof fn a_later_span_is_above(fractions: Seq<f64>, spans: Seq<(usize, usize)>, i: int, k: int)
    requires
        0 <= i < k < spans.len(), spans_of(spans, fractions.len() as int),
        forall|p: int| 0 <= p < spans.len() ==> #[trigger] rises(fractions, spans, p),
    ensures above(fractions[spans[k].0 as int], fractions[spans[i].1 as int]),
    decreases k - i,
{
    assert(rises(fractions, spans, k));
    if i < k - 1 {
        a_later_span_is_above(fractions, spans, i, k - 1);
        assert(rises(fractions, spans, k - 1));
        let (low, start) = (fractions[spans[i].1 as int], fractions[spans[k - 1].0 as int]);
        let (end, high) = (fractions[spans[k - 1].1 as int], fractions[spans[k].0 as int]);
        assert(start.ieee_le(end)) by { if spans[k - 1].0 == spans[k - 1].1 { ordered_are_numbers(low, start); } }
        in_order(low, start, end);
        in_order(low, end, high);
        if high.ieee_le(low) { in_order(high, low, end); }
    }
}

/// Of spans that are told as rising, no fraction is in two.
fn spans_that_rise_share_no_fraction(fractions: &[f64], spans: &[(usize, usize)], Ghost(i): Ghost<int>, Ghost(k): Ghost<int>, Ghost(x): Ghost<f64>)
    requires
        ieee(), spans_of(spans@, fractions@.len() as int), 0 <= i < k < spans@.len(),
        x.ieee_le(fractions@[spans@[i].1 as int]), fractions@[spans@[k].0 as int].ieee_le(x),
{
    let told = rising(fractions, spans);
    if told {
        proof {
            a_later_span_is_above(fractions@, spans@, i, k);
            in_order(fractions@[spans@[k].0 as int], x, fractions@[spans@[i].1 as int]);
            assert(false);
        }
    }
}

}
