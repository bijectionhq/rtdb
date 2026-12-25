use crate::boxes::{Bounds, HALF_TURN, POLE, a_turn_on, all_round, around_sides, boxes_meet, edge_box, meet, one_holds, placed, some_boxes_meet, some_meet, tried, turns, western_end, within};
use crate::float::{ieee, in_order, less, margin, number, one_is_at_most, ordered_are_numbers, rounds_in_order};
use crate::nodes::{Arranges, Visits, VisitsPairs, leads, pair_passed_over, pair_seen, packed, passed_over};
use crate::float::order_kept;
use crate::places::{Classification, as_written, box_has, in_circle, in_either, reaches, sought_to, spans};
use vstd::prelude::*;

verus! {

/// Boxes that hold a common point meet, so no two shapes with a common point have boxes that don't.
proof fn a_common_point_is_in_boxes_that_meet(a: Bounds, b: Bounds, x: f64, y: f64)
    requires within(a, x, y), within(b, x, y),
    ensures meet(a, b), meet(b, a),
{
    in_order(a@[0], x, b@[2]);
    in_order(b@[0], x, a@[2]);
    in_order(a@[1], y, b@[3]);
    in_order(b@[1], y, a@[3]);
}

/// Which box is named first changes nothing.
fn meeting_is_symmetric(a: &Bounds, b: &Bounds)
    requires ieee(),
{
    let one = boxes_meet(a, b);
    let other = boxes_meet(b, a);
    assert(one == other);
}

/// A box with NaN for a side meets nothing, itself included.
proof fn a_box_without_a_number_meets_nothing(a: Bounds, b: Bounds)
    requires !number(a@[0]) || !number(a@[1]) || !number(a@[2]) || !number(a@[3]),
    ensures !meet(a, b), !meet(b, a),
{
    if meet(a, b) || meet(b, a) {
        ordered_are_numbers(a@[0], b@[2]);
        ordered_are_numbers(b@[0], a@[2]);
        ordered_are_numbers(a@[1], b@[3]);
        ordered_are_numbers(b@[1], a@[3]);
    }
}

/// Two edges with a common end have boxes that meet, also where an edge is one point.
fn joined_edges_have_boxes_that_meet(a: [f64; 2], b: [f64; 2], c: [f64; 2])
    requires ieee(), number(a@[0]), number(a@[1]), number(b@[0]), number(b@[1]), number(c@[0]), number(c@[1]),
{
    let first = edge_box(&(a, b));
    let second = edge_box(&(b, c));
    proof { a_common_point_is_in_boxes_that_meet(first, second, b@[0], b@[1]); }
    let met = boxes_meet(&first, &second);
    assert(met);
}

/// The western end of the turn is no further east than the eastern one.
proof fn the_turn_starts_in_the_west(o: f64)
    requires ieee(), western_end(o),
    ensures o.ieee_le(HALF_TURN),
{
    assert(0.0f64.ieee_le(0.0f64) && 0.0f64.ieee_le(180.0f64) && 180.0f64.ieee_le(1e308f64)) by (bit_vector);
    assert(number(0.0f64) && margin(HALF_TURN));
    assert(o.ieee_le(0.0f64));
    in_order(o, 0.0f64, HALF_TURN);
}

/// A box of every longitude meets each box that is tried for another with a common latitude.
proof fn all_round_meets(a: Bounds, b: Bounds, p: Seq<Bounds>, q: Seq<Bounds>, y: f64)
    requires
        ieee(),
        p.len() > 0, all_round(p[0], a), tried(b, q), placed(b),
        a@[1].ieee_le(y), y.ieee_le(a@[3]), b@[1].ieee_le(y), y.ieee_le(b@[3]),
    ensures some_meet(p, q), some_meet(q, p),
{
    let o = choose|o: f64| #[trigger] western_end(o) && p[0]@[0].ieee_le(o);
    the_turn_starts_in_the_west(o);
    in_order(a@[1], y, b@[3]);
    in_order(b@[1], y, a@[3]);
    if all_round(q[0], b) {
        let e = choose|e: f64| #[trigger] western_end(e) && q[0]@[0].ieee_le(e);
        the_turn_starts_in_the_west(e);
        in_order(o, HALF_TURN, q[0]@[2]);
        in_order(p[0]@[0], o, q[0]@[2]);
        in_order(e, HALF_TURN, p[0]@[2]);
        in_order(q[0]@[0], e, p[0]@[2]);
    } else {
        in_order(p[0]@[0], o, b@[2]);
        in_order(b@[0], HALF_TURN, p[0]@[2]);
    }
    assert(meet(p[0], q[0]) && meet(q[0], p[0]));
}

/// A box that is tried in both turns and one that holds the same place meet.
proof fn one_that_holds_it_meets(p: Seq<Bounds>, q: Seq<Bounds>, x: f64, y: f64)
    requires one_holds(p, x, y), one_holds(q, x, y),
    ensures some_meet(p, q), some_meet(q, p),
{
    let i = choose|i: int| 0 <= i < p.len() && within(#[trigger] p[i], x, y);
    let k = choose|k: int| 0 <= k < q.len() && within(#[trigger] q[k], x, y);
    a_common_point_is_in_boxes_that_meet(p[i], q[k], x, y);
}

/// Two boxes that hold one place meet, whichever of them is written a turn on, and whichever is named first. So two shapes
/// that differ by a whole turn are candidates for each other wherever boxes are compared. Premise: rounding keeps the order.
fn a_whole_turn_hides_no_box(a: Bounds, b: Bounds, Ghost(x): Ghost<f64>, Ghost(far): Ghost<f64>, Ghost(y): Ghost<f64>)
    requires ieee(), rounds_in_order(), placed(a), placed(b), within(a, x, y), within(b, far, y), a_turn_on(x, far),
{
    let p = turns(true, a);
    let q = turns(true, b);
    proof {
        if all_round(p@[0], a) {
            all_round_meets(a, b, p@, q@, y);
        } else if all_round(q@[0], b) {
            all_round_meets(b, a, q@, p@, y);
        } else {
            assert(within(p@[0], x, y) && within(q@[0], far, y));
            ordered_are_numbers(b@[0], far);
            assert(180.0f64.ieee_le(180.0f64)) by (bit_vector);
            one_is_at_most(far, HALF_TURN);
            if far.ieee_le(HALF_TURN) {
                one_that_holds_it_meets(p@, q@, far, y);
            } else {
                one_that_holds_it_meets(p@, q@, x, y);
            }
        }
    }
    let one = some_boxes_meet(p.as_slice(), q.as_slice());
    let other = some_boxes_meet(q.as_slice(), p.as_slice());
    assert(one && other);
}

/// Boxes that hold one place in the same turn still meet, by the same premise.
fn in_one_turn_nothing_is_lost(a: Bounds, b: Bounds, Ghost(x): Ghost<f64>, Ghost(y): Ghost<f64>)
    requires ieee(), rounds_in_order(), placed(a), placed(b), within(a, x, y), within(b, x, y),
{
    let p = turns(true, a);
    let q = turns(true, b);
    proof {
        if all_round(p@[0], a) {
            all_round_meets(a, b, p@, q@, y);
        } else if all_round(q@[0], b) {
            all_round_meets(b, a, q@, p@, y);
        } else {
            assert(within(p@[0], x, y) && within(q@[0], x, y));
            one_that_holds_it_meets(p@, q@, x, y);
        }
    }
    let met = some_boxes_meet(p.as_slice(), q.as_slice());
    assert(met);
}

/// Every box that meets the one that is sought is given out, unless the caller passed over a node.
fn a_search_misses_no_box<E, A: Arranges<E>, V: Visits<E>>(boxes: &[Bounds], sought: &Bounds, by: &mut A, walk: &mut V) -> (out: Result<bool, E>)
    requires ieee(),
    ensures
        out matches Ok(false) ==> forall|i: int| 0 <= i < boxes@.len() && meet(#[trigger] boxes@[i], *sought)
            ==> final(walk).seen(i as usize) || exists|id: usize| final(walk).refused(id),
{
    let (nodes, root) = match packed(boxes, boxes.len(), by) { Ok(tree) => tree, Err(error) => return Err(error) };
    let Some(root) = root else { return Ok(false) };
    let out = match nodes.searched(root, sought, walk) { Ok(out) => out, Err(error) => return Err(error) };
    proof {
        if !out {
            assert forall|i: int| 0 <= i < boxes@.len() && meet(#[trigger] boxes@[i], *sought)
                implies walk.seen(i as usize) || exists|id: usize| walk.refused(id) by {
                assert(leads(nodes.nodes(), root as int, i));
                assert(nodes.item(i) == Some(i as usize));
                assert(nodes.matches(root, *sought, i, i as usize));
                if passed_over(*walk, nodes.nodes(), i) {
                    let id = choose|id: usize| #[trigger] walk.refused(id) && leads(nodes.nodes(), id as int, i);
                    assert(walk.refused(id));
                }
            }
        }
    }
    Ok(out)
}

/// Every two boxes that meet are given out as a pair, unless the caller passed over a pair of nodes.
fn a_join_misses_no_pair<E, A: Arranges<E>, V: VisitsPairs<E>>(boxes: &[Bounds], by: &mut A, walk: &mut V) -> (out: Result<bool, E>)
    requires ieee(),
    ensures
        out matches Ok(false) ==> forall|i: int, k: int| 0 <= i < k < boxes@.len() && meet(#[trigger] boxes@[i], #[trigger] boxes@[k])
            ==> final(walk).seen_pair(i as usize, k as usize) || exists|left: usize, right: usize| final(walk).refused_pair(left, right),
{
    let (nodes, root) = match packed(boxes, boxes.len(), by) { Ok(tree) => tree, Err(error) => return Err(error) };
    let Some(root) = root else { return Ok(false) };
    let out = match nodes.paired(root, walk) { Ok(out) => out, Err(error) => return Err(error) };
    proof {
        if !out {
            assert forall|i: int, k: int| 0 <= i < k < boxes@.len() && meet(#[trigger] boxes@[i], #[trigger] boxes@[k])
                implies walk.seen_pair(i as usize, k as usize) || exists|left: usize, right: usize| walk.refused_pair(left, right) by {
                assert(leads(nodes.nodes(), root as int, i) && leads(nodes.nodes(), root as int, k));
                assert(nodes.item(i) == Some(i as usize) && nodes.item(k) == Some(k as usize));
                assert(nodes.pair_matches(root, i, k, i as usize, k as usize));
                if pair_passed_over(*walk, nodes.nodes(), i, k) {
                    let pair = choose|pair: (usize, usize)| #[trigger] walk.refused_pair(pair.0, pair.1)
                        && crate::nodes::both(nodes.nodes(), nodes.nodes(), pair, i, k);
                    assert(walk.refused_pair(pair.0, pair.1));
                } else if pair_passed_over(*walk, nodes.nodes(), k, i) {
                    let pair = choose|pair: (usize, usize)| #[trigger] walk.refused_pair(pair.0, pair.1)
                        && crate::nodes::both(nodes.nodes(), nodes.nodes(), pair, k, i);
                    assert(walk.refused_pair(pair.0, pair.1));
                } else {
                    assert(pair_seen(*walk, i as usize, k as usize));
                }
            }
        }
    }
    Ok(out)
}

/// Every longitude is on the way from one eastward to another, or on the way back.
proof fn a_way_and_the_way_back_go_round(west: f64, east: f64, x: f64)
    requires number(west), number(east), number(x), !east.ieee_le(west),
    ensures spans(west, east, x) || spans(east, west, x),
{
    one_is_at_most(west, east);
    one_is_at_most(west, x);
    one_is_at_most(x, east);
}

/// A box has each pole that its latitudes reach, whatever longitude the pole is written with.
fn a_pole_has_no_longitude(area: Bounds, x: f64, other: f64, y: f64)
    requires ieee(), POLE.ieee_le(y),
{
    let one = box_has(area, x, y);
    let two = box_has(area, other, y);
    assert(one == two);
}

/// Who is nearer to the centre isn't uncertain or outside where the farther one is inside.
fn nearer_is_inside_too(near: f64, far: f64, accuracy: f64, radius: f64)
    requires ieee(), rounds_in_order(), near.ieee_le(far), margin(accuracy),
{
    let one = in_circle(near, accuracy, radius);
    let other = in_circle(far, accuracy, radius);
    proof {
        if other is Inside {
            assert(order_kept(near, far, accuracy));
            let end = choose|o: f64| #[trigger] crate::float::more(far, accuracy, o) && o.ieee_le(radius);
            assert forall|o: f64| #[trigger] crate::float::more(near, accuracy, o) implies o.ieee_le(radius) by {
                in_order(o, end, radius);
            }
        }
    }
    assert(other is Inside ==> one is Inside);
}

/// An edge that has a position of a cell is among those whose boxes meet the cell's. PREMISES: the box of an arc, be it an edge
/// or a side of the cell, holds the arc, the longitudes hold the cell's, and a cell has no position north or south of all its
/// sides. The boxes of edges and sides come from one function, `arcs::arc_box`.
fn an_edge_in_a_cell_is_among_those_looked_at(
    sides: &[Bounds; 4], west: f64, east: f64, spare: f64, edge: Bounds, x: Ghost<f64>, y: Ghost<f64>, j: Ghost<int>, k: Ghost<int>,
)
    requires
        ieee(),
        margin(spare), within(edge, x@, y@), west.ieee_le(x@), x@.ieee_le(east),
        0 <= j@ < 4, 0 <= k@ < 4, sides@[j@]@[1].ieee_le(y@), y@.ieee_le(sides@[k@]@[3]),
{
    let cell = around_sides(sides, west, east, spare);
    let looked_at = boxes_meet(&cell, &edge);
    proof {
        assert(within(cell, x@, y@));
        a_common_point_is_in_boxes_that_meet(cell, edge, x@, y@);
    }
    assert(looked_at);
}

/// What the test of a boundary accepts lies as far as its cover is sought. PREMISE of the caller: a greater distance less its
/// slack is no smaller, since the slack grows by a ten millionth of what the distance does.
fn an_accepted_boundary_is_sought(guess: f64, guess_slack: f64, distance: f64, slack: f64, limit: f64, whole: f64)
    requires
        ieee(),
        number(guess), number(distance), distance.ieee_le(whole),
        guess.ieee_le(distance) ==> forall|p: f64, q: f64| #[trigger] less(guess, guess_slack, p) && #[trigger] less(distance, slack, q) ==> p.ieee_le(q),
{
    let reach = sought_to(guess, guess_slack, limit, whole);
    let near = reaches(distance, slack, limit);
    proof {
        if near && reach != whole {
            one_is_at_most(guess, distance);
            if guess.ieee_le(distance) {
                let p = choose|o: f64| #[trigger] less(guess, guess_slack, o) && !o.ieee_le(limit);
                let q = choose|o: f64| #[trigger] less(distance, slack, o) && o.ieee_le(limit);
                in_order(p, q, limit);
            }
        }
    }
    assert(near ==> distance.ieee_le(reach));
}

/// A position that isn't told as outside a circle lies as far as its cover is sought.
fn a_position_in_reach_of_a_circle_is_sought(guess: f64, distance: f64, accuracy: f64, radius: f64, whole: f64)
    requires ieee(), rounds_in_order(), margin(accuracy), number(guess), number(distance), distance.ieee_le(whole),
{
    let reach = sought_to(guess, accuracy, radius, whole);
    let told = in_circle(distance, accuracy, radius);
    proof {
        if reach != whole {
            one_is_at_most(guess, distance);
            if guess.ieee_le(distance) {
                assert(order_kept(guess, distance, accuracy));
                let p = choose|o: f64| #[trigger] less(guess, accuracy, o) && !o.ieee_le(radius);
                assert forall|o: f64| #[trigger] less(distance, accuracy, o) implies !o.ieee_le(radius) by {
                    if o.ieee_le(radius) { in_order(p, o, radius); }
                }
                assert forall|o: f64| #[trigger] crate::float::more(distance, accuracy, o) implies !o.ieee_le(radius) by {
                    if o.ieee_le(radius) {
                        in_order(distance, o, radius);
                        in_order(guess, distance, radius);
                        in_order(p, guess, radius);
                    }
                }
            }
        }
    }
    assert(told is Outside || distance.ieee_le(reach));
}

/// The order in which the parts of a union are asked changes nothing.
fn parts_have_no_order(a: Classification, b: Classification, c: Classification)
{
    let one = in_either(in_either(a, b), c);
    let other = in_either(b, in_either(c, a));
    assert(one == other);
}

}
