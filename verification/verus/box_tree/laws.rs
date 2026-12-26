use crate::boxes::{also_beyond, earth, on_earth, some_pass_the_seam, turns_beyond, Bounds, HALF_TURN, POLE, a_turn_on, all_round, around_sides, boxes_meet, edge_box, meet, one_holds, placed, some_boxes_meet, some_meet, tried, turns, western_end, within};
use crate::float::{ieee, in_order, less, margin, number, one_is_at_most, ordered_are_numbers, rounds_in_order};
use crate::frontier::Waiting;
use crate::nearest::Found;
use crate::owners::{has_boxes, images, stands};
use crate::nodes::{Arranges, Nodes, Visits, VisitsPairs, both, leads, pair_passed_over, pair_seen, packed, passed_over};
use crate::float::order_kept;
use crate::nodes::Members;
use crate::walks::{Pairs, Search, Steers, SteersPairs};
use crate::places::{Classification, as_written, box_has, in_circle, in_either, reaches, sought_to, spans};
use vstd::prelude::*;

verus! {

/// Entering the next node cannot erase the previous delivery, even when the charge fails.
fn search_keeps_deliveries<E, S: Steers<E>>(steer: S, item: usize, node: usize) {
    let mut walk = Search::new(steer);
    let _: Result<bool, E> = walk.visit(item);
    assert(walk.seen(item));
    let next: Result<bool, E> = walk.enter(node);
    assert(walk.seen(item));
    assert(next matches Ok(false) ==> walk.refused(node));
}

/// A refused node pair and an emitted item pair survive the next charge together.
fn join_keeps_both_decisions<E, S: SteersPairs<E>>(steer: S, a: usize, b: usize, left: usize, right: usize)
    requires a < b,
{
    let mut walk = Pairs::new(steer);
    let _: Result<bool, E> = walk.visit(a, b);
    assert(walk.seen_pair(a, b));
    let allowed = <Pairs<S> as VisitsPairs<E>>::allow(&mut walk, left, right);
    assert(!allowed ==> walk.refused_pair(left, right));
    assert(walk.seen_pair(a, b));
    let _: Result<(), E> = walk.charge();
    assert(!allowed ==> walk.refused_pair(left, right));
    assert(pair_seen(walk, b, a));
}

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

/// The box of an edge between two admitted positions has some longitude of the turn, as the laws of the seam ask of a box. So
/// they hold of it. Premise: rounding keeps the order, by which the western end of the turn is one number.
fn an_admitted_edge_is_placed(a: [f64; 2], b: [f64; 2]) -> (out: Option<Bounds>)
    requires ieee(), rounds_in_order(),
    ensures out matches Some(bounds) ==> placed(bounds) && within(bounds, a@[0], a@[1]) && within(bounds, b@[0], b@[1]),
{
    if !on_earth(a[0], a[1]) || !on_earth(b[0], b[1]) {
        return None;
    }
    proof {
        let all = choose|all: Bounds| #[trigger] earth(all) && within(all, a@[0], a@[1]);
        let other = choose|all: Bounds| #[trigger] earth(all) && within(all, b@[0], b@[1]);
        ordered_are_numbers(a@[0], all@[2]);
        ordered_are_numbers(a@[1], all@[3]);
        ordered_are_numbers(b@[0], other@[2]);
        ordered_are_numbers(b@[1], other@[3]);
    }
    let bounds = edge_box(&(a, b));
    proof {
        let all = choose|all: Bounds| #[trigger] earth(all) && within(all, a@[0], a@[1]);
        in_order(bounds@[0], a@[0], HALF_TURN);
        assert forall|o: f64| #[trigger] western_end(o) implies o.ieee_le(bounds@[2]) by {
            assert(0.0f64.ieee_le(0.0f64) && 0.0f64.ieee_le(180.0f64) && 180.0f64.ieee_le(1e308f64)) by (bit_vector);
            assert(margin(HALF_TURN) && order_kept(0.0f64, 0.0f64, HALF_TURN));
            assert(less(0.0f64, HALF_TURN, o) && less(0.0f64, HALF_TURN, all@[0]));
            in_order(o, all@[0], a@[0]);
            in_order(o, a@[0], bounds@[2]);
        }
    }
    Some(bounds)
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

/// A box of every longitude meets another, as it is written, with a common latitude.
proof fn all_round_meets_as_written(a: Bounds, b: Bounds, round: Bounds, y: f64)
    requires
        ieee(), all_round(round, a), placed(b),
        a@[1].ieee_le(y), y.ieee_le(a@[3]), b@[1].ieee_le(y), y.ieee_le(b@[3]),
    ensures meet(round, b), meet(b, round),
{
    let o = choose|o: f64| #[trigger] western_end(o) && round@[0].ieee_le(o);
    in_order(a@[1], y, b@[3]);
    in_order(b@[1], y, a@[3]);
    in_order(round@[0], o, b@[2]);
    in_order(b@[0], HALF_TURN, round@[2]);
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
        all_round_meets_as_written(a, b, p[0], y);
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

/// The place is in both boxes, or in the second a turn on.
spec fn both_hold(a: Bounds, b: Bounds, x: f64, far: f64, y: f64) -> bool {
    within(a, x, y) && (within(b, x, y) || a_turn_on(x, far) && within(b, far, y))
}

/// What is tried for two boxes that hold one place meets.
proof fn what_is_tried_meets(a: Bounds, b: Bounds, p: Seq<Bounds>, q: Seq<Bounds>, x: f64, far: f64, y: f64)
    requires ieee(), placed(a), placed(b), tried(a, p), tried(b, q), both_hold(a, b, x, far, y),
    ensures some_meet(p, q), some_meet(q, p),
{
    if p.len() > 0 && all_round(p[0], a) {
        all_round_meets(a, b, p, q, y);
    } else if q.len() > 0 && all_round(q[0], b) {
        all_round_meets(b, a, q, p, y);
    } else if within(b, x, y) {
        assert(within(p[0], x, y) && within(q[0], x, y));
        one_that_holds_it_meets(p, q, x, y);
    } else {
        assert(within(p[0], x, y) && within(q[0], far, y));
        ordered_are_numbers(b@[0], far);
        assert(180.0f64.ieee_le(180.0f64)) by (bit_vector);
        one_is_at_most(far, HALF_TURN);
        if far.ieee_le(HALF_TURN) {
            one_that_holds_it_meets(p, q, far, y);
        } else {
            one_that_holds_it_meets(p, q, x, y);
        }
    }
}

/// Two boxes that hold one place meet, whichever of them is written a turn on, and whichever is named first. So two shapes
/// that differ by a whole turn are candidates for each other wherever boxes are compared. Premise: rounding keeps the order.
fn a_whole_turn_hides_no_box(a: Bounds, b: Bounds, Ghost(x): Ghost<f64>, Ghost(far): Ghost<f64>, Ghost(y): Ghost<f64>)
    requires ieee(), rounds_in_order(), placed(a), placed(b), within(a, x, y), within(b, far, y), a_turn_on(x, far),
{
    let p = turns(true, a);
    let q = turns(true, b);
    proof {
        what_is_tried_meets(a, b, p@, q@, x, far, y);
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
        what_is_tried_meets(a, b, p@, q@, x, x, y);
    }
    let met = some_boxes_meet(p.as_slice(), q.as_slice());
    assert(met);
}

/// Every two arcs that hold one place have boxes in the index that meet, also where the seam is between them. A join misses no
/// two boxes that meet, so the two arcs are a pair. Premise: rounding keeps the order.
fn two_arcs_with_a_common_place_are_a_pair(
    boxes: &[Bounds], Ghost(a): Ghost<int>, Ghost(b): Ghost<int>, Ghost(x): Ghost<f64>, Ghost(far): Ghost<f64>, Ghost(y): Ghost<f64>,
) -> (out: (Vec<Bounds>, Vec<usize>))
    requires
        ieee(), rounds_in_order(), 0 <= a < boxes@.len(), 0 <= b < boxes@.len(), placed(boxes@[a]), placed(boxes@[b]),
        both_hold(boxes@[a], boxes@[b], x, far, y),
    ensures
        exists|i: int, k: int| 0 <= i < out.0@.len() && 0 <= k < out.0@.len() && meet(#[trigger] out.0@[i], #[trigger] out.0@[k])
            && out.1@[i] == a && out.1@[k] == b,
{
    let out = images(true, boxes);
    proof {
        let (packed, owners) = (out.0@, out.1@);
        assert(has_boxes(true, boxes@[a], packed, owners, a) && has_boxes(true, boxes@[b], packed, owners, b));
        let (from, to) = choose|from: int, to: int| #[trigger] stands(true, boxes@[a], packed, owners, a, from, to);
        let (start, end) = choose|start: int, end: int| #[trigger] stands(true, boxes@[b], packed, owners, b, start, end);
        let p = packed.subrange(from, to);
        let q = packed.subrange(start, end);
        what_is_tried_meets(boxes@[a], boxes@[b], p, q, x, far, y);
        let (i, k) = choose|i: int, k: int| 0 <= i < p.len() && 0 <= k < q.len() && meet(#[trigger] p[i], #[trigger] q[k]);
        assert(p[i] == packed[from + i] && q[k] == packed[start + k]);
        assert(owners[from + i] == a && owners[start + k] == b);
    }
    out
}

/// A box that is sought in the index meets a box of every arc that holds a place in it, whichever of the two is written a turn on.
fn an_arc_is_found_where_it_goes(
    boxes: &[Bounds], sought: Bounds, Ghost(a): Ghost<int>, Ghost(x): Ghost<f64>, Ghost(far): Ghost<f64>, Ghost(y): Ghost<f64>,
) -> (out: (Vec<Bounds>, Vec<usize>, Vec<Bounds>))
    requires
        ieee(), rounds_in_order(), 0 <= a < boxes@.len(), placed(boxes@[a]), placed(sought),
        both_hold(boxes@[a], sought, x, far, y) || both_hold(sought, boxes@[a], x, far, y),
    ensures
        exists|i: int, k: int| 0 <= i < out.0@.len() && 0 <= k < out.2@.len() && meet(#[trigger] out.0@[i], #[trigger] out.2@[k])
            && out.1@[i] == a,
{
    let (held, owners) = images(true, boxes);
    let tries = turns(true, sought);
    proof {
        assert(has_boxes(true, boxes@[a], held@, owners@, a));
        let (from, to) = choose|from: int, to: int| #[trigger] stands(true, boxes@[a], held@, owners@, a, from, to);
        let p = held@.subrange(from, to);
        if both_hold(boxes@[a], sought, x, far, y) {
            what_is_tried_meets(boxes@[a], sought, p, tries@, x, far, y);
        } else {
            what_is_tried_meets(sought, boxes@[a], tries@, p, x, far, y);
        }
        let (i, k) = choose|i: int, k: int| 0 <= i < p.len() && 0 <= k < tries@.len() && meet(#[trigger] p[i], #[trigger] tries@[k]);
        assert(p[i] == held@[from + i] && owners@[from + i] == a);
        assert(meet((held, owners, tries).0@[from + i], (held, owners, tries).2@[k]));
    }
    (held, owners, tries)
}

/// The edge index holds each box once, as it is written, and tries the box that is sought more often instead. A box that is
/// sought meets the box of every edge that holds a place in it. An edge's box may pass 180, but it has no place west of -180
/// that it doesn't have a turn on: where the box that is sought has the place a turn on, it has it from 180 on.
fn an_edge_is_found_where_it_goes(
    edges: &[Bounds], sought: Bounds, Ghost(a): Ghost<int>, Ghost(x): Ghost<f64>, Ghost(far): Ghost<f64>, Ghost(y): Ghost<f64>,
) -> (out: Vec<Bounds>)
    requires
        ieee(), rounds_in_order(), 0 <= a < edges@.len(), placed(edges@[a]), placed(sought),
        both_hold(sought, edges@[a], x, far, y) || both_hold(edges@[a], sought, x, far, y) && HALF_TURN.ieee_le(far),
    ensures exists|k: int| 0 <= k < out@.len() && meet(#[trigger] out@[k], edges@[a]),
{
    let tries = turns_beyond(true, some_pass_the_seam(edges), sought);
    proof {
        let edge = edges@[a];
        if tries@.len() > 0 && all_round(tries@[0], sought) {
            all_round_meets_as_written(sought, edge, tries@[0], y);
        } else {
            let place = if within(sought, x, y) && within(edge, x, y) { x } else if within(sought, x, y) { far } else { x };
            if within(sought, x, y) && within(edge, x, y) {
                assert(within(tries@[0], x, y));
            } else if within(sought, x, y) {
                ordered_are_numbers(edge@[0], far);
                assert(180.0f64.ieee_le(180.0f64)) by (bit_vector);
                one_is_at_most(far, HALF_TURN);
                if !far.ieee_le(HALF_TURN) {
                    // The edge's box goes on past 180, for the place is there.
                    ordered_are_numbers(far, edge@[2]);
                    one_is_at_most(edge@[2], HALF_TURN);
                    if edge@[2].ieee_le(HALF_TURN) {
                        in_order(far, edge@[2], HALF_TURN);
                    }
                    in_order(HALF_TURN, far, edge@[2]);
                    assert(also_beyond(sought, tries@));
                }
            }
            assert(one_holds(tries@, place, y));
            let k = choose|k: int| 0 <= k < tries@.len() && within(#[trigger] tries@[k], place, y);
            a_common_point_is_in_boxes_that_meet(tries@[k], edge, place, y);
        }
    }
    tries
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

/// The order in which the parts of a union are asked changes nothing.
fn parts_have_no_order(a: Classification, b: Classification, c: Classification)
{
    let one = in_either(in_either(a, b), c);
    let other = in_either(b, in_either(c, a));
    assert(one == other);
}

/// The search for the nearest pair leaves out no two items that are nearer than its answer. PREMISES of the caller, for these two
/// items `away` from each other: the bound of nodes above them is no more, and neither is what was measured of them.
proof fn no_pair_is_nearer_than_the_answer(found: Found, ours: Nodes, theirs: Nodes, m: int, n: int, a: usize, b: usize, away: f64)
    requires
        found.tells(ours.nodes(), theirs.nodes(), m, n, a, b),
        forall|x: Waiting| #[trigger] found.bounded(x) && both(ours.nodes(), theirs.nodes(), (x.1, x.2), m, n) ==> x.0.ieee_le(away),
        forall|d: f64| #[trigger] found.measured((a, b, d)) ==> d.ieee_le(away),
    ensures found.best.ieee_le(away),
{
    if exists|d: f64| #[trigger] found.measured((a, b, d)) && (number(d) ==> found.best.ieee_le(d)) {
        let d = choose|d: f64| #[trigger] found.measured((a, b, d)) && (number(d) ==> found.best.ieee_le(d));
        ordered_are_numbers(d, away);
        in_order(found.best, d, away);
    } else {
        let x = choose|x: Waiting| #[trigger] found.bounded(x) && both(ours.nodes(), theirs.nodes(), (x.1, x.2), m, n)
            && found.best.ieee_le(x.0);
        in_order(found.best, x.0, away);
    }
}

}
