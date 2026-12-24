use crate::boxes::{Bounds, boxes_meet, edge_box, meet, within};
use crate::float::{in_order, number, ordered_are_numbers};
use crate::nodes::{Arranges, Visits, VisitsPairs, leads, pair_passed_over, pair_seen, packed, passed_over};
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
fn meeting_is_symmetric(a: &Bounds, b: &Bounds) {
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
    requires number(a@[0]), number(a@[1]), number(b@[0]), number(b@[1]), number(c@[0]), number(c@[1]),
{
    let first = edge_box(&(a, b));
    let second = edge_box(&(b, c));
    proof { a_common_point_is_in_boxes_that_meet(first, second, b@[0], b@[1]); }
    let met = boxes_meet(&first, &second);
    assert(met);
}

/// Every box that meets the one that is sought is given out, unless the caller passed over a node.
fn a_search_misses_no_box<E, A: Arranges<E>, V: Visits<E>>(boxes: &[Bounds], sought: &Bounds, by: &mut A, walk: &mut V) -> (out: Result<bool, E>)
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

}
