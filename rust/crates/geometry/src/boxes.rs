//! Boxes of coordinates, `[west, south, east, north]`, with their edges included.
//!
//! A box around others meets everything that one of them meets, so whoever passes over it misses nothing. A box with NaN
//! for a side meets nothing. Where longitudes go round the earth, one place has two of them, a turn apart, and [`turns`] says
//! at which boxes a search tries a box so that it misses neither. `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{TOLERANCE, float::{at_most, greatest, is_above, least, lowered, raised}};

#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee, in_order, less, margin, more, number, order_kept, ordered_are_numbers, rounds_in_order};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) type Bounds = [f64; 4];

/// The degrees of a whole turn.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const TURN: f64 = 360.0;
/// The eastern end of the turn in which longitudes are written. The western end is a turn less.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const HALF_TURN: f64 = 180.0;
/// The latitude of the north pole. That of the south pole is as much below zero.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const POLE: f64 = 90.0;

#[cfg(verus_keep_ghost)]
verus! {

/// The boxes have a common point, be it on an edge.
pub open spec fn meet(a: Bounds, b: Bounds) -> bool {
    &&& a@[0].ieee_le(b@[2]) && b@[0].ieee_le(a@[2])
    &&& a@[1].ieee_le(b@[3]) && b@[1].ieee_le(a@[3])
}

/// Every side of `inner` that is a number lies within `outer`.
pub open spec fn around(outer: Bounds, inner: Bounds) -> bool {
    &&& number(inner@[0]) ==> outer@[0].ieee_le(inner@[0])
    &&& number(inner@[1]) ==> outer@[1].ieee_le(inner@[1])
    &&& number(inner@[2]) ==> inner@[2].ieee_le(outer@[2])
    &&& number(inner@[3]) ==> inner@[3].ieee_le(outer@[3])
}

pub open spec fn within(bounds: Bounds, x: f64, y: f64) -> bool {
    bounds@[0].ieee_le(x) && x.ieee_le(bounds@[2]) && bounds@[1].ieee_le(y) && y.ieee_le(bounds@[3])
}

/// `far` is the longitude `x` written one turn on. Both ways are exact, as they are for every longitude with a margin.
pub open spec fn a_turn_on(x: f64, far: f64) -> bool { more(x, TURN, far) && less(far, TURN, x) }

pub open spec fn western_end(o: f64) -> bool { less(0.0f64, HALF_TURN, o) }

pub open spec fn south_pole(o: f64) -> bool { less(0.0f64, POLE, o) }

/// The box has some longitude of the turn from -180 to 180, or lies around it.
pub open spec fn placed(b: Bounds) -> bool {
    b@[0].ieee_le(HALF_TURN) && forall|o: f64| #[trigger] western_end(o) ==> o.ieee_le(b@[2])
}

/// The latitudes of `b` at every longitude.
pub open spec fn all_round(out: Bounds, b: Bounds) -> bool {
    &&& out@[1] == b@[1] && out@[3] == b@[3]
    &&& HALF_TURN.ieee_le(out@[2])
    &&& exists|o: f64| #[trigger] western_end(o) && out@[0].ieee_le(o)
}

pub open spec fn one_holds(boxes: Seq<Bounds>, x: f64, y: f64) -> bool {
    exists|i: int| 0 <= i < boxes.len() && within(#[trigger] boxes[i], x, y)
}

/// The box itself is tried. A place in it that lies up to 180 when written a turn on is in a box that is tried, written so.
/// One that lies from 180 on is in such a box when written a turn back.
pub open spec fn both_ways(b: Bounds, boxes: Seq<Bounds>) -> bool {
    &&& boxes.len() > 0 && boxes[0] == b
    &&& forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && #[trigger] within(b, x, y) && far.ieee_le(HALF_TURN)
        ==> one_holds(boxes, far, y)
    &&& forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && #[trigger] within(b, far, y) && HALF_TURN.ieee_le(far)
        ==> one_holds(boxes, x, y)
}

/// What a search round the earth tries for a box: every longitude, or the box in both turns.
pub open spec fn tried(b: Bounds, boxes: Seq<Bounds>) -> bool {
    boxes.len() > 0 && all_round(boxes[0], b) || both_ways(b, boxes)
}

pub open spec fn some_meet(a: Seq<Bounds>, b: Seq<Bounds>) -> bool {
    exists|i: int, k: int| 0 <= i < a.len() && 0 <= k < b.len() && meet(#[trigger] a[i], #[trigger] b[k])
}

/// Every place in the box, written a turn on, is in a box that is tried, also where it then lies past 180.
pub open spec fn also_beyond(b: Bounds, boxes: Seq<Bounds>) -> bool {
    boxes.len() > 0 && all_round(boxes[0], b)
        || forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && #[trigger] within(b, x, y) ==> one_holds(boxes, far, y)
}

/// `side` is the longer of the box's two sides, as they are rounded.
pub open spec fn longer_side(b: Bounds, side: f64) -> bool {
    exists|w: f64, h: f64| #[trigger] less(b@[2], b@[0], w) && #[trigger] less(b@[3], b@[1], h) && (side == w || side == h)
        && (number(w) ==> w.ieee_le(side)) && (number(h) ==> h.ieee_le(side))
}

/// What meets a box meets every box around it.
pub proof fn the_outer_box_meets(outer: Bounds, inner: Bounds, other: Bounds)
    requires around(outer, inner), meet(inner, other),
    ensures meet(outer, other),
{
    ordered_are_numbers(inner@[0], other@[2]);
    ordered_are_numbers(other@[0], inner@[2]);
    ordered_are_numbers(inner@[1], other@[3]);
    ordered_are_numbers(other@[1], inner@[3]);
    in_order(outer@[0], inner@[0], other@[2]);
    in_order(other@[0], inner@[2], outer@[2]);
    in_order(outer@[1], inner@[1], other@[3]);
    in_order(other@[1], inner@[3], outer@[3]);
}

/// A longitude between two others is in a box whose sides are a margin beyond them.
pub proof fn in_the_wider_box(wide: Bounds, first: f64, x: f64, last: f64)
    requires
        ieee(), margin(TOLERANCE), less(first, TOLERANCE, wide@[0]), more(last, TOLERANCE, wide@[2]),
        first.ieee_le(x), x.ieee_le(last),
    ensures wide@[0].ieee_le(x), x.ieee_le(wide@[2]),
{
    ordered_are_numbers(first, x);
    ordered_are_numbers(x, last);
    in_order(wide@[0], first, x);
    in_order(x, last, wide@[2]);
}

/// Boxes with a common place meet.
pub proof fn the_shared_place(a: Bounds, b: Bounds, x: f64, y: f64)
    requires within(a, x, y), within(b, x, y),
    ensures meet(a, b),
{
    in_order(a@[0], x, b@[2]);
    in_order(b@[0], x, a@[2]);
    in_order(a@[1], y, b@[3]);
    in_order(b@[1], y, a@[3]);
}

pub proof fn around_through(outer: Bounds, middle: Bounds, inner: Bounds)
    requires around(outer, middle), around(middle, inner),
    ensures around(outer, inner),
{
    if number(inner@[0]) {
        ordered_are_numbers(middle@[0], inner@[0]);
        in_order(outer@[0], middle@[0], inner@[0]);
    }
    if number(inner@[1]) {
        ordered_are_numbers(middle@[1], inner@[1]);
        in_order(outer@[1], middle@[1], inner@[1]);
    }
    if number(inner@[2]) {
        ordered_are_numbers(inner@[2], middle@[2]);
        in_order(inner@[2], middle@[2], outer@[2]);
    }
    if number(inner@[3]) {
        ordered_are_numbers(inner@[3], middle@[3]);
        in_order(inner@[3], middle@[3], outer@[3]);
    }
}

}

#[cfg(verus_keep_ghost)]
verus! {

/// Every longitude and latitude as they are written.
pub open spec fn earth(b: Bounds) -> bool {
    western_end(b@[0]) && south_pole(b@[1]) && b@[2] == HALF_TURN && b@[3] == POLE
}

}

/// Whether the box holds a position, be it on an edge. None with NaN for a coordinate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == within(*bounds, x, y)))]
pub(crate) fn holds(bounds: &Bounds, x: f64, y: f64) -> bool {
    at_most(bounds[0], x) && at_most(x, bounds[2]) && at_most(bounds[1], y) && at_most(y, bounds[3])
}

/// Whether these are a longitude and a latitude: from -180 to 180 and from -90 to 90, and numbers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|all: Bounds| #[trigger] earth(all) && out == within(all, x, y),
))]
pub(crate) fn on_earth(x: f64, y: f64) -> bool {
    let all = [lowered(0.0, HALF_TURN), lowered(0.0, POLE), HALF_TURN, POLE];
    #[cfg(verus_keep_ghost)]
    proof! { assert(earth(all)); }
    holds(&all, x, y)
}

/// Whether two boxes have a common point, be it on an edge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == meet(*x, *y)))]
pub fn boxes_meet(x: &Bounds, y: &Bounds) -> bool {
    at_most(x[0], y[2]) && at_most(y[0], x[2]) && at_most(x[1], y[3]) && at_most(y[1], x[3])
}

/// A box and, round the earth, its images one turn away where it passes 180 or -180: every box that a search must try. Two
/// boxes that hold one place meet at one of them, whichever turn each is written in. A box of a whole turn has every
/// longitude, wherever it starts. The promise rests on the premise that rounding keeps the order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures !geographic ==> out@ == seq![bounds], geographic && rounds_in_order() ==> tried(bounds, out@),
))]
pub(crate) fn turns(geographic: bool, bounds: Bounds) -> Vec<Bounds> {
    turns_beyond(geographic, false, bounds)
}

/// Only a geographic index needs another turn for edges east of the seam.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == (geographic && (exists|i: int| 0 <= i < boxes@.len() && above(#[trigger] boxes@[i]@[2], HALF_TURN))),
))]
pub(crate) fn edges_past_seam(geographic: bool, boxes: &[Bounds]) -> bool {
    geographic && some_pass_the_seam(boxes)
}

/// Whether a box goes on east of 180, where it has the longitudes just east of -180 a turn on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == exists|i: int| 0 <= i < boxes@.len() && above(#[trigger] boxes@[i]@[2], HALF_TURN),
))]
pub(crate) fn some_pass_the_seam(boxes: &[Bounds]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant ieee(), i <= boxes@.len(), forall|k: int| 0 <= k < i ==> !above(#[trigger] boxes@[k]@[2], HALF_TURN),
        decreases boxes@.len() - i,
    ))]
    while i < boxes.len() {
        if is_above(boxes[i][2], HALF_TURN) {
            return true;
        }
        i += 1;
    }
    false
}

/// What [`turns`] gives for a box that is sought among boxes as they are written. Where one of those passes 180
/// (`past_seam`), the box is tried a turn on wherever it lies: such a box has a place east of -180 only a turn on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        !geographic ==> out@ == seq![bounds],
        geographic && rounds_in_order() ==> tried(bounds, out@) && (past_seam ==> also_beyond(bounds, out@)),
))]
pub(crate) fn turns_beyond(geographic: bool, past_seam: bool, bounds: Bounds) -> Vec<Bounds> {
    let mut boxes = Vec::new();
    if !geographic {
        boxes.push(bounds);
        #[cfg(verus_keep_ghost)]
        proof! { assert(boxes@ =~= seq![bounds]); }
        return boxes;
    }
    let (west, east) = (bounds[0], bounds[2]);
    let first = lowered(0.0, HALF_TURN);
    let past_west = lowered(first, TOLERANCE);
    let past_east = raised(HALF_TURN, TOLERANCE);
    let near_east = lowered(HALF_TURN, TOLERANCE);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0.0f64.ieee_le(1e-10f64) && 1e-10f64.ieee_le(1e308f64)) by (bit_vector);
        assert(0.0f64.ieee_le(180.0f64) && 180.0f64.ieee_le(1e308f64) && 180.0f64.ieee_le(180.0f64)) by (bit_vector);
        assert(0.0f64.ieee_le(360.0f64) && 360.0f64.ieee_le(1e308f64) && 0.0f64.ieee_le(0.0f64)) by (bit_vector);
        assert(margin(TOLERANCE) && margin(HALF_TURN) && margin(TURN));
        assert(HALF_TURN.ieee_le(past_east) && near_east.ieee_le(HALF_TURN));
    }
    if at_most(TURN, lowered(east, west)) {
        let round = [past_west, bounds[1], past_east, bounds[3]];
        boxes.push(round);
        #[cfg(verus_keep_ghost)]
        proof! {
            if rounds_in_order() {
                assert(order_kept(0.0f64, 0.0f64, HALF_TURN));
                assert(less(0.0f64, HALF_TURN, first) && first.ieee_le(first));
                assert(western_end(first) && round@[0].ieee_le(first));
                assert(boxes@[0] == round && all_round(boxes@[0], bounds));
            }
        }
        return boxes;
    }
    let onward = [raised(west, TURN), bounds[1], raised(east, TURN), bounds[3]];
    let back = [lowered(west, TURN), bounds[1], lowered(east, TURN), bounds[3]];
    boxes.push(bounds);
    if past_seam || at_most(onward[0], past_east) {
        boxes.push(onward);
    }
    if at_most(near_east, east) {
        boxes.push(back);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(boxes@[0] == bounds);
        assert forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && #[trigger] within(bounds, x, y) && past_seam && rounds_in_order()
            implies one_holds(boxes@, far, y) by {
            assert(order_kept(west, x, TURN) && order_kept(x, east, TURN));
            assert(more(west, TURN, onward@[0]) && more(x, TURN, far) && more(east, TURN, onward@[2]));
            assert(boxes@[1] == onward && within(boxes@[1], far, y));
        }
        assert forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && #[trigger] within(bounds, x, y) && far.ieee_le(HALF_TURN) && rounds_in_order()
            implies one_holds(boxes@, far, y) by {
            assert(order_kept(west, x, TURN) && order_kept(x, east, TURN));
            assert(more(west, TURN, onward@[0]) && more(x, TURN, far) && more(east, TURN, onward@[2]));
            in_order(onward@[0], far, HALF_TURN);
            in_order(onward@[0], HALF_TURN, past_east);
            assert(boxes@[1] == onward && within(boxes@[1], far, y));
        }
        assert forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && #[trigger] within(bounds, far, y) && HALF_TURN.ieee_le(far) && rounds_in_order()
            implies one_holds(boxes@, x, y) by {
            assert(order_kept(west, far, TURN) && order_kept(far, east, TURN));
            assert(less(west, TURN, back@[0]) && less(far, TURN, x) && less(east, TURN, back@[2]));
            in_order(near_east, HALF_TURN, far);
            in_order(near_east, far, east);
            assert(boxes@[boxes@.len() - 1] == back && within(boxes@[boxes@.len() - 1], x, y));
        }
    }
    boxes
}

/// Whether a box of one list meets a box of the other. Of two boxes that go round the earth, give what [`turns`] gives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == some_meet(a@, b@)))]
pub(crate) fn some_boxes_meet(a: &[Bounds], b: &[Bounds]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            ieee(),
            i <= a.len(),
            forall|p: int, q: int| 0 <= p < i && 0 <= q < b@.len() ==> !meet(#[trigger] a@[p], #[trigger] b@[q]),
        decreases a.len() - i,
    ))]
    while i < a.len() {
        let mut k = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                ieee(),
                i < a.len(), k <= b.len(),
                forall|q: int| 0 <= q < k ==> !meet(a@[i as int], #[trigger] b@[q]),
            decreases b.len() - k,
        ))]
        while k < b.len() {
            if boxes_meet(&a[i], &b[k]) {
                return true;
            }
            k += 1;
        }
        i += 1;
    }
    false
}

/// Whether two boxes meet, and round the earth also whether one meets the other as written a turn on or a turn back. So boxes
/// that hold one place meet, whichever turn each is written in. The other box has a margin where it is written anew, so they may
/// also be told as meeting where they are only close.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        !geographic ==> out == meet(*a, *b),
        meet(*a, *b) ==> out,
        geographic && rounds_in_order() ==> forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && within(*a, x, y)
            && #[trigger] within(*b, far, y) ==> out,
        geographic && rounds_in_order() ==> forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && within(*a, far, y)
            && #[trigger] within(*b, x, y) ==> out,
))]
pub(crate) fn meet_round(geographic: bool, a: &Bounds, b: &Bounds) -> bool {
    if boxes_meet(a, b) {
        return true;
    }
    if !geographic {
        return false;
    }
    let (first, last) = (lowered(b[0], TURN), lowered(b[2], TURN));
    let (start, end) = (raised(b[0], TURN), raised(b[2], TURN));
    let back = [lowered(first, TOLERANCE), b[1], raised(last, TOLERANCE), b[3]];
    let onward = [lowered(start, TOLERANCE), b[1], raised(end, TOLERANCE), b[3]];
    let met = boxes_meet(a, &back) || boxes_meet(a, &onward);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0.0f64.ieee_le(1e-10f64) && 1e-10f64.ieee_le(1e308f64)) by (bit_vector);
        assert(0.0f64.ieee_le(360.0f64) && 360.0f64.ieee_le(1e308f64)) by (bit_vector);
        assert(margin(TOLERANCE) && margin(TURN));
        assert forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && within(*a, x, y) && #[trigger] within(*b, far, y)
            && rounds_in_order() implies met by {
            assert(order_kept(b@[0], far, TURN) && order_kept(far, b@[2], TURN));
            assert(less(b@[0], TURN, first) && less(far, TURN, x) && less(b@[2], TURN, last));
            in_the_wider_box(back, first, x, last);
            the_shared_place(*a, back, x, y);
        }
        assert forall|x: f64, far: f64, y: f64| #[trigger] a_turn_on(x, far) && within(*a, far, y) && #[trigger] within(*b, x, y)
            && rounds_in_order() implies met by {
            assert(order_kept(b@[0], x, TURN) && order_kept(x, b@[2], TURN));
            assert(more(b@[0], TURN, start) && more(x, TURN, far) && more(b@[2], TURN, end));
            in_the_wider_box(onward, start, far, end);
            the_shared_place(*a, onward, far, y);
        }
    }
    met
}

/// The box of a shape around a pole, from the box of its edges: every longitude, up to that pole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        around(out, *edges), HALF_TURN.ieee_le(out@[2]), north ==> POLE.ieee_le(out@[3]),
        rounds_in_order() ==> forall|o: f64| #[trigger] western_end(o) ==> out@[0].ieee_le(o),
        rounds_in_order() && !north ==> forall|o: f64| #[trigger] south_pole(o) ==> out@[1].ieee_le(o),
))]
pub(crate) fn up_to_the_pole(edges: &Bounds, north: bool) -> Bounds {
    let (western, southern) = (lowered(0.0, HALF_TURN), lowered(0.0, POLE));
    let (past_west, past_east) = (lowered(western, TOLERANCE), raised(HALF_TURN, TOLERANCE));
    let polar = if north {
        [past_west, edges[1], past_east, raised(POLE, TOLERANCE)]
    } else {
        [past_west, lowered(southern, TOLERANCE), past_east, edges[3]]
    };
    let widest = joined(edges, &polar);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0.0f64.ieee_le(1e-10f64) && 1e-10f64.ieee_le(1e308f64)) by (bit_vector);
        assert(0.0f64.ieee_le(180.0f64) && 180.0f64.ieee_le(1e308f64) && 180.0f64.ieee_le(180.0f64)) by (bit_vector);
        assert(0.0f64.ieee_le(90.0f64) && 90.0f64.ieee_le(1e308f64) && 90.0f64.ieee_le(90.0f64)) by (bit_vector);
        assert(0.0f64.ieee_le(0.0f64)) by (bit_vector);
        assert(margin(TOLERANCE) && margin(HALF_TURN) && margin(POLE));
        ordered_are_numbers(western, 0.0f64);
        ordered_are_numbers(southern, 0.0f64);
        ordered_are_numbers(past_west, western);
        ordered_are_numbers(HALF_TURN, past_east);
        in_order(HALF_TURN, past_east, widest@[2]);
        in_order(widest@[0], past_west, western);
        if north {
            ordered_are_numbers(POLE, polar@[3]);
            in_order(POLE, polar@[3], widest@[3]);
        } else {
            ordered_are_numbers(polar@[1], southern);
            in_order(widest@[1], polar@[1], southern);
        }
        assert forall|o: f64| #[trigger] western_end(o) && rounds_in_order() implies widest@[0].ieee_le(o) by {
            assert(order_kept(0.0f64, 0.0f64, HALF_TURN));
            assert(less(0.0f64, HALF_TURN, western));
            in_order(widest@[0], western, o);
        }
        assert forall|o: f64| #[trigger] south_pole(o) && rounds_in_order() && !north implies widest@[1].ieee_le(o) by {
            assert(order_kept(0.0f64, 0.0f64, POLE));
            assert(less(0.0f64, POLE, southern));
            in_order(widest@[1], southern, o);
        }
    }
    widest
}

/// The box around two others. A side that is NaN in one of them is that of the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures around(out, *a), around(out, *b)))]
pub(crate) fn joined(a: &Bounds, b: &Bounds) -> Bounds {
    [least(a[0], b[0]), least(a[1], b[1]), greatest(a[2], b[2]), greatest(a[3], b[3])]
}

/// The box of a cell from the boxes of its four sides and from the longitudes that hold all of them, with a margin. No point of
/// a cell is north or south of all its sides, but for a pole that lies in it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), margin(spare),
    ensures
        forall|j: int, k: int, y: f64| 0 <= j < 4 && 0 <= k < 4 && #[trigger] sides@[j]@[1].ieee_le(y) && #[trigger] y.ieee_le(sides@[k]@[3])
            ==> out@[1].ieee_le(y) && y.ieee_le(out@[3]),
        forall|x: f64| west.ieee_le(x) && #[trigger] x.ieee_le(east) ==> out@[0].ieee_le(x) && x.ieee_le(out@[2]),
))]
pub(crate) fn around_sides(sides: &[Bounds; 4], west: f64, east: f64, spare: f64) -> Bounds {
    let (one, other) = (joined(&sides[0], &sides[1]), joined(&sides[2], &sides[3]));
    let all = joined(&one, &other);
    let whole = [lowered(west, spare), lowered(all[1], spare), raised(east, spare), raised(all[3], spare)];
    #[cfg(verus_keep_ghost)]
    proof! {
        around_through(all, one, sides@[0]);
        around_through(all, one, sides@[1]);
        around_through(all, other, sides@[2]);
        around_through(all, other, sides@[3]);
        assert forall|j: int, k: int, y: f64| 0 <= j < 4 && 0 <= k < 4 && #[trigger] sides@[j]@[1].ieee_le(y) && #[trigger] y.ieee_le(sides@[k]@[3])
            implies whole@[1].ieee_le(y) && y.ieee_le(whole@[3]) by {
            assert(around(all, sides@[j]) && around(all, sides@[k]));
            ordered_are_numbers(sides@[j]@[1], y);
            ordered_are_numbers(y, sides@[k]@[3]);
            in_order(all@[1], sides@[j]@[1], y);
            in_order(y, sides@[k]@[3], all@[3]);
            ordered_are_numbers(all@[1], y);
            ordered_are_numbers(y, all@[3]);
            in_order(whole@[1], all@[1], y);
            in_order(y, all@[3], whole@[3]);
        }
        assert forall|x: f64| west.ieee_le(x) && #[trigger] x.ieee_le(east) implies whole@[0].ieee_le(x) && x.ieee_le(whole@[2]) by {
            ordered_are_numbers(west, x);
            ordered_are_numbers(x, east);
            in_order(whole@[0], west, x);
            in_order(x, east, whole@[2]);
        }
    }
    whole
}

/// The box of the straight edge between two points, with a margin on each side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        number(e.0@[0]) && number(e.0@[1]) && number(e.1@[0]) && number(e.1@[1])
            ==> within(out, e.0@[0], e.0@[1]) && within(out, e.1@[0], e.1@[1]),
))]
pub fn edge_box(e: &([f64; 2], [f64; 2])) -> Bounds {
    let (a, b) = (e.0, e.1);
    let west = least(a[0], b[0]);
    let south = least(a[1], b[1]);
    let east = greatest(a[0], b[0]);
    let north = greatest(a[1], b[1]);
    let out = [lowered(west, TOLERANCE), lowered(south, TOLERANCE), raised(east, TOLERANCE), raised(north, TOLERANCE)];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0.0f64.ieee_le(1e-10f64) && 1e-10f64.ieee_le(1e308f64)) by (bit_vector);
        assert(margin(TOLERANCE));
        if number(a@[0]) && number(a@[1]) && number(b@[0]) && number(b@[1]) {
            in_order(out@[0], west, a@[0]);
            in_order(out@[0], west, b@[0]);
            in_order(out@[1], south, a@[1]);
            in_order(out@[1], south, b@[1]);
            in_order(a@[0], east, out@[2]);
            in_order(b@[0], east, out@[2]);
            in_order(a@[1], north, out@[3]);
            in_order(b@[1], north, out@[3]);
        }
    }
    out
}

/// Whether the longer side of `a` is at least that of `b`. Either answer is a right one: it says which of two nodes is
/// opened first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|p: f64, q: f64| #[trigger] longer_side(*a, p) && #[trigger] longer_side(*b, q) && out == q.ieee_le(p),
))]
pub(crate) fn wider(a: &Bounds, b: &Bounds) -> bool {
    let (width_a, height_a) = (lowered(a[2], a[0]), lowered(a[3], a[1]));
    let (width_b, height_b) = (lowered(b[2], b[0]), lowered(b[3], b[1]));
    let of_a = greatest(width_a, height_a);
    let of_b = greatest(width_b, height_b);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(less(a@[2], a@[0], width_a) && less(a@[3], a@[1], height_a) && longer_side(*a, of_a));
        assert(less(b@[2], b@[0], width_b) && less(b@[3], b@[1], height_b) && longer_side(*b, of_b));
    }
    at_most(of_b, of_a)
}
