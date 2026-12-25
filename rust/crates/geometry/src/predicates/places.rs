//! Where a position lies whose place is known to within an accuracy: inside, outside, or uncertain between the two.
//!
//! What is told as certain holds at the position itself too, whatever the rounding. `verification/verus/box_tree` mounts
//! this file.

#![allow(unexpected_cfgs)]

use crate::{boxes::{Bounds, HALF_TURN, POLE}, float::{at_most, lowered, raised}};

#[cfg(verus_keep_ghost)]
use crate::boxes::{south_pole, western_end};
#[cfg(verus_keep_ghost)]
use crate::float::{ieee, in_order, less, margin, more, number};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a position lies relative to a region.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Classification {
    /// Every place that the position can have is in the region.
    Inside,
    /// None is.
    Outside,
    /// The region's boundary is within the accuracy.
    Uncertain,
    /// The position has no accuracy.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The longitude `x` is on the way from `west` eastward to `east`, both included. The way passes 180 where `west` is the
/// higher number.
pub open spec fn spans(west: f64, east: f64, x: f64) -> bool {
    if west.ieee_le(east) { west.ieee_le(x) && x.ieee_le(east) } else { west.ieee_le(x) || x.ieee_le(east) }
}

/// The longitude is written in the turn from -180 to 180.
pub open spec fn in_the_turn(x: f64) -> bool { x.ieee_le(HALF_TURN) && forall|o: f64| #[trigger] western_end(o) ==> o.ieee_le(x) }

pub open spec fn in_a_part(parts: Seq<(f64, f64)>, x: f64) -> bool {
    exists|i: int| 0 <= i < parts.len() && (#[trigger] parts[i]).0.ieee_le(x) && x.ieee_le(parts[i].1)
}

/// The place is in the box, by the longitude with which it is written.
pub open spec fn as_written(area: Bounds, x: f64, y: f64) -> bool {
    area@[1].ieee_le(y) && y.ieee_le(area@[3]) && spans(area@[0], area@[2], x)
}

}

/// Whether a longitude is on the way from `west` eastward to `east`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == spans(west, east, x)))]
fn spanned(west: f64, east: f64, x: f64) -> bool {
    if at_most(west, east) { at_most(west, x) && at_most(x, east) } else { at_most(west, x) || at_most(x, east) }
}

/// The way from `west` eastward to `east` in parts that don't pass 180.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures forall|x: f64| in_the_turn(x) ==> spans(west, east, x) == #[trigger] in_a_part(out@, x),
))]
pub(crate) fn way_in_parts(west: f64, east: f64) -> Vec<(f64, f64)> {
    let mut parts = Vec::new();
    if at_most(west, east) {
        parts.push((west, east));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(parts@[0] == (west, east));
            assert forall|x: f64| in_the_turn(x) implies spans(west, east, x) == #[trigger] in_a_part(parts@, x) by {}
        }
        return parts;
    }
    let first = lowered(0.0, HALF_TURN);
    parts.push((west, HALF_TURN));
    parts.push((first, east));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(western_end(first));
        assert(parts@[0] == (west, HALF_TURN) && parts@[1] == (first, east));
        assert forall|x: f64| in_the_turn(x) implies spans(west, east, x) == #[trigger] in_a_part(parts@, x) by {
            assert(first.ieee_le(x));
        }
    }
    parts
}

/// Whether a box of longitudes and latitudes has a place, its sides included. A pole has every longitude, and 180 and -180
/// are one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out ==> area@[1].ieee_le(y) && y.ieee_le(area@[3]),
        as_written(area, x, y) ==> out,
        area@[1].ieee_le(y) && y.ieee_le(area@[3]) && POLE.ieee_le(y) ==> out,
        area@[1].ieee_le(y) && y.ieee_le(area@[3]) && (forall|o: f64| #[trigger] south_pole(o) ==> y.ieee_le(o)) ==> out,
        HALF_TURN.ieee_le(x) && (forall|o: f64| #[trigger] western_end(o) ==> as_written(area, o, y)) ==> out,
        (forall|o: f64| #[trigger] western_end(o) ==> x.ieee_le(o)) && as_written(area, HALF_TURN, y) ==> out,
        out ==> {
            ||| as_written(area, x, y)
            ||| POLE.ieee_le(y)
            ||| exists|o: f64| #[trigger] south_pole(o) && y.ieee_le(o)
            ||| HALF_TURN.ieee_le(x)
            ||| exists|o: f64| #[trigger] western_end(o) && x.ieee_le(o)
        },
))]
pub(crate) fn box_has(area: Bounds, x: f64, y: f64) -> bool {
    let south = lowered(0.0, POLE);
    let west = lowered(0.0, HALF_TURN);
    #[cfg(verus_keep_ghost)]
    proof! { assert(south_pole(south) && western_end(west)); }
    if !at_most(area[1], y) || !at_most(y, area[3]) {
        return false;
    }
    spanned(area[0], area[2], x)
        || at_most(POLE, y)
        || at_most(y, south)
        || at_most(HALF_TURN, x) && spanned(area[0], area[2], west)
        || at_most(x, west) && spanned(area[0], area[2], HALF_TURN)
}

/// Which sides bound a box, first its southern and its northern parallel, then its meridians. A parallel at a pole is the pole,
/// and bounds nothing where the box goes on around it. A box that is only a pole has that for its boundary. Meridians bound
/// nothing where the box has every longitude.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        area@[3].ieee_le(area@[1]) ==> out.0 && out.1,
        !out.0 && !out.1 && !out.2 ==> forall|x: f64, y: f64| #[trigger] as_written(area, x, y) || !in_the_turn(x)
            || !y.ieee_le(POLE) || !(forall|o: f64| #[trigger] south_pole(o) ==> o.ieee_le(y)),
        !out.0 ==> exists|o: f64| #[trigger] south_pole(o) && area@[1].ieee_le(o),
        !out.1 ==> POLE.ieee_le(area@[3]),
        !out.2 ==> HALF_TURN.ieee_le(area@[2]) && exists|o: f64| #[trigger] western_end(o) && area@[0].ieee_le(o),
))]
pub(crate) fn bounding_sides(area: Bounds) -> (bool, bool, bool) {
    let (south, west) = (lowered(0.0, POLE), lowered(0.0, HALF_TURN));
    #[cfg(verus_keep_ghost)]
    proof! { assert(south_pole(south) && western_end(west)); }
    let goes_on = !at_most(area[3], area[1]);
    let out = (
        !(goes_on && at_most(area[1], south)),
        !(goes_on && at_most(POLE, area[3])),
        !(at_most(area[0], west) && at_most(HALF_TURN, area[2])),
    );
    #[cfg(verus_keep_ghost)]
    proof! {
        if !out.0 && !out.1 && !out.2 {
            assert forall|x: f64, y: f64| in_the_turn(x) && y.ieee_le(POLE) && (forall|o: f64| #[trigger] south_pole(o) ==> o.ieee_le(y))
                implies #[trigger] as_written(area, x, y) by {
                in_order(area@[1], south, y);
                in_order(y, POLE, area@[3]);
                in_order(area@[0], west, x);
                in_order(x, HALF_TURN, area@[2]);
            }
        }
    }
    out
}

/// The latitudes at which a side along a meridian is drawn. Two poles fix no arc, so a side that joins them passes the equator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out@.len() >= 2, out@[0] == from, out@.last() == to,
        out@.len() == 3 ==> out@[1] == 0.0f64,
        out@.len() != 3 ==> out@.len() == 2 && exists|o: f64| #[trigger] south_pole(o)
            && !(from.ieee_le(o) && POLE.ieee_le(to)) && !(to.ieee_le(o) && POLE.ieee_le(from)),
))]
pub(crate) fn along_a_meridian(from: f64, to: f64) -> Vec<f64> {
    let south = lowered(0.0, POLE);
    #[cfg(verus_keep_ghost)]
    proof! { assert(south_pole(south)); }
    let mut out = Vec::new();
    out.push(from);
    if at_most(from, south) && at_most(POLE, to) || at_most(to, south) && at_most(POLE, from) {
        out.push(0.0);
    }
    out.push(to);
    out
}

/// Whether a boundary at this distance is to be told as within `limit`. The slack is what the computed distance may be off.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        number(distance) && margin(slack) && distance.ieee_le(limit) ==> out,
        out ==> exists|o: f64| #[trigger] less(distance, slack, o) && o.ieee_le(limit),
        !out ==> exists|o: f64| #[trigger] less(distance, slack, o) && !o.ieee_le(limit),
))]
pub(crate) fn reaches(distance: f64, slack: f64, limit: f64) -> bool {
    let nearest = lowered(distance, slack);
    #[cfg(verus_keep_ghost)]
    proof! {
        if number(distance) && margin(slack) && distance.ieee_le(limit) { in_order(nearest, distance, limit); }
    }
    at_most(nearest, limit)
}

/// How far to seek what [`reaches`] accepts within `limit`: as far as `guess` where the test refuses that distance itself, and
/// `whole`, the farthest that there is, where it doesn't.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == whole || out == guess && exists|o: f64| #[trigger] less(guess, slack, o) && !o.ieee_le(limit),
))]
pub(crate) fn sought_to(guess: f64, slack: f64, limit: f64, whole: f64) -> f64 {
    if reaches(guess, slack, limit) { whole } else { guess }
}

/// The classification of a position by whether the region's boundary is within its accuracy, and whether the position itself
/// is outside.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !(out is Unknown), (out is Uncertain) == near, (out is Outside) == (!near && outside),
))]
pub(crate) fn settled(near: bool, outside: bool) -> Classification {
    if near {
        Classification::Uncertain
    } else if outside {
        Classification::Outside
    } else {
        Classification::Inside
    }
}

/// The classification of a position by its distance from the centre of a circle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        !(out is Unknown),
        number(distance) && margin(accuracy) && out is Inside ==> distance.ieee_le(radius),
        number(distance) && margin(accuracy) && out is Outside ==> !distance.ieee_le(radius),
        out is Inside ==> exists|o: f64| #[trigger] more(distance, accuracy, o) && o.ieee_le(radius),
        (forall|o: f64| #[trigger] more(distance, accuracy, o) ==> o.ieee_le(radius)) ==> out is Inside,
        (forall|o: f64| #[trigger] more(distance, accuracy, o) ==> !o.ieee_le(radius))
            && (forall|o: f64| #[trigger] less(distance, accuracy, o) ==> !o.ieee_le(radius)) ==> out is Outside,
))]
pub(crate) fn in_circle(distance: f64, accuracy: f64, radius: f64) -> Classification {
    let farthest = raised(distance, accuracy);
    let nearest = lowered(distance, accuracy);
    #[cfg(verus_keep_ghost)]
    proof! {
        if number(distance) && margin(accuracy) {
            if farthest.ieee_le(radius) { in_order(distance, farthest, radius); }
            if distance.ieee_le(radius) { in_order(nearest, distance, radius); }
        }
    }
    if at_most(farthest, radius) {
        Classification::Inside
    } else if !at_most(nearest, radius) {
        Classification::Outside
    } else {
        Classification::Uncertain
    }
}

/// The classification in a union, from those in two parts of it. What is uncertain in one part may be certain in the union,
/// where the other part goes on beyond that boundary, so the caller looks again at what this tells as uncertain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Inside) == (a is Inside || b is Inside), (out is Outside) == (a is Outside && b is Outside),
        (out is Unknown) == (!(out is Inside) && (a is Unknown || b is Unknown)),
))]
pub(crate) fn in_either(a: Classification, b: Classification) -> Classification {
    match (a, b) {
        (Classification::Inside, _) | (_, Classification::Inside) => Classification::Inside,
        (Classification::Unknown, _) | (_, Classification::Unknown) => Classification::Unknown,
        (Classification::Outside, Classification::Outside) => Classification::Outside,
        _ => Classification::Uncertain,
    }
}
