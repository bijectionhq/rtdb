//! How the latitudes of an edge's part stand to those of a box, which way an edge goes round, and what a box leaves out.
//!
//! The exact arithmetic tells how one latitude stands to another. What follows from that for a stretch of latitudes is decided
//! here. `verification/verus/box_latitudes` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use crate::{boxes::{HALF_TURN, POLE, TURN}, float::{at_most, greatest, least, lowered, raised}};

#[cfg(verus_keep_ghost)]
use super::places::{in_the_turn, spans};
#[cfg(verus_keep_ghost)]
use crate::{boxes::{south_pole, western_end}, float::{ieee, in_order, less, more, number, one_is_at_most, ordered_are_numbers}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `o` tells how `x` stands to `y`.
pub open spec fn told(o: Ordering, x: real, y: real) -> bool {
    match o { Ordering::Less => x < y, Ordering::Equal => x == y, Ordering::Greater => x > y }
}

pub open spec fn upper(x: real, y: real) -> real { if x < y { y } else { x } }

pub open spec fn under(x: real, y: real) -> real { if x < y { x } else { y } }

/// Some latitude is on the way between `from` and `to`, whichever is higher, and in the box.
pub open spec fn shared(from: f64, to: f64, south: f64, north: f64) -> bool {
    exists|y: f64| #[trigger] between(from, to, y) && south.ieee_le(y) && y.ieee_le(north)
}

pub open spec fn between(from: f64, to: f64, y: f64) -> bool {
    from.ieee_le(y) && y.ieee_le(to) || to.ieee_le(y) && y.ieee_le(from)
}

/// `y` is a number above `x`.
pub open spec fn past(x: f64, y: f64) -> bool { x.ieee_le(y) && !y.ieee_le(x) }

/// The way ends at the north pole and the box has it, or both have the south pole. A pole has every longitude.
pub open spec fn shared_pole(from: f64, to: f64, south: f64, north: f64) -> bool {
    ||| POLE.ieee_le(north) && (POLE.ieee_le(from) || POLE.ieee_le(to))
    ||| exists|o: f64| #[trigger] south_pole(o) && south.ieee_le(o) && (from.ieee_le(o) || to.ieee_le(o))
}

}

/// How the higher of two latitudes stands to the one that both were compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|x: real, z: real, y: real| #[trigger] told(a, x, y) && #[trigger] told(b, z, y) ==> told(out, upper(x, z), y),
))]
pub(super) fn higher(a: Ordering, b: Ordering) -> Ordering {
    match (a, b) {
        (Ordering::Greater, _) | (_, Ordering::Greater) => Ordering::Greater,
        (Ordering::Equal, _) | (_, Ordering::Equal) => Ordering::Equal,
        (Ordering::Less, Ordering::Less) => Ordering::Less,
    }
}

/// How the lower of two latitudes stands to the one that both were compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|x: real, z: real, y: real| #[trigger] told(a, x, y) && #[trigger] told(b, z, y) ==> told(out, under(x, z), y),
))]
pub(super) fn lower(a: Ordering, b: Ordering) -> Ordering {
    match (a, b) {
        (Ordering::Less, _) | (_, Ordering::Less) => Ordering::Less,
        (Ordering::Equal, _) | (_, Ordering::Equal) => Ordering::Equal,
        (Ordering::Greater, Ordering::Greater) => Ordering::Greater,
    }
}

/// Whether a stretch of latitudes and the box have one in common, from how the highest of the stretch stands to the box's
/// south and the lowest to its north.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|high: real, low: real, south: real, north: real|
        #[trigger] told(highest, high, south) && #[trigger] told(lowest, low, north) && low <= high && south <= north
            ==> out == (upper(low, south) <= under(high, north)),
))]
pub(super) fn overlap(highest: Ordering, lowest: Ordering) -> bool {
    !matches!(highest, Ordering::Less) && !matches!(lowest, Ordering::Greater)
}

/// Whether all of a stretch of latitudes is in the box, from how its lowest stands to the box's south and its highest to the
/// north.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|high: real, low: real, south: real, north: real|
        #[trigger] told(lowest, low, south) && #[trigger] told(highest, high, north) ==> out == (south <= low && high <= north),
))]
pub(super) fn holds(lowest: Ordering, highest: Ordering) -> bool {
    !matches!(lowest, Ordering::Less) && !matches!(highest, Ordering::Greater)
}

/// Whether an edge along one meridian meets the box, `abreast` where the box has that meridian.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), number(from), number(to), south.ieee_le(north),
    ensures
        abreast && shared(from, to, south, north) ==> out,
        POLE.ieee_le(north) && (POLE.ieee_le(from) || POLE.ieee_le(to)) ==> out,
        out ==> shared_pole(from, to, south, north) || abreast && shared(from, to, south, north),
))]
pub(super) fn meridian_meets(abreast: bool, from: f64, to: f64, south: f64, north: f64) -> bool {
    let (low, high) = (least(from, to), greatest(from, to));
    let pole = lowered(0.0, POLE);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(south_pole(pole));
        one_is_at_most(from, to);
        ordered_are_numbers(south, north);
        if shared(from, to, south, north) {
            let y = choose|y: f64| #[trigger] between(from, to, y) && south.ieee_le(y) && y.ieee_le(north);
            if from.ieee_le(y) && y.ieee_le(to) { in_order(low, from, y); in_order(y, to, high); } else { in_order(low, to, y); in_order(y, from, high); }
            in_order(low, y, north);
            in_order(south, y, high);
        }
        if POLE.ieee_le(from) { in_order(POLE, from, high); }
        if POLE.ieee_le(to) { in_order(POLE, to, high); }
    }
    if at_most(POLE, high) && at_most(POLE, north) || at_most(low, pole) && at_most(south, pole) {
        return true;
    }
    let out = abreast && at_most(low, north) && at_most(south, high);
    #[cfg(verus_keep_ghost)]
    proof! {
        if out {
            one_is_at_most(low, south);
            // The higher of the two lower ends is in both.
            let y = if low.ieee_le(south) { south } else { low };
            in_order(low, from, high);
            assert(low.ieee_le(y) && y.ieee_le(high));
            if from.ieee_le(to) {
                in_order(from, low, y);
                in_order(y, high, to);
            } else {
                in_order(to, low, y);
                in_order(y, high, from);
            }
            assert(between(from, to, y));
        }
    }
    out
}

/// Whether an edge along one meridian is in the box, `abreast` where the box has that meridian. An edge that is only a pole is on
/// every meridian.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out ==> south.ieee_le(from) && from.ieee_le(north) && south.ieee_le(to) && to.ieee_le(north),
        out ==> abreast || POLE.ieee_le(from) && POLE.ieee_le(to)
            || exists|o: f64| #[trigger] south_pole(o) && from.ieee_le(o) && to.ieee_le(o),
        (abreast || POLE.ieee_le(from) && POLE.ieee_le(to))
            && south.ieee_le(from) && from.ieee_le(north) && south.ieee_le(to) && to.ieee_le(north) ==> out,
))]
pub(super) fn meridian_within(abreast: bool, from: f64, to: f64, south: f64, north: f64) -> bool {
    let pole = lowered(0.0, POLE);
    #[cfg(verus_keep_ghost)]
    proof! { assert(south_pole(pole)); }
    let only_a_pole = at_most(POLE, from) && at_most(POLE, to) || at_most(from, pole) && at_most(to, pole);
    (abreast || only_a_pole) && at_most(south, from) && at_most(from, north) && at_most(south, to) && at_most(to, north)
}

/// Whether a box has every longitude. The sides are read as written: their distance rounds to a whole turn also where a sliver
/// is left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out ==> forall|x: f64| #[trigger] in_the_turn(x) ==> spans(west, east, x),
        !out ==> !HALF_TURN.ieee_le(east) || exists|o: f64| #[trigger] western_end(o) && !west.ieee_le(o),
))]
pub(super) fn every_longitude(west: f64, east: f64) -> bool {
    let first = lowered(0.0, HALF_TURN);
    let out = at_most(west, first) && at_most(HALF_TURN, east);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(western_end(first));
        if out {
            assert forall|x: f64| #[trigger] in_the_turn(x) implies spans(west, east, x) by {
                assert(first.ieee_le(x));
                in_order(west, first, x);
                in_order(x, HALF_TURN, east);
                in_order(west, x, east);
            }
        }
    }
    out
}

/// The longitude of an edge's far end on the shorter way from `from`: as written, or a turn on or back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|apart: f64, back: f64| #[trigger] less(to, from, apart) && #[trigger] western_end(back) && {
        if past(HALF_TURN, apart) { less(to, TURN, out) } else if past(apart, back) { more(to, TURN, out) } else { out == to }
    },
))]
pub(super) fn shorter_way(from: f64, to: f64) -> f64 {
    let apart = lowered(to, from);
    let back = lowered(0.0, HALF_TURN);
    #[cfg(verus_keep_ghost)]
    proof! { assert(less(to, from, apart) && western_end(back)); }
    if at_most(HALF_TURN, apart) && !at_most(apart, HALF_TURN) {
        lowered(to, TURN)
    } else if at_most(apart, back) && !at_most(back, apart) {
        raised(to, TURN)
    } else {
        to
    }
}

/// Whether an edge goes from one longitude to another as its plane says that it turns. Where the two disagree, its ends lie on
/// meridians so near that their directions do not tell them apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(), number(from), number(to),
    ensures out == (eastward > 0 && !to.ieee_le(from) || eastward < 0 && !from.ieee_le(to)),
))]
pub(super) fn leaves_its_meridian(eastward: i8, from: f64, to: f64) -> bool {
    eastward > 0 && !at_most(to, from) || eastward < 0 && !at_most(from, to)
}

/// A position that a box leaves out.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(super) enum LeftOut {
    /// The pole at this latitude.
    Pole(f64),
    /// Any position between the box's meridians on the other side.
    Beside,
}

/// One position in each part of what a box leaves out: a cap at each pole that it doesn't reach where it has every longitude, and
/// else one part, which has each pole that the box hasn't.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|pole: f64| #[trigger] south_pole(pole) && {
        &&& whole ==> out@.len() == (if POLE.ieee_le(north) { 0int } else { 1 }) + (if south.ieee_le(pole) { 0int } else { 1 })
        &&& whole && out@.len() == 2 ==> out@[0] == LeftOut::Pole(POLE) && out@[1] == LeftOut::Pole(pole)
        &&& !whole ==> out@.len() == 1
        &&& forall|i: int| 0 <= i < out@.len() ==> {
            ||| #[trigger] out@[i] == LeftOut::Pole(POLE) && !POLE.ieee_le(north)
            ||| out@[i] == LeftOut::Pole(pole) && !south.ieee_le(pole)
            ||| !whole && out@[i] == LeftOut::Beside && POLE.ieee_le(north) && south.ieee_le(pole)
        }
    },
))]
pub(super) fn left_out(whole: bool, south: f64, north: f64) -> Vec<LeftOut> {
    let pole = lowered(0.0, POLE);
    #[cfg(verus_keep_ghost)]
    proof! { assert(south_pole(pole)); }
    let (has_north, has_south) = (at_most(POLE, north), at_most(south, pole));
    let mut out: Vec<LeftOut> = Vec::with_capacity(2);
    if !has_north { out.push(LeftOut::Pole(POLE)); }
    if !has_south && (whole || has_north) { out.push(LeftOut::Pole(pole)); }
    if !whole && has_north && has_south { out.push(LeftOut::Beside); }
    out
}
