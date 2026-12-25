//! What a shape is asked and when its edges settle the answer. A prepared shape and the shape itself go through one way.
//!
//! The accuracy of a position says what is asked, the distances to the edges say whether the boundary is near, and a search by
//! cells passes over no edge that its reach holds. `verification/verus/shape_answers` mounts this file.

#![allow(unexpected_cfgs)]

use super::reach::within_slack;
use crate::{
    boxes::{Bounds, HALF_TURN, POLE, TURN},
    float::{at_most, is_number, lowered, over, raised, times},
};

#[cfg(verus_keep_ghost)]
use super::reach::{refused, taken};
#[cfg(verus_keep_ghost)]
use crate::{boxes::{south_pole, western_end}, float::{ieee, in_order, less, margin, more, number, one_is_at_most, ordered_are_numbers, product, quotient}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The greatest finite number.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const GREATEST: f64 = 1.797_693_134_862_315_7e308;
/// An eighth of a turn in radians. A reach beyond it is as good as everywhere.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const EIGHTH: f64 = 0.785_398_163_397_448_3;
/// What is left of a computed angle after its relative rounding.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const KEPT: f64 = 0.999_999_999_999;

/// What the accuracy of a position asks of a region.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Asked {
    /// The position has no accuracy, so its place cannot be told.
    Unknown,
    /// The accuracy is not finite, or below zero.
    Refused,
    /// The place itself.
    Itself,
    /// Every place within so many metres.
    Within(f64),
}

/// What the distances to the edges of an area say at an accuracy.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Edges {
    Near,
    /// Only an edge along the antimeridian is near, and whether it bounds anything is still to be asked.
    NearTheSeam,
    Apart,
}

/// How far a search goes on from a cell that the shape itself does not meet.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Beyond {
    Nothing,
    /// So many radians.
    Within(f64),
    Everywhere,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Finite and not below zero.
pub open spec fn metres(x: f64) -> bool { 0.0f64.ieee_le(x) && x.ieee_le(GREATEST) }

/// PREMISE on the machine's product: what is within the limit stays so when a millionth of a millionth is taken off.
pub open spec fn stays_within(limit: f64) -> bool {
    forall|x: f64, o: f64| #[trigger] product(x, KEPT, o) && x.ieee_le(limit) ==> o.ieee_le(limit)
}

/// The box has every longitude.
pub open spec fn whole_turn(b: Bounds) -> bool { western_end(b@[0]) && b@[2] == HALF_TURN }

}

/// What is asked of a region at an accuracy, the same of a shape, a prepared shape, a box and a circle.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        (out is Unknown) == (accuracy is None),
        accuracy matches Some(a) ==> {
            &&& (out is Refused) == !metres(a)
            &&& (out is Itself) == (metres(a) && a.ieee_le(0.0f64))
            &&& (out matches Asked::Within(m) ==> m == a)
        },
))]
pub(crate) fn asked(accuracy: Option<f64>) -> Asked {
    let Some(a) = accuracy else {
        return Asked::Unknown;
    };
    if !at_most(0.0, a) || !at_most(a, GREATEST) {
        Asked::Refused
    } else if at_most(a, 0.0) {
        Asked::Itself
    } else {
        Asked::Within(a)
    }
}

/// What the nearest edge of all others and the nearest along the antimeridian say. An answer that needs no further look at the
/// seam is given only where the seam cannot change it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures match out {
        Edges::Near => taken(boundary, accuracy),
        Edges::NearTheSeam => refused(boundary, accuracy) && taken(seam, accuracy),
        Edges::Apart => refused(boundary, accuracy) && refused(seam, accuracy),
    },
))]
pub(crate) fn nearest_edges(boundary: f64, seam: f64, accuracy: f64) -> Edges {
    if within_slack(boundary, accuracy) {
        Edges::Near
    } else if within_slack(seam, accuracy) {
        Edges::NearTheSeam
    } else {
        Edges::Apart
    }
}

/// How far to search from a cell that the shape does not meet, where a radian spans at least `radius` metres.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        (out is Nothing) == reach.ieee_le(0.0f64),
        out matches Beyond::Within(limit) ==> quotient(reach, radius, limit) && number(limit) && !EIGHTH.ieee_le(limit),
))]
pub(crate) fn beyond(reach: f64, radius: f64) -> Beyond {
    if at_most(reach, 0.0) {
        return Beyond::Nothing;
    }
    let limit = over(reach, radius);
    if at_most(EIGHTH, limit) || !is_number(limit) { Beyond::Everywhere } else { Beyond::Within(limit) }
}

/// Whether an edge at a computed `angle`, which may be `rounding` above the true one, can be within the limit. An angle within
/// the limit always is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        number(angle) && margin(rounding) && angle.ieee_le(limit) && stays_within(limit) ==> out,
        out ==> exists|low: f64, o: f64| #[trigger] less(angle, rounding, low) && #[trigger] product(low, KEPT, o) && o.ieee_le(limit),
))]
pub(crate) fn may_be_within(angle: f64, rounding: f64, limit: f64) -> bool {
    let low = lowered(angle, rounding);
    let kept = times(low, KEPT);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(less(angle, rounding, low) && product(low, KEPT, kept));
        if number(angle) && margin(rounding) && angle.ieee_le(limit) { in_order(low, angle, limit); }
    }
    at_most(kept, limit)
}

/// A box of longitudes and latitudes with `pad` degrees more to the north and south and `spread` more to the east and west. It
/// has every longitude where it comes to a pole or round the earth, or where the spread is no margin: an angle that reaches over
/// the pole has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        number(area@[1]) && margin(pad) ==> out@[1].ieee_le(area@[1]),
        number(area@[3]) && margin(pad) ==> area@[3].ieee_le(out@[3]),
        whole_turn(out) || margin(spread) && more(area@[2], spread, out@[2]) && less(area@[0], spread, out@[0]),
        !whole_turn(out) && number(area@[0]) ==> out@[0].ieee_le(area@[0]),
        !whole_turn(out) && number(area@[2]) ==> area@[2].ieee_le(out@[2]),
        POLE.ieee_le(out@[3]) ==> whole_turn(out),
        exists|o: f64| #[trigger] south_pole(o) && (out@[1].ieee_le(o) ==> whole_turn(out)),
))]
pub(crate) fn widened(area: Bounds, pad: f64, spread: f64) -> Bounds {
    let (south, north) = (lowered(area[1], pad), raised(area[3], pad));
    let pole = lowered(0.0, POLE);
    let west = lowered(0.0, HALF_TURN);
    #[cfg(verus_keep_ghost)]
    proof! { assert(south_pole(pole) && western_end(west)); }
    // Written so that NaN takes every longitude.
    let some = at_most(0.0, spread) && !at_most(HALF_TURN, spread)
        && !at_most(TURN, raised(lowered(area[2], area[0]), raised(spread, spread)));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(180.0f64.ieee_le(1e308f64)) by (bit_vector);
        if some {
            ordered_are_numbers(0.0f64, spread);
            ordered_are_numbers(HALF_TURN, 1e308f64);
            one_is_at_most(HALF_TURN, spread);
            in_order(spread, HALF_TURN, 1e308f64);
        }
    }
    if !some || at_most(POLE, north) || at_most(south, pole) {
        [west, south, HALF_TURN, north]
    } else {
        [lowered(area[0], spread), south, raised(area[2], spread), north]
    }
}
