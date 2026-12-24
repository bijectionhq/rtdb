//! Boxes of coordinates, `[west, south, east, north]`, with their edges included.
//!
//! A box around others meets everything that one of them meets, so whoever passes over it misses nothing. A box with NaN
//! for a side meets nothing. `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use crate::{TOLERANCE, float::{at_most, greatest, least, lowered, raised}};

#[cfg(verus_keep_ghost)]
use crate::float::{in_order, margin, number, ordered_are_numbers};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) type Bounds = [f64; 4];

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

/// Whether two boxes have a common point, be it on an edge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == meet(*x, *y)))]
pub fn boxes_meet(x: &Bounds, y: &Bounds) -> bool {
    at_most(x[0], y[2]) && at_most(y[0], x[2]) && at_most(x[1], y[3]) && at_most(y[1], x[3])
}

/// The box around two others. A side that is NaN in one of them is that of the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures around(out, *a), around(out, *b)))]
pub(crate) fn joined(a: &Bounds, b: &Bounds) -> Bounds {
    [least(a[0], b[0]), least(a[1], b[1]), greatest(a[2], b[2]), greatest(a[3], b[3])]
}

/// The box of the straight edge between two points, with a margin on each side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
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
pub(crate) fn wider(a: &Bounds, b: &Bounds) -> bool {
    let of_a = greatest(lowered(a[2], a[0]), lowered(a[3], a[1]));
    let of_b = greatest(lowered(b[2], b[0]), lowered(b[3], b[1]));
    at_most(of_b, of_a)
}
