//! Which values a geodesic construction takes, how its angles are written, and when a cap holds a point or is none.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, is_above, lowered, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee, less, more, product};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `x` is the number zero, with either sign.
pub open spec fn zero(x: f64) -> bool { x.ieee_le(0.0f64) && 0.0f64.ieee_le(x) }

/// The two values are one number.
pub open spec fn level(x: f64, y: f64) -> bool { x.ieee_le(y) && y.ieee_le(x) }

/// `out` is `x` without the sign of a zero.
pub open spec fn plain(x: f64, out: f64) -> bool { if zero(x) { out == 0.0f64 } else { out == x } }

/// `out` is the longitude on the other side of the earth.
pub open spec fn turned(longitude: f64, out: f64) -> bool {
    if above(longitude, 0.0f64) { less(longitude, 180.0f64, out) } else { more(longitude, 180.0f64, out) }
}

/// One component of the cross product, retaining both rounded products before subtraction.
pub open spec fn determinant(a: f64, b: f64, c: f64, d: f64, out: f64) -> bool {
    exists|ad: f64, bc: f64| #[trigger] product(a, d, ad) && #[trigger] product(b, c, bc)
        && less(ad, bc, out)
}

}

/// A cap on a sphere uses that sphere's radius. The ellipsoid uses its longer axis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match sphere { Some(radius) => radius, None => major_axis },
))]
pub(super) fn metres_per_radian(sphere: Option<f64>, major_axis: f64) -> f64 {
    match sphere { Some(radius) => radius, None => major_axis }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if points * 48 > usize::MAX { usize::MAX as int } else { points * 48 },
))]
pub(super) fn projection_bytes(points: usize) -> usize {
    points.saturating_mul(48)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if points * 4 > usize::MAX { usize::MAX as int } else { points * 4 },
))]
pub(super) fn projection_steps(points: usize) -> usize {
    points.saturating_mul(4)
}

/// This states the order of the machine operations, including the first rounded sum.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|x: f64, y: f64, z: f64, xy: f64|
        #[trigger] product(a@[0], b@[0], x) && #[trigger] product(a@[1], b@[1], y)
        && #[trigger] product(a@[2], b@[2], z) && #[trigger] more(x, y, xy)
        && more(xy, z, out),
))]
pub(super) fn dot(a: &[f64; 3], b: &[f64; 3]) -> f64 {
    let x = times(a[0], b[0]);
    let y = times(a[1], b[1]);
    let xy = raised(x, y);
    let z = times(a[2], b[2]);
    raised(xy, z)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures determinant(a, b, c, d, out),
))]
fn minor(a: f64, b: f64, c: f64, d: f64) -> f64 {
    lowered(times(a, d), times(b, c))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        determinant(a@[1], a@[2], b@[1], b@[2], out@[0]),
        determinant(a@[2], a@[0], b@[2], b@[0], out@[1]),
        determinant(a@[0], a@[1], b@[0], b@[1], out@[2]),
))]
pub(super) fn cross(a: &[f64; 3], b: &[f64; 3]) -> [f64; 3] {
    [
        minor(a[1], a[2], b[1], b[2]),
        minor(a[2], a[0], b[2], b[0]),
        minor(a[0], a[1], b[0], b[1]),
    ]
}

/// Whether the value is its own destination: it is empty, or the distance is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> (empty || zero(distance)),
))]
pub(crate) fn stays(empty: bool, distance: f64) -> bool {
    empty || (at_most(distance, 0.0) && at_most(0.0, distance))
}

/// A coordinate without the sign of a zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures plain(x, out),
))]
pub(crate) fn unsigned_zero(x: f64) -> f64 {
    if at_most(x, 0.0) && at_most(0.0, x) { 0.0 } else { x }
}

/// A longitude in [-180, 180): the antimeridian is written as its western side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures if 180.0f64.ieee_le(longitude) { less(longitude, 360.0f64, out) } else { out == longitude },
))]
pub(crate) fn western_side(longitude: f64) -> f64 {
    if at_most(180.0, longitude) { lowered(longitude, 360.0) } else { longitude }
}

/// A bearing in [0, 360): a whole turn is written as north.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures if level(bearing, 360.0f64) { out == 0.0f64 } else { plain(bearing, out) },
))]
pub(crate) fn within_turn(bearing: f64) -> f64 {
    if at_most(bearing, 360.0) && at_most(360.0, bearing) { 0.0 } else { unsigned_zero(bearing) }
}

/// Whether a local frame can lie in this space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ellipsoid && ground),
))]
pub(crate) fn frames_locally(ellipsoid: bool, ground: bool) -> bool {
    ellipsoid && ground
}

/// Whether a cap can bound a value of this space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (geographic && ground),
))]
pub(crate) fn is_capped(geographic: bool, ground: bool) -> bool {
    geographic && ground
}

/// Whether a position lies so far from the centre that it has no one direction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> limit.ieee_le(distance),
))]
pub(crate) fn lies_opposite(distance: f64, limit: f64) -> bool {
    at_most(limit, distance)
}

/// Whether a point with this cosine to the centre lies in the cap that ends at `edge`, up to rounding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|eased: f64| #[trigger] less(edge, 1e-14f64, eased) && (out <==> eased.ieee_le(cosine)),
))]
pub(crate) fn holds(cosine: f64, edge: f64) -> bool {
    let eased = lowered(edge, 1e-14);
    #[cfg(verus_keep_ghost)]
    proof! { assert(less(edge, 1e-14f64, eased)); }
    at_most(eased, cosine)
}

/// Whether three points are so nearly in line that no circle through them is found.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> above(1e-15f64, length),
))]
pub(crate) fn are_in_line(length: f64) -> bool {
    is_above(1e-15, length)
}

/// Whether a normal points away from the points, so that it is turned round.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> above(0.0f64, cosine),
))]
pub(crate) fn points_away(cosine: f64) -> bool {
    is_above(0.0, cosine)
}

/// Whether a cap that ends at `other` is wider than one that ends at `edge`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> above(edge, other),
))]
pub(crate) fn is_wider(edge: f64, other: f64) -> bool {
    is_above(edge, other)
}

/// Whether a cap is no smaller than a hemisphere, or none at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> !above(edge, 0.0f64),
))]
pub(crate) fn is_unbounded(edge: f64) -> bool {
    !is_above(edge, 0.0)
}

/// Whether the angle of a cap reaches the widest one that is given.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> widest.ieee_le(angle),
))]
pub(crate) fn is_too_wide(angle: f64, widest: f64) -> bool {
    at_most(widest, angle)
}

/// The longitude of the opposite position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures turned(longitude, out),
))]
pub(crate) fn opposite_longitude(longitude: f64) -> f64 {
    if is_above(longitude, 0.0) { lowered(longitude, 180.0) } else { raised(longitude, 180.0) }
}

/// Whether a cap has a radius, so that it holds more than one position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> above(radius, 0.0f64),
))]
pub(crate) fn has_radius(radius: f64) -> bool {
    is_above(radius, 0.0)
}
