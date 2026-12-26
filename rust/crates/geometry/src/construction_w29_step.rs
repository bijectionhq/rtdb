//! When two positions are one, how the axes of a cap are formed, which values have a destination, and what an answer reserves.
//!
//! `verification/verus/w29_c20_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, lowered, over, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, less, more, product, quotient};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a value that is sent along a geodesic.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Course {
    /// It is no point.
    Refused,
    /// It is its own destination.
    Stays,
    Leaves,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The two values are one number. Zero has two signs and is one number, and NaN is none.
pub open spec fn one_number(x: f64, y: f64) -> bool { x.ieee_le(y) && y.ieee_le(x) }

/// A size that stops at the most that is addressable.
pub open spec fn capped(size: int) -> int { if size > usize::MAX { usize::MAX as int } else { size } }

}

/// Whether two positions are the same one, so that no direction leads from one to the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> (one_number(a@[0], b@[0]) && one_number(a@[1], b@[1])),
))]
pub(crate) fn is_same_place(a: [f64; 2], b: [f64; 2]) -> bool {
    at_most(a[0], b[0]) && at_most(b[0], a[0]) && at_most(a[1], b[1]) && at_most(b[1], a[1])
}

/// The bytes of an answer that keeps a space beside its own shape.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(space + shape),
))]
pub(crate) fn answer_bytes(space: usize, shape: usize) -> usize {
    if space > usize::MAX - shape { usize::MAX } else { space + shape }
}

/// The bytes of a frame that holds each of its positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if positions * each > usize::MAX { usize::MAX as int } else { positions * each },
))]
pub(crate) fn frame_bytes(positions: usize, each: usize) -> usize {
    positions.saturating_mul(each)
}

/// The sum of two vectors. It points between two of one length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures more(a@[0], b@[0], out@[0]), more(a@[1], b@[1], out@[1]), more(a@[2], b@[2], out@[2]),
))]
pub(crate) fn between(a: [f64; 3], b: [f64; 3]) -> [f64; 3] {
    [raised(a[0], b[0]), raised(a[1], b[1]), raised(a[2], b[2])]
}

/// The vector that leads from one point to another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures less(to@[0], from@[0], out@[0]), less(to@[1], from@[1], out@[1]), less(to@[2], from@[2], out@[2]),
))]
pub(crate) fn leading(from: [f64; 3], to: [f64; 3]) -> [f64; 3] {
    [lowered(to[0], from[0]), lowered(to[1], from[1]), lowered(to[2], from[2])]
}

/// A vector measured in units of `length`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures quotient(v@[0], length, out@[0]), quotient(v@[1], length, out@[1]), quotient(v@[2], length, out@[2]),
))]
pub(crate) fn in_units_of(v: [f64; 3], length: f64) -> [f64; 3] {
    [over(v[0], length), over(v[1], length), over(v[2], length)]
}

/// The metres east and north of a position at `distance`. A bearing is measured from north, so its sine leads east.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures product(distance, sine, out@[0]), product(distance, cosine, out@[1]),
))]
pub(crate) fn east_and_north(distance: f64, sine: f64, cosine: f64) -> [f64; 2] {
    [times(distance, sine), times(distance, cosine)]
}

/// Where a value goes from here. Only a point has a destination, so any other value is refused even where it would stay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refused <==> !point,
        out is Stays <==> point && stays,
        out is Leaves <==> point && !stays,
))]
pub(crate) fn course_of(point: bool, stays: bool) -> Course {
    if !point {
        Course::Refused
    } else if stays {
        Course::Stays
    } else {
        Course::Leaves
    }
}
