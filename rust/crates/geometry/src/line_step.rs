//! Where a fraction of a line lies, and which place on a line is nearest.
//!
//! `verification/verus/ground_shapes` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, is_above};
#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a fraction of a line names without its length.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum End { First, Last, Between }

/// Whether a number is a fraction. NaN is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> 0.0f64.ieee_le(x) && x.ieee_le(1.0f64),
))]
pub(crate) fn is_fraction(x: f64) -> bool { at_most(0.0, x) && at_most(x, 1.0) }

/// The end that a place at or past it is told by.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out is First <==> t.ieee_le(0.0f64),
        out is Last <==> !t.ieee_le(0.0f64) && 1.0f64.ieee_le(t),
))]
pub(crate) fn end_of(t: f64) -> End {
    if at_most(t, 0.0) { End::First } else if at_most(1.0, t) { End::Last } else { End::Between }
}

/// Whether the target lies on a segment that ends at `next`. One without a length holds no place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> target.ieee_le(next) && above(length, 0.0f64),
))]
pub(crate) fn lies_on(target: f64, next: f64, length: f64) -> bool { at_most(target, next) && is_above(length, 0.0) }

/// The nearer of two places, each its distance and where it lies. The earlier one stays unless the other is truly nearer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == if above(held.0, next.0) { next } else { held },
))]
pub(crate) fn nearer(held: (f64, f64), next: (f64, f64)) -> (f64, f64) {
    if is_above(held.0, next.0) { next } else { held }
}

/// Whether the foot of a perpendicular lies between the ends of an arc.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> exists && past_start && before_end))]
pub(crate) fn foot_counts(exists: bool, past_start: bool, before_end: bool) -> bool { exists && past_start && before_end }
