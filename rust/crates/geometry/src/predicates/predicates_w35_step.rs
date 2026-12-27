//! What a lower bound of a distance rests on: how far two boxes lie apart, the widest parallel of one, and the body it is
//! measured on.
//!
//! `verification/verus/w35_c05_steps` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, greatest, least, lowered};

#[cfg(verus_keep_ghost)]
use crate::float::{ieee, in_order, less, number, ordered_are_numbers};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `gap` is no less than what `from - to` gives, where that is a number.
pub open spec fn spans_gap(from: f64, to: f64, gap: f64) -> bool {
    exists|between: f64| #[trigger] less(from, to, between) && (number(between) ==> between.ieee_le(gap))
}

/// `out` is the bound itself, or nothing.
pub open spec fn lifted(bound: f64, out: f64) -> bool { out == bound || out == 0.0f64 }

}

/// How far two ranges of one coordinate lie apart, each from its lower end to its higher one. 0 where they meet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        0.0f64.ieee_le(out),
        spans_gap(one.0, other.1, out),
        spans_gap(other.0, one.1, out),
))]
pub(super) fn apart(one: (f64, f64), other: (f64, f64)) -> f64 {
    let above = lowered(one.0, other.1);
    let below = lowered(other.0, one.1);
    #[cfg(verus_keep_ghost)]
    proof! { assert(0.0f64.ieee_le(0.0f64)) by (bit_vector); }
    let first = greatest(0.0, above);
    let out = greatest(first, below);
    #[cfg(verus_keep_ghost)]
    proof! {
        ordered_are_numbers(0.0f64, first);
        in_order(0.0f64, first, out);
        if number(above) { in_order(above, first, out); }
        assert(less(one.0, other.1, above));
        assert(less(other.0, one.1, below));
    }
    out
}

/// The distance from the equator to the widest parallel between two latitudes, `south` and `north` away from it. The equator itself
/// where the `product` of the two latitudes says that it lies between them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        product.ieee_le(0.0f64) ==> out == 0.0f64,
        !product.ieee_le(0.0f64) ==> {
            &&& out == south || out == north
            &&& number(south) ==> out.ieee_le(south)
            &&& number(north) ==> out.ieee_le(north)
        },
))]
pub(super) fn widest_parallel(product: f64, south: f64, north: f64) -> f64 {
    if at_most(product, 0.0) { 0.0 } else { least(south, north) }
}

/// A lower bound that rounding took below 0 says nothing, and is 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures 0.0f64.ieee_le(out), lifted(bound, out), number(bound) ==> bound.ieee_le(out),
))]
pub(super) fn at_least_nothing(bound: f64) -> f64 {
    #[cfg(verus_keep_ghost)]
    proof! { assert(0.0f64.ieee_le(0.0f64)) by (bit_vector); }
    greatest(0.0, bound)
}

/// The scale of a bound and the radius that it is taken on. A sphere of its own `radius` is measured as it is. Any other body is
/// bounded by the `scale` of the `body` that lies within it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match radius { Some(radius) => (whole, radius), None => (scale, body) },
))]
pub(super) fn measured_on<T>(radius: Option<T>, whole: T, scale: T, body: T) -> (T, T) {
    match radius {
        Some(radius) => (whole, radius),
        None => (scale, body),
    }
}

/// Whether a piece of this length is one position. A length is never negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == length.ieee_le(0.0f64),
))]
pub(super) fn is_one_position(length: f64) -> bool {
    at_most(length, 0.0)
}
