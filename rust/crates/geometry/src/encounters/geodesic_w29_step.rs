//! How the search for critical points and for the radius halves an interval, and when it stops.
//!
//! `verification/verus/w29_c15_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, is_above, lowered, raised, times};

#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee, less, more, product};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Two numbers of one value. The two zeros are one, and NaN is the same as nothing.
pub open spec fn same(x: f64, y: f64) -> bool { x.ieee_le(y) && y.ieee_le(x) }

/// `out` is half of what `from + to` gives.
pub open spec fn halfway(from: f64, to: f64, out: f64) -> bool {
    exists|sum: f64| #[trigger] more(from, to, sum) && product(sum, 0.5f64, out)
}

/// The part of `bounds` on one side of `middle`.
pub open spec fn side(bounds: (f64, f64), middle: f64, upper: bool) -> (f64, f64) {
    if upper { (middle, bounds.1) } else { (bounds.0, middle) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == same(x, y)))]
pub(super) fn is_same(x: f64, y: f64) -> bool {
    at_most(x, y) && at_most(y, x)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures halfway(from, to, out)))]
pub(super) fn middle_of(from: f64, to: f64) -> f64 {
    let sum = raised(from, to);
    times(sum, 0.5)
}

/// Whether an interval is as short as it gets: its middle rounds to one of its ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out == (same(middle, from) || same(middle, to)),
))]
pub(super) fn is_shortest(from: f64, middle: f64, to: f64) -> bool {
    is_same(middle, from) || is_same(middle, to)
}

/// Whether the boundary is still sought: the interval is wider than the precision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|width: f64| #[trigger] less(high, low, width) && out == above(width, precision),
))]
pub(super) fn is_unresolved(low: f64, high: f64, precision: f64) -> bool {
    let width = lowered(high, low);
    is_above(width, precision)
}

/// Whether an interval that ends at `to` belongs to the critical point noted from `start` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|width: f64| #[trigger] less(to, start, width) && out == width.ieee_le(precision),
))]
pub(super) fn joins_root(start: f64, to: f64, precision: f64) -> bool {
    let width = lowered(to, start);
    at_most(width, precision)
}

/// Whether a separation that never changes is within the radius, up to its rounding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|reach: f64| #[trigger] more(radius, precision, reach) && out == separation.ieee_le(reach),
))]
pub(super) fn reaches(separation: f64, radius: f64, precision: f64) -> bool {
    let reach = raised(radius, precision);
    at_most(separation, reach)
}

/// The half in which the search goes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == side(bounds, middle, upper)))]
pub(super) fn half(bounds: (f64, f64), middle: f64, upper: bool) -> (f64, f64) {
    if upper { (middle, bounds.1) } else { (bounds.0, middle) }
}
