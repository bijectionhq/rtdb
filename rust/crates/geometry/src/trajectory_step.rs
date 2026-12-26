//! The shorter way round in longitude, and which fractions lie on a step of a trajectory.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, is_above, lowered, raised};

#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee, less, more};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `out` is `delta` with one turn taken from it east of 180, or added to it west of `west`.
pub(crate) open spec fn shorter(west: f64, delta: f64, out: f64) -> bool {
    if above(delta, 180.0f64) { less(delta, 360.0f64, out) }
    else if above(west, delta) { more(delta, 360.0f64, out) }
    else { out == delta }
}

pub(crate) open spec fn half_turn_west(west: f64) -> bool { less(0.0f64, 180.0f64, west) }

pub(crate) open spec fn on_step(fraction: f64) -> bool { 0.0f64.ieee_le(fraction) && fraction.ieee_le(1.0f64) }

}

/// The displacement `delta` between two longitudes, along the shorter arc.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures exists|west: f64| #[trigger] half_turn_west(west) && shorter(west, delta, out),
))]
pub(crate) fn shorter_arc(delta: f64) -> f64 {
    let west = lowered(0.0, 180.0);
    #[cfg(verus_keep_ghost)]
    proof! { assert(half_turn_west(west)); }
    if is_above(delta, 180.0) {
        lowered(delta, 360.0)
    } else if is_above(west, delta) {
        raised(delta, 360.0)
    } else {
        delta
    }
}

/// Whether the fraction lies in [0, 1]. NaN does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => requires ieee(), ensures out == on_step(fraction)))]
pub(crate) fn is_on_step(fraction: f64) -> bool {
    at_most(0.0, fraction) && at_most(fraction, 1.0)
}
