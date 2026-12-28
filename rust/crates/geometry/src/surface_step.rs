//! Which level crosses an edge, which gap between crossings is probed first, and the neighbours of a corner.
//!
//! `verification/verus/ground_shapes` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, is_above};
#[cfg(verus_keep_ghost)]
use crate::float::{above, ieee};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The edge starts at or below the level and ends above it.
pub(crate) open spec fn climbs(start: f64, end: f64, level: f64) -> bool { start.ieee_le(level) && above(end, level) }
}

/// How an edge crosses a level: climbing or falling. An edge that ends on the level crosses it once with the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures
        out is Some <==> climbs(start, end, level) || climbs(end, start, level),
        out matches Some(climbing) ==> climbing == climbs(start, end, level),
))]
pub(crate) fn crossing(start: f64, end: f64, level: f64) -> Option<bool> {
    if at_most(start, level) && is_above(end, level) {
        Some(true)
    } else if at_most(end, level) && is_above(start, level) {
        Some(false)
    } else {
        None
    }
}

/// Whether a gap is wider than the widest so far. One without a width is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ieee(),
    ensures out <==> above(width, 0.0f64) && (widest matches Some(best) ==> above(width, best)),
))]
pub(crate) fn is_widest(width: f64, widest: Option<f64>) -> bool {
    is_above(width, 0.0) && match widest {
        Some(best) => is_above(width, best),
        None => true,
    }
}

/// Whether a position can lie inside: it is a place of its space.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> finite && (geographic ==> on_earth)))]
pub(crate) fn is_place(finite: bool, geographic: bool, on_earth: bool) -> bool { finite && (!geographic || on_earth) }

/// The corners before and after `at` on a ring of `count`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < count,
    ensures
        out.0 < count, out.1 < count,
        out.0 == if at == 0 { count - 1 } else { at - 1 },
        out.1 == if at + 1 == count { 0 } else { at + 1 },
))]
pub(crate) fn neighbours(at: usize, count: usize) -> (usize, usize) {
    (if at == 0 { count - 1 } else { at - 1 }, if at == count - 1 { 0 } else { at + 1 })
}
