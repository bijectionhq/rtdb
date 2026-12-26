//! Where a metric keeps every longitude, where a motion crosses a seam, and what a search for candidates reserves.
//!
//! `verification/verus/w29_c07_steps` mounts this file with `crate::float`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::float::{at_most, is_above};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a count is where it stops at the greatest one.
pub open spec fn capped(count: int) -> int { if count > usize::MAX { usize::MAX as int } else { count } }

/// A cut inside the motion, and not at one of its ends.
pub open spec fn inside(at: f64) -> bool { crate::float::above(at, 0.0f64) && crate::float::above(1.0f64, at) }

}

/// Whether the words of a latitude are those of a pole, where the east scale vanishes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (latitude == 4636033603912859648 || latitude == 13859405640767635456),
))]
pub(super) fn is_pole(latitude: u64) -> bool {
    latitude == 0x4056_8000_0000_0000 || latitude == 0xc056_8000_0000_0000
}

/// Whether a padded band of latitudes reaches a pole, so that it holds every longitude.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires crate::float::ieee(),
    ensures out == 90.0f64.ieee_le(outer),
))]
pub(super) fn reaches_pole(outer: f64) -> bool {
    at_most(90.0, outer)
}

/// Whether a cover goes once round the earth.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires crate::float::ieee(),
    ensures out == 360.0f64.ieee_le(width),
))]
pub(super) fn spans_world(width: f64) -> bool {
    at_most(360.0, width)
}

/// Whether a cover that begins on the native turn goes on past the seam.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires crate::float::ieee(),
    ensures out == crate::float::above(east, 180.0f64),
))]
pub(super) fn crosses_seam(east: f64) -> bool {
    is_above(east, 180.0)
}

/// Whether the shortest longitude changes its branch within the motion.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires crate::float::ieee(),
    ensures out == inside(at),
))]
pub(super) fn cuts_motion(at: f64) -> bool {
    is_above(at, 0.0) && is_above(1.0, at)
}

/// Whether a distance is outside the radius. The radius itself still counts as a contact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires crate::float::ieee(),
    ensures out == crate::float::above(distance, within),
))]
pub(super) fn misses(distance: f64, within: f64) -> bool {
    is_above(distance, within)
}

/// The bytes that hold `pairs` pairs and one mark for each motion, up to the greatest count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(capped(pairs * pair) + capped(motions * mark)),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(super) fn reserved_bytes(pairs: usize, pair: usize, motions: usize, mark: usize) -> usize {
    let held = pairs.saturating_mul(pair);
    let marks = motions.saturating_mul(mark);
    if held > usize::MAX - marks { usize::MAX } else { held + marks }
}

/// The logarithm of a sort is taken of two at least, so that it is one at least.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 2, out >= motions, out == 2 || out == motions,
))]
pub(super) fn sorted_count(motions: usize) -> usize {
    if motions < 2 { 2 } else { motions }
}
