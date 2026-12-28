//! What two boxes are to each other, from how their latitudes and their longitudes compare.
//!
//! `verification/verus/w33_c05_steps` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EdgeRoute { Pole, Meridian, East, West }

/// Near a half turn the exact sign decides even when the meridians appear reversed.
/// A short reversal away from a half turn is rounding at a meridian.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Pole <==> (opposite && sign == 0),
    out is Meridian <==> (!opposite && (sign == 0 || (!ordered && short))),
    out is East <==> (sign > 0 && (opposite || ordered || !short)),
    out is West <==> (sign < 0 && (opposite || ordered || !short)),
))]
pub(super) fn edge_route_step(sign: i8, opposite: bool, ordered: bool, short: bool) -> EdgeRoute {
    if opposite && sign == 0 { return EdgeRoute::Pole; }
    if sign == 0 || (!ordered && !opposite && short) { return EdgeRoute::Meridian; }
    if sign > 0 { EdgeRoute::East } else { EdgeRoute::West }
}

/// Whether two boxes meet. `band` says that they share a latitude and `pole` that the highest one is the north pole. Otherwise one of
/// two closed intervals of a circle holds the western end of the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!band || (!pole && !holds && !held)),
))]
pub(super) fn boxes_meet(band: bool, pole: bool, holds: bool, held: bool) -> bool {
    band && (pole || holds || held)
}

/// What latitudes alone settle of whether a box covers another: one that `passes` its latitudes is not covered, and one that is a
/// `pole` has every longitude. `None` where the longitudes decide.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> passes,
        out == Some(true) <==> !passes && pole,
        out is None <==> !passes && !pole,
))]
pub(super) fn covered_by_latitude(passes: bool, pole: bool) -> Option<bool> {
    if passes {
        Some(false)
    } else if pole {
        Some(true)
    } else {
        None
    }
}

/// Whether one part of a box holds a span of longitudes. A span that is the antimeridian alone has two names, so it is held where the
/// part ends at either one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures antimeridian ==> out == ends_there, !antimeridian ==> out == spans,
))]
pub(super) fn part_holds(antimeridian: bool, ends_there: bool, spans: bool) -> bool {
    if antimeridian { ends_there } else { spans }
}
