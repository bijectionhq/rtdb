//! Spatial scalar arity, null propagation and distance interval decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Envelope { Point, Meridian, Parallel, Area }

/// At the seam, coincident endpoint directions do not collapse a full turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Point <==> (short && aligned && level),
    out is Meridian <==> (short && aligned && !level),
    out is Parallel <==> ((!short || !aligned) && level),
    out is Area <==> ((!short || !aligned) && !level),
))]
pub(super) fn envelope_step(short: bool, aligned: bool, level: bool) -> Envelope {
    match (short && aligned, level) {
        (true, true) => Envelope::Point,
        (true, false) => Envelope::Meridian,
        (false, true) => Envelope::Parallel,
        (false, false) => Envelope::Area,
    }
}

/// A completed parallel includes the closing position after the last step.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if equator && count == 5 { Some(4usize) }
        else if !equator && count == 73 { Some(72usize) } else { None }),
))]
pub(super) fn band_length_step(equator: bool, count: usize) -> Option<usize> {
    let steps = if equator { 4usize } else { 72usize };
    if count == steps + 1 { Some(steps) } else { None }
}

pub enum Region { Decode, Absent, Invalid }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn max_args(distance: bool) -> int {
    if distance { 3int + 2 } else { 3int + 1 }
}

pub open spec fn accepts(distance: bool, bounds: usize) -> bool {
    bounds <= 1 || (distance && bounds == 2)
}

pub open spec fn past(lower: Option<bool>) -> bool {
    lower != Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == max_args(distance),
))]
pub(crate) fn max_arguments(distance: bool) -> usize {
    if distance { 5 } else { 4 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> accepts(distance, count),
))]
pub(crate) fn valid_bounds(distance: bool, count: usize) -> bool {
    count <= 1 || (distance && count == 2)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!finite || !nonnegative),
))]
pub(crate) fn valid_bound(finite: bool, nonnegative: bool) -> bool {
    finite && nonnegative
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exceeds != Some(true),
))]
pub(crate) fn ordered(exceeds: Option<bool>) -> bool {
    match exceeds { Some(greater) => !greater, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!left && !right),
))]
pub(crate) fn pair_null(left: bool, right: bool) -> bool {
    left || right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (value || region || operation),
))]
pub(crate) fn spatial_null(value: bool, region: bool, operation: bool) -> bool {
    pair_null(value, region) || operation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if geometry { Some(false) } else if center { Some(true) } else { None },
))]
pub(crate) fn reported_center(geometry: bool, center: bool) -> Option<bool> {
    if geometry { Some(false) } else if center { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !all { Region::Decode } else if bytes == 0 { Region::Absent } else { Region::Invalid },
))]
pub(crate) fn region_mode(all: bool, bytes: usize) -> Region {
    if !all { Region::Decode } else if bytes == 0 { Region::Absent } else { Region::Invalid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> past(greater),
))]
pub(crate) fn past_lower_bound(greater: Option<bool>) -> bool {
    match greater { None => true, Some(past) => past }
}
