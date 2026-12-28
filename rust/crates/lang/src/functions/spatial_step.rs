//! Spatial scalar arity, null propagation and distance interval decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Axis { X, Y }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match point {
        None => None,
        Some(pair) => Some(if axis is X { pair.0 } else { pair.1 }),
    },
))]
pub(super) fn ordinate<T>(axis: Axis, point: Option<(T, T)>) -> Option<T> {
    match (axis, point) {
        (_, None) => None,
        (Axis::X, Some((x, _))) => Some(x),
        (Axis::Y, Some((_, y))) => Some(y),
    }
}

/// Only SPATIAL_MATCH permits the within_distance literal before the region.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if distance || !within_first { (second, third) } else { (third, second) },
))]
pub(super) fn region_and_operation<T>(distance: bool, within_first: bool, second: T, third: T) -> (T, T) {
    if !distance && within_first { (third, second) } else { (second, third) }
}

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

/// A pole at either latitude extreme keeps the full longitude interval from the arc.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (south || north)))]
pub(super) fn polar_arc_step(south: bool, north: bool) -> bool {
    south || north
}

/// A complete turn needs both seam endpoints even though they name the same meridian.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (negative && positive && !full_turn)))]
pub(super) fn merge_seam_step(negative: bool, positive: bool, full_turn: bool) -> bool {
    negative && positive && !full_turn
}

/// Each part after the first duplicates one endpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (parts > 0 && positions + parts <= limit + 1),
))]
pub(super) fn split_fits_step(positions: usize, parts: usize, limit: usize) -> bool {
    parts > 0 && positions <= limit && parts - 1 <= limit - positions
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Member {
    Release,
    Append,
    Reserve(usize),
}

/// Only extents drop empty inputs. Account for vector growth before appending.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Release <==> empty_extent,
    out is Append <==> (!empty_extent && count != capacity),
    out is Reserve <==> (!empty_extent && count == capacity),
    out matches Member::Reserve(extra) ==> extra == if count == 0 { 1usize } else { count },
))]
pub(super) fn member_step(empty_extent: bool, count: usize, capacity: usize) -> Member {
    if empty_extent { return Member::Release; }
    if count == capacity { Member::Reserve(if count == 0 { 1 } else { count }) } else { Member::Append }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn shared_endpoints_and_initial_member_growth_are_charged() {
    assert!(polar_arc_step(true, false) && polar_arc_step(false, true));
    assert!(merge_seam_step(true, true, false) && !merge_seam_step(true, true, true));
    assert!(split_fits_step(7, 3, 9) && !split_fits_step(7, 3, 8));
    assert!(!split_fits_step(usize::MAX, 2, usize::MAX));
    assert!(matches!(member_step(true, 0, 0), Member::Release));
    assert!(matches!(member_step(false, 0, 0), Member::Reserve(1)));
    assert!(matches!(member_step(false, 2, 2), Member::Reserve(2)));
    assert!(matches!(member_step(false, 2, 3), Member::Append));
}

pub enum Region { Decode, Absent, Invalid }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn min_args(distance: bool) -> int {
    if distance { 2int } else { 3int }
}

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == min_args(distance)))]
pub(super) fn min_arguments(distance: bool) -> usize {
    if distance { 2 } else { 3 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 2))]
pub(super) fn distance_pair(count: usize) -> bool {
    count == min_arguments(true)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_distance_admits_a_pair_and_only_match_reorders_within_distance() {
    assert_eq!((min_arguments(false), max_arguments(false)), (3, 4));
    assert_eq!((min_arguments(true), max_arguments(true)), (2, 5));
    assert!(distance_pair(2));
    assert!(!distance_pair(1) && !distance_pair(3));
    assert_eq!(region_and_operation(false, true, 1, 2), (2, 1));
    assert_eq!(region_and_operation(false, false, 1, 2), (1, 2));
    assert_eq!(region_and_operation(true, true, 1, 2), (1, 2));
    assert_eq!(ordinate(Axis::X, Some((4, 9))), Some(4));
    assert_eq!(ordinate(Axis::Y, Some((4, 9))), Some(9));
    assert_eq!(ordinate::<i32>(Axis::Y, None), None);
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
