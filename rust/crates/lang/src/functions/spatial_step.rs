//! Spatial scalar arity, null propagation and distance interval decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Axis { X, Y }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Bound { West, South, East, North }

/// ST_XMin and ST_XMax give the directed endpoints even when west is numerically larger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> bounds is None,
    bounds matches Some(b) ==> out == Some(match bound {
        Bound::West => b@[0],
        Bound::South => b@[1],
        Bound::East => b@[2],
        Bound::North => b@[3],
    }),
))]
pub(super) fn bound_ordinate<T: Copy>(bound: Bound, bounds: Option<[T; 4]>) -> Option<T> {
    let b = bounds?;
    Some(match bound {
        Bound::West => b[0],
        Bound::South => b[1],
        Bound::East => b[2],
        Bound::North => b[3],
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn directed_bounds_preserve_both_sides_of_the_seam() {
    let bounds = Some([170, -10, -170, 20]);
    assert_eq!(bound_ordinate(Bound::West, bounds), Some(170));
    assert_eq!(bound_ordinate(Bound::East, bounds), Some(-170));
    assert_eq!(bound_ordinate(Bound::South, bounds), Some(-10));
    assert_eq!(bound_ordinate(Bound::North, bounds), Some(20));
    assert_eq!(bound_ordinate::<i32>(Bound::West, None), None);
}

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
pub(super) enum Envelope { Point, Meridian, PoleToPole, Parallel, Area }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> used + count <= capacity,
))]
pub(super) fn batch_fits(used: usize, count: usize, capacity: usize) -> bool {
    used <= capacity && count <= capacity - used
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Batch { Overflow, Reuse, Reserve(usize) }

/// Reuse after compaction requires room for the incoming batch and at most half the slots retained.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Overflow <==> used + count > usize::MAX,
    out is Reuse <==> (used + count <= capacity && 2 * used <= capacity),
    out matches Batch::Reserve(target) ==> {
        let doubled = if 2 * capacity > usize::MAX { usize::MAX as int } else { 2 * capacity };
        target >= 16 && target >= used + count && target >= doubled
            && (target == 16 || target == used + count || target == doubled)
    },
))]
pub(super) fn compacted_batch(used: usize, count: usize, capacity: usize) -> Batch {
    let Some(needed) = used.checked_add(count) else { return Batch::Overflow; };
    if needed <= capacity && used <= capacity / 2 { return Batch::Reuse; }
    let doubled = capacity.saturating_mul(2);
    let target = if needed > doubled { needed } else { doubled };
    Batch::Reserve(if target < 16 { 16 } else { target })
}

/// Growth charges only the bytes above the existing reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> slots * width > usize::MAX,
    out matches Some((total, delta)) ==> total == slots * width
        && (if total > charged { delta + charged == total } else { delta == 0 }),
))]
pub(super) fn batch_charge(slots: usize, width: usize, charged: usize) -> Option<(usize, usize)> {
    let total = slots.checked_mul(width)?;
    Some((total, total.saturating_sub(charged)))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn extent_batches_compact_before_growth_and_charge_only_new_bytes() {
    assert!(batch_fits(5, 3, 8));
    assert!(!batch_fits(usize::MAX, 1, usize::MAX));
    assert!(matches!(compacted_batch(4, 4, 8), Batch::Reuse));
    assert!(matches!(compacted_batch(5, 3, 8), Batch::Reserve(16)));
    assert!(matches!(compacted_batch(0, 1, 0), Batch::Reserve(16)));
    assert!(matches!(compacted_batch(8, 9, 16), Batch::Reserve(32)));
    assert!(matches!(compacted_batch(8, 25, 16), Batch::Reserve(33)));
    assert!(matches!(compacted_batch(usize::MAX, 0, usize::MAX), Batch::Reserve(usize::MAX)));
    assert!(matches!(compacted_batch(usize::MAX, 1, usize::MAX), Batch::Overflow));
    assert_eq!(batch_charge(32, 8, 128), Some((256, 128)));
    assert_eq!(batch_charge(16, 8, 128), Some((128, 0)));
    assert_eq!(batch_charge(16, 8, 256), Some((128, 0)));
    assert_eq!(batch_charge(usize::MAX, 2, 0), None);
}

/// Only a level parallel away from the equator needs its original vertices.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (level && !equator)))]
pub(super) fn keep_samples(level: bool, equator: bool) -> bool {
    level && !equator
}

/// After deduplication, keep up to the coordinate limit and amortize the next compaction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> distinct > limit,
    out matches Some(next) ==> next as int == if limit + 4096 <= usize::MAX {
        limit + 4096
    } else {
        usize::MAX as int
    },
))]
pub(super) fn next_sample_compaction(distinct: usize, limit: usize) -> Option<usize> {
    if distinct > limit { None } else { Some(limit.saturating_add(4096)) }
}

/// Equatorial directions use the equator even after overflow.
/// Other parallels need a box at their own latitude only when samples were lost.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (!equatorial && !overflowed),
    equatorial ==> out == Some(equator),
    (!equatorial && overflowed) ==> out == Some(latitude),
))]
pub(super) fn parallel_cover<T>(equatorial: bool, overflowed: bool, latitude: T, equator: T) -> Option<T> {
    if equatorial { Some(equator) } else if overflowed { Some(latitude) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn compacted_samples_survive_the_limit_and_equatorial_cover_precedes_overflow() {
    assert_eq!(next_sample_compaction(7, 8), Some(4104));
    assert_eq!(next_sample_compaction(8, 8), Some(4104));
    assert_eq!(next_sample_compaction(9, 8), None);
    assert_eq!(next_sample_compaction(usize::MAX, usize::MAX), Some(usize::MAX));
    assert_eq!(parallel_cover(false, false, 30, 0), None);
    assert_eq!(parallel_cover(false, true, 30, 0), Some(30));
    assert_eq!(parallel_cover(true, false, 1, 0), Some(0));
    assert_eq!(parallel_cover(true, true, 1, 0), Some(0));
}

/// A simple line or polygon is one part regardless of its vertex or ring count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if components == 0 { 0usize } else { 1usize },
))]
pub(super) fn simple_count(components: usize) -> usize {
    if components == 0 { 0 } else { 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (1 <= ordinal <= count),
    out matches Some(index) ==> index + 1 == ordinal && index < count,
))]
pub(super) fn part_index(ordinal: i128, count: usize) -> Option<usize> {
    if ordinal < 1 || ordinal > count as i128 { return None; }
    Some((ordinal - 1) as usize)
}

/// Empty members of a multi-geometry keep their kind and use empty coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count > 0 { populated } else { empty },
))]
pub(super) fn part_coords<T>(count: usize, populated: T, empty: T) -> T {
    if count == 0 { empty } else { populated }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_level_lines_off_the_equator_keep_samples() {
    assert!(keep_samples(true, false) && !keep_samples(true, true) && !keep_samples(false, false));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn geometry_ordinals_are_one_based_and_bounded_before_narrowing() {
    assert_eq!((simple_count(0), simple_count(8)), (0, 1));
    assert_eq!(part_index(1, 0), None);
    assert_eq!(part_index(1, 2), Some(0));
    assert_eq!(part_index(2, 2), Some(1));
    for n in [i128::MIN, 0, 3, i128::MAX] {
        assert_eq!(part_index(n, 2), None);
    }
    assert_eq!(part_index(usize::MAX as i128, usize::MAX), Some(usize::MAX - 1));
    assert_eq!(part_coords(0, 7, 9), 9);
    assert_eq!(part_coords(1, 7, 9), 7);
}

/// A missing accumulator and an accumulator without positions both yield an empty polygon.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match state {
        None => None,
        Some(bounds) => match bounds {
            None => None,
            Some(b) => Some(((b@[0], b@[2]), (b@[1], b@[3]))),
        },
    },
))]
pub(super) fn extent_bounds_step<T: Copy>(state: Option<Option<[T; 4]>>) -> Option<((T, T), (T, T))> {
    let bounds = state?;
    let b = bounds?;
    Some(((b[0], b[2]), (b[1], b[3])))
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Drawing<T> {
    Point([T; 2]),
    Meridian([T; 2], [T; 2]),
    PoleToPole([T; 2], [T; 2], [T; 2]),
    Parallel(T, T, T),
    Area([T; 4]),
}

/// Preserve directed endpoints and disambiguate a pole-to-pole arc on the western meridian.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match shape {
        Envelope::Point => Drawing::Point([west, south]),
        Envelope::Meridian => Drawing::Meridian([west, south], [west, north]),
        Envelope::PoleToPole => Drawing::PoleToPole([west, south], [west, equator], [west, north]),
        Envelope::Parallel => Drawing::Parallel(west, east, south),
        Envelope::Area => Drawing::Area([west, south, east, north]),
    },
))]
pub(super) fn extent_drawing_step<T: Copy>(
    shape: Envelope, west: T, south: T, east: T, north: T, equator: T,
) -> Drawing<T> {
    let lo = [west, south];
    let hi = [west, north];
    match shape {
        Envelope::Point => Drawing::Point(lo),
        Envelope::Meridian => Drawing::Meridian(lo, hi),
        Envelope::PoleToPole => Drawing::PoleToPole(lo, [west, equator], hi),
        Envelope::Parallel => Drawing::Parallel(west, east, south),
        Envelope::Area => Drawing::Area([west, south, east, north]),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn extent_preserves_directed_axes_and_inserts_the_equator_only_between_poles() {
    assert_eq!(extent_bounds_step::<i32>(None), None);
    assert_eq!(extent_bounds_step::<i32>(Some(None)), None);
    assert_eq!(extent_bounds_step(Some(Some([170, -5, -170, 10]))), Some(((170, -170), (-5, 10))));
    assert!(matches!(extent_drawing_step(Envelope::Area, 170, -5, -170, 10, 0),
        Drawing::Area([170, -5, -170, 10])));
    assert!(matches!(extent_drawing_step(Envelope::PoleToPole, 17, -90, 17, 90, 0),
        Drawing::PoleToPole([17, -90], [17, 0], [17, 90])));
    assert!(matches!(extent_drawing_step(Envelope::Meridian, 17, -5, 17, 10, 0),
        Drawing::Meridian([17, -5], [17, 10])));
}

/// Coincident directions can describe a single meridian or both ends of a full turn.
/// Preserve the original longitude spelling unless the long arc closes the turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if aligned && !short { full } else { observed },
))]
pub(super) fn extent_longitudes_step<T>(short: bool, aligned: bool, observed: (T, T), full: (T, T)) -> (T, T) {
    if short || !aligned { observed } else { full }
}

/// At the seam, coincident endpoint directions do not collapse a full turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Point <==> (short && aligned && level),
    out is Meridian <==> (short && aligned && !level && !half_turn),
    out is PoleToPole <==> (short && aligned && !level && half_turn),
    out is Parallel <==> ((!short || !aligned) && level),
    out is Area <==> ((!short || !aligned) && !level),
))]
pub(super) fn envelope_step(short: bool, aligned: bool, level: bool, half_turn: bool) -> Envelope {
    match (short && aligned, level) {
        (true, true) => Envelope::Point,
        (true, false) if half_turn => Envelope::PoleToPole,
        (true, false) => Envelope::Meridian,
        (false, true) => Envelope::Parallel,
        (false, false) => Envelope::Area,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_seam_only_expands_for_a_complete_turn_and_a_half_turn_needs_a_midpoint() {
    let full = (-180, 180);
    assert_eq!(extent_longitudes_step(false, true, (15, 15), full), full);
    assert_eq!(extent_longitudes_step(true, true, (15, 15), full), (15, 15));
    assert_eq!(extent_longitudes_step(false, false, (0, 180), full), (0, 180));
    assert!(matches!(envelope_step(true, true, false, true), Envelope::PoleToPole));
    assert!(matches!(envelope_step(true, true, false, false), Envelope::Meridian));
    assert!(matches!(envelope_step(false, true, false, true), Envelope::Area));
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

/// Only a full collection needs another reservation before appending.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> count == capacity,
    out matches Some(extra) ==> extra == if count == 0 { 1usize } else { count },
))]
pub(super) fn member_step(count: usize, capacity: usize) -> Option<usize> {
    if count == capacity { Some(if count == 0 { 1 } else { count }) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn shared_endpoints_and_initial_member_growth_are_charged() {
    assert!(merge_seam_step(true, true, false) && !merge_seam_step(true, true, true));
    assert!(split_fits_step(7, 3, 9) && !split_fits_step(7, 3, 8));
    assert!(!split_fits_step(usize::MAX, 2, usize::MAX));
    assert_eq!(member_step(0, 0), Some(1));
    assert_eq!(member_step(2, 2), Some(2));
    assert_eq!(member_step(2, 3), None);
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left_point && right_point),))]
pub(super) fn point_pair(left_point: bool, right_point: bool) -> bool {
    left_point && right_point
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!held && pristine),))]
pub(super) fn probe_band(held: bool, pristine: bool) -> bool {
    !held && pristine
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (inverted_or_flat || zero_width),))]
pub(super) fn invalid_envelope(inverted_or_flat: bool, zero_width: bool) -> bool {
    inverted_or_flat || zero_width
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn geometry_admission_checks_both_inputs_and_pending_bands() {
    assert!(!point_pair(true, false));
    assert!(probe_band(false, true));
    assert!(!probe_band(true, true));
    assert!(invalid_envelope(false, true));
    assert!(invalid_envelope(true, false));
}
