//! Encounter metrics, motion admission, wrapped covers and candidate reservation.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The largest permitted radius is 100,000,000 metres. Both zeros qualify.
// lean-link: spatial_distance = RTDB.Query.Binary64.encounterRadius
pub open spec fn admits_radius_spec(bits: u64) -> bool {
    bits <= 4726483295884279808 || bits == 9223372036854775808
}

// lean-link: spatial_distance = RTDB.Query.Binary64.fixedLatitudeMetric
pub open spec fn admits_metric_spec(latitude: u64, radius: u64) -> bool {
    admits_radius_spec(radius) && (latitude <= 4636033603912859648
        || (latitude >= 9223372036854775808 && latitude <= 13859405640767635456))
}

// lean-link: encounter_pairs = RTDB.Read.EncounterPairs.reservation
pub open spec fn pair_room_spec(possible: nat, maximum: nat) -> nat {
    if possible <= maximum { possible } else { maximum + 1 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admits_radius_spec(bits)))]
pub(super) fn admits_radius(bits: u64) -> bool {
    bits <= 0x4197_d784_0000_0000 || bits == 0x8000_0000_0000_0000
}

/// At either pole the east scale vanishes. Both endpoints still admit the shared radius range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admits_metric_spec(latitude, radius)))]
pub(super) fn admits_metric(latitude: u64, radius: u64) -> bool {
    let on_earth = if latitude < 0x8000_0000_0000_0000 {
        latitude <= 0x4056_8000_0000_0000
    } else {
        latitude <= 0xc056_8000_0000_0000
    };
    on_earth && admits_radius(radius)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_latitude && (same_longitude || whole_turn)),
))]
pub(super) fn is_one_place(same_latitude: bool, same_longitude: bool, whole_turn: bool) -> bool {
    (same_longitude || whole_turn) && same_latitude
}

pub(super) enum MotionFault {
    Reversed,
    MovingInstant,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is None) == (from < to || (from == to && stationary)),
        (out == Some(MotionFault::Reversed)) == (from > to),
        (out == Some(MotionFault::MovingInstant)) == (from == to && !stationary),
))]
pub(super) fn motion_fault(from: i64, to: i64, stationary: bool) -> Option<MotionFault> {
    if from > to { Some(MotionFault::Reversed) }
    else if from == to && !stationary { Some(MotionFault::MovingInstant) }
    else { None }
}

/// Reservation follows the saturated count of ordered pairs, halved once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if motions == 0 { 0int }
        else if motions * (motions - 1) > usize::MAX { usize::MAX as int / 2 }
        else { motions * (motions - 1) / 2 },
))]
pub(super) fn pair_count(motions: usize) -> usize {
    if motions == 0 { 0 } else { motions.saturating_mul(motions - 1) / 2 }
}

/// Keep one slot for the first unpayable pair when it can exist.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == pair_room_spec(possible as nat, maximum as nat),
        out == if possible <= maximum { possible as int } else { maximum + 1 },
))]
pub(super) fn pair_room(possible: usize, maximum: usize) -> usize {
    if possible > maximum { maximum + 1 } else { possible }
}

pub(super) enum Cover {
    World,
    Split,
    Single,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is World) == spans_world,
        (out is Split) == (!spans_world && crosses_seam),
        (out is Single) == (!spans_world && !crosses_seam),
))]
pub(super) fn cover_parts(spans_world: bool, crosses_seam: bool) -> Cover {
    if spans_world { Cover::World }
    else if crosses_seam { Cover::Split }
    else { Cover::Single }
}
