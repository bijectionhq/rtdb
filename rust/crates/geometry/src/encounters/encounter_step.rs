//! Motion admission, wrapped covers and candidate reservation.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (latitude_ok && radius_finite && !negative && !too_far),
))]
pub(super) fn admits_metric(latitude_ok: bool, radius_finite: bool, negative: bool, too_far: bool) -> bool {
    latitude_ok && radius_finite && !(negative || too_far)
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
    ensures out == if possible <= maximum { possible as int } else { maximum + 1 },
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
