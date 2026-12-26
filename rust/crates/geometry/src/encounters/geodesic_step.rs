//! The decisions of a geodesic encounter, over comparisons that its caller makes on the measured separations.
//!
//! A neighbour of a cut is `(level, outside)`: its separation is no smaller than that of the cut, and it is outside the radius.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the two paths pass one piece between neighbouring cuts.
pub(super) enum Crossing {
    /// Both ends are outside.
    Outside,
    /// Both ends are inside.
    Whole,
    /// Only the start is inside, and it lies on the radius.
    AtStart,
    /// Only the end is inside, and it lies on the radius.
    AtEnd,
    /// The paths leave the radius between the ends.
    Leaves,
    /// The paths enter the radius between the ends.
    Enters,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn halved(depth: u32, limit: u32, exhausted: bool) -> bool { depth < limit && !exhausted }

/// The cut has this neighbour, which is outside and no closer.
pub open spec fn rises(neighbour: Option<(bool, bool)>) -> bool { neighbour == Some((true, true)) }

/// Nothing on this side is inside or closer: the paths end here, or the neighbour rises.
pub open spec fn bounded(neighbour: Option<(bool, bool)>) -> bool { neighbour is None || rises(neighbour) }

pub open spec fn tangent(before: Option<(bool, bool)>, after: Option<(bool, bool)>, near: bool) -> bool {
    near && rises(before) && rises(after)
}

pub open spec fn capped(n: int) -> int { if n > usize::MAX { usize::MAX as int } else { n } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (finite && in_range)))]
pub(super) fn admits_radius(finite: bool, in_range: bool) -> bool {
    finite && in_range
}

/// Both paths stand on one pole, whatever their longitudes say.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (polar && one_latitude)))]
pub(super) fn stands_on_pole(polar: bool, one_latitude: bool) -> bool {
    polar && one_latitude
}

/// The work of one evaluation of the derivative: one step, and four for each wave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(1 + waves * 4)))]
pub(super) fn evaluation_steps(waves: usize) -> usize {
    if waves <= (usize::MAX - 1) / 4 { 1 + waves * 4 } else { usize::MAX }
}

/// The depth of the two halves of an interval. None where it is as short as it gets.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) <==> halved(depth, limit, exhausted),
        out matches Some(next) ==> next == depth + 1 && next <= limit,
))]
pub(super) fn split_depth(depth: u32, limit: u32, exhausted: bool) -> Option<u32> {
    if depth >= limit || exhausted { None } else { Some(depth + 1) }
}

/// Whether a critical point cuts the time. One beside an end that lies on the radius would only repeat that end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!(by_start && start_on_radius) && !(by_end && end_on_radius)),
))]
pub(super) fn keeps_cut(by_start: bool, start_on_radius: bool, by_end: bool, end_on_radius: bool) -> bool {
    !(by_start && start_on_radius || by_end && end_on_radius)
}

/// Whether the paths touch the radius at a cut between two others, both of them outside.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tangent(before, after, near)))]
pub(super) fn is_tangent(before: Option<(bool, bool)>, after: Option<(bool, bool)>, near: bool) -> bool {
    match (before, after) {
        (Some((level_before, out_before)), Some((level_after, out_after))) =>
            near && level_before && out_before && level_after && out_after,
        _ => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bounded(neighbour)))]
pub(super) fn is_bounded(neighbour: Option<(bool, bool)>) -> bool {
    match neighbour {
        Some((level, outside)) => level && outside,
        None => true,
    }
}

/// Whether a cut is an encounter of its own: the paths touch the radius there, or come within its rounding from outside.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (touches || (just_outside && bounded(before) && bounded(after))),
))]
pub(super) fn is_lone_contact(
    touches: bool, just_outside: bool, before: Option<(bool, bool)>, after: Option<(bool, bool)>,
) -> bool {
    touches || just_outside && is_bounded(before) && is_bounded(after)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Outside <==> (!from_inside && !to_inside),
        out is Whole <==> (from_inside && to_inside),
        out is AtStart <==> (from_inside && !to_inside && from_on_radius),
        out is Leaves <==> (from_inside && !to_inside && !from_on_radius),
        out is AtEnd <==> (!from_inside && to_inside && to_on_radius),
        out is Enters <==> (!from_inside && to_inside && !to_on_radius),
))]
pub(super) fn crossing(from_inside: bool, to_inside: bool, from_on_radius: bool, to_on_radius: bool) -> Crossing {
    match (from_inside, to_inside) {
        (false, false) => Crossing::Outside,
        (true, true) => Crossing::Whole,
        (true, false) => if from_on_radius { Crossing::AtStart } else { Crossing::Leaves },
        (false, true) => if to_on_radius { Crossing::AtEnd } else { Crossing::Enters },
    }
}

/// Whether the boundary lies in the upper half: the middle is still on the side that the piece starts on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> middle_inside == starts_inside))]
pub(super) fn is_above_middle(middle_inside: bool, starts_inside: bool) -> bool {
    if starts_inside { middle_inside } else { !middle_inside }
}

/// The work of sorting `pieces` pieces in `levels` merges.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == capped(pieces * levels)))]
pub(super) fn sort_steps(pieces: usize, levels: usize) -> usize {
    pieces.saturating_mul(levels)
}
