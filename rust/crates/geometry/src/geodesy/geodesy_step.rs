//! Case choices, iteration bounds and series offsets of the geodesic problems.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which end of the azimuth bracket a Newton iterate replaces.
pub(crate) enum Bracket {
    Upper,
    Lower,
    Keep,
}

/// How the starting azimuth of an oblique line is found.
pub(crate) enum StartRoute {
    /// The line is so short that the sphere already solves it.
    Solved,
    /// The spherical azimuth is close enough for Newton's method.
    Sphere,
    /// The points are nearly antipodal.
    Antipodal,
}

/// How the longitude difference changes with the first azimuth.
pub(crate) enum Slope {
    Skipped,
    /// The line arrives due east or west.
    Level,
    Reduced,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn has_bisected_or_met(bisected: bool, converged: bool, unknown: bool) -> bool {
    bisected || converged || unknown
}

pub open spec fn turned(quadrant: u8) -> (bool, bool, bool) {
    (quadrant == 1 || quadrant == 3, quadrant >= 2, quadrant == 1 || quadrant == 2)
}

pub open spec fn degree(terms: int, order: int) -> int {
    (terms - order) / 2
}
}

/// Point 1 is the one farther from the equator. An unknown second latitude goes first too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (second_farther || second_unknown),
))]
pub(crate) fn swap_points(second_farther: bool, second_unknown: bool) -> bool {
    second_farther || second_unknown
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at_pole || same_longitude),
))]
pub(crate) fn meridional(at_pole: bool, same_longitude: bool) -> bool {
    at_pole || same_longitude
}

/// Whether the meridian is the shortest line, which it is not once its reduced length turns negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (brief || !reversed),
))]
pub(crate) fn meridian_shortest(brief: bool, reversed: bool) -> bool {
    brief || !reversed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (vanishing || (rounding && (negative_distance || negative_length))),
))]
pub(crate) fn coincident(vanishing: bool, rounding: bool, negative_distance: bool, negative_length: bool) -> bool {
    vanishing || (rounding && (negative_distance || negative_length))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!meridian && on_equator && within_reach),
))]
pub(crate) fn equatorial(meridian: bool, on_equator: bool, within_reach: bool) -> bool {
    !meridian && on_equator && within_reach
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_bisected_or_met(bisected, converged, unknown) || round == limit),
))]
pub(crate) fn search_ends(bisected: bool, converged: bool, unknown: bool, round: u32, limit: u32) -> bool {
    bisected || converged || unknown || round == limit
}

/// `late` rounds take every iterate. Before them only one that narrows the bracket counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Upper <==> above && (late || below_upper),
        out is Lower <==> !(above && (late || below_upper)) && below && (late || above_lower),
))]
pub(crate) fn bracket(above: bool, below: bool, late: bool, below_upper: bool, above_lower: bool) -> Bracket {
    if above && (late || below_upper) {
        Bracket::Upper
    } else if below && (late || above_lower) {
        Bracket::Lower
    } else {
        Bracket::Keep
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (round < limit && rising),
))]
pub(crate) fn newton_allowed(round: u32, limit: u32, rising: bool) -> bool {
    round < limit && rising
}

/// Whether sine and cosine change places in a quadrant, and which of them turns negative.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires quadrant < 4,
    ensures out == turned(quadrant),
))]
pub(crate) fn quadrant_turn(quadrant: u8) -> (bool, bool, bool) {
    match quadrant {
        0 => (false, false, false),
        1 => (true, false, true),
        2 => (false, true, true),
        _ => (true, true, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out < 4,
        steep <==> out >= 2,
        backward <==> (out == 1 || out == 3),
))]
pub(crate) fn arc_quadrant(steep: bool, backward: bool) -> u8 {
    match (steep, backward) {
        (false, false) => 0,
        (false, true) => 1,
        (true, false) => 2,
        (true, true) => 3,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (terms % 2 == 1),
))]
pub(crate) fn odd_series(terms: usize) -> bool {
    terms % 2 == 1
}

/// The degree in eps² of the coefficient of one order in a series of `terms`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= order <= terms,
    ensures
        out == degree(terms as int, order as int),
        out < terms,
))]
pub(crate) fn term_degree(terms: usize, order: usize) -> usize {
    (terms - order) / 2
}

/// A packed coefficient holds `degree + 1` numerators and its denominator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires offset + degree + 2 <= usize::MAX,
    ensures out == offset + degree + 2,
))]
pub(crate) fn after_term(offset: usize, degree: usize) -> usize {
    offset + degree + 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Solved <==> short && tiny,
        out is Sphere <==> !(short && tiny) && (forward || broad),
))]
pub(crate) fn start_route(short: bool, tiny: bool, forward: bool, broad: bool) -> StartRoute {
    if short && tiny {
        StartRoute::Solved
    } else if forward || broad {
        StartRoute::Sphere
    } else {
        StartRoute::Antipodal
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Skipped <==> !wanted,
        out is Level <==> wanted && level,
))]
pub(crate) fn slope(wanted: bool, level: bool) -> Slope {
    if !wanted {
        Slope::Skipped
    } else if level {
        Slope::Level
    } else {
        Slope::Reduced
    }
}
