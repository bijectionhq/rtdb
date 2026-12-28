//! How an extent takes the next member, what it answers, and when its spans hold every longitude.
//!
//! `verification/verus/ground_shapes` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of two extents of one space.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Merge {
    /// The first one stays as it is.
    Keep,
    /// The second one takes its place.
    Take,
    /// Both are boxes on the plane.
    Boxes,
    /// Both are spans of longitude.
    Spans,
}

/// An empty extent adds nothing, and one band held twice is held once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Keep <==> other_empty || (!empty && geographic && one_band),
    out is Take <==> !other_empty && empty,
    out is Boxes <==> !other_empty && !empty && !geographic,
))]
pub(crate) fn merge(empty: bool, other_empty: bool, geographic: bool, one_band: bool) -> Merge {
    if other_empty {
        Merge::Keep
    } else if empty {
        Merge::Take
    } else if !geographic {
        Merge::Boxes
    } else if one_band {
        Merge::Keep
    } else {
        Merge::Spans
    }
}

/// From where the longitudes of an answer come.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Longitudes {
    /// Nothing was added.
    None,
    Every,
    /// Only a pole was, which has any longitude.
    Pole,
    Spans,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> empty,
    out is Every <==> !empty && full_turn,
    out is Pole <==> !empty && !full_turn && spans == 0,
))]
pub(crate) fn longitudes(empty: bool, full_turn: bool, spans: usize) -> Longitudes {
    if empty {
        Longitudes::None
    } else if full_turn {
        Longitudes::Every
    } else if spans == 0 {
        Longitudes::Pole
    } else {
        Longitudes::Spans
    }
}

/// A position at a pole widens no span, and neither does any once every longitude is held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !pole && !full_turn))]
pub(crate) fn widens(pole: bool, full_turn: bool) -> bool { !pole && !full_turn }

/// The only longitude that a pole is told by is the first one seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pole && !told))]
pub(crate) fn names_pole(pole: bool, told: bool) -> bool { pole && !told }

/// Whether an area holds a pole: its shell has it on the left, and so has every hole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held && left))]
pub(crate) fn still_holds(held: bool, left: bool) -> bool { held && left }

/// A step of a parallel ring, from its turn eastward in degrees.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Way { East, West }

/// A ring round the earth goes one way only. A step without a length or over half a turn has no way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !undirected && (before matches Some(way) ==> (way is East) == eastward),
    out matches Some(way) ==> (way is East) == eastward,
))]
pub(crate) fn way_on(before: Option<Way>, undirected: bool, eastward: bool) -> Option<Way> {
    if undirected {
        return None;
    }
    match (before, eastward) {
        (Some(Way::West), true) | (Some(Way::East), false) => None,
        (_, true) => Some(Way::East),
        (_, false) => Some(Way::West),
    }
}

/// Two caps make a globe where they share the equator and lie on its two sides.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at_equator && other_at_equator && (way is East) != (other is East)))]
pub(crate) fn is_globe(at_equator: bool, other_at_equator: bool, way: Way, other: Way) -> bool {
    at_equator && other_at_equator && match (way, other) {
        (Way::East, Way::West) | (Way::West, Way::East) => true,
        (Way::East, Way::East) | (Way::West, Way::West) => false,
    }
}
