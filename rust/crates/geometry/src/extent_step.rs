//! How two extents become one, from where the longitudes of an answer come, and which positions widen them.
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

/// Which band around every longitude the rings of one polygon may draw.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DrawnBand {
    /// They draw no band.
    None,
    /// One parallel and all that lies north of it.
    ToTheNorthPole,
    /// One parallel and all that lies south of it.
    ToTheSouthPole,
    /// A southern shell less a northern hole.
    Between,
}

/// `west` and `east` tell whether the first ring starts at -180 or at 180, `hole_east` whether the last one starts at 180,
/// and `rises` whether the last one lies north of the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is ToTheNorthPole <==> rings == 1 && west,
    out is ToTheSouthPole <==> rings == 1 && !west && east,
    out is Between <==> rings == 2 && west && hole_east && rises,
))]
pub(crate) fn drawn_band(rings: usize, west: bool, east: bool, hole_east: bool, rises: bool) -> DrawnBand {
    match rings {
        1 if west => DrawnBand::ToTheNorthPole,
        1 if east => DrawnBand::ToTheSouthPole,
        2 if west && hole_east && rises => DrawnBand::Between,
        _ => DrawnBand::None,
    }
}
