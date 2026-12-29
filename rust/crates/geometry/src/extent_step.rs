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

/// Only the two halves of a world drawing can be a collection candidate.
/// The caller still compares the complete drawing before accepting it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if members == 2 { Some(poles) } else { None },
))]
pub(crate) fn world_candidate<T>(members: usize, poles: (T, T)) -> Option<(T, T)> {
    if members == 2 { Some(poles) } else { None }
}

/// A box band occupies the entire multipolygon.
#[allow(clippy::indexing_slicing, reason = "The sole polygon exists by the length check.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> polygons@.len() == 1,
    out matches Some(rings) ==> *rings == polygons@[0],
))]
pub(crate) fn sole_polygon<T>(polygons: &[T]) -> Option<&T> {
    if polygons.len() == 1 { Some(&polygons[0]) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn band_candidates_require_the_entire_drawing() {
    let poles = (-90, 90);
    assert_eq!(world_candidate(1, poles), None);
    assert_eq!(world_candidate(2, poles), Some(poles));
    assert_eq!(world_candidate(3, poles), None);
    assert_eq!(sole_polygon::<i32>(&[]), None);
    assert_eq!(sole_polygon(&[7]), Some(&7));
    assert_eq!(sole_polygon(&[7, 8]), None);
}

/// A single cover ring can bound either polar cap, in north-first search order.
/// Two rings must delimit a nonempty interval from the shell to the hole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if rings == 1 { Some((first, poles.1)) }
        else if rings == 2 && rises { Some((first, last)) } else { None },
    out.1 == if rings == 1 { Some((poles.0, first)) } else { None },
))]
pub(crate) fn cover_bands_step<T: Copy>(
    rings: usize, first: T, last: T, rises: bool, poles: (T, T),
) -> (Option<(T, T)>, Option<(T, T)>) {
    match rings {
        1 => (Some((first, poles.1)), Some((poles.0, first))),
        2 if rises => (Some((first, last)), None),
        _ => (None, None),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn cover_rings_offer_both_caps_or_one_ordered_band() {
    let poles = (-90, 90);
    assert_eq!(cover_bands_step(1, 5, 5, false, poles), (Some((5, 90)), Some((-90, 5))));
    assert_eq!(cover_bands_step(2, 5, 8, true, poles), (Some((5, 8)), None));
    assert_eq!(cover_bands_step(2, 5, 5, false, poles), (None, None));
    assert_eq!(cover_bands_step(3, 5, 8, true, poles), (None, None));
}

/// Each vertex can contribute a singleton and each edge can cross the seam once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if vertices + 2 * edges > usize::MAX { usize::MAX as int } else { vertices + 2 * edges },
))]
pub(crate) fn span_batch(vertices: usize, edges: usize) -> usize {
    vertices.saturating_add(edges.saturating_mul(2))
}

/// A crossing edge occupies two closed spans, one on each side of the seam.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 is Some <==> crosses,
    crosses ==> out == ((west, positive), Some((negative, east))),
    !crosses ==> out == ((west, east), None),
))]
pub(crate) fn arc_spans<T>(
    crosses: bool, west: T, east: T, negative: T, positive: T,
) -> ((T, T), Option<(T, T)>) {
    if crosses { ((west, positive), Some((negative, east))) } else { ((west, east), None) }
}

/// Restore the observed spelling of a seam endpoint except on a complete turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if at_seam && !full_turn { observed } else { endpoint },
))]
pub(crate) fn seam_endpoint<T>(at_seam: bool, full_turn: bool, endpoint: T, observed: T) -> T {
    if full_turn || !at_seam { endpoint } else { observed }
}

/// A pole at either latitude extreme keeps the full longitude interval from the arc.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (south || north)))]
pub(crate) fn polar_arc_step(south: bool, north: bool) -> bool {
    south || north
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn spans_split_at_the_seam_and_keep_its_spelling() {
    assert_eq!(span_batch(3, 2), 7);
    assert_eq!(span_batch(1, usize::MAX), usize::MAX);
    assert_eq!(span_batch(usize::MAX, 1), usize::MAX);
    assert_eq!(arc_spans(true, 170, -170, -180, 180), ((170, 180), Some((-180, -170))));
    assert_eq!(arc_spans(false, -10, 10, -180, 180), ((-10, 10), None));
    assert_eq!(seam_endpoint(true, false, -180, 180), 180);
    assert_eq!(seam_endpoint(true, true, -180, 180), -180);
    assert_eq!(seam_endpoint(false, false, 170, 180), 170);
    assert!(polar_arc_step(true, false) && polar_arc_step(false, true) && !polar_arc_step(false, false));
}
