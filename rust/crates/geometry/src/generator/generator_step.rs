//! Pure decisions for the geometry generators: chart admission and routes, boundary kinds, and the sides a term holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which side of the exact set a realized value holds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Side {
    Outer,
    Inner,
    Nearest,
}

/// What the boundary of a value is made of, by the dimensions of its non-empty members.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BoundaryKind {
    /// Points have no boundary, and neither has nothing.
    Empty,
    LineEnds,
    AreaEdges,
    Mixed,
}

/// How a value is re-expressed between two spaces when no chart is named.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Chartless {
    Same,
    /// The same positions name the same set in the target's metric.
    Reread,
    NeedsChart,
    Reexpress,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn zone_named(zone: u8) -> bool { 1 <= zone && zone <= 60 }
pub(crate) open spec fn face_named(face: u8) -> bool { face <= 5 }
pub(crate) open spec fn route(affine: bool, source: bool, target: bool) -> Option<bool> {
    if source == target {
        if affine && !source { Some(true) } else { None }
    } else if affine {
        None
    } else {
        Some(source)
    }
}
pub(crate) open spec fn kept(held: bool, curved: bool, asked: bool) -> bool { held && (curved ==> asked) }
pub(crate) open spec fn side_held(outer: bool, inner: bool, side: Side) -> bool {
    (side is Outer ==> outer) && (side is Inner ==> inner)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == zone_named(zone),
))]
pub(crate) fn zone_valid(zone: u8) -> bool {
    zone != 0 && zone <= 60
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == face_named(face),
))]
pub(crate) fn face_valid(face: u8) -> bool {
    face <= 5
}

/// The axis that a cube face is normal to, and whether the face looks along it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 < 3,
        out.0 as int == face as int % 3,
        out.1 <==> face < 3,
))]
pub(crate) fn face_axis(face: u8) -> (usize, bool) {
    ((face % 3) as usize, face < 3)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!equator && north != chart_north),
))]
pub(crate) fn foreign_hemisphere(north: bool, chart_north: bool, equator: bool) -> bool {
    north != chart_north && !equator
}

/// Whether a position is rescaled between metres and the unit of its frame: only a projected chart answers in metres.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (projected && metric_end),
))]
pub(crate) fn rescales(projected: bool, metric_end: bool) -> bool {
    projected && metric_end
}

/// Whether a recast goes forward through its chart, or `None` where the chart does not join the two frames.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(affine, source_geographic, target_geographic),
))]
pub(crate) fn chart_route(affine: bool, source_geographic: bool, target_geographic: bool) -> Option<bool> {
    match (affine, source_geographic, target_geographic) {
        (true, false, false) => Some(true),
        (false, true, false) => Some(true),
        (false, false, true) => Some(false),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Same <==> same_space,
        out is Reread <==> (!same_space && both_geographic),
        out is NeedsChart <==> (!same_space && !both_geographic && !same_frame),
        out is Reexpress <==> (!same_space && !both_geographic && same_frame),
))]
pub(crate) fn chartless(same_space: bool, both_geographic: bool, same_frame: bool) -> Chartless {
    if same_space {
        Chartless::Same
    } else if both_geographic {
        Chartless::Reread
    } else if same_frame {
        Chartless::Reexpress
    } else {
        Chartless::NeedsChart
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Empty <==> (!lines && !areas),
        out is LineEnds <==> (!points && lines && !areas),
        out is AreaEdges <==> (!points && !lines && areas),
        out is Mixed <==> ((lines && areas) || (points && (lines || areas))),
))]
pub(crate) fn boundary_kind(points: bool, lines: bool, areas: bool) -> BoundaryKind {
    if !lines && !areas {
        BoundaryKind::Empty
    } else if points || (lines && areas) {
        BoundaryKind::Mixed
    } else if lines {
        BoundaryKind::LineEnds
    } else {
        BoundaryKind::AreaEdges
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (a.0 || b.0),
        out.1 <==> (a.1 || b.1),
        out.2 <==> (a.2 || b.2),
))]
pub(crate) fn joined_dimensions(a: (bool, bool, bool), b: (bool, bool, bool)) -> (bool, bool, bool) {
    (a.0 || b.0, a.1 || b.1, a.2 || b.2)
}

/// The dimensions of one member of a kind: none where it holds no position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (point && positions > 0, line && positions > 0, area && positions > 0),
))]
pub(crate) fn own_dimensions(point: bool, line: bool, area: bool, positions: usize) -> (bool, bool, bool) {
    if positions == 0 { (false, false, false) } else { (point, line, area) }
}

/// The sides that a union holds: those that both of its operands hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (a.0 && b.0),
        out.1 <==> (a.1 && b.1),
))]
pub(crate) fn union_sides(a: (bool, bool), b: (bool, bool)) -> (bool, bool) {
    (a.0 && b.0, a.1 && b.1)
}

/// Whether a buffer keeps a side of its operand. A rounded arc holds only the side it was built for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kept(held, curved, asked),
))]
pub(crate) fn buffer_side(held: bool, curved: bool, asked: bool) -> bool {
    held && (!curved || asked)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == side_held(outer, inner, side),
))]
pub(crate) fn holds_side(outer: bool, inner: bool, side: Side) -> bool {
    match side {
        Side::Outer => outer,
        Side::Inner => inner,
        Side::Nearest => true,
    }
}

/// Difference reverses the requested inclusion on its right operand.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nearest <==> side is Nearest,
        out is Outer <==> (if difference { side is Inner } else { side is Outer }),
        out is Inner <==> (if difference { side is Outer } else { side is Inner }),
))]
pub(crate) fn right_side(side: Side, difference: bool) -> Side {
    if !difference { return side; }
    match side {
        Side::Outer => Side::Inner,
        Side::Inner => Side::Outer,
        Side::Nearest => Side::Nearest,
    }
}

/// Two boundaries are measured piece by piece; only two whole sets can share an interior position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(a_boundary || b_boundary),
))]
pub(crate) fn may_share(a_boundary: bool, b_boundary: bool) -> bool {
    !a_boundary && !b_boundary
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(a > 0 && b > 0),
))]
pub(crate) fn nothing_between(a: usize, b: usize) -> bool {
    a == 0 || b == 0
}

/// Whether rounding left nothing of a boundary that is not empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (chains == 0 && collapsed),
))]
pub(crate) fn boundary_vanished(chains: usize, collapsed: bool) -> bool {
    chains == 0 && collapsed
}
