//! Pure decisions for topology.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn eligible(other: usize, id: usize, collapsed: bool) -> bool {
    !collapsed && id != other
}
pub(crate) open spec fn earlier(other_area: bool, area: bool, other: usize, id: usize) -> bool {
    other < id && area == other_area
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < count,
    ensures out < count,
        out as int == if index + 1 == count { 0int } else { index as int + 1 },
))]
pub(crate) fn next_vertex(index: usize, count: usize) -> usize {
    if index + 1 == count { 0 } else { index + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index != 0),
))]
pub(crate) fn is_hole(index: usize) -> bool {
    index != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 1 && equal),
))]
pub(crate) fn trim_closing_vertex(count: usize, equal: bool) -> bool {
    count > 1 && equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (vertices >= 3),
))]
pub(crate) fn bounds_region(vertices: usize) -> bool {
    vertices >= 3
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (enabled && point_kind),
))]
pub(crate) fn collect_points(enabled: bool, point_kind: bool) -> bool {
    enabled && point_kind
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 <= out.1,
        (out == (a, b) || out == (b, a)),
))]
pub(crate) fn ring_pair(a: usize, b: usize) -> (usize, usize) {
    if a <= b { (a, b) } else { (b, a) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (a != b && !known),
))]
pub(crate) fn new_contact(a: usize, b: usize, known: bool) -> bool {
    a != b && !known
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rings > 1),
))]
pub(crate) fn check_holes(rings: usize) -> bool {
    rings > 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (meetings >= 2),
))]
pub(crate) fn shares_edge(meetings: usize) -> bool {
    meetings >= 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (east == 0 && west == 0),
))]
pub(crate) fn no_pole_edges(east: usize, west: usize) -> bool {
    east == 0 && west == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (areas_only && !geographic),
))]
pub(crate) fn planar_area(areas_only: bool, geographic: bool) -> bool {
    areas_only && !geographic
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == eligible(other, id, collapsed),
))]
pub(crate) fn candidate(other: usize, id: usize, collapsed: bool) -> bool {
    other != id && !collapsed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (overlaps || areas),
))]
pub(crate) fn needs_middle(overlaps: bool, areas: bool) -> bool {
    overlaps || areas
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (area && !point),
))]
pub(crate) fn oriented_neighbor(area: bool, point: bool) -> bool {
    area && !point
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == earlier(other_area, area, other, id),
))]
pub(crate) fn drawn_before(other_area: bool, area: bool, other: usize, id: usize) -> bool {
    other_area == area && other < id
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!at_start && !at_end),
))]
pub(crate) fn interior_cut(at_start: bool, at_end: bool) -> bool {
    !at_start && !at_end
}
