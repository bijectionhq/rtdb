//! Pure Verus-verified topology replay, dimension, space admission, point-set budgeting,
//! sector work accounting, ray mode, and full-matrix dispatch decisions for
//! `geometry/src/topology/relation.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure discriminator of `Kind` variants for topological dimension calculation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GeomKindTag {
    Point,
    Line,
    Polygon,
}

/// Strategy selected by `full_cells` from bounding-box separation and operand dimensions.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FullCellsMode {
    Apart,
    BothPoints,
    LeftPoints,
    RightPoints,
    General,
}

/// Endpoint classification for a cut index along a trajectory interval.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutEndpointKind {
    Start,
    End,
    Interior,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_add_usize(a: usize, b: usize) -> usize {
    if a as int + b as int > usize::MAX as int { usize::MAX } else { (a as int + b as int) as usize }
}

pub open spec fn sat_sub_usize(a: usize, b: usize) -> usize {
    if a < b { 0usize } else { (a - b) as usize }
}

pub open spec fn sat_mul_usize(a: usize, b: usize) -> usize {
    if a as int * b as int > usize::MAX as int { usize::MAX } else { (a as int * b as int) as usize }
}

} // verus!

/// Whether a cached `PreparedTopology` preparation cost can be replayed against `work`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (
            !has_observer
            && steps <= remaining_steps
            && peak <= sat_sub_usize(allocation_limit, allocated_bytes)
        ),
))]
pub fn topology_cost_can_replay(
    has_observer: bool,
    steps: usize,
    remaining_steps: usize,
    peak: usize,
    allocation_limit: usize,
    allocated_bytes: usize,
) -> bool {
    !has_observer
        && steps <= remaining_steps
        && peak <= allocation_limit.saturating_sub(allocated_bytes)
}

/// Bytes released after reserving `peak` bytes and retaining `bytes` during replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_sub_usize(peak, bytes),
        out <= peak,
))]
pub fn topology_cost_release_bytes(peak: usize, bytes: usize) -> usize {
    peak.saturating_sub(bytes)
}

/// Topological dimension of a non-collection geometry from its kind and whether a line is extended.
#[cfg_attr(verus_keep_ghost, verus_spec(d =>
    ensures
        is_empty ==> d == -1i8,
        (!is_empty && kind is Point) ==> d == 0i8,
        (!is_empty && kind is Line && extended_line) ==> d == 1i8,
        (!is_empty && kind is Line && !extended_line) ==> d == 0i8,
        (!is_empty && kind is Polygon) ==> d == 2i8,
        d >= -1i8 && d <= 2i8,
))]
pub fn geometry_kind_dim(is_empty: bool, kind: GeomKindTag, extended_line: bool) -> i8 {
    if is_empty {
        -1
    } else {
        match kind {
            GeomKindTag::Point => 0,
            GeomKindTag::Line => if extended_line { 1 } else { 0 },
            GeomKindTag::Polygon => 2,
        }
    }
}

/// Whether a single geometry's coordinate space is admitted for ground topology preparation.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (is_ground && !has_heights),
))]
pub fn ground_topology_admitted(is_ground: bool, has_heights: bool) -> bool {
    is_ground && !has_heights
}

/// Whether a pair of geometries shares a valid ground coordinate space with no heights.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (same_space && is_ground && !a_has_heights && !b_has_heights),
))]
pub fn pair_spaces_admitted(
    same_space: bool,
    is_ground: bool,
    a_has_heights: bool,
    b_has_heights: bool,
) -> bool {
    same_space && is_ground && !a_has_heights && !b_has_heights
}

/// Whether a prepared topology should allocate and retain its cached point set.
#[cfg_attr(verus_keep_ghost, verus_spec(retain =>
    ensures
        retain == (dimension == 0i8 && !has_points),
))]
pub fn should_retain_points(dimension: i8, has_points: bool) -> bool {
    dimension == 0 && !has_points
}

/// Allocation charge in bytes for a point set of `position_count` vertices (80 bytes/point).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_mul_usize(position_count, 80usize),
        out >= position_count,
))]
pub fn point_set_allocation_bytes(position_count: usize) -> usize {
    position_count.saturating_mul(80)
}

/// Work step charge for building or borrowing a point set of `count` positions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_mul_usize(count, sat_add_usize(log2_count, 1usize)),
        out >= count,
))]
pub fn point_set_work_steps(count: usize, log2_count: usize) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((count as int) * (sat_add_usize(log2_count, 1usize) as int) >= count as int)
            by (nonlinear_arith)
            requires
                count >= 0,
                sat_add_usize(log2_count, 1usize) >= 1;
    }
    count.saturating_mul(log2_count.saturating_add(1))
}

/// Whether an edge participates in ray extraction for area (`want_area`) vs line (`!want_area`) mode.
#[cfg_attr(verus_keep_ghost, verus_spec(wanted =>
    ensures
        wanted == ((is_area_edge && want_area) || (is_line_edge && !want_area)),
))]
pub fn edge_matches_ray_mode(is_area_edge: bool, is_line_edge: bool, want_area: bool) -> bool {
    (is_area_edge && want_area) || (is_line_edge && !want_area)
}

/// Number of 64-bit limbs needed to bound exact rational arithmetic of at most `max_bits` bits.
#[cfg_attr(verus_keep_ghost, verus_spec(words =>
    ensures
        words >= 1usize,
        max_bits == 0usize ==> words == 1usize,
        max_bits > 0usize ==> (
            (words as int - 1int) * 64int < max_bits as int
            && max_bits as int <= words as int * 64int
        ),
))]
pub fn sector_word_count(max_bits: usize) -> usize {
    if max_bits == 0 {
        1
    } else {
        (max_bits - 1) / 64 + 1
    }
}

/// Quadratic work-step charge for angular sector sorting (`flat_len^2 * words^2 * 32`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_mul_usize(
            sat_mul_usize(
                sat_mul_usize(
                    sat_mul_usize(flat_len, flat_len),
                    words,
                ),
                words,
            ),
            32usize,
        ),
))]
pub fn sector_work_charge(flat_len: usize, words: usize) -> usize {
    flat_len
        .saturating_mul(flat_len)
        .saturating_mul(words)
        .saturating_mul(words)
        .saturating_mul(32)
}

/// Whether a geometry can possibly cover the entire surface (only geographic with >= 2 polygons).
#[cfg_attr(verus_keep_ghost, verus_spec(possible =>
    ensures
        possible == (geographic && polygon_count >= 2usize),
))]
pub fn covers_all_possible(geographic: bool, polygon_count: usize) -> bool {
    geographic && polygon_count >= 2
}

/// Work-step charge for deduplicating line vertices across `line_count` lines.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_add_usize(vertex_count, sat_mul_usize(line_count, 2usize)),
        out >= vertex_count,
))]
pub fn line_vertices_work_steps(vertex_count: usize, line_count: usize) -> usize {
    vertex_count.saturating_add(line_count.saturating_mul(2))
}

/// Selects the DE-9IM evaluation path in `full_cells`.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        mode is Apart <==> !bounds_meet,
        mode is BothPoints <==> (bounds_meet && left_dim == 0i8 && right_dim == 0i8),
        mode is LeftPoints <==> (bounds_meet && left_dim == 0i8 && right_dim != 0i8),
        mode is RightPoints <==> (bounds_meet && left_dim != 0i8 && right_dim == 0i8),
        mode is General <==> (bounds_meet && left_dim != 0i8 && right_dim != 0i8),
))]
pub fn full_cells_mode(bounds_meet: bool, left_dim: i8, right_dim: i8) -> FullCellsMode {
    if !bounds_meet {
        FullCellsMode::Apart
    } else if left_dim == 0 && right_dim == 0 {
        FullCellsMode::BothPoints
    } else if left_dim == 0 {
        FullCellsMode::LeftPoints
    } else if right_dim == 0 {
        FullCellsMode::RightPoints
    } else {
        FullCellsMode::General
    }
}

/// Classifies a trajectory cut index as the start endpoint, end endpoint, or interior cut.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        kind is Start <==> (index == 0usize),
        kind is End <==> (index != 0usize && cuts_len > 0usize && index == cuts_len - 1usize),
        kind is Interior <==> (index != 0usize && !(cuts_len > 0usize && index == cuts_len - 1usize)),
))]
pub fn trajectory_endpoint_kind(index: usize, cuts_len: usize) -> CutEndpointKind {
    if index == 0 {
        CutEndpointKind::Start
    } else if cuts_len > 0 && index == cuts_len - 1 {
        CutEndpointKind::End
    } else {
        CutEndpointKind::Interior
    }
}

/// Dimension of the exterior of a geometry: `-1` when it covers the whole surface, `2` otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(dim =>
    ensures
        dim == if covers_all { -1i8 } else { 2i8 },
))]
pub fn outside_dimension(covers_all: bool) -> i8 {
    if covers_all { -1 } else { 2 }
}
