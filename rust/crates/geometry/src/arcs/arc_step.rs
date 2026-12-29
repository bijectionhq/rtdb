//! Pure verified index, clamping, parity, and ring-topology step decisions for `arcs`.
//!
//! `verification/verus/w7_geometry_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum ArcFrame {
    Antipodal,
    Point,
    Tangent,
}

/// Only a vanishing normal can make the arc ambiguous.
/// A nonzero normal may still give an angle that rounds to zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Antipodal) == (zero_normal && !nonnegative_dot),
    (out is Point) == ((zero_normal && nonnegative_dot) || (!zero_normal && zero_angle)),
    (out is Tangent) == (!zero_normal && !zero_angle),
))]
pub(super) fn frame_plan(zero_normal: bool, nonnegative_dot: bool, zero_angle: bool) -> ArcFrame {
    if zero_normal && !nonnegative_dot {
        ArcFrame::Antipodal
    } else if zero_normal || zero_angle {
        ArcFrame::Point
    } else {
        ArcFrame::Tangent
    }
}

/// Error-bound ULP factor for the binary64 orientation triage filter: 8 when every point is a
/// raw vertex, 24 when any point is a rounded construction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if all_vertices { 8u8 } else { 24u8 },
))]
pub(crate) fn triage_ulps_code(all_vertices: bool) -> u8 {
    if all_vertices { 8 } else { 24 }
}

/// Clamps a binary exponent shift into `[-4000, 4000]` so scaling powers of two stays bounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        -4000 <= out <= 4000,
        diff < -4000 ==> out == -4000,
        diff > 4000 ==> out == 4000,
        (-4000 <= diff && diff <= 4000) ==> out == diff,
))]
pub(crate) fn shift_clamp(diff: i64) -> i64 {
    if diff < -4000 {
        -4000
    } else if diff > 4000 {
        4000
    } else {
        diff
    }
}

/// Axis slot chosen for S2's `Ortho` construction, guaranteed distinct from the `largest` axis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires largest < 3,
    ensures out < 3 && out != largest && out == (largest + 2) % 3,
))]
pub(crate) fn ortho_axis_slot(largest: usize) -> usize {
    (largest + 2) % 3
}

/// Cyclic successor of vertex `i` in a simple ring of `n >= 3` vertices.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n >= 3, i < n,
    ensures out < n && out != i && out == if i + 1 == n { 0int } else { i + 1 },
))]
pub(crate) fn ring_next_vertex(i: usize, n: usize) -> usize {
    if i + 1 == n { 0 } else { i + 1 }
}

/// Whether edges `i` and `j` (`i < j`) of an `n`-vertex closed ring share a vertex by adjacency.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n >= 3, i < j, j < n,
    ensures out == (j == i + 1 || (i == 0 && j == n - 1)),
))]
pub(crate) fn ring_edges_adjacent(i: usize, j: usize, n: usize) -> bool {
    j == i + 1 || (i == 0 && j == n - 1)
}

/// Whether a deduplicated closed ring has enough vertices to enclose non-zero area.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (vertex_count >= 3),
))]
pub(crate) fn ring_has_area(vertex_count: usize) -> bool {
    vertex_count >= 3
}

/// Reference-direction slot (`0` or `1`) for hemisphere-safe crossing parity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out < 2,
        out == if geographic && !north_hemisphere { 1usize } else { 0usize },
))]
pub(crate) fn ring_reference_slot(geographic: bool, north_hemisphere: bool) -> usize {
    if geographic && !north_hemisphere { 1 } else { 0 }
}

/// Which poles (`(north, south)`) a geographic ring's chosen side (`want_left`) covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (geographic && left_north == want_left),
        out.1 == (geographic && left_south == want_left),
))]
pub(crate) fn ring_pole_covers(
    geographic: bool,
    left_north: bool,
    left_south: bool,
    want_left: bool,
) -> (bool, bool) {
    (geographic && left_north == want_left, geographic && left_south == want_left)
}

/// Whether a geographic arc box must expand to span every longitude.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (north_pole || south_pole || full_turn),
))]
pub(crate) fn arc_box_spans_world(north_pole: bool, south_pole: bool, full_turn: bool) -> bool {
    north_pole || south_pole || full_turn
}

/// Whether seam-duplication produced more box images than source arcs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (owners_len > boxes_len),
))]
pub(crate) fn arc_index_is_aliased(owners_len: usize, boxes_len: usize) -> bool {
    owners_len > boxes_len
}

/// Saturating upper bound on the number of boxes collected for `positions` vertices and `rings` rings.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let sum = if positions > usize::MAX - rings { usize::MAX as int } else { positions + rings };
        out == if sum > (usize::MAX / 2) as int { usize::MAX as int } else { sum * 2 }
    }),
))]
pub(crate) fn geometries_box_capacity(positions: usize, rings: usize) -> usize {
    let sum = if positions > usize::MAX - rings { usize::MAX } else { positions + rings };
    if sum > usize::MAX / 2 { usize::MAX } else { sum * 2 }
}

/// Next run index when scanning cyclic longitude gaps across `n > 0` merged spans.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires n > 0, k < n,
    ensures out < n && out == if k + 1 < n { k + 1 } else { 0int },
))]
pub(crate) fn covering_gap_next(k: usize, n: usize) -> usize {
    if k + 1 < n { k + 1 } else { 0 }
}

/// Sign parity (`+1` or `-1`) of the 3-step sorting network used before perturbed orientation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == 1 || out == -1,
        (out == -1) == ((lt01 != lt12) != lt01_after),
))]
pub(crate) fn sort3_parity(lt01: bool, lt12: bool, lt01_after: bool) -> i8 {
    let mut parity: i8 = 1;
    if lt01 { parity = -parity; }
    if lt12 { parity = -parity; }
    if lt01_after { parity = -parity; }
    parity
}

/// Whether a positive integer with `bits` bit-length and `trailing_zeros` is a power of two (dyadic denominator).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bits > 0 && trailing_zeros == Some((bits - 1) as u64)),
))]
pub(crate) fn is_dyadic_denom(trailing_zeros: Option<u64>, bits: u64) -> bool {
    if bits == 0 {
        return false;
    }
    match trailing_zeros {
        Some(tz) => tz == bits - 1,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (distinct && level && nonpolar && poleward)))]
pub(super) fn hidden_bow(distinct: bool, level: bool, nonpolar: bool, poleward: bool) -> bool {
    distinct && level && nonpolar && poleward
}
