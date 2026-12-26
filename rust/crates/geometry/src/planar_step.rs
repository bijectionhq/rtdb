//! Pure Verus-verified space dispatch, ring closure/orientation, bisection depth,
//! seam splitting, sheet selection, and polygon wrapping decisions for
//! `geometry/src/planar.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/geometry` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How `from_planar` / `to_planar` handles a coordinate space.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlanarSpaceAction {
    PassThrough,
    Unsupported,
    Convert,
}

/// Sheet selection mode for a continuous segment in `pieces`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutSheetMode {
    Midpoint,
    WestSide,
    EastSide,
    KeepCurrent,
}

/// Pole-handling mode for an arc segment in `unwrapped`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PoleTransition {
    OverPole,
    LeavePole,
    ArrivePole,
    Standard,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn sat_mul_usize(a: usize, b: usize) -> usize {
    if a as int * b as int > usize::MAX as int { usize::MAX } else { (a as int * b as int) as usize }
}

} // verus!

/// Classifies whether planar import/export passes through, rejects non-ground WGS84, or converts.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        action is PassThrough <==> !is_wgs84,
        action is Unsupported <==> (is_wgs84 && !is_ground_xy),
        action is Convert <==> (is_wgs84 && is_ground_xy),
))]
pub fn planar_space_action(is_wgs84: bool, is_ground_xy: bool) -> PlanarSpaceAction {
    if !is_wgs84 {
        PlanarSpaceAction::PassThrough
    } else if !is_ground_xy {
        PlanarSpaceAction::Unsupported
    } else {
        PlanarSpaceAction::Convert
    }
}

/// Whether a JSON coordinate array holds the exact 2 elements of a planar `[lon, lat]` position.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len == 2usize),
))]
pub fn position_arity_ok(len: usize) -> bool {
    len == 2
}

/// Allocation charge in bytes for `count` planar positions (16 bytes per `[f64; 2]`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_mul_usize(count, 16usize),
        out >= count,
))]
pub fn positions_alloc_bytes(count: usize) -> usize {
    count.saturating_mul(16)
}

/// Allocation charge in bytes for `count` seam/cut edges (64 bytes per entry).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == sat_mul_usize(count, 64usize),
        out >= count,
))]
pub fn edge_alloc_bytes(count: usize) -> usize {
    count.saturating_mul(64)
}

/// Whether a ring has at least 4 positions and its first position equals its last.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len >= 4usize && first_equals_last),
))]
pub fn ring_closure_valid(len: usize, first_equals_last: bool) -> bool {
    len >= 4 && first_equals_last
}

/// Whether ring `ring_index` inside a polygon is an interior hole (`index > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(hole =>
    ensures
        hole == (ring_index > 0usize),
))]
pub fn ring_is_hole_index(ring_index: usize) -> bool {
    ring_index > 0
}

/// Whether a planar ring must be reversed so shells wind CCW (`area >= 0`) and holes CW (`area < 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(rev =>
    ensures
        rev == (negative_area != is_hole),
))]
pub fn ring_needs_reversal(negative_area: bool, is_hole: bool) -> bool {
    negative_area != is_hole
}

/// Whether bisection depth has reached `max_depth` and must stop splitting.
#[cfg_attr(verus_keep_ghost, verus_spec(stop =>
    ensures
        stop == (depth >= max_depth),
))]
pub fn planar_depth_reached(depth: u32, max_depth: u32) -> bool {
    depth >= max_depth
}

/// Whether an imported polygon output can be emitted as a single `Kind::Polygon`.
#[cfg_attr(verus_keep_ghost, verus_spec(single =>
    ensures
        single == (is_polygon_kind && part_count == 1usize),
))]
pub fn imported_polygon_is_single(is_polygon_kind: bool, part_count: usize) -> bool {
    is_polygon_kind && part_count == 1
}

/// Whether an exported line or polygon remained unsplit as a single part.
#[cfg_attr(verus_keep_ghost, verus_spec(single =>
    ensures
        single == (part_count == 1usize),
))]
pub fn exported_single_part(part_count: usize) -> bool {
    part_count == 1
}

/// Whether an edge lies along the antimeridian seam and must be split at intermediate seam latitudes.
#[cfg_attr(verus_keep_ghost, verus_spec(split =>
    ensures
        split == (p_on_seam && q_on_seam),
))]
pub fn seam_edge_splits(p_on_seam: bool, q_on_seam: bool) -> bool {
    p_on_seam && q_on_seam
}

/// Whether a collected vertex piece contains at least one segment (`len >= 2`).
#[cfg_attr(verus_keep_ghost, verus_spec(keep =>
    ensures
        keep == (len >= 2usize),
))]
pub fn piece_has_segment(len: usize) -> bool {
    len >= 2
}

/// Determines how `pieces` assigns a continuous longitude sheet to a sub-segment.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        mode is Midpoint <==> !along_cut,
        mode is WestSide <==> (along_cut && is_area && going_north),
        mode is EastSide <==> (along_cut && is_area && !going_north),
        mode is KeepCurrent <==> (along_cut && !is_area),
))]
pub fn cut_sheet_mode(along_cut: bool, is_area: bool, going_north: bool) -> CutSheetMode {
    if !along_cut {
        CutSheetMode::Midpoint
    } else if !is_area {
        CutSheetMode::KeepCurrent
    } else if going_north {
        CutSheetMode::WestSide
    } else {
        CutSheetMode::EastSide
    }
}

/// Selects the pole-handling branch in `unwrapped` for an edge `p -> q`.
#[cfg_attr(verus_keep_ghost, verus_spec(mode =>
    ensures
        mode is OverPole <==> (has_pole_cross && !p_at_pole && !q_at_pole),
        mode is LeavePole <==> (p_at_pole),
        mode is ArrivePole <==> (!p_at_pole && q_at_pole),
        mode is Standard <==> (!has_pole_cross && !p_at_pole && !q_at_pole),
))]
pub fn pole_transition_mode(
    has_pole_cross: bool,
    p_at_pole: bool,
    q_at_pole: bool,
) -> PoleTransition {
    if has_pole_cross && !p_at_pole && !q_at_pole {
        PoleTransition::OverPole
    } else if p_at_pole {
        PoleTransition::LeavePole
    } else if q_at_pole {
        PoleTransition::ArrivePole
    } else {
        PoleTransition::Standard
    }
}

/// Whether a cut ring stayed a single closed planar ring within one sheet.
#[cfg_attr(verus_keep_ghost, verus_spec(closed =>
    ensures
        closed == (parts_len == 1usize && endpoints_match && same_sheet),
))]
pub fn ring_wraps_single_closed(
    parts_len: usize,
    endpoints_match: bool,
    same_sheet: bool,
) -> bool {
    parts_len == 1 && endpoints_match && same_sheet
}

/// Whether the first and last cut pieces of a ring must be stitched back together across its start vertex.
#[cfg_attr(verus_keep_ghost, verus_spec(stitch =>
    ensures
        stitch == (parts_len >= 2usize && endpoints_match && away_from_seam),
))]
pub fn piece_stitch_needed(
    parts_len: usize,
    endpoints_match: bool,
    away_from_seam: bool,
) -> bool {
    parts_len >= 2 && endpoints_match && away_from_seam
}
