//! Pure verified decision steps and state machines for `typed::query::spatial`.
//!
//! Covers spatial area classification and preparation guards, region continuation
//! clipping and resumption, leaf-order elevation, meeting/work-budget resolution,
//! sought-cell admission, entry-key validation, and geometry refusal mapping.
//!
//! `verification/verus/w10_qqt_steps` mounts this file and `rust/crates/typed` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Maximum WKB byte length accepted by `SpatialArea::Intersects` (matches `spatial::MAX_WKB_BYTES`).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub const MAX_WKB_BYTES: usize = 1024 * 1024;

/// Pure tag mirroring `spatial::Area`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AreaKind {
    Empty,
    Box,
    Distance,
    Region,
}

/// Three-way comparison tag mirroring `std::cmp::Ordering`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum OrderCmp {
    Less,
    Equal,
    Greater,
}

/// Action to take on a leaf posting range's lower key bound relative to a region continuation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LeafContinuationAction {
    Unclipped,
    KeepAtId,
    AdvanceSuccessor,
}

/// Pure tag mirroring `region_end::Before`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MeetBeforeKind {
    Nothing,
    Itself,
    Another,
}

/// Pure tag mirroring `region_end::Next`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MeetNextKind {
    Take,
    End,
    Leave,
}

/// Pure outcome tag mirroring `spatial::Met`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MeetOutcome {
    Taken,
    Behind,
    Left,
}

/// Mapping of a `GeometryRefusal` into either a row-count work limit or a geometry error.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RefusalMapping {
    RowCountLimit,
    GeometryError,
}

/// Outcome of validating and comparing a measured geodesic distance against a radius.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DistanceScoreDecision {
    Invalid,
    Accept,
    Reject,
}

/// Whether an area is a region (`Empty`, `Box`, `Region`) whose hits score zero and order by leaf cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(kind is Distance),
))]
pub fn area_is_region(kind: AreaKind) -> bool {
    match kind {
        AreaKind::Distance => false,
        AreaKind::Empty | AreaKind::Box | AreaKind::Region => true,
    }
}

/// Canonical rank cell: region queries record their leaf cell; distance queries always use `0`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !(kind is Distance) ==> out == leaf_cell,
        (kind is Distance) ==> out == 0u64,
))]
pub fn rank_cell_for_area(kind: AreaKind, leaf_cell: u64) -> u64 {
    match kind {
        AreaKind::Distance => 0,
        AreaKind::Empty | AreaKind::Box | AreaKind::Region => leaf_cell,
    }
}

/// Effective leaf order cell when seeking a leaf range starting at `floor`: ancestor postings before
/// `floor` stand at `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= leaf && out >= floor,
        (leaf >= floor) ==> out == leaf,
        (leaf < floor) ==> out == floor,
))]
pub fn effective_leaf_cell(leaf: u64, floor: u64) -> u64 {
    if leaf >= floor {
        leaf
    } else {
        floor
    }
}

/// Decides how a region continuation clips the starting key of a leaf range seek.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (!has_after || leaves_first != after_cell) ==> (out is Unclipped),
        (has_after && leaves_first == after_cell && (place_lt || (place_eq && after_version == u64::MAX)))
            ==> (out is AdvanceSuccessor),
        (has_after && leaves_first == after_cell && !(place_lt || (place_eq && after_version == u64::MAX)))
            ==> (out is KeepAtId),
))]
pub fn leaf_continuation_action(
    has_after: bool,
    leaves_first: u64,
    after_cell: u64,
    place_lt: bool,
    place_eq: bool,
    after_version: u64,
) -> LeafContinuationAction {
    if !has_after || leaves_first != after_cell {
        LeafContinuationAction::Unclipped
    } else if place_lt || (place_eq && after_version == u64::MAX) {
        LeafContinuationAction::AdvanceSuccessor
    } else {
        LeafContinuationAction::KeepAtId
    }
}

/// Whether a region page resumes at or behind an entry compared as `order` against the continuation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_after ==> out,
        has_after ==> (out <==> ((order is Greater) || ((order is Equal) && after_version != u64::MAX))),
))]
pub fn resumes_at_order(has_after: bool, order: OrderCmp, after_version: u64) -> bool {
    if !has_after {
        return true;
    }
    match order {
        OrderCmp::Greater => true,
        OrderCmp::Equal => after_version != u64::MAX,
        OrderCmp::Less => false,
    }
}

/// Whether a region read meets the entry's row at `order_cell` and resumes there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> match meeting {
            Some(cell) => cell == order_cell && resumes,
            None => false,
        },
))]
pub fn region_meets_here(meeting: Option<u64>, order_cell: u64, resumes: bool) -> bool {
    match meeting {
        Some(cell) => cell == order_cell && resumes,
        None => false,
    }
}

/// Classifies the relationship between the previous met entry and the current entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !has_last ==> (out is Nothing),
        (has_last && same_leaf) ==> (out is Itself),
        (has_last && !same_leaf) ==> (out is Another),
))]
pub fn classify_meet_before(has_last: bool, same_leaf: bool) -> MeetBeforeKind {
    if !has_last {
        MeetBeforeKind::Nothing
    } else if same_leaf {
        MeetBeforeKind::Itself
    } else {
        MeetBeforeKind::Another
    }
}

/// Maps `region_end::Next` and prior-entry presence into `spatial::Met`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (next is Take) ==> (out is Taken),
        (next is End) ==> (out is Behind),
        (next is Leave && has_last) ==> (out is Left),
        (next is Leave && !has_last) ==> (out is Taken),
))]
pub fn resolve_meet_outcome(next: MeetNextKind, has_last: bool) -> MeetOutcome {
    match next {
        MeetNextKind::Take => MeetOutcome::Taken,
        MeetNextKind::End => MeetOutcome::Behind,
        MeetNextKind::Leave => {
            if has_last {
                MeetOutcome::Left
            } else {
                MeetOutcome::Taken
            }
        }
    }
}

/// Whether `cell` falls within the inclusive leaf range `[first, last]`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (first <= cell && cell <= last),
))]
pub fn cell_in_leaf_range(cell: u64, first: u64, last: u64) -> bool {
    first <= cell && cell <= last
}

/// Whether a spatial posting entry's decoded row id is non-empty and consumes the entire trailing slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!id_empty && rest_empty),
))]
pub fn split_entry_id_valid(id_empty: bool, rest_empty: bool) -> bool {
    !id_empty && rest_empty
}

/// Maps a geometry refusal into a row-count work limit when a work bound was exceeded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_bound ==> (out is RowCountLimit),
        !has_bound ==> (out is GeometryError),
))]
pub fn map_geometry_refusal(has_bound: bool) -> RefusalMapping {
    if has_bound {
        RefusalMapping::RowCountLimit
    } else {
        RefusalMapping::GeometryError
    }
}

/// Whether a `SpatialArea::Within` box has valid WGS84 corners and `south <= north`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (west_ok && south_ok && east_ok && north_ok && south_le_north),
))]
pub fn prepare_within_valid(
    west_ok: bool,
    south_ok: bool,
    east_ok: bool,
    north_ok: bool,
    south_le_north: bool,
) -> bool {
    west_ok && south_ok && east_ok && north_ok && south_le_north
}

/// Whether a `SpatialArea::Intersects` payload fits `MAX_WKB_BYTES` and carries a valid optional distance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (wkb_len <= MAX_WKB_BYTES && (!has_distance || distance_valid)),
))]
pub fn prepare_intersects_valid(wkb_len: usize, has_distance: bool, distance_valid: bool) -> bool {
    wkb_len <= MAX_WKB_BYTES && (!has_distance || distance_valid)
}

/// Decides whether a measured distance is valid and within the query radius.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (!is_finite || !non_negative) ==> (out is Invalid),
        (is_finite && non_negative && within_radius) ==> (out is Accept),
        (is_finite && non_negative && !within_radius) ==> (out is Reject),
))]
pub fn distance_score_decision(
    is_finite: bool,
    non_negative: bool,
    within_radius: bool,
) -> DistanceScoreDecision {
    if !is_finite || !non_negative {
        DistanceScoreDecision::Invalid
    } else if within_radius {
        DistanceScoreDecision::Accept
    } else {
        DistanceScoreDecision::Reject
    }
}
