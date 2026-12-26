//! Polar turns, ring neighbours, seam detection and measurement workspace.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn pole_turn_rule(at_pole: bool, equal_latitude: bool) -> bool {
    at_pole && equal_latitude
}

pub open spec fn meridian_rule(start_pole: bool, end_pole: bool) -> bool {
    start_pole || end_pole
}

pub open spec fn closed_ring_rule(vertices: usize, joined: bool) -> bool {
    vertices >= 4 && joined
}

pub open spec fn previous_rule(index: usize, count: usize) -> usize {
    if index == 0 { (count - 1) as usize } else { (index - 1) as usize }
}

pub open spec fn following_rule(index: usize, count: usize) -> usize {
    if index + 1 == count { 0 } else { (index + 1) as usize }
}

pub open spec fn isolated_pole_rule(vertex: bool, before: bool, after: bool) -> bool {
    vertex && !before && !after
}

pub open spec fn inspect_seam_rule(geographic: bool, perimeter: bool) -> bool {
    geographic && perimeter
}

pub open spec fn seam_state_rule(west: bool, east: bool, at_west: bool, at_east: bool) -> (bool, bool) {
    (west || at_west, east || at_east)
}

pub open spec fn use_boundary_rule(collection: bool, length: bool, west: bool, east: bool) -> bool {
    collection || length || (west && east)
}

pub open spec fn scratch_bytes_rule(positions: usize, components: usize) -> usize {
    if (positions + components) * 16 > usize::MAX { usize::MAX } else { ((positions + components) * 16) as usize }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pole_turn_rule(at_pole, equal_latitude),
))]
pub(crate) fn pole_turn(at_pole: bool, equal_latitude: bool) -> bool {
    equal_latitude && at_pole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == meridian_rule(start_pole, end_pole),
))]
pub(crate) fn meridian(start_pole: bool, end_pole: bool) -> bool {
    end_pole || start_pole
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == closed_ring_rule(vertices, joined),
))]
pub(crate) fn closed_ring(vertices: usize, joined: bool) -> bool {
    joined && vertices >= 4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < count,
    ensures out == previous_rule(index, count),
))]
pub(crate) fn previous(index: usize, count: usize) -> usize {
    if index == 0 { count - 1 } else { index - 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < count,
    ensures out == following_rule(index, count),
))]
pub(crate) fn following(index: usize, count: usize) -> usize {
    if index == count - 1 { 0 } else { index + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == isolated_pole_rule(vertex, before, after),
))]
pub(crate) fn isolated_pole(vertex: bool, before: bool, after: bool) -> bool {
    vertex && !(before || after)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == inspect_seam_rule(geographic, perimeter),
))]
pub(crate) fn inspect_seam(geographic: bool, perimeter: bool) -> bool {
    perimeter && geographic
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seam_state_rule(west, east, at_west, at_east),
))]
pub(crate) fn seam_state(west: bool, east: bool, at_west: bool, at_east: bool) -> (bool, bool) {
    (at_west || west, at_east || east)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == use_boundary_rule(collection, length, west, east),
))]
pub(crate) fn use_boundary(collection: bool, length: bool, west: bool, east: bool) -> bool {
    length || collection || (east && west)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scratch_bytes_rule(positions, components),
))]
pub(crate) fn scratch_bytes(positions: usize, components: usize) -> usize {
    let limit = usize::MAX / 16;
    if positions > limit || components > limit - positions { usize::MAX } else { (positions + components) * 16 }
}
