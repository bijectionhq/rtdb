//! Pure decisions for prepared geometry: which index it holds, what it charges, and how a distance is read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the distance of two prepared operands is read.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DistanceRoute {
    OtherSpace,
    Points,
    Unsupported,
    Edges,
}

#[cfg(verus_keep_ghost)]
verus! {
/// An amount of memory, which stays at the greatest there is.
pub(crate) open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}

pub(crate) open spec fn topological(ground: bool, raised: bool, asked: bool, area: bool) -> bool {
    ground && !raised && (asked || area)
}
}

/// Whether a preparation builds a topology, which owns the edges then. Only a shape on the ground without heights has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == topological(ground, raised, asked, area),
))]
pub(super) fn builds_topology(ground: bool, raised: bool, asked: bool, area: bool) -> bool {
    ground && !raised && (asked || area)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(left + right),
))]
pub(super) fn added(left: usize, right: usize) -> usize {
    if right <= usize::MAX - left { left + right } else { usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(count * size),
))]
pub(super) fn all_bytes(count: usize, size: usize) -> usize {
    match count.checked_mul(size) {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}

/// What the parts derived from `positions` positions may hold, beside the coordinate space and the value itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(positions * 64 + space + own),
))]
pub(super) fn derived_bytes(positions: usize, space: usize, own: usize) -> usize {
    added(added(all_bytes(positions, 64), space), own)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(work + geometry + derived),
))]
pub(super) fn held_bytes(work: usize, geometry: usize, derived: usize) -> usize {
    added(added(work, geometry), derived)
}

/// What is held once `count` segments of `size` bytes are retained as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= held,
        held + count * size <= usize::MAX ==> out == held + count * size,
        held + count * size > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn grown(held: usize, count: usize, size: usize) -> usize {
    added(held, all_bytes(count, size))
}

/// Whether the middle of a cell that no edge meets settles where the cell lies. A line holds no cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prepared && area),
))]
pub(super) fn asks_middle(prepared: bool, area: bool) -> bool {
    prepared && area
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OtherSpace <==> !same_space,
        out is Points <==> (same_space && points),
        out is Unsupported <==> (same_space && !points && (!ground || raised)),
        out is Edges <==> (same_space && !points && ground && !raised),
))]
pub(super) fn distance_route(same_space: bool, points: bool, ground: bool, raised: bool) -> DistanceRoute {
    if !same_space {
        DistanceRoute::OtherSpace
    } else if points {
        DistanceRoute::Points
    } else if !ground || raised {
        DistanceRoute::Unsupported
    } else {
        DistanceRoute::Edges
    }
}

/// Whether a cell that a shape misses still meets its reach, where a bound of `Some` was searched and answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (everywhere || searched == Some(true)),
))]
pub(super) fn within_reach(everywhere: bool, searched: Option<bool>) -> bool {
    match searched {
        Some(found) => everywhere || found,
        None => everywhere,
    }
}
