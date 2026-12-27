//! Canonical half-open bounds at the edge of a place and at the top of cell space.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

const WIDTH: u64 = 0x1_0000_0000;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn bound(place: u32, coordinate: u64) -> int {
    place * 0x1_0000_0000 + coordinate
}

pub(crate) open spec fn wide(end: Option<u64>) -> int {
    match end {
        Some(cell) => cell as int,
        None => 0x1_0000_0000_0000_0000,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(place, 0),
))]
pub(crate) fn first(place: u32) -> u64 {
    u64::from(place) * WIDTH
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> coordinate == 0x1_0000_0000,
))]
pub(crate) fn on_boundary(coordinate: u64) -> bool {
    coordinate == WIDTH
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> place == 0xffff_ffff,
))]
pub(crate) fn is_last(place: u32) -> bool {
    place == u32::MAX
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires place < 0xffff_ffff,
    ensures out == place + 1,
))]
pub(crate) fn successor(place: u32) -> u32 {
    place + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires place < 0xffff_ffff,
    ensures out == bound(place, 0x1_0000_0000),
))]
pub(crate) fn next_start(place: u32) -> u64 {
    first(successor(place))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures wide(out) == bound(place, 0x1_0000_0000),
))]
pub(crate) fn limit(place: u32) -> Option<u64> {
    if is_last(place) { None } else { Some(next_start(place)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires coordinate < 0x1_0000_0000,
    ensures out == bound(place, coordinate),
))]
pub(crate) fn inside(place: u32, coordinate: u64) -> u64 {
    first(place) + coordinate
}

/// The exclusive end may reach the next place, but cannot go past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> coordinate <= 0x1_0000_0000))]
pub(crate) fn valid_coordinate(coordinate: u64) -> bool {
    coordinate <= WIDTH
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires coordinate <= 0x1_0000_0000,
    ensures wide(out) == bound(place, coordinate),
))]
pub(crate) fn canonical(place: u32, coordinate: u64) -> Option<u64> {
    if on_boundary(coordinate) { limit(place) } else { Some(inside(place, coordinate)) }
}
