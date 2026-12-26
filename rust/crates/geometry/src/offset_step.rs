//! Sampling bounds, stadium work estimates and subdivision decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn turn_for(needed: usize) -> usize {
    if needed < 8 { 8 } else { needed }
}

pub open spec fn initial(needed: usize) -> usize {
    if needed == 0 { 1 } else if needed > 65536 { 65536 } else { needed }
}

pub open spec fn refined(stations: usize) -> Option<usize> {
    if stations >= 65536 { None }
    else if stations * 4 >= 65536 { Some(65536) }
    else { Some((stations * 4) as usize) }
}

pub open spec fn subdivided(over_budget: bool, depth: u32) -> Option<u32> {
    if over_budget && depth < 30 { Some((depth + 1) as u32) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (finite && nonnegative),
))]
pub(crate) fn valid_distance(finite: bool, nonnegative: bool) -> bool {
    finite && nonnegative
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (zero || empty),
))]
pub(crate) fn unchanged(zero: bool, empty: bool) -> bool {
    zero || empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires needed <= 4096,
    ensures out == turn_for(needed), out >= 8, out <= 4096,
))]
pub(crate) fn turn_size(needed: usize) -> usize {
    if needed < 8 { 8 } else { needed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires turn <= 4096,
    ensures 2 * out >= turn, 2 * out <= turn + 1, out <= 2048,
))]
pub(crate) fn cap_steps(turn: usize) -> usize {
    (turn + 1) / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == initial(needed), 1 <= out <= 65536,
))]
pub(crate) fn station_count(needed: usize) -> usize {
    if needed == 0 { 1 } else if needed > 65536 { 65536 } else { needed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refined(stations),
))]
pub(crate) fn refine(stations: usize) -> Option<usize> {
    if stations >= 65536 { None }
    else if stations >= 16384 { Some(65536) }
    else { Some(stations * 4) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stations <= 65536, turn <= 4096,
    ensures out == 4 * stations + turn,
))]
pub(crate) fn edge_work(stations: usize, turn: usize) -> usize {
    stations * 4 + turn
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stations <= 65536, half <= 2048,
    ensures out == 48 * (stations + half),
))]
pub(crate) fn edge_bytes(stations: usize, half: usize) -> usize {
    (stations + half) * 48
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if index == 0 { Some(false) } else if index == last { Some(true) } else { None },
))]
pub(crate) fn station_end(index: usize, last: usize) -> Option<bool> {
    if index == 0 { Some(false) } else if index == last { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (points == 1),
))]
pub(crate) fn singleton(points: usize) -> bool {
    points == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!nearest && beyond),
))]
pub(crate) fn rounding_refused(nearest: bool, beyond: bool) -> bool {
    !nearest && beyond
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (source && target),
))]
pub(crate) fn ground_map(source: bool, target: bool) -> bool {
    source && target
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == subdivided(over_budget, depth),
))]
pub(crate) fn next_depth(over_budget: bool, depth: u32) -> Option<u32> {
    if over_budget && depth < 30 { Some(depth + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (index == 1),
))]
pub(crate) fn middle_sample(index: usize) -> bool {
    index == 1
}
