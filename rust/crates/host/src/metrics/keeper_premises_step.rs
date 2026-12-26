//! Keeper premise counter order and paired wall-clock observations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordered<T>(one: T, two: T) -> Seq<T> {
    seq![one, two]
}

pub open spec fn component<T>(behind: bool, pair: (T, T)) -> T {
    if !behind { pair.1 } else { pair.0 }
}

pub open spec fn reading<T>(behind: bool, names: (T, T), gap: (i64, i64)) -> (T, i64) {
    (component(behind, names), component(behind, gap))
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == seq![value],
))]
pub(crate) fn single<T>(value: T) -> Vec<T> {
    let mut row = Vec::with_capacity(1);
    row.push(value);
    row
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ordered(first, second),
))]
pub(crate) fn pair<T>(first: T, second: T) -> Vec<T> {
    let mut rows = Vec::with_capacity(2);
    rows.push(first);
    rows.push(second);
    rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ordered(beyond, behind),
))]
pub(crate) fn incident_totals(beyond: u64, behind: u64) -> Vec<u64> {
    pair(beyond, behind)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 2 * 512,
))]
pub(crate) fn gauge_budget() -> usize {
    1_024
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1_000_000,
))]
pub(crate) fn micros_per_second() -> u32 {
    1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == component(behind, pair),
))]
pub(crate) fn direction<T>(behind: bool, pair: (T, T)) -> T {
    if behind { pair.0 } else { pair.1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reading(behind, names, gap),
))]
pub(crate) fn gauge<T>(behind: bool, names: (T, T), gap: (i64, i64)) -> (T, i64) {
    (direction(behind, names), direction(behind, gap))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match sample {
        None => None,
        Some(gap) => Some((reading(true, names, gap), reading(false, names, gap))),
    },
))]
pub(crate) fn wall_gauges<T: Copy>(names: (T, T), sample: Option<(i64, i64)>) -> Option<((T, i64), (T, i64))> {
    match sample {
        None => None,
        Some(gap) => Some((gauge(true, names, gap), gauge(false, names, gap))),
    }
}
