//! Bounded round-robin keeper release and settlement accounting.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn quota(rows: int, limit: int) -> int {
    if limit < rows { limit } else { rows }
}

pub(crate) open spec fn resume(first: int, taken: int, settled: int) -> int {
    if settled < first + taken { first + taken - settled } else { 0 }
}

pub(crate) open spec fn remaining(rows: int, settled: int) -> int {
    if rows > settled { rows - settled } else { 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rows > 0,
    ensures out == start % rows, out < rows,
))]
pub(super) fn first_row(start: usize, rows: usize) -> usize {
    start % rows
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == quota(rows as int, limit as int), out <= rows, out <= limit,
))]
pub(super) fn take_rows(rows: usize, limit: usize) -> usize {
    if rows < limit { rows } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => rows == 0,
        Some((first, taken)) => rows > 0 && first == start % rows && taken == quota(rows as int, limit as int),
    },
))]
pub(super) fn window(start: usize, rows: usize, limit: usize) -> Option<(usize, usize)> {
    if rows == 0 { return None; }
    Some((first_row(start, rows), take_rows(rows, limit)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if outcome == Some(true) { 1usize } else { 0usize },
))]
pub(super) fn credit(outcome: Option<bool>) -> usize {
    match outcome {
        Some(true) => 1,
        Some(false) | None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total + one <= usize::MAX,
    ensures out == total + one,
))]
pub(super) fn accumulate(total: usize, one: usize) -> usize {
    total + one
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first + taken <= usize::MAX,
    ensures out == resume(first as int, taken as int, settled as int),
))]
pub(super) fn next_start(first: usize, taken: usize, settled: usize) -> usize {
    let past = first + taken;
    if settled < past { past - settled } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => rows <= settled,
        Some(n) => n > 0 && n == remaining(rows as int, settled as int),
    },
))]
pub(super) fn outstanding(rows: usize, settled: usize) -> Option<usize> {
    if rows > settled { Some(rows - settled) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> live == Some(false),
))]
pub(super) fn inspect_ledger(live: Option<bool>) -> bool {
    matches!(live, Some(false))
}
