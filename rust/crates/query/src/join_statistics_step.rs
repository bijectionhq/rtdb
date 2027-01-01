//! Partition evidence, checked row totals and bounded join estimates.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn evidence(known: bool, flushed: Option<i64>, live: i64) -> bool {
    known || flushed is Some || live != 0
}

pub open spec fn positive(n: u64) -> u64 { if n == 0 { 1 } else { n } }

pub open spec fn bounded(n: u64, rows: u64) -> u64 {
    if positive(n) > positive(rows) { positive(rows) } else { positive(n) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (counts > 0 || distinct > 0),
))]
pub(super) fn recorded(counts: usize, distinct: usize) -> bool {
    counts != 0 || distinct != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (flushed is Some && flushed != Some(0)),
))]
pub(super) fn needs_sketch(flushed: Option<i64>) -> bool {
    match flushed {
        Some(rows) => rows != 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> evidence(known, flushed, live),
))]
pub(super) fn has_table(known: bool, flushed: Option<i64>, live: i64) -> bool {
    known || flushed.is_some() || live != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match flushed { Some(rows) => rows, None => 0 },
))]
pub(super) fn flushed_rows(flushed: Option<i64>) -> i64 {
    match flushed {
        Some(rows) => rows,
        None => 0,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rows >= 0 { Some(rows as u64) } else { None },
))]
pub(super) fn row_count(rows: i64) -> Option<u64> {
    if rows < 0 { None } else { Some(rows as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(total) ==> total == rows + flushed + live,
        out is None ==> rows + flushed + live > u64::MAX,
))]
pub(super) fn add_partition(rows: u64, flushed: u64, live: u64) -> Option<u64> {
    match rows.checked_add(flushed) {
        Some(total) => total.checked_add(live),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == positive(rows),
))]
pub(super) fn at_least_one(rows: u64) -> u64 {
    if rows == 0 { 1 } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(estimate, rows),
))]
pub(super) fn distinct_count(estimate: u64, rows: u64) -> u64 {
    let limit = at_least_one(rows);
    let value = at_least_one(estimate);
    if value > limit { limit } else { value }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (current || archived),
))]
pub(super) fn page_source(current: bool, archived: bool) -> bool {
    current || archived
}
