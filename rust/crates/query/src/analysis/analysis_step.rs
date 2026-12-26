//! Pure analysis counter and reservation decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn capped_count(total: int) -> u64 {
    if total > u64::MAX as int { u64::MAX } else { total as u64 }
}

pub(crate) open spec fn tracks(admitted: u64) -> bool {
    admitted > 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if sample > old_peak { sample } else { old_peak },
))]
pub(crate) fn peak_bytes(old_peak: usize, sample: usize) -> usize {
    if sample > old_peak { sample } else { old_peak }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped_count(prior as int + delta as int),
))]
pub(crate) fn counter_sum(prior: u64, delta: u64) -> u64 {
    prior.saturating_add(delta)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if prior >= sample { prior } else { sample },
))]
pub(crate) fn counter_peak(prior: u64, sample: u64) -> u64 {
    if prior >= sample { prior } else { sample }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prior || sample),
))]
pub(crate) fn flag_seen(prior: bool, sample: bool) -> bool {
    prior || sample
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tracks(admitted)),
))]
pub(crate) fn track_headers(admitted: u64) -> bool {
    admitted != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if value > i64::MAX as u64 { i64::MAX as int } else { value as int },
))]
pub(crate) fn display_integer(value: u64) -> i64 {
    if value > i64::MAX as u64 { i64::MAX } else { value as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if value > i64::MAX as u128 { i64::MAX as int } else { value as int },
))]
pub(crate) fn display_micros(value: u128) -> i64 {
    if value > i64::MAX as u128 { i64::MAX } else { value as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (8192 + database as int + source as int > usize::MAX as int),
        out matches Some(n) ==> n as int == 8192 + database as int + source as int,
))]
pub(crate) fn scan_output_bytes(database: usize, source: usize) -> Option<usize> {
    let base = match 8192usize.checked_add(database) {
        Some(n) => n,
        None => return None,
    };
    base.checked_add(source)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (own as int + depth as int * 4 + pushdowns as int > usize::MAX as int),
        out matches Some(n) ==> n as int == own as int + depth as int * 4 + pushdowns as int,
))]
pub(crate) fn node_output_bytes(own: usize, depth: usize, pushdowns: usize) -> Option<usize> {
    let indent = match depth.checked_mul(4) {
        Some(n) => n,
        None => return None,
    };
    let row = match own.checked_add(indent) {
        Some(n) => n,
        None => return None,
    };
    row.checked_add(pushdowns)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (4096 + database as int + schema as int + table as int > usize::MAX as int),
        out matches Some(n) ==> n as int == 4096 + database as int + schema as int + table as int,
))]
pub(crate) fn scan_node_bytes(database: usize, schema: usize, table: usize) -> Option<usize> {
    let base = match 4096usize.checked_add(database) {
        Some(n) => n,
        None => return None,
    };
    let named = match base.checked_add(schema) {
        Some(n) => n,
        None => return None,
    };
    named.checked_add(table)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (parent as int + child as int > usize::MAX as int),
        out matches Some(n) ==> n as int == parent as int + child as int,
))]
pub(crate) fn subtree_bytes(parent: usize, child: usize) -> Option<usize> {
    parent.checked_add(child)
}
