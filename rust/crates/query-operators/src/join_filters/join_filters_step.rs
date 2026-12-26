//! Pure join candidate, evidence and Bloom decisions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn eligible(canonical: bool, len: usize) -> bool {
    len == 0 || canonical
}

pub(crate) open spec fn limit_for(rows: Option<u64>, cap: u64) -> u64 {
    match rows {
        None => cap,
        Some(n) => if n <= 2 { 1 } else if n > cap { cap } else { (n - 1) as u64 },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == limit),
))]
pub(crate) fn candidate_full(len: usize, limit: usize) -> bool {
    len == limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (len == 0 || power_of_two),
))]
pub(crate) fn grow_entries(len: usize, power_of_two: bool) -> bool {
    len == 0 || power_of_two
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires len < limit, limit <= 1024,
    ensures out == if len == 0 { 1usize } else if len as int * 2 > limit as int { limit } else { (len * 2) as usize },
))]
pub(crate) fn candidate_capacity(len: usize, limit: usize) -> usize {
    let doubled = len * 2;
    if doubled == 0 { 1 } else if doubled > limit { limit } else { doubled }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (retained as int * 3 + 256 > usize::MAX as int),
        out matches Some(n) ==> n as int == retained as int * 3 + 256,
))]
pub(crate) fn entity_bytes(retained: usize) -> Option<usize> {
    let scaled = match retained.checked_mul(3) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(256)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (eligible(canonical, len)),
))]
pub(crate) fn entity_eligible(canonical: bool, len: usize) -> bool {
    canonical || len == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unresolved && entity),
))]
pub(crate) fn unresolved_empty(unresolved: bool, entity: bool) -> bool {
    unresolved && entity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if previous as int + count as int > u64::MAX as int { u64::MAX as int } else { previous as int + count as int },
))]
pub(crate) fn distinct_total(previous: u64, count: u64) -> u64 {
    previous.saturating_add(count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prior && complete),
))]
pub(crate) fn complete_evidence(prior: bool, complete: bool) -> bool {
    prior && complete
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (name_len as int * 8 + 4096 > usize::MAX as int),
        out matches Some(n) ==> n as int == name_len as int * 8 + 4096,
))]
pub(crate) fn description_bytes(name_len: usize) -> Option<usize> {
    let scaled = match name_len.checked_mul(8) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(4096)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pending as int + width as int <= usize::MAX as int,
    ensures out <==> (pending as int + width as int > capacity as int),
))]
pub(crate) fn flush_needed(pending: usize, width: usize, capacity: usize) -> bool {
    pending + width > capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retain_limit && exceeded),
))]
pub(crate) fn keep_lower_bound(retain_limit: bool, exceeded: bool) -> bool {
    retain_limit && exceeded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decimal && !extension),
))]
pub(crate) fn plain_decimal(decimal: bool, extension: bool) -> bool {
    decimal && !extension
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cap > 0,
    ensures out == limit_for(rows, cap),
))]
pub(crate) fn candidate_limit(rows: Option<u64>, cap: u64) -> u64 {
    match rows {
        None => cap,
        Some(n) => if n <= 2 { 1 } else if n - 1 > cap { cap } else { n - 1 },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> (count as int * 512 + 256 > usize::MAX as int),
        out matches Some(n) ==> n as int == count as int * 512 + 256,
))]
pub(crate) fn map_bytes(count: usize) -> Option<usize> {
    let scaled = match count.checked_mul(512) {
        Some(n) => n,
        None => return None,
    };
    scaled.checked_add(256)
}
