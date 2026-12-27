//! Ranked seed admission, bounded pages, partner coverage and retained byte accounting.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn committed_start_rule(staged: bool, resumed: bool) -> bool {
    !staged && !resumed
}

pub open spec fn exact_probe_rule(exact: bool, width: usize, dimensions: usize) -> bool {
    exact && width == dimensions
}

pub open spec fn same_scope_rule(places: bool, families: bool, valid: bool) -> bool {
    places && families && valid
}

pub open spec fn partner_order_rule(descending: bool, pairs: usize, limit: usize) -> bool {
    !descending && pairs <= limit
}

pub open spec fn left_covered_rule(complete: bool, truncated: bool) -> bool {
    complete && !truncated
}

pub open spec fn partner_covered_rule(partner_complete: bool, complete: bool, truncated: bool) -> bool {
    partner_complete && complete && !truncated
}

pub open spec fn key_count_valid_rule(keys: usize, bound: usize) -> bool {
    keys > 0 && keys <= bound
}

pub open spec fn describe_ready_rule(index: usize, legs: usize, preceding_done: bool) -> bool {
    index < legs && preceding_done
}

pub open spec fn predicate_allowed_rule(all_times: bool, membership: bool, retention_hold: bool) -> bool {
    all_times && !membership && !retention_hold
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> committed_start_rule(staged, resumed),
))]
pub(crate) fn committed_start(staged: bool, resumed: bool) -> bool {
    !staged && !resumed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exact_probe_rule(exact, width, dimensions),
))]
pub(crate) fn exact_probe(exact: bool, width: usize, dimensions: usize) -> bool {
    exact && width == dimensions
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_scope_rule(places, families, valid),
))]
pub(crate) fn same_scope(places: bool, families: bool, valid: bool) -> bool {
    places && families && valid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> partner_order_rule(descending, pairs, limit),
))]
pub(crate) fn partner_order(descending: bool, pairs: usize, limit: usize) -> bool {
    !descending && pairs <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if retained < limit { limit as int - retained as int } else { 0int },
))]
pub(crate) fn remaining(limit: u64, retained: u64) -> u64 {
    limit.saturating_sub(retained)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= requested, out <= available, out == requested || out == available,
))]
pub(crate) fn page_cap(requested: u64, available: u64) -> u64 {
    if requested < available { requested } else { available }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, (rows > 0 ==> out == rows), (rows == 0 ==> out == 1),
))]
pub(crate) fn partner_target(rows: usize) -> usize {
    if rows == 0 { 1 } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> left_covered_rule(complete, truncated),
))]
pub(crate) fn left_covered(complete: bool, truncated: bool) -> bool {
    complete && !truncated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> partner_covered_rule(partner_complete, complete, truncated),
))]
pub(crate) fn partner_covered(partner_complete: bool, complete: bool, truncated: bool) -> bool {
    partner_complete && complete && !truncated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> key_count_valid_rule(keys, bound),
))]
pub(crate) fn key_count_valid(keys: usize, bound: usize) -> bool {
    keys > 0 && keys <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> describe_ready_rule(index, legs, preceding_done),
))]
pub(crate) fn describe_ready(index: usize, legs: usize, preceding_done: bool) -> bool {
    index < legs && preceding_done
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> predicate_allowed_rule(all_times, membership, retention_hold),
))]
pub(crate) fn predicate_allowed(all_times: bool, membership: bool, retention_hold: bool) -> bool {
    all_times && !membership && !retention_hold
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= read, out <= cap, out == read || out == cap,
))]
pub(crate) fn page_rows(read: usize, cap: usize) -> usize {
    if read < cap { read } else { cap }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if place as int + id as int <= usize::MAX { place as int + id as int } else { usize::MAX as int },
))]
pub(crate) fn ranked_key_bytes(place: usize, id: usize) -> u64 {
    place.saturating_add(id) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if key as int + payload as int <= u64::MAX { key as int + payload as int } else { u64::MAX as int },
))]
pub(crate) fn entry_bytes(key: u64, payload: u64) -> u64 {
    key.saturating_add(payload)
}
