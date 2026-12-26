//! Join multiplicities, aggregate admission, group removal and publication budgets.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn visit_peers_rule(pairs: bool, was_present: bool) -> bool {
    pairs || !was_present
}

pub open spec fn seed_matches_rule(counts: bool, was_present: bool) -> bool {
    counts && !was_present
}

pub open spec fn scale_fits_rule(scale: u8, fixed: u8, bound: u8) -> bool {
    scale <= fixed && fixed <= bound
}

pub open spec fn remove_group_rule(rows: i64, global: bool) -> bool {
    rows == 0 && !global
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> (i128::MIN <= prior as int + delta as int <= i128::MAX),
        out matches Some(n) ==> n as int == prior as int + delta as int,
))]
pub(crate) fn consolidate(prior: i128, delta: i64) -> Option<i128> {
    prior.checked_add(delta as i128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> visit_peers_rule(pairs, was_present),
))]
pub(crate) fn visit_peers(pairs: bool, was_present: bool) -> bool {
    pairs || !was_present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seed_matches_rule(counts, was_present),
))]
pub(crate) fn seed_matches(counts: bool, was_present: bool) -> bool {
    counts && !was_present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if held as int + header as int + payload as int <= u64::MAX {
        held as int + header as int + payload as int
    } else { u64::MAX as int },
))]
pub(crate) fn retained_entry(held: u64, header: u64, payload: u64) -> u64 {
    held.saturating_add(header).saturating_add(payload)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (limit > 0 && distinct != Some(0usize) && !invalid_scale),
))]
pub(crate) fn plan_admitted(limit: usize, distinct: Option<usize>, invalid_scale: bool) -> bool {
    limit > 0 && !matches!(distinct, Some(0)) && !invalid_scale
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> scale_fits_rule(scale, fixed, bound),
))]
pub(crate) fn scale_fits(scale: u8, fixed: u8, bound: u8) -> bool {
    scale <= fixed && fixed <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (added == 0 || held as int + added as int <= limit),
))]
pub(crate) fn distinct_fits(held: usize, added: usize, limit: usize) -> bool {
    added == 0 || (held <= limit && added <= limit - held)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let grown = if held as int + added as int <= usize::MAX { held as int + added as int } else { usize::MAX as int };
        out as int == if grown >= removed { grown - removed as int } else { 0int }
    }),
))]
pub(crate) fn distinct_after(held: usize, added: usize, removed: usize) -> usize {
    held.saturating_add(added).saturating_sub(removed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if used >= freed { used as int - freed as int } else { 0int },
))]
pub(crate) fn after_free(used: u64, freed: u64) -> u64 {
    used.saturating_sub(freed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> remove_group_rule(rows, global),
))]
pub(crate) fn remove_group(rows: i64, global: bool) -> bool {
    rows == 0 && !global
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> groups as int <= removals as int + limit as int,
))]
pub(crate) fn groups_fit(groups: usize, removals: usize, limit: usize) -> bool {
    groups.saturating_sub(removals) <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> used as int + slots as int <= limit,
))]
pub(crate) fn staging_fits(used: u64, slots: u64, limit: u64) -> bool {
    used <= limit && slots <= limit - used
}
