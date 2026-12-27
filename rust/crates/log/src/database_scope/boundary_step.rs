//! Admission of node bindings, segment evidence and retirement pages.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_quiet && valid_bounds))]
pub(super) fn node_clock(same_quiet: bool, valid_bounds: bool) -> bool {
    same_quiet && valid_bounds
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_cell && same_domain))]
pub(super) fn node_scope(same_cell: bool, same_domain: bool) -> bool {
    same_cell && same_domain
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !same_cluster || !same_owner))]
pub(super) fn foreign_route(same_cluster: bool, same_owner: bool) -> bool {
    !same_cluster || !same_owner
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> from == base && records != 0))]
pub(super) fn first_page(from: u64, base: u64, records: usize) -> bool {
    from == base && records != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> distinct > budget))]
pub(super) fn more_segments(distinct: usize, budget: usize) -> bool {
    distinct > budget
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cutoff matches Some(last) && segment > last)))]
pub(super) fn past_cut(segment: u128, cutoff: Option<u128>) -> bool {
    match cutoff { Some(last) => segment > last, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scoped && base == through))]
pub(super) fn restore_only(base: u64, through: u64, scoped: bool) -> bool {
    scoped && base == through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> commit < at))]
pub(super) fn uncommitted_at(commit: u64, at: u64) -> bool {
    commit < at
}
