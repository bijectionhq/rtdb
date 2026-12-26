//! Admission of a family image, its live roster and direct birth leases.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn covers(floor: u64, head: u64, cut: u64) -> bool { floor <= cut && cut <= head }

pub open spec fn linked(cut: u64, birth: u64, inherited: bool) -> bool { birth == cut && inherited }

pub open spec fn body_size(total: usize, tags: usize) -> Option<usize> {
    if tags <= total { Some((total - tags) as usize) } else { None }
}

pub open spec fn birth(parent: Option<u64>) -> u64 {
    match parent { Some(cap) => cap, None => 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (active && live_parent),
))]
pub(crate) fn needs_lease(active: bool, live_parent: bool) -> bool {
    active && live_parent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> covers(floor, head, cut),
))]
pub(crate) fn cut_retained(floor: u64, head: u64, cut: u64) -> bool {
    floor <= cut && cut <= head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> linked(cut, born, inherited),
))]
pub(crate) fn birth_matches(cut: u64, born: u64, inherited: bool) -> bool {
    cut == born && inherited
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0 && same_ids),
))]
pub(crate) fn full_roster(count: usize, same_ids: bool) -> bool {
    count != 0 && same_ids
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (shared_ledger && shared_key),
))]
pub(crate) fn same_lineage(shared_ledger: bool, shared_key: bool) -> bool {
    shared_ledger && shared_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == body_size(total, tags),
))]
pub(crate) fn body_length(total: usize, tags: usize) -> Option<usize> {
    if tags <= total { Some(total - tags) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version == expected),
))]
pub(crate) fn format_matches(version: u16, expected: u16) -> bool {
    version == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_parent != root),
))]
pub(crate) fn parent_shape(has_parent: bool, root: bool) -> bool {
    has_parent != root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == birth(parent),
))]
pub(crate) fn birth_position(parent: Option<u64>) -> u64 {
    match parent { None => 0, Some(cut) => cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded == Some(head) && (oldest matches Some(pos) && pos >= floor)),
))]
pub(crate) fn head_matches(recorded: Option<u64>, head: u64, oldest: Option<u64>, floor: u64) -> bool {
    match (recorded, oldest) {
        (Some(current), Some(first)) => current == head && first >= floor,
        (None, _) | (Some(_), None) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(missing_live || missing_retired),
))]
pub(crate) fn roster_complete(missing_live: bool, missing_retired: bool) -> bool {
    !missing_live && !missing_retired
}
