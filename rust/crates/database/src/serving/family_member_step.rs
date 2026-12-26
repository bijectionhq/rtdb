//! Admission and ledger cuts for a descendant binding probe.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn capped(mark: u64, ceiling: u64) -> u64 {
    if mark <= ceiling { mark } else { ceiling }
}

pub open spec fn at_member(own: bool, mark: u64, ceiling: u64) -> u64 {
    if own { capped(mark, ceiling) } else { mark }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> database == member,
))]
pub(crate) fn same_member(database: u128, member: u128) -> bool {
    database == member
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_history && count > 0),
))]
pub(crate) fn probe_ready(same_history: bool, count: usize) -> bool {
    same_history && count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> descendant == Some(member),
))]
pub(crate) fn targets_member(descendant: Option<u128>, member: u128) -> bool {
    match descendant { Some(id) => same_member(id, member), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (descendant == Some(member) && writable),
))]
pub(crate) fn binding_allowed(descendant: Option<u128>, member: u128, writable: bool) -> bool {
    targets_member(descendant, member) && writable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> place_label != Some(false),
))]
pub(crate) fn table_allowed(place_label: Option<bool>) -> bool {
    match place_label { None => true, Some(place) => place }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(mark, ceiling),
))]
pub(crate) fn local_mark(mark: u64, ceiling: u64) -> u64 {
    if mark < ceiling { mark } else { ceiling }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at_member(own, mark, ceiling),
))]
pub(crate) fn issuer_version(own: bool, mark: u64, ceiling: u64) -> u64 {
    if own { local_mark(mark, ceiling) } else { mark }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match mark {
        None => None,
        Some(version) => Some(at_member(own, version, ceiling)),
    },
))]
pub(crate) fn applied_version(own: bool, mark: Option<u64>, ceiling: u64) -> Option<u64> {
    match mark {
        None => None,
        Some(version) => Some(issuer_version(own, version, ceiling)),
    }
}
