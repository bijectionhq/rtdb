//! Canonical fence checkpoint counts, enrollment flags and positive versions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn flags(named: bool, claimed: bool) -> (Option<bool>, Option<bool>) {
    let enrolled = Some(named);
    (enrolled, Some(claimed))
}

pub open spec fn agrees(enrolled: bool, named: bool) -> bool {
    enrolled == named
}

pub open spec fn positive(at: Option<u64>) -> Option<u64> {
    match at { Some(n) => if n > 0 { Some(n) } else { None }, None => None }
}

pub open spec fn acceptable(empty: bool, canonical: bool) -> bool {
    !empty && canonical
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(length as u64),
))]
pub(crate) fn list_count(length: usize) -> Option<u64> {
    Some(length as u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Some(entries as u64), Some(seals as u64), Some(confirmations as u64)),
))]
pub(crate) fn ledger_counts(entries: usize, seals: usize, confirmations: usize) -> (Option<u64>, Option<u64>, Option<u64>) {
    (list_count(entries), list_count(seals), list_count(confirmations))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == flags(named, claimed),
))]
pub(crate) fn enrollment_flags(named: bool, claimed: bool) -> (Option<bool>, Option<bool>) {
    (Some(named), Some(claimed))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees(enrolled, named),
))]
pub(crate) fn enrollment_matches(enrolled: bool, named: bool) -> bool {
    named == enrolled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == positive(at),
))]
pub(crate) fn change_version(at: Option<u64>) -> Option<u64> {
    match at {
        Some(0) => None,
        Some(n) => Some(n),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == positive(Some(at)),
))]
pub(crate) fn floor_value(at: u64) -> Option<u64> {
    if at == 0 { None } else { Some(at) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !empty,
))]
pub(crate) fn write_image(empty: bool) -> bool {
    !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == acceptable(empty, canonical),
))]
pub(crate) fn read_image(empty: bool, canonical: bool) -> bool {
    canonical && !empty
}
