//! Catalog lifetime, cold replacement and derived-file decisions.
//! Mounted by `verification/verus/w13_c03_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn cap(local: bool, admitted: u64, through: u64) -> u64 {
    if local { admitted } else { through }
}

pub open spec fn eligible(historical: bool, level: u32, settled: u64, erased: u64) -> bool {
    historical && level > 0 && settled == erased
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == cap(local, admitted, through),
))]
pub(crate) fn input_cap(local: bool, admitted: u64, through: u64) -> u64 {
    if !local { through } else { admitted }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (live == 0 && lives == 0),
))]
pub(crate) fn empty_leaf(live: usize, lives: usize) -> bool {
    live == 0 && lives == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if count as int > u32::MAX as int { u32::MAX as int } else { count as int },
))]
pub(crate) fn level_zero_count(count: usize) -> u32 {
    if count > u32::MAX as usize { u32::MAX } else { count as u32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == eligible(historical, level, settled, erased),
))]
pub(crate) fn cold_eligible(historical: bool, level: u32, settled: u64, erased: u64) -> bool {
    historical && level != 0 && settled == erased
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (descriptor && catalog && producer && admission),
))]
pub(crate) fn source_matches(descriptor: bool, catalog: bool, producer: bool, admission: bool) -> bool {
    descriptor && catalog && producer && admission
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (assigned && equal),
))]
pub(crate) fn same_slot(assigned: bool, equal: bool) -> bool {
    assigned && equal
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!name_held && !slot_held),
))]
pub(crate) fn append_artefact(name_held: bool, slot_held: bool) -> bool {
    !name_held && !slot_held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (remaining != 0),
))]
pub(crate) fn retain_runs(remaining: usize) -> bool {
    remaining != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (match marker_retired { Some(retired) => !retired, None => true }),
))]
pub(crate) fn retain_failure(marker_retired: Option<bool>) -> bool {
    match marker_retired { Some(retired) => !retired, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (length > 0),
))]
pub(crate) fn has_owner_view(length: usize) -> bool {
    length > 0
}
