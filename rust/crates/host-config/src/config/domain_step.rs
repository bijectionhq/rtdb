//! Cold-tier, retirement, spill and ledger admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ledger_default(memory: u64, cap: u64) -> u64 {
    if cap <= memory / 4 { cap } else { (memory / 4) as u64 }
}

pub open spec fn ledger_fits(memory: u64, bytes: u64) -> bool {
    memory / 2 >= bytes
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0),
))]
pub(crate) fn row_count(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bps <= 10_000),
))]
pub(crate) fn patch_ratio(bps: u16) -> bool {
    bps <= 10_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == days * 86_400,
))]
pub(crate) fn warm_seconds(days: u32) -> u64 {
    (days as u64) * 86_400
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if enabled { Some(policy) } else { None },
))]
pub(crate) fn active_policy<T>(enabled: bool, policy: T) -> Option<T> {
    if enabled { Some(policy) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!witness_zero && !lease_zero),
))]
pub(crate) fn retirement_windows(witness_zero: bool, lease_zero: bool) -> bool {
    !witness_zero && !lease_zero
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0),
))]
pub(crate) fn cache_bytes(bytes: u64) -> bool {
    bytes > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (path == (bytes > 0)),
))]
pub(crate) fn spill_bound(path: bool, bytes: u64) -> bool {
    path == (bytes != 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ledger_default(memory, cap),
))]
pub(crate) fn default_ledger(memory: u64, cap: u64) -> u64 {
    let quarter = memory / 4;
    if cap < quarter { cap } else { quarter }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ledger_fits(memory, bytes),
))]
pub(crate) fn stated_ledger(memory: u64, bytes: u64) -> bool {
    bytes <= memory / 2
}

pub(crate) enum ColdFault { Indexed, Archive, Ratio }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(ColdFault::Indexed) <==> indexed == 0,
        out == Some(ColdFault::Archive) <==> indexed > 0 && archive == 0,
        out == Some(ColdFault::Ratio) <==> indexed > 0 && archive > 0 && bps > 10000,
        out is None <==> indexed > 0 && archive > 0 && bps <= 10000,
))]
pub(crate) fn cold_fault(indexed: usize, archive: usize, bps: u16) -> Option<ColdFault> {
    if !row_count(indexed) { Some(ColdFault::Indexed) }
    else if !row_count(archive) { Some(ColdFault::Archive) }
    else if !patch_ratio(bps) { Some(ColdFault::Ratio) }
    else { None }
}
