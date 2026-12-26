//! Fence census admission and projections onto the operator wire format.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn paired(epoch: u64, decision: bool) -> bool {
    (epoch > 0) == decision
}

pub open spec fn reported_epoch(epoch: Option<u64>) -> u64 {
    match epoch { Some(number) => number, None => 0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires maximum > 0,
    ensures out <==> (1 <= bytes <= maximum),
))]
pub(crate) fn caller_label(bytes: usize, maximum: usize) -> bool {
    bytes > 0 && bytes <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes != 0),
))]
pub(crate) fn has_cursor(bytes: usize) -> bool {
    bytes > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> paired(epoch, decision),
))]
pub(crate) fn valid_drop(epoch: u64, decision: bool) -> bool {
    (epoch != 0) == decision
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (id != 0),
))]
pub(crate) fn named_rebuild(id: u128) -> bool {
    id != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database > 0),
))]
pub(crate) fn named_database(database: u128) -> bool {
    database != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match frozen { Some(totals) => totals, None => (0u64, 0i64) },
))]
pub(crate) fn census_totals(frozen: Option<(u64, i64)>) -> (u64, i64) {
    match frozen { Some(totals) => totals, None => (0, 0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reported_epoch(epoch),
))]
pub(crate) fn member_epoch(epoch: Option<u64>) -> u64 {
    match epoch { Some(value) => value, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (disposing || frozen),
))]
pub(crate) fn disposal_pending(disposing: bool, frozen: bool) -> bool {
    disposing || frozen
}
