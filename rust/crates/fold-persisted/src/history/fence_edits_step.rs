//! Fence enrollment, accumulated changes and ledger stamp encoding.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn mark(stamp: Option<bool>) -> bool { stamp == Some(true) }

pub open spec fn permitted(ledger: bool, stamp: bool) -> bool { !ledger || stamp }

pub open spec fn joined(before: bool, edit: bool) -> bool { before || edit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn has_edits(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ledger && !same_database),
))]
pub(crate) fn misplaced(ledger: bool, same_database: bool) -> bool {
    ledger && !same_database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(before, edit),
))]
pub(crate) fn changed(before: bool, edit: bool) -> bool {
    before || edit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(recorded, enrolled == Some(true)),
))]
pub(crate) fn issuer_changed(recorded: bool, enrolled: Option<bool>) -> bool {
    match enrolled {
        Some(changed) => recorded || changed,
        None => recorded,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (prior == Some(true)),
))]
pub(crate) fn sealed(prior: Option<bool>) -> bool {
    match prior {
        Some(whole) => whole,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(mark(stamp)),
))]
pub(crate) fn ledger_field(stamp: Option<bool>) -> Option<bool> {
    match stamp {
        Some(ledger) => Some(ledger),
        None => Some(false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == permitted(ledger, stamp),
))]
pub(crate) fn valid_flag(ledger: bool, stamp: bool) -> bool {
    !ledger || stamp
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(count as u64),
))]
pub(crate) fn sealed_count(count: usize) -> Option<u64> {
    Some(count as u64)
}
