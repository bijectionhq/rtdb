//! Admission of a single held-copy step and its matching receipt.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn counted(put: u64, copies: u64) -> bool { put == copies }

pub open spec fn removable(stored: bool, puts_held: bool) -> bool { stored && !puts_held }

pub open spec fn removal(part: u64, named: u64, confined: bool) -> bool { part == named && confined }

pub open spec fn receipt(then_arm: bool, deadline: bool, erases: bool, adapter: bool) -> bool {
    !adapter && then_arm && deadline == erases
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if another { None } else { first },
))]
pub(crate) fn single_step<T>(first: Option<T>, another: bool) -> Option<T> {
    if another { None } else { first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if carries_unit && put < u64::MAX { Some((put + 1) as u64) } else { None },
))]
pub(crate) fn count_copy(put: u64, carries_unit: bool) -> Option<u64> {
    if carries_unit && put < u64::MAX { Some(put + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> counted(put, copies),
))]
pub(crate) fn copies_match(put: u64, copies: u64) -> bool {
    put == copies
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> removable(stored, puts_held),
))]
pub(crate) fn removal_write(stored: bool, puts_held: bool) -> bool {
    stored && !puts_held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tally || preparation),
))]
pub(crate) fn bookkeeping(tally: bool, preparation: bool) -> bool {
    tally || preparation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> removal(part, named, confined),
))]
pub(crate) fn removal_matches(part: u64, named: u64, confined: bool) -> bool {
    part == named && confined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (canonical && slot && fingerprint),
))]
pub(crate) fn same_order(canonical: bool, slot: bool, fingerprint: bool) -> bool {
    canonical && slot && fingerprint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> receipt(then_arm, deadline, erases, adapter),
))]
pub(crate) fn receipt_matches(then_arm: bool, deadline: bool, erases: bool, adapter: bool) -> bool {
    then_arm && deadline == erases && !adapter
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(edits || floors || settlement),
))]
pub(crate) fn clean_metadata(edits: bool, floors: bool, settlement: bool) -> bool {
    !edits && !floors && !settlement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (admitted <= committed),
))]
pub(crate) fn in_time(admitted: i64, committed: i64) -> bool {
    admitted <= committed
}
