//! Identity, loss evidence and reporting decisions for a durable masking incident.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn visible(undecided: bool, silent: Option<u64>) -> Option<u64> { if undecided { silent } else { None } }

pub open spec fn suppressed(undecided: bool, repeated: bool) -> bool { undecided && repeated }

pub open spec fn same_position(a: Option<u64>, b: Option<u64>) -> bool { a == b }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found == requested,
))]
pub(crate) fn belongs_to(found: u128, requested: u128) -> bool {
    found == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> epoch == recorded,
))]
pub(crate) fn same_writer(epoch: u64, recorded: u64) -> bool {
    epoch == recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_position(a, b),
))]
pub(crate) fn same_erase(a: Option<u64>, b: Option<u64>) -> bool {
    match (a, b) {
        (Some(left), Some(right)) => left == right,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (told == prior && owed == old_owed),
))]
pub(crate) fn same_log(told: u64, prior: u64, owed: Option<u64>, old_owed: Option<u64>) -> bool {
    told == prior && same_erase(owed, old_owed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (newest == old_newest && retired == old_retired),
))]
pub(crate) fn same_ledger(newest: Option<u64>, old_newest: Option<u64>, retired: Option<u64>, old_retired: Option<u64>) -> bool {
    same_erase(newest, old_newest) && same_erase(retired, old_retired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writer && log && ledger && silence && unresolved),
))]
pub(crate) fn repeat_loss(writer: bool, log: bool, ledger: bool, silence: bool, unresolved: bool) -> bool {
    writer && log && ledger && silence && unresolved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visible(undecided, silent),
))]
pub(crate) fn unsettled(undecided: bool, silent: Option<u64>) -> Option<u64> {
    if undecided { silent } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !suppressed(undecided, repeated),
))]
pub(crate) fn report(undecided: bool, repeated: bool) -> bool {
    !undecided || !repeated
}
