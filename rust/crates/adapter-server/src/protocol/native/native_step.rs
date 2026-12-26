//! Pure decisions for native.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CommitTarget {
    From,
    To,
    Expires,
    Invalid,
    Column,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Debit {
    Refuse,
    Owe,
    Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn frame_control(tag: bool, lease: bool, epochs: bool, quorum: bool) -> bool { tag || lease || epochs || quorum }
pub(crate) open spec fn transaction_control(fences: bool, custody: bool) -> bool { fences || custody }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == 0),
))]
pub(crate) fn lease_absent(length: usize) -> bool {
    length == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frame_control(tag, lease, epochs, quorum),
))]
pub(crate) fn ordered_frame(tag: bool, lease: bool, epochs: bool, quorum: bool) -> bool {
    tag || lease || epochs || quorum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == transaction_control(fences, custody),
))]
pub(crate) fn ordered_transaction(fences: bool, custody: bool) -> bool {
    fences || custody
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (log_bytes == 0 && through == 0 && tuples == 0),
))]
pub(crate) fn awaiting_claim(log_bytes: usize, through: u64, tuples: usize) -> bool {
    log_bytes == 0 && through == 0 && tuples == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count != 0),
))]
pub(crate) fn has_bindings(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (units <= limit),
))]
pub(crate) fn unit_limit(units: usize, limit: usize) -> bool {
    units <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unique == supplied),
))]
pub(crate) fn distinct_entries(unique: usize, supplied: usize) -> bool {
    unique == supplied
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if from { CommitTarget::From }
        else if to { CommitTarget::To }
        else if expires { CommitTarget::Expires }
        else if reserved { CommitTarget::Invalid }
        else { CommitTarget::Column }),
))]
pub(crate) fn commit_target(from: bool, to: bool, expires: bool, reserved: bool) -> CommitTarget {
    if from { CommitTarget::From }
    else if to { CommitTarget::To }
    else if expires { CommitTarget::Expires }
    else if reserved { CommitTarget::Invalid }
    else { CommitTarget::Column }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if wire == refuse { Debit::Refuse }
        else if wire == owe { Debit::Owe }
        else { Debit::Invalid }),
))]
pub(crate) fn debit_policy(wire: i32, refuse: i32, owe: i32) -> Debit {
    if wire == refuse { Debit::Refuse }
    else if wire == owe { Debit::Owe }
    else { Debit::Invalid }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!prior_unknown),
))]
pub(crate) fn refusal_settled(prior_unknown: bool) -> bool {
    !prior_unknown
}
