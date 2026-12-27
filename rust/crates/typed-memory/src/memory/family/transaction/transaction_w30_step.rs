//! What a family turn owes its publisher, and which request an admitted attempt may order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, Ord, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FamilyChange {
    /// Clock, recording, retention or installation metadata.
    Stationary,
    /// Ordering or control, possibly resolving several members.
    Decision,
    /// Family topology and lifecycle.
    Directory,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn width(change: FamilyChange) -> int {
    match change {
        FamilyChange::Stationary => 0,
        FamilyChange::Decision => 1,
        FamilyChange::Directory => 2,
    }
}

pub open spec fn wider(held: Option<FamilyChange>, next: FamilyChange) -> FamilyChange {
    match held {
        Some(prior) => if width(prior) > width(next) { prior } else { next },
        None => next,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == width(change),
))]
pub(super) fn rank(change: FamilyChange) -> u8 {
    match change {
        FamilyChange::Stationary => 0,
        FamilyChange::Decision => 1,
        FamilyChange::Directory => 2,
    }
}

/// A turn owes the widest change of its edits. No later edit narrows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == wider(held, next),
    width(out) >= width(next),
    held matches Some(prior) ==> width(out) >= width(prior),
))]
pub(super) fn owed_change(held: Option<FamilyChange>, next: FamilyChange) -> FamilyChange {
    match held {
        Some(prior) => if rank(prior) > rank(next) { prior } else { next },
        None => next,
    }
}

/// A request is ordered only under the retry identity that was admitted, and only in the log of the database that was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_key && same_log),
))]
pub(super) fn binds_attempt(same_key: bool, same_log: bool) -> bool {
    same_key && same_log
}

/// Only a fresh attempt with a lowered request takes a new decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (fresh && lowered),
))]
pub(super) fn will_decide(fresh: bool, lowered: bool) -> bool {
    fresh && lowered
}
