//! Frontier and root decisions for waking the writer and certifying collection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One root of the inventory, relative to the selected root that already passed review.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_review
pub(crate) enum RetainedCopy {
    Selected,
    Empty,
    Birth,
    Unconfirmed,
    Pruned { archive_below: bool },
}

/// Reads stop as soon as the writer has work. Only a clear sweep ends the review.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_review
pub(crate) enum JournalCheck {
    Retirements { tiled: bool, settled: bool },
    Leases { pending: usize },
    Sweep { cursor: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bound(raised: u64, active: u64) -> u64 {
    if raised <= active { raised } else { active }
}

pub open spec fn owes(required: u64, collected: u64) -> bool { collected < required }

pub open spec fn complete(missing: usize, damaged: usize) -> bool { missing == 0 && damaged == 0 }

// lean-link: erase_review = RTDB.Erase.Review.PruneJournal
pub(crate) open spec fn prune_journal_spec(check: JournalCheck) -> bool {
    match check {
        JournalCheck::Retirements { tiled, settled } => !(tiled && settled),
        JournalCheck::Leases { pending } => pending > 0,
        JournalCheck::Sweep { cursor } => cursor,
    }
}

// lean-link: erase_review = RTDB.Erase.Review.CanReviewHistory
pub(crate) open spec fn can_review_history_spec(pending: usize, fork_edge: bool) -> bool {
    pending == 0 && !fork_edge
}

// lean-link: erase_review = RTDB.Erase.Review.HistoryBlocked
pub(crate) open spec fn retained_blocks_spec(copy: RetainedCopy) -> bool {
    match copy {
        RetainedCopy::Selected => false,
        RetainedCopy::Empty => false,
        RetainedCopy::Birth => true,
        RetainedCopy::Unconfirmed => true,
        RetainedCopy::Pruned { archive_below } => archive_below,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == prune_journal_spec(check),
))]
pub(crate) fn prune_journal(check: JournalCheck) -> bool {
    match check {
        JournalCheck::Retirements { tiled, settled } => !tiled || !settled,
        JournalCheck::Leases { pending } => pending != 0,
        JournalCheck::Sweep { cursor: held } => held,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_review_history_spec(pending, fork_edge),
))]
pub(crate) fn can_review_history(pending: usize, fork_edge: bool) -> bool {
    !fork_edge && pending == 0
}

/// A separate birth catalog always holds history below a floor of the member's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained_blocks_spec(copy),
))]
pub(crate) fn retained_blocks(copy: RetainedCopy) -> bool {
    match copy {
        RetainedCopy::Selected | RetainedCopy::Empty => false,
        RetainedCopy::Unconfirmed | RetainedCopy::Birth => true,
        RetainedCopy::Pruned { archive_below: held } => held,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (active == collected),
))]
pub(crate) fn caught_up(active: u64, collected: u64) -> bool {
    active == collected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(raised, active),
))]
pub(crate) fn required_position(raised: u64, active: u64) -> u64 {
    if raised < active { raised } else { active }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owes(required, collected),
))]
pub(crate) fn needs_collection(required: u64, collected: u64) -> bool {
    required > collected
}

/// Writer wakeup and certification must agree on the exact outstanding prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (collected < raised && collected < active),
    out matches Some(at) ==> at == bound(raised, active),
))]
pub(crate) fn collection_target(raised: u64, active: u64, collected: u64) -> Option<u64> {
    let required = required_position(raised, active);
    if needs_collection(required, collected) { Some(required) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!serves || fork),
))]
pub(crate) fn writer_must_prune(serves: bool, fork: bool) -> bool {
    !serves || fork
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !complete(missing, damaged),
))]
pub(crate) fn inventory_incomplete(missing: usize, damaged: usize) -> bool {
    missing != 0 || damaged != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owes(required, writer_floor),
))]
pub(crate) fn older_copy_blocks(writer_floor: u64, required: u64) -> bool {
    writer_floor < required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !holds_none_below,
))]
pub(crate) fn archive_blocks(holds_none_below: bool) -> bool {
    !holds_none_below
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owes(required, settled),
))]
pub(crate) fn still_owed(settled: u64, required: u64) -> bool {
    settled < required
}
