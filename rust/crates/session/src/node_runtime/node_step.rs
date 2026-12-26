//! When a node opens, admits and attaches, and which fragment of another node's statement it answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a node can open on the budget and the options that it got.
#[derive(Clone, Copy)]
pub(super) enum Opening {
    Opens,
    /// The budget has another limit than the options say.
    OtherBudget,
    /// The memory or the command queue holds nothing.
    NoCapacity,
}

/// What a node answers when a statement asks to enter.
#[derive(Clone, Copy)]
pub(super) enum Entry {
    Enters,
    Closed,
    /// A reader without a writer's tenure was asked to write.
    ReadOnly,
}

/// Which of its two refusals a fragment gets, before its scan starts.
#[derive(Clone, Copy)]
pub(super) enum FragmentPlace {
    /// The position of the basis in the log.
    At(u64),
    /// The attachment under this name is another database, or the fragment names none.
    OtherOrigin,
    NoPosition,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The limit of the budget is the one of the options, and both the memory and the queue hold something.
pub open spec fn opens(limit: usize, memory: usize, commands: usize) -> bool {
    limit == memory && memory > 0 && commands > 0
}

/// A node takes a statement while it runs, and a write only with the tenure of a writer.
pub open spec fn enters(ended: bool, reader: bool, writes: bool) -> bool {
    !ended && !(reader && writes)
}

/// A duration that is not zero.
pub open spec fn lasts(seconds: u64, nanos: u32) -> bool {
    seconds > 0 || nanos > 0
}

}

/// How a node with these capacities opens. A budget with another limit is told first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Opens <==> opens(limit, memory, commands),
        out is OtherBudget <==> limit != memory,
        out is NoCapacity <==> (limit == memory && (memory == 0 || commands == 0)),
))]
pub(super) fn opening(limit: usize, memory: usize, commands: usize) -> Opening {
    if limit != memory {
        Opening::OtherBudget
    } else if memory == 0 || commands == 0 {
        Opening::NoCapacity
    } else {
        Opening::Opens
    }
}

/// The owner that a thread with this number takes its cancellation from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures owners > 0 ==> out < owners && out == shard % owners, owners == 0 ==> out == 0,
))]
pub(super) fn owner_place(shard: usize, owners: usize) -> usize {
    if owners == 0 { 0 } else { shard % owners }
}

/// What a node answers. That it closed is told before that it only reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Enters <==> enters(ended, reader, writes),
        out is Closed <==> ended,
        out is ReadOnly <==> (!ended && reader && writes),
))]
pub(super) fn entry(ended: bool, reader: bool, writes: bool) -> Entry {
    if ended {
        Entry::Closed
    } else if reader && writes {
        Entry::ReadOnly
    } else {
        Entry::Enters
    }
}

/// Whether a configured timeout limits a statement. One of zero is no limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lasts(seconds, nanos)))]
pub(super) fn limits(seconds: u64, nanos: u32) -> bool {
    seconds != 0 || nanos != 0
}

/// The position that a transaction has in the log. One below zero stands in none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> transaction < 0, out matches Some(position) ==> position == transaction,
))]
fn log_position(transaction: i64) -> Option<u64> {
    if transaction < 0 { None } else { Some(transaction as u64) }
}

/// Where a fragment reads. That it asks another database is told before that its basis stands nowhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is OtherOrigin <==> !same_origin,
        out is NoPosition <==> (same_origin && transaction < 0),
        out matches FragmentPlace::At(position) ==> same_origin && position == transaction,
))]
pub(super) fn fragment_place(same_origin: bool, transaction: i64) -> FragmentPlace {
    if !same_origin {
        return FragmentPlace::OtherOrigin;
    }
    match log_position(transaction) {
        Some(position) => FragmentPlace::At(position),
        None => FragmentPlace::NoPosition,
    }
}

/// Whether an attachment is the requested one: made by the same placement, and serving through the same driver.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_placement || !same_driver)))]
pub(super) fn is_requested(same_placement: bool, same_driver: bool) -> bool {
    same_placement && same_driver
}

/// The memory that bounds the placed opens, as the number that the attachment port takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == limit))]
pub(super) fn open_memory(limit: usize) -> u64 {
    limit as u64
}
