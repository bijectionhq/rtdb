//! The arithmetic of a commit pipeline: which batch an item joins, when a batch is due, and how far the prefix is durable.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn sealed(batches: int, items: int, bytes: int, max_items: int, max_bytes: int) -> bool {
    batches > 1 || items >= max_items || bytes >= max_bytes
}

pub open spec fn joins(items: int, bytes: int, incoming: int, max_items: int, max_bytes: int) -> bool {
    items < max_items && bytes < max_bytes && bytes + incoming <= max_bytes
}

pub open spec fn extends(durable: u64, first: u64) -> bool {
    first == durable + 1
}
}

/// Ticket space ends at the last number. No ticket is given twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> last == u64::MAX,
    out matches Some(ticket) ==> ticket == last + 1,
))]
pub(super) fn next_ticket(last: u64) -> Option<u64> {
    if last < u64::MAX { Some(last + 1) } else { None }
}

/// An item joins the open batch while that is below both caps and still holds the bytes of the item.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joins(items as int, bytes as int, incoming as int, max_items as int, max_bytes as int),
))]
pub(super) fn joins_tail(items: usize, bytes: usize, incoming: usize, max_items: usize, max_bytes: usize) -> bool {
    items < max_items && bytes < max_bytes && incoming <= max_bytes - bytes
}

/// The oldest batch takes no more items once another follows it or it has met a cap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sealed(batches as int, items as int, bytes as int, max_items as int, max_bytes as int),
))]
pub(super) fn is_sealed(batches: usize, items: usize, bytes: usize, max_items: usize, max_bytes: usize) -> bool {
    batches > 1 || items >= max_items || bytes >= max_bytes
}

/// A sealed batch is due at once. An open one waits for its timer, which ends at the last time there is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    sealed ==> out == 0,
    !sealed && opened + wait <= u64::MAX ==> out == opened + wait,
    !sealed && opened + wait > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn flush_time(sealed: bool, opened: u64, wait: u64) -> u64 {
    if sealed {
        0
    } else if wait <= u64::MAX - opened {
        opened + wait
    } else {
        u64::MAX
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at <= now),
))]
pub(super) fn is_due(now: u64, at: u64) -> bool {
    now >= at
}

/// A batch extends the durable prefix only if its first ticket is the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == extends(durable, first),
))]
pub(super) fn extends_prefix(durable: u64, first: u64) -> bool {
    durable < first && first - durable == 1
}

/// A failed ticket stays missing, so no later batch moves the prefix past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if extends(durable, first) { last } else { durable },
))]
pub(super) fn durable_after(durable: u64, first: u64, last: u64) -> u64 {
    if extends_prefix(durable, first) { last } else { durable }
}

/// How many tickets a batch holds. Tickets start at one, and both ends count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= first <= last,
    ensures out == last - first + 1, out >= 1,
))]
pub(super) fn batch_width(first: u64, last: u64) -> u64 {
    last - first + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= held, out >= size, out == held || out == size,
))]
pub(super) fn widest(held: usize, size: usize) -> usize {
    if held < size { size } else { held }
}

/// The barriers spared against one for each acknowledged ticket.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    commits >= fsyncs ==> out == commits - fsyncs,
    commits < fsyncs ==> out == 0,
))]
pub(super) fn calls_saved(commits: u64, fsyncs: u64) -> u64 {
    if commits < fsyncs { 0 } else { commits - fsyncs }
}
