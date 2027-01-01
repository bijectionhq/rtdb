//! Shard choice, list ends, admission and eviction sums of the decoded page cache.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn slot(number: int, shards: int) -> int {
    number % shards
}

pub open spec fn linked(head: Option<usize>, tail: Option<usize>, node: usize) -> (Option<usize>, Option<usize>) {
    (Some(node), if head is None { Some(node) } else { tail })
}

pub open spec fn unlinked(
    head: Option<usize>, tail: Option<usize>, prev: Option<usize>, next: Option<usize>,
) -> (Option<usize>, Option<usize>) {
    (if prev is None { next } else { head }, if next is None { prev } else { tail })
}

pub open spec fn fits(limit: usize, size: usize) -> bool {
    limit > 0 && size <= limit
}

pub open spec fn relieved(freed: usize, bytes: usize, held: bool) -> int {
    if held { freed as int } else if freed + bytes > usize::MAX { usize::MAX as int } else { freed + bytes }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shards > 0,
    ensures
        out < shards,
        out == slot(number as int, shards as int),
))]
pub(crate) fn shard_slot(number: usize, shards: usize) -> usize {
    number % shards
}

/// The shard that a sweep from `start` visits after `offset` others.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        start < shards,
        offset < shards,
        shards <= usize::MAX / 2,
    ensures
        out < shards,
        out == slot(start + offset, shards as int),
))]
pub(crate) fn sweep_slot(start: usize, offset: usize, shards: usize) -> usize {
    (start + offset) % shards
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(limit, size),
))]
pub(crate) fn admits(limit: usize, size: usize) -> bool {
    limit > 0 && size <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= requested,
        out <= parent,
        out == requested || out == parent,
))]
pub(crate) fn effective_limit(requested: usize, parent: usize) -> usize {
    if requested <= parent { requested } else { parent }
}

/// A disabled cache cannot admit even a zero-byte entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(limit, 0),
))]
pub(crate) fn lookup_enabled(limit: usize) -> bool {
    limit != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (head == Some(node)),
))]
pub(crate) fn is_front(head: Option<usize>, node: usize) -> bool {
    match head {
        Some(first) => first == node,
        None => false,
    }
}

/// The ends of the list once `node` stands before its head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == linked(head, tail, node),
))]
pub(crate) fn ends_after_link(head: Option<usize>, tail: Option<usize>, node: usize) -> (Option<usize>, Option<usize>) {
    match head {
        Some(_) => (Some(node), tail),
        None => (Some(node), Some(node)),
    }
}

/// The ends of the list once the node between `prev` and `next` has left it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unlinked(head, tail, prev, next),
))]
pub(crate) fn ends_after_unlink(
    head: Option<usize>, tail: Option<usize>, prev: Option<usize>, next: Option<usize>,
) -> (Option<usize>, Option<usize>) {
    let first = match prev {
        Some(_) => head,
        None => next,
    };
    let last = match next {
        Some(_) => tail,
        None => prev,
    };
    (first, last)
}

/// `remaining` counts the keys of a unit that the index knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining == Some(0usize)),
))]
pub(crate) fn unit_emptied(remaining: Option<usize>) -> bool {
    match remaining {
        Some(count) => count == 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (target == 0 || resident == 0),
))]
pub(crate) fn pressure_idle(target: usize, resident: usize) -> bool {
    target == 0 || resident == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (freed >= target),
))]
pub(crate) fn pressure_met(freed: usize, target: usize) -> bool {
    freed >= target
}

/// An entry that a reader still holds frees nothing yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == relieved(freed, bytes, held),
        out >= freed,
))]
pub(crate) fn freed_after(freed: usize, bytes: usize, held: bool) -> usize {
    if held { freed } else { freed.saturating_add(bytes) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total + removed <= usize::MAX,
    ensures out == total + removed,
))]
pub(crate) fn purged_total(total: usize, removed: usize) -> usize {
    total + removed
}
