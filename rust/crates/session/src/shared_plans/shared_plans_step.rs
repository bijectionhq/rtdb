//! How a node's read cache is divided, what an entry may take of it, and how the ends of its use order move.
//!
//! `verification/verus/w17_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn least(one: int, other: int) -> int {
    if one <= other { one } else { other }
}

/// The head of a list after its slot between `prev` and `next` is taken out.
pub(crate) open spec fn head_without(head: Option<usize>, prev: Option<usize>, next: Option<usize>) -> Option<usize> {
    if prev is None { next } else { head }
}

/// The head of a list after a slot is put behind `tail`.
pub(crate) open spec fn head_with(head: Option<usize>, tail: Option<usize>, slot: usize) -> Option<usize> {
    if tail is None { Some(slot) } else { head }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least(one as int, other as int)))]
fn lesser(one: usize, other: usize) -> usize {
    if other < one { other } else { one }
}

/// A size with one more part and what keeping that part costs, or none where `usize` cannot tell it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(size) ==> size == bytes + part + overhead,
        out is None <==> bytes + part + overhead > usize::MAX,
))]
pub(super) fn grown(bytes: usize, part: usize, overhead: usize) -> Option<usize> {
    if part > usize::MAX - bytes { return None; }
    let both = bytes + part;
    if overhead > usize::MAX - both { return None; }
    Some(both + overhead)
}

/// What a node with `memory` bytes keeps for its read cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == least(memory as int / 64, (16 * 1024 * 1024) as int),
))]
pub(super) fn cache_limit(memory: usize) -> usize {
    lesser(memory / 64, 16 * 1024 * 1024)
}

/// The parts of the cache for plans and for syntax. Together they are the whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 + out.1 == limit,
        out.1 == limit / 8,
))]
pub(super) fn shares(limit: usize) -> (usize, usize) {
    let syntax = limit / 8;
    (limit - syntax, syntax)
}

/// The most that one entry may take: `most`, and at most a quarter of its part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == least(most as int, limit as int / 4)))]
pub(super) fn entry_limit(most: usize, limit: usize) -> usize {
    lesser(most, limit / 4)
}

/// Whether syntax may be kept. One without a size is not a read that can be shared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match bytes {
        Some(bytes) => out <==> bytes <= limit,
        None => !out,
    },
))]
pub(super) fn may_keep(bytes: Option<usize>, limit: usize) -> bool {
    match bytes {
        Some(bytes) => bytes <= limit,
        None => false,
    }
}

/// Whether the budget has no room for an entry of the largest size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (entry > 0 && used + entry > limit)))]
pub(super) fn lacks_room(limit: usize, used: usize, entry: usize) -> bool {
    if used > limit { entry > 0 } else { limit - used < entry }
}

/// Whether the oldest entry goes before the next one comes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> held < capacity))]
pub(super) fn is_full(held: usize, capacity: usize) -> bool {
    held >= capacity
}

/// The slot of a new entry: one that was given back, or the next behind the `filled` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        free matches Some(slot) ==> out == slot,
        free is None ==> out == filled,
))]
pub(super) fn slot_for(free: Option<usize>, filled: usize) -> usize {
    match free {
        Some(slot) => slot,
        None => filled,
    }
}

/// Whether `slot` is the one that was used last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tail == Some(slot)))]
pub(super) fn is_newest(tail: Option<usize>, slot: usize) -> bool {
    match tail {
        Some(tail) => tail == slot,
        None => false,
    }
}

/// The head and the tail of the use order after the slot between `prev` and `next` is taken out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == head_without(head, prev, next),
        out.1 == (if next is None { prev } else { tail }),
))]
pub(super) fn without_slot(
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

/// The head and the tail of the use order after `slot` is put behind the tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == head_with(head, tail, slot),
        out.1 == Some(slot),
))]
pub(super) fn with_slot(head: Option<usize>, tail: Option<usize>, slot: usize) -> (Option<usize>, Option<usize>) {
    match tail {
        Some(_) => (head, Some(slot)),
        None => (Some(slot), Some(slot)),
    }
}
