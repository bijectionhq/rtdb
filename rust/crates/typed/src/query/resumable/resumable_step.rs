//! When a group plan may seek, how a duplicate run is split, and where a page of retained groups starts and ends.
//!
//! `verification/verus/w17_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why a grouped join folds its complete input before its first page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SeekRefusal {
    Shape,
    Overflow,
    EagerBound,
    NoIndex,
    Order,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The rows emitted so far after `now` more of them, where the count has room.
pub(crate) open spec fn emitted_after(emitted: usize, now: usize) -> Option<usize> {
    if emitted + now <= usize::MAX { Some((emitted + now) as usize) } else { None }
}

/// The index at which the groups after the found one start.
pub(crate) open spec fn start_of(found: Option<usize>, held: usize) -> Option<usize> {
    match found {
        Some(at) => if at < held { Some((at + 1) as usize) } else { None },
        None => None,
    }
}

pub(crate) open spec fn least(size: usize, left: usize) -> usize { if size < left { size } else { left } }

/// No property of the declared shape asks for the complete fold.
pub(crate) open spec fn may_stream(dimensions: usize, any_of: bool, overflows: bool, eager: bool) -> bool {
    dimensions != 0 && !any_of && !overflows && !eager
}
}

/// The rows emitted for a left slot after `now` more. None where the count has no room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == emitted_after(emitted, now),
))]
pub(crate) fn run_total(emitted: usize, now: usize) -> Option<usize> {
    if now <= usize::MAX - emitted {
        Some(emitted + now)
    } else {
        None
    }
}

/// Whether a split behind an anchor replays one page at most: nothing is pending, and the page is within its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (pending == 0 && now <= limit),
))]
pub(crate) fn replays_one_page(pending: usize, now: usize, limit: usize) -> bool {
    pending == 0 && now <= limit
}

/// The rows emitted in a batched window after `now` more. A window never holds more than `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(within) ==> (within <==> emitted + now <= limit),
        out is None <==> emitted_after(emitted, now) is None,
))]
pub(crate) fn within_window(emitted: usize, now: usize, limit: usize) -> Option<bool> {
    match run_total(emitted, now) {
        Some(total) => Some(total <= limit),
        None => None,
    }
}

/// The first property of the declared shape that asks for the complete fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> may_stream(dimensions, any_of, overflows, eager),
        (dimensions == 0 || any_of) <==> (out matches Some(why) && why is Shape),
        out matches Some(why) && why is Overflow ==> overflows,
        out matches Some(why) && why is EagerBound ==> eager && !overflows,
        !(out matches Some(why) && (why is NoIndex || why is Order)),
))]
pub(crate) fn shape_refusal(dimensions: usize, any_of: bool, overflows: bool, eager: bool) -> Option<SeekRefusal> {
    if dimensions == 0 || any_of {
        Some(SeekRefusal::Shape)
    } else if overflows {
        Some(SeekRefusal::Overflow)
    } else if eager {
        Some(SeekRefusal::EagerBound)
    } else {
        None
    }
}

/// What the leading free index column refuses. `ordered` says whether the index stores it in value order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> ordered == Some(true),
        out matches Some(why) ==> (why is NoIndex <==> ordered is None) && (why is Order <==> ordered == Some(false)),
))]
pub(crate) fn lead_refusal(ordered: Option<bool>) -> Option<SeekRefusal> {
    match ordered {
        None => Some(SeekRefusal::NoIndex),
        Some(true) => None,
        Some(false) => Some(SeekRefusal::Order),
    }
}

/// The dimension that the output is sorted by first. Without a declared term it is dimension 0. `key` is the dimension that
/// the first term names, and a term over a measure names none. No index streams a measure or a descending key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !declared ==> out == Some(0usize),
        declared && descending ==> out is None,
        declared && !descending ==> out == key,
))]
pub(crate) fn first_dimension(declared: bool, key: Option<usize>, descending: bool) -> Option<usize> {
    if !declared {
        Some(0)
    } else if descending {
        None
    } else {
        key
    }
}

/// Whether the first sorted dimension is the leading free column of the base relation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (relation == Some(0usize) && same_field),
))]
pub(crate) fn leads_base(relation: Option<usize>, same_field: bool) -> bool {
    match relation {
        Some(at) => at == 0 && same_field,
        None => false,
    }
}

/// Whether the rows without a key need a pass of their own behind the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nullable && !excluded),
))]
pub(crate) fn null_pass(nullable: bool, excluded: bool) -> bool {
    nullable && !excluded
}

/// Whether a continuation names a key of the snapshot's width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (parts == width),
))]
pub(crate) fn key_fits(parts: usize, width: usize) -> bool {
    parts == width
}

/// Whether the groups stand in the order of their keys alone, so that a key is found by halving.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (terms == 0),
))]
pub(crate) fn sorted_by_key(terms: usize) -> bool {
    terms == 0
}

/// Where the groups after the `found` one start. None where the snapshot of `held` groups has no such group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == start_of(found, held),
        out matches Some(start) ==> 0 < start <= held,
))]
pub(crate) fn next_start(found: Option<usize>, held: usize) -> Option<usize> {
    match found {
        Some(at) => if at < held { Some(at + 1) } else { None },
        None => None,
    }
}

/// How many groups a page of `size` takes of the `left` ones. A page without room for one is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> size == 0,
        out matches Some(taken) ==> taken == least(size, left) && taken <= left && (left > 0 ==> taken > 0),
))]
pub(crate) fn page_length(size: usize, left: usize) -> Option<usize> {
    if size == 0 {
        None
    } else if size < left {
        Some(size)
    } else {
        Some(left)
    }
}

/// Whether later groups remain behind a page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (taken < left),
))]
pub(crate) fn page_resumes(taken: usize, left: usize) -> bool {
    taken < left
}

/// The bytes that a snapshot is charged. One whose size has no count is charged the most there is, so no budget takes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        counted matches Some(bytes) ==> out == bytes,
        counted is None ==> out == u64::MAX,
))]
pub(crate) fn charged_bytes(counted: Option<u64>) -> u64 {
    match counted {
        Some(bytes) => bytes,
        None => u64::MAX,
    }
}
