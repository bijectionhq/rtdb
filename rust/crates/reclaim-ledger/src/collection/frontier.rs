//! Physical collection decisions over an observed journal. The caller
//! authenticates segment links and judges key leases at one keeper witness.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) struct SegmentCopy {
    pub base: u64,
    pub end: u64,
    pub unsettled: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn observes<T, R: Fn(usize) -> T>(read: R, entries: Seq<T>) -> bool {
    &&& forall|i: usize| i < entries.len() ==> #[trigger] call_requires(read, (i,))
    &&& forall|i: usize, answer: T| i < entries.len() && #[trigger] call_ensures(read, (i,), answer)
        ==> answer == entries[i as int]
}

pub(super) open spec fn first_in(
    beginnings: Seq<Option<u64>>, count: int, start: Option<u64>,
) -> bool {
    match start {
        None => forall|i: int| 0 <= i < count ==> #[trigger] beginnings[i] is None,
        Some(base) => {
            &&& exists|i: int| 0 <= i < count && #[trigger] beginnings[i] == Some(base)
            &&& forall|i: int| 0 <= i < count ==> (#[trigger] beginnings[i] matches Some(b) ==> base <= b)
        }
    }
}

pub(super) open spec fn blocks(row: SegmentCopy, start: u64) -> bool {
    row.unsettled && (start <= row.end || (row.end < row.base && start <= row.base))
}

pub(super) open spec fn supported(
    rows: Seq<SegmentCopy>, count: int, start: u64, limit: u64, cut: u64,
) -> bool {
    &&& cut <= limit
    &&& forall|i: int| 0 <= i < count && blocks(#[trigger] rows[i], start) ==> cut <= rows[i].base
}

/// A tight bound is attained by the chain end or by a particular blocking copy.
pub(super) open spec fn tight(
    rows: Seq<SegmentCopy>, count: int, start: u64, limit: u64, cut: u64,
) -> bool {
    &&& supported(rows, count, start, limit, cut)
    &&& cut == limit || exists|i: int| 0 <= i < count && blocks(#[trigger] rows[i], start) && cut == rows[i].base
}

pub(super) open spec fn after_chain(start: u64, last: Option<u64>) -> u64 {
    match last {
        None => start,
        Some(end) => if end == u64::MAX { u64::MAX } else { (end + 1) as u64 },
    }
}

}

/// An absent beginning remains absent even if a row has base one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count == beginnings@.len(), observes(beginning, beginnings@),
    ensures first_in(beginnings@, count as int, out),
))]
pub(super) fn first_base<R: Fn(usize) -> Option<u64>>(
    count: usize, beginning: R, #[cfg(verus_keep_ghost)] beginnings: Ghost<Seq<Option<u64>>>,
) -> Option<u64> {
    let mut first: Option<u64> = None;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count == beginnings@.len(), observes(beginning, beginnings@),
            first_in(beginnings@, i as int, first),
        decreases count - i,
    ))]
    while i < count {
        if let Some(base) = beginning(i) {
            first = Some(match first {
                Some(previous) => previous.min(base),
                None => base,
            });
        }
        i += 1;
    }
    first
}

/// The authenticated chain sets the upper limit. Every copy, linked or
/// otherwise, can lower it. An empty segment can still hold a key for
/// a rival frame at its base, so either endpoint can put it in scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count == rows@.len(), observes(copy_at, rows@),
    ensures tight(rows@, count as int, start, after_chain(start, last), out),
))]
pub(super) fn capped_frontier<R: Fn(usize) -> SegmentCopy>(
    start: u64, last: Option<u64>, count: usize, copy_at: R,
    #[cfg(verus_keep_ghost)] rows: Ghost<Seq<SegmentCopy>>,
) -> u64 {
    let mut through = match last {
        None => start,
        Some(end) => end.saturating_add(1),
    };
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= count == rows@.len(), observes(copy_at, rows@),
            tight(rows@, i as int, start, after_chain(start, last), through),
        decreases count - i,
    ))]
    while i < count {
        let row = copy_at(i);
        if row.unsettled && (row.base >= start || row.end >= start) {
            through = through.min(row.base);
        }
        i += 1;
    }
    through
}

/// Compute the physical frontier from the journal alone. Link construction
/// stays lazy when the journal has no authenticated beginning.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        count == beginnings@.len() == rows@.len(),
        observes(beginning, beginnings@), observes(copy_at, rows@),
        call_requires(linked_end, ()),
        forall|end: Option<u64>| #[trigger] call_ensures(linked_end, (), end) ==> end == last@,
    ensures
        exists|start: Option<u64>| #[trigger] first_in(beginnings@, count as int, start)
            && match start {
                None => out == 1,
                Some(base) => tight(rows@, count as int, base, after_chain(base, last@), out),
            },
))]
pub(super) fn from_journal<B, R, L>(
    count: usize, beginning: B, copy_at: R, linked_end: L,
    #[cfg(verus_keep_ghost)] beginnings: Ghost<Seq<Option<u64>>>,
    #[cfg(verus_keep_ghost)] rows: Ghost<Seq<SegmentCopy>>,
    #[cfg(verus_keep_ghost)] last: Ghost<Option<u64>>,
) -> u64
where
    B: Fn(usize) -> Option<u64>,
    R: Fn(usize) -> SegmentCopy,
    L: FnOnce() -> Option<u64>,
{
    match first_base(count, beginning, #[cfg(verus_keep_ghost)] beginnings) {
        None => 1,
        Some(base) => capped_frontier(base, linked_end(), count, copy_at, #[cfg(verus_keep_ghost)] rows),
    }
}
