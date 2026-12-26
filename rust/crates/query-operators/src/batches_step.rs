//! Page admission, distinct spill pressure and UNNEST inventory accounting.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn estimates(seen: usize, rows: usize) -> bool {
    seen > 0 || rows >= 128
}

pub open spec fn spills(batch: usize, keys: usize, limit: usize) -> bool {
    limit < usize::MAX && batch as int + keys > limit
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (offset > 0),
))]
// lean-link: row_slice = RTDB.Query.Semantics.askToSkip
pub(crate) fn skip_pages(offset: u64) -> bool {
    offset != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows > 0),
))]
// lean-link: join_failures = RTDB.Query.Failures.crossWitness
pub(crate) fn nonempty(rows: usize) -> bool {
    rows != 0
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum UnnestInput {
    Column(usize),
    Constructor,
    Evaluate,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match position {
        Some(at) => UnnestInput::Column(at),
        None => if list { UnnestInput::Constructor } else { UnnestInput::Evaluate },
    },
))]
pub(crate) fn unnest_input(position: Option<usize>, list: bool) -> UnnestInput {
    match position {
        Some(at) => UnnestInput::Column(at),
        None if list => UnnestInput::Constructor,
        None => UnnestInput::Evaluate,
    }
}

/// Keep the backing owner together with the exact nonempty slice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> end <= start,
    out matches Some((source, offset, length)) ==> source == owner && offset == start
        && length > 0 && offset + length == end,
))]
pub(crate) fn child_span<T>(owner: T, start: usize, end: usize) -> Option<(T, usize, usize)> {
    if start < end { Some((owner, start, end - start)) } else { None }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Expansion<T> { Emit(T), Skip, Evaluate }

/// An empty expansion is final for this page. Only an unavailable path needs row evaluation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match page {
        Some((rows, batch)) => if rows > 0 { Expansion::Emit(batch) } else { Expansion::Skip },
        None => Expansion::Evaluate,
    },
))]
pub(crate) fn expansion<T>(page: Option<(usize, T)>) -> Expansion<T> {
    match page {
        Some((rows, batch)) => if nonempty(rows) { Expansion::Emit(batch) } else { Expansion::Skip },
        None => Expansion::Evaluate,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unnest_preserves_the_child_origin_and_evaluates_only_a_miss() {
    assert_eq!(unnest_input(Some(7), false), UnnestInput::Column(7));
    assert_eq!(unnest_input(None, true), UnnestInput::Constructor);
    assert_eq!(unnest_input(None, false), UnnestInput::Evaluate);
    assert_eq!(child_span(4, 7, 9), Some((4, 7, 2)));
    assert_eq!(child_span(4, 9, 9), None);
    assert_eq!(child_span(4, 9, 7), None);
    assert_eq!(expansion(Some((2, 4))), Expansion::Emit(4));
    assert_eq!(expansion(Some((0, 4))), Expansion::Skip);
    assert_eq!(expansion::<u8>(None), Expansion::Evaluate);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> estimates(seen, rows),
))]
pub(crate) fn estimate_needed(seen: usize, rows: usize) -> bool {
    seen > 0 || rows >= 128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if seen as int * 192 > usize::MAX { usize::MAX } else { (seen * 192) as usize },
))]
pub(crate) fn seen_bytes(seen: usize) -> usize {
    if seen > usize::MAX / 192 { usize::MAX } else { seen * 192 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> spills(batch, keys, limit),
))]
pub(crate) fn spill_required(batch: usize, keys: usize, limit: usize) -> bool {
    limit < usize::MAX && (batch > limit || keys > limit - batch)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limit / 2,
))]
pub(crate) fn side_budget(limit: usize) -> usize {
    limit / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if size as int + 512 <= usize::MAX { Some((size + 512) as usize) } else { None },
))]
pub(crate) fn field_charge(size: usize) -> Option<usize> {
    if size <= usize::MAX - 512 { Some(size + 512) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count == usize::MAX,
        out matches Some(child) ==> child == count as int + 1,
))]
pub(crate) fn child_number(count: usize) -> Option<usize> {
    count.checked_add(1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == capacity,
))]
pub(crate) fn full(count: usize, capacity: usize) -> bool {
    count == capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if capacity == 0 { Some(1usize) } else if capacity as int * 2 <= usize::MAX { Some((capacity * 2) as usize) } else { None },
))]
pub(crate) fn next_capacity(capacity: usize) -> Option<usize> {
    if capacity == 0 { Some(1) } else if capacity <= usize::MAX / 2 { Some(capacity * 2) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes as int + 256 <= usize::MAX { Some((bytes + 256) as usize) } else { None },
))]
pub(crate) fn inventory_charge(bytes: usize) -> Option<usize> {
    if bytes <= usize::MAX - 256 { Some(bytes + 256) } else { None }
}
