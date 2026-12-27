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

/// A forced spill must leave the index untouched. Otherwise only a memory refusal permits replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !forced ==> call_requires(select, ()),
    ensures
        forced ==> out == Ok::<Option<T>, E>(None),
        out matches Ok(Some(page)) ==> !forced && call_ensures(select, (), Ok::<T, (bool, E)>(page)),
        out matches Err(error) ==> !forced && call_ensures(select, (), Err::<T, (bool, E)>((false, error))),
        out matches Ok(None) ==> forced || exists|error: E|
            #[trigger] call_ensures(select, (), Err::<T, (bool, E)>((true, error))),
))]
pub(crate) fn stream_distinct<T, E, F: FnOnce() -> Result<T, (bool, E)>>(
    forced: bool, select: F,
) -> Result<Option<T>, E> {
    if forced { return Ok(None); }
    match select() {
        Ok(page) => Ok(Some(page)),
        Err((true, _)) => Ok(None),
        Err((false, error)) => Err(error),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn forced_spill_skips_selection_and_only_memory_failure_allows_replay() {
    let skipped: Result<Option<u8>, u8> = stream_distinct(true, || panic!());
    assert_eq!(skipped, Ok(None));
    assert_eq!(stream_distinct(false, || Ok::<_, (bool, u8)>(17)), Ok(Some(17)));
    assert_eq!(stream_distinct(false, || Err::<u8, _>((true, 18))), Ok(None));
    assert_eq!(stream_distinct(false, || Err::<u8, _>((false, 19))), Err(19));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limit / 2,
))]
pub(crate) fn side_budget(limit: usize) -> usize {
    limit / 2
}

/// An active run owns the two key indices. Its continuation exists only on disk.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SetState<I, R, P> {
    Inputs(I),
    Run { run: R, remaining: Option<P> },
    Partitions(P),
    Done,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 == page,
    out.0 is Run <==> page is Some,
    out.0 is Done <==> page is None && remaining is None,
    out.0 is Partitions <==> page is None && remaining is Some,
    out.0 matches SetState::Run { run: active, remaining: rest } ==> active == run && rest == remaining,
    out.0 matches SetState::Partitions(parts) ==> remaining == Some(parts),
))]
pub(crate) fn set_progress<I, R, P, T>(
    run: R, remaining: Option<P>, page: Option<T>,
) -> (SetState<I, R, P>, Option<T>) {
    let next = match page {
        Some(_) => SetState::Run { run, remaining },
        None => match remaining {
            Some(parts) => SetState::Partitions(parts),
            None => SetState::Done,
        },
    };
    (next, page)
}

/// Only ALL consumes a right occurrence, and only ALL visits repeated left occurrences.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(every, (state, true)),
        call_requires(first, (state, false)),
    ensures
        all ==> call_ensures(every, (state, true), out),
        !all ==> call_ensures(first, (state, false), out),
))]
pub(crate) fn set_selection<S, T, A: FnOnce(S, bool) -> T, D: FnOnce(S, bool) -> T>(
    all: bool, state: S, every: A, first: D,
) -> T {
    if all { every(state, true) } else { first(state, false) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn set_runs_keep_their_indices_until_exhausted() {
    use SetState::{Done, Partitions, Run};
    let step = set_progress::<(), u8, u8, u8>;
    assert_eq!(step(7, None, Some(9)), (Run { run: 7, remaining: None }, Some(9)));
    assert_eq!(step(7, Some(8), Some(9)), (Run { run: 7, remaining: Some(8) }, Some(9)));
    assert_eq!(step(7, Some(8), None), (Partitions(8), None));
    assert_eq!(step(7, None, None), (Done, None));
    let every = |n, consume| (n, consume);
    let first = |_, consume| (1, consume);
    assert_eq!(set_selection(true, 3, every, first), (3, true));
    assert_eq!(set_selection(false, 3, every, first), (1, false));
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

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DistinctPage<S, B, P> { End, Advance(S), Emit(S, B, P) }

/// Empty selections advance the cursor without exposing an empty page or ending a partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if empty { DistinctPage::Advance(next) } else { DistinctPage::Emit(next, batch, selection) },
))]
pub(crate) fn distinct_page_step<S, B, P>(next: S, batch: B, empty: bool, selection: P) -> DistinctPage<S, B, P> {
    if empty { return DistinctPage::Advance(next); }
    DistinctPage::Emit(next, batch, selection)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn no_distinct_rows_continue_the_same_cursor() {
    assert!(matches!(distinct_page_step(1, 2, true, 3), DistinctPage::Advance(1)));
    assert!(matches!(distinct_page_step(1, 2, false, 3), DistinctPage::Emit(1, 2, 3)));
}
