//! Arrival order and source custody for bounded sort heaps.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// With a complete first word the first cell need not be read again.
pub(super) open spec fn tied_prefix<C: Fn(usize) -> Ordering>(cell: C, complete: bool, end: usize) -> bool {
    forall|i: usize| i < end && (i > 0 || !complete) ==> #[trigger] call_ensures(cell, (i,), Ordering::Equal)
}

pub(super) open spec fn arrival(left: u64, right: u64) -> Ordering {
    if left == right { Ordering::Equal } else if left < right { Ordering::Less } else { Ordering::Greater }
}
}

/// A differing word decides at once.
/// A tied prefix reopens the entire first cell, and only a tie on every key consults arrival order.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        keys > 0,
        forall|i: usize| i < keys ==> #[trigger] call_requires(cell, (i,)),
    ensures
        first != Ordering::Equal ==> out == first,
        first == Ordering::Equal ==> {
            ||| (tied_prefix(cell, complete, keys) && out == arrival(left, right))
            ||| (out != Ordering::Equal && exists|i: usize|
                i < keys && (i > 0 || !complete) && tied_prefix(cell, complete, i)
                && #[trigger] call_ensures(cell, (i,), out))
        },
))]
pub(super) fn compare_row<C: Fn(usize) -> Ordering>(
    first: Ordering, complete: bool, keys: usize, left: u64, right: u64, cell: C,
) -> Ordering {
    if !matches!(first, Ordering::Equal) { return first; }
    let mut at = if complete { 1usize } else { 0usize };
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            first == Ordering::Equal,
            at <= keys,
            at > 0 || !complete,
            tied_prefix(cell, complete, at),
            forall|i: usize| i < keys ==> #[trigger] call_requires(cell, (i,)),
        decreases keys - at,
    ))]
    while at < keys {
        let order = cell(at);
        if !matches!(order, Ordering::Equal) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(cell, (at,), order));
            }
            return order;
        }
        at += 1;
    }
    if left < right { Ordering::Less } else if left > right { Ordering::Greater } else { Ordering::Equal }
}

/// Only the uninstalled page's own slot may borrow its columns.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match incoming {
        Some((slot, columns)) => out == if slot == requested { Some(columns) } else { None },
        None => out is None,
    },
))]
pub(super) fn incoming_columns<T>(requested: u32, incoming: Option<(u32, T)>) -> Option<T> {
    match incoming {
        Some((slot, columns)) if requested == slot => Some(columns),
        _ => None,
    }
}

/// Growing a full allocation only helps while the selection can still gain a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (used < limit && used == capacity),
))]
pub(super) fn reserve_selection(used: usize, capacity: usize, limit: usize) -> bool {
    used == capacity && used < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if limit < 1024 { limit } else { 1024usize },
))]
pub(super) fn first_room(limit: usize) -> usize {
    if limit <= 1024 { limit } else { 1024 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> rows <= u32::MAX,
))]
pub(super) fn numbers_rows(rows: usize) -> bool {
    rows <= u32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Page { Empty, Select, Fallback }

/// No slot or arrival is consumed by an empty page or an unrepresentable page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Empty <==> rows == 0,
    out is Select <==> 0 < rows <= u32::MAX,
    out is Fallback <==> rows > u32::MAX,
))]
pub(super) fn page(rows: usize) -> Page {
    if rows == 0 { Page::Empty }
    else if numbers_rows(rows) { Page::Select }
    else { Page::Fallback }
}

/// The comparison is from the worst row of the previous full heap to the new occurrence.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (cutoff is None || cutoff == Some(Ordering::Greater)),
))]
pub(super) fn worker_keeps(cutoff: Option<Ordering>) -> bool {
    matches!(cutoff, None | Some(Ordering::Greater))
}

/// Serial input arrives after every kept occurrence. A tie on the only
/// key therefore cannot improve a full heap. Later keys can still break it.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (cutoff == Ordering::Greater || (cutoff == Ordering::Equal && keys > 1)),
))]
pub(super) fn serial_contender(cutoff: Ordering, keys: usize) -> bool {
    match cutoff {
        Ordering::Less => false,
        Ordering::Equal => keys > 1,
        Ordering::Greater => true,
    }
}

/// One surviving row retains its entire source page.
/// The live source count and held rows are bounded by the admitted arrival count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires live < usize::MAX, rows + length <= usize::MAX,
    ensures
        out.0 == live + 1,
        out.1 == rows + length,
        out.2 == if bytes + charge <= usize::MAX { bytes + charge } else { usize::MAX as int },
))]
pub(super) fn retained(live: usize, rows: usize, bytes: usize, length: usize, charge: usize) -> (usize, usize, usize) {
    (live + 1, rows + length, bytes.saturating_add(charge))
}

/// Every occurrence in the batch has a distinct position below the next arrival.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> base + rows <= u64::MAX,
    out matches Some(end) ==> end == base + rows,
))]
pub(super) fn next_arrival(base: u64, rows: u64) -> Option<u64> {
    base.checked_add(rows)
}

/// Both a worker and the serial path use the original row's position in the admitted batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires base + row <= u64::MAX,
    ensures out == base + row,
))]
pub(super) fn occurrence(base: u64, row: u32) -> u64 {
    base + row as u64
}

/// The compact worker item stores nullness independently of the first sort word.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 <==> word is None,
    out.0 == if word is Some { word->0 } else { 0u64 },
))]
pub(super) fn pack_word(word: Option<u64>) -> (u64, bool) {
    match word {
        None => (0, true),
        Some(bits) => (bits, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if is_null { None } else { Some(bits) },
))]
pub(super) fn unpack_word(bits: u64, is_null: bool) -> Option<u64> {
    if is_null { None } else { Some(bits) }
}

/// Reuse only slots freed before the first comparison of this batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    free is Some ==> out == free,
    free is None ==> (out is Some <==> allocated <= u32::MAX),
    out matches Some(slot) ==> (free is None ==> slot == allocated),
))]
pub(super) fn incoming_slot(free: Option<u32>, allocated: usize) -> Option<u32> {
    match free {
        Some(slot) => Some(slot),
        None if allocated <= u32::MAX as usize => Some(allocated as u32),
        None => None,
    }
}

/// A successful worker selection replaces the serial input, even if its survivors are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if selected { 0usize } else { rows },
))]
pub(super) fn serial_rows(selected: bool, rows: usize) -> usize {
    if selected { 0 } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> kept == limit))]
pub(super) fn is_full(kept: usize, limit: usize) -> bool {
    kept == limit
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum BatchFate { Retain, Recycle, Discard }

/// A rejected batch returns a borrowed slot but never manufactures a new spare slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Retain <==> survivors > 0,
    out is Recycle <==> (survivors == 0 && slot < allocated),
    out is Discard <==> (survivors == 0 && slot >= allocated),
))]
pub(super) fn batch_fate(survivors: usize, slot: usize, allocated: usize) -> BatchFate {
    if survivors != 0 { BatchFate::Retain }
    else if slot < allocated { BatchFate::Recycle }
    else { BatchFate::Discard }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if removed > held { 0int } else { held - removed },
))]
pub(super) fn released(held: usize, removed: usize) -> usize {
    held.saturating_sub(removed)
}

/// After discarding the heap, only the source table and the run's fixed overhead remain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if slots * item + 256 <= usize::MAX { slots * item + 256 } else { usize::MAX as int },
))]
pub(super) fn remaining_charge(slots: usize, item: usize) -> usize {
    slots.saturating_mul(item).saturating_add(256)
}

/// Grow the table and free list together, reserving one extra slot for the incoming batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (capacity <= limit && limit < usize::MAX),
    out matches Some(room) ==> capacity < room <= limit + 1,
    out matches Some(room) ==> room == if limit < 4 || limit < 2 * capacity { limit + 1 }
        else if capacity < 2 { 4int } else { 2 * capacity },
))]
pub(super) fn source_room(capacity: usize, limit: usize) -> Option<usize> {
    if capacity > limit || limit == usize::MAX { return None; }
    if limit < 4 || capacity > limit / 2 { return Some(limit + 1); }
    if capacity < 2 { Some(4) } else { Some(capacity * 2) }
}

/// Grow the source table and the free list to the same target.
/// The lease already covers the old capacity, including the free entries that are currently in use.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (capacity < target && free <= target && (target - capacity) * width <= usize::MAX),
    out matches Some((slots, spares, bytes)) ==> {
        &&& capacity + slots == target
        &&& free + spares == target
        &&& bytes == slots * width
    },
))]
pub(super) fn source_growth(capacity: usize, free: usize, target: usize, width: usize) -> Option<(usize, usize, usize)> {
    if target <= capacity || free > target { return None; }
    let slots = target - capacity;
    match slots.checked_mul(width) {
        Some(bytes) => Some((slots, target - free, bytes)),
        None => None,
    }
}

/// Each source appears once in the dense page list, in order of its first surviving row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 <==> saved == usize::MAX,
    out.0 == if saved == usize::MAX { next } else { saved },
    saved < next ==> out.0 < next && !out.1,
))]
pub(super) fn gather_slot(saved: usize, next: usize) -> (usize, bool) {
    if saved == usize::MAX { (next, true) } else { (saved, false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prior + count * width <= usize::MAX { prior + count * width } else { usize::MAX as int },
))]
pub(super) fn charge_array(prior: usize, count: usize, width: usize) -> usize {
    prior.saturating_add(count.saturating_mul(width))
}

/// Charge one mapping per allocated slot, one reference per live source and one position per survivor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == {
        let total = columns * word + slots * word + live * reference + kept * position;
        if total <= usize::MAX { total } else { usize::MAX as int }
    },
))]
pub(super) fn gather_charge(
    columns: usize, slots: usize, live: usize, kept: usize, word: usize, reference: usize, position: usize,
) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(columns * word >= 0) by (nonlinear_arith) requires columns >= 0, word >= 0;
        assert(slots * word >= 0) by (nonlinear_arith) requires slots >= 0, word >= 0;
        assert(live * reference >= 0) by (nonlinear_arith) requires live >= 0, reference >= 0;
        assert(kept * position >= 0) by (nonlinear_arith) requires kept >= 0, position >= 0;
    }
    let fields = charge_array(0, columns, word);
    let mapping = charge_array(fields, slots, word);
    let pages = charge_array(mapping, live, reference);
    charge_array(pages, kept, position)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (kept > 0 && live > 1)))]
pub(super) fn may_compact(kept: usize, live: usize) -> bool {
    kept != 0 && live >= 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= rows, out <= offset, out == rows || out == offset,
))]
pub(super) fn skipped(offset: usize, rows: usize) -> usize {
    if offset < rows { offset } else { rows }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn new_pages_and_worker_cutoffs_require_a_representable_improvement() {
        assert_eq!(page(0), Page::Empty);
        assert_eq!(page(u32::MAX as usize), Page::Select);
        if let Some(too_many) = (u32::MAX as usize).checked_add(1) {
            assert_eq!(page(too_many), Page::Fallback);
        }
        assert!(worker_keeps(None));
        assert!(worker_keeps(Some(Ordering::Greater)));
        assert!(!worker_keeps(Some(Ordering::Equal)));
        assert!(!worker_keeps(Some(Ordering::Less)));
    }

    #[test]
    fn retention_counts_the_whole_page_and_saturates_only_the_byte_estimate() {
        assert_eq!(retained(2, 20, 7, 30, 11), (3, 50, 18));
        assert_eq!(retained(2, 20, 7, 30, usize::MAX), (3, 50, usize::MAX));
    }

    #[test]
    fn only_a_full_tie_consults_arrival() {
        use Ordering::{Equal, Greater, Less};
        assert_eq!(compare_row(Less, false, 1, 8, 2, |_| Greater), Less);
        let suffix = |at: usize| if at == 0 { Greater } else { Less };
        assert_eq!(compare_row(Equal, false, 2, 1, 2, suffix), Greater);
        assert_eq!(compare_row(Equal, true, 2, 2, 1, suffix), Less);
        assert_eq!(compare_row(Equal, true, 1, 2, 1, suffix), Greater);
        assert_eq!(compare_row(Equal, false, 2, 1, 1, |_| Equal), Equal);
        assert_eq!(compare_row(Equal, false, 2, 0, u64::MAX, |_| Equal), Less);
    }

    #[test]
    fn a_reused_slot_sees_only_its_incoming_columns() {
        let columns = [3, 5];
        assert_eq!(incoming_columns(7, Some((7, &columns))), Some(&columns));
        assert_eq!(incoming_columns(6, Some((7, &columns))), None);
        assert_eq!(incoming_columns::<&[usize]>(7, None), None);
    }

    #[test]
    fn a_worker_preserves_zero_null_and_the_last_admitted_occurrence() {
        for word in [None, Some(0), Some(u64::MAX)] {
            let (bits, is_null) = pack_word(word);
            assert_eq!(unpack_word(bits, is_null), word);
        }
        assert_eq!(next_arrival(u64::MAX - 2, 2), Some(u64::MAX));
        assert_eq!(occurrence(u64::MAX - 2, 1), u64::MAX - 1);
    }

    #[test]
    fn selection_growth_stops_at_the_limit_and_the_run_retains_its_sources() {
        assert!(reserve_selection(1, 1, 2));
        assert!(!reserve_selection(1, 2, 2));
        assert!(!reserve_selection(2, 2, 2));
        assert_eq!(remaining_charge(3, 10), 286);
        assert_eq!(remaining_charge(usize::MAX, 2), usize::MAX);
        assert_eq!(remaining_charge(usize::MAX - 255, 1), usize::MAX);
    }

    #[test]
    fn a_rejected_page_returns_only_an_existing_slot() {
        assert_eq!(incoming_slot(Some(1), 3), Some(1));
        assert_eq!(incoming_slot(None, 3), Some(3));
        assert_eq!(batch_fate(0, 1, 3), BatchFate::Recycle);
        assert_eq!(batch_fate(0, 3, 3), BatchFate::Discard);
        assert_eq!(batch_fate(1, 3, 3), BatchFate::Retain);
        assert_eq!(released(2, 1), 1);
        assert_eq!(released(1, 2), 0);
    }

    #[test]
    fn one_incoming_slot_survives_the_growth_cap() {
        assert_eq!(source_room(0, 1), Some(2));
        assert_eq!(source_room(1, 8), Some(4));
        assert_eq!(source_room(4, 8), Some(8));
        assert_eq!(source_room(8, 8), Some(9));
        assert_eq!(source_room(9, 8), None);
        assert_eq!(source_room(usize::MAX - 1, usize::MAX - 1), Some(usize::MAX));
        assert_eq!(source_room(0, usize::MAX), None);
    }

    #[test]
    fn a_source_pays_for_new_slots_but_reserves_spares_from_their_actual_length() {
        assert_eq!(source_growth(4, 1, 8, 12), Some((4, 7, 48)));
        assert_eq!(source_growth(4, 4, 5, usize::MAX), Some((1, 1, usize::MAX)));
        assert_eq!(source_growth(4, 4, 6, usize::MAX), None);
        assert_eq!(source_growth(4, 1, 4, 12), None);
        assert_eq!(source_growth(4, 6, 5, 12), None);
    }

    #[test]
    fn a_gather_reuses_each_page_and_charges_vacant_slots() {
        let (first, append) = gather_slot(usize::MAX, 2);
        assert_eq!((first, append), (2, true));
        assert_eq!(gather_slot(first, 5), (2, false));
        assert_eq!(gather_charge(2, 8, 3, 5, 4, 8, 16), 144);
        assert_eq!(gather_charge(0, usize::MAX, 0, 0, 2, 8, 16), usize::MAX);
        assert_eq!(gather_charge(0, 0, 1, 1, 4, usize::MAX - 15, 16), usize::MAX);
        assert_eq!(charge_array(64, 4, 16), 128);
        assert_eq!(charge_array(0, 0, usize::MAX), 0);
    }

    #[test]
    fn worker_fallback_visits_the_whole_page_once() {
        assert_eq!(serial_rows(true, 5), 0);
        assert_eq!(serial_rows(false, 5), 5);
        assert_eq!(next_arrival(u64::MAX - 5, 5), Some(u64::MAX));
        assert_eq!(next_arrival(u64::MAX - 5, 6), None);
        assert!(numbers_rows(u32::MAX as usize));
        assert_eq!(first_room(1025), 1024);
        assert!(!is_full(2, 3));
        assert!(may_compact(3, 2));
        assert!(!may_compact(3, 1));
        assert_eq!(skipped(usize::MAX, 5), 5);
    }
}

/// Until the heap fills, even a row worse than its root could win a slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if kept == limit { worst } else { None },
))]
pub(super) fn cutoff_step<T>(worst: Option<T>, kept: usize, limit: usize) -> Option<T> {
    if is_full(kept, limit) { worst } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_partial_heap_never_prunes_a_worker_row() {
    assert_eq!(cutoff_step(Some(5), 1, 2), None);
    assert_eq!(cutoff_step(Some(5), 2, 2), Some(5));
    assert_eq!(cutoff_step::<u8>(None, 0, 0), None);
}

/// Only inspect a suffix with a valid pivot and a strictly larger prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (limit > 0 && len > 2 * limit),
        out matches Some(split) ==> split < len && split > limit && split + limit == len,
))]
pub(super) fn suffix_pivot(len: usize, limit: usize) -> Option<usize> {
    if limit == 0 || len <= limit { return None; }
    let split = len - limit;
    if split > limit { Some(split) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ((row < split && !after) || (row >= split && after)),
))]
pub(super) fn violates_suffix(row: usize, split: usize, after: bool) -> bool {
    after != (row < split)
}

#[test]
fn suffix_pruning_requires_strict_separation_only_on_the_prefix_side() {
    assert_eq!(suffix_pivot(3, 0), None);
    assert_eq!(suffix_pivot(4, 2), None);
    assert_eq!(suffix_pivot(5, 2), Some(3));
    assert_eq!(suffix_pivot(usize::MAX, usize::MAX), None);
    assert!(violates_suffix(2, 3, false));
    assert!(!violates_suffix(2, 3, true));
    assert!(!violates_suffix(3, 3, false));
    assert!(violates_suffix(4, 3, true));
    assert_eq!(pruned_rows(3, None), 3);
    assert_eq!(pruned_rows(3, Some(0)), 0);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        violation is Some ==> out == 0,
        violation is None ==> out == split,
))]
pub(super) fn pruned_rows(split: usize, violation: Option<usize>) -> usize {
    match violation { Some(_) => 0, None => split }
}
