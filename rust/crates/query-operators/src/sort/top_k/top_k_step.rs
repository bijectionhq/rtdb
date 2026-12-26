//! Arrival order and source custody for bounded sort heaps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
