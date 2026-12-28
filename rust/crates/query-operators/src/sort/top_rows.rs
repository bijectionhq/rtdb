//! The step of a bounded selection: which rows stay among the first `limit`.
//!
//! The kept rows are a heap with the last of them at the root ([`rtdb_storage_encoding::algebra::heap`] under the reversed order), so
//! a row is refused or it takes the root's place. While fewer than `limit` rows are kept they stand in no order.
//! `verification/verus/top_rows` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::heap;

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::heap::{Order, all_valid, chained, comparable, compares, lawful, least, matches_order, no_later, ordered_from, reads, root_is_least};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What became of an offered row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Offer<T> {
    /// It is kept and no other row leaves.
    Kept,
    /// It is kept and this row leaves.
    Replaced(T),
    /// It is not kept.
    Refused,
}

/// A survivor's position changes on compaction, its order does not.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct HeapItem {
    pub(super) batch: u32,
    pub(super) row: u32,
    /// Arrival position breaks ties between equal keys.
    pub(super) seq: u64,
    /// The word of the first key.
    pub(super) word: Option<u64>,
}

/// The incoming page gains a survivor only on insertion or eviction from a different page.
/// Only the latter removes a reference from a retained source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match offer {
        Offer::Refused => out == Some((held, None)),
        Offer::Kept => (out is Some <==> held < usize::MAX)
            && (out matches Some((count, page)) ==> count == held + 1 && page is None),
        Offer::Replaced(old_row) => if old_row.batch == incoming {
            out == Some((held, None))
        } else {
            (out is Some <==> held < usize::MAX)
                && (out matches Some((count, page)) ==> count == held + 1 && page == Some(old_row.batch))
        },
    },
))]
pub(super) fn account_offer(held: usize, incoming: u32, offer: Offer<HeapItem>) -> Option<(usize, Option<u32>)> {
    let evicted = match offer {
        Offer::Refused => return Some((held, None)),
        Offer::Replaced(gone) if gone.batch == incoming => return Some((held, None)),
        Offer::Replaced(gone) => Some(gone.batch),
        Offer::Kept => None,
    };
    match held.checked_add(1) {
        Some(count) => Some((count, evicted)),
        None => None,
    }
}

/// A source may be recycled exactly when its last reference leaves.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Eviction { Vacant, Keep(usize), Release }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Vacant <==> remaining == 0,
    out is Release <==> remaining == 1,
    out is Keep <==> remaining > 1,
    out matches Eviction::Keep(count) ==> count > 0 && count + 1 == remaining,
))]
pub(super) fn evict(remaining: usize) -> Eviction {
    match remaining {
        0 => Eviction::Vacant,
        1 => Eviction::Release,
        _ => Eviction::Keep(remaining - 1),
    }
}

/// The gather writes survivors to page zero, in heap order.
/// If the row indices would not fit, leave the original page references intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> old(items)@.len() <= u32::MAX,
    !out ==> final(items)@ == old(items)@,
    final(items)@.len() == old(items)@.len(),
    out ==> forall|i: int| 0 <= i < old(items)@.len() ==> {
        let item = #[trigger] final(items)@[i];
        item.batch == 0 && item.row == i && item.seq == old(items)@[i].seq && item.word == old(items)@[i].word
    },
))]
pub(super) fn compact_positions(items: &mut [HeapItem]) -> bool {
    if items.len() > u32::MAX as usize { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len() <= u32::MAX,
            items@.len() == old(items)@.len(),
            forall|i: int| 0 <= i < at ==> {
                let item = #[trigger] items@[i];
                item.batch == 0 && item.row == i && item.seq == old(items)@[i].seq && item.word == old(items)@[i].word
            },
            forall|i: int| at <= i < items@.len() ==> #[trigger] items@[i] == old(items)@[i],
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        let item = items[at];
        items[at] = HeapItem { batch: 0, row: at as u32, seq: item.seq, word: item.word };
        at += 1;
    }
    true
}

#[cfg(verus_keep_ghost)]
verus! {

/// At most `limit` rows are kept, and once there are `limit` of them the last one is at the root. `order` puts the later
/// row first.
pub open spec fn bounded<T, K>(order: Order<T, K>, kept: Seq<T>, limit: nat) -> bool {
    &&& all_valid(order, kept)
    &&& kept.len() <= limit
    &&& kept.len() == limit ==> ordered_from(order, kept, 0)
}

/// Offering `item` turns `before` into `after`. A row that is refused or leaves stands no earlier than every kept one.
pub open spec fn offered<T, K>(order: Order<T, K>, before: Seq<T>, limit: nat, item: T, after: Seq<T>, out: Offer<T>) -> bool {
    match out {
        Offer::Kept => before.len() < limit && after.to_multiset() =~= before.to_multiset().insert(item),
        Offer::Replaced(gone) => {
            &&& before.len() == limit && before.contains(gone)
            &&& after.to_multiset() =~= before.to_multiset().remove(gone).insert(item)
            &&& least(order, gone, before) && least(order, gone, after)
        },
        Offer::Refused => before.len() == limit && after == before && least(order, item, before),
    }
}

}

/// Offers `item` to the first `limit` rows. `later` tells when the left key stands after the right one.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        0 < limit,
        old(kept)@.len() <= limit,
        forall|i: int| 0 <= i < old(kept)@.len() ==> #[trigger] call_requires(key_of, (old(kept)@[i],)),
        call_requires(key_of, (item,)),
        forall|left: K, right: K| #[trigger] call_requires(later, (left, right)),
    ensures
        forall|order: Order<T, K>|
            #[trigger] matches_order(key_of, later, order) && bounded(order, old(kept)@, limit as nat) && (order.valid)(item) ==> {
                &&& bounded(order, final(kept)@, limit as nat)
                &&& offered(order, old(kept)@, limit as nat, item, final(kept)@, out)
            },
))]
pub fn offer<T: Copy, K: Copy, F: Fn(T) -> K + Copy, P: Fn(K, K) -> bool + Copy>(
    kept: &mut Vec<T>, limit: usize, item: T, key_of: F, later: P,
) -> Offer<T> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = kept@; }
    if kept.len() < limit {
        kept.push(item);
        #[cfg(verus_keep_ghost)]
        proof! {
            before.to_multiset_ensures();
            assert(kept@ =~= before.push(item));
        }
        if kept.len() == limit {
            #[cfg(verus_keep_ghost)]
            proof_with! { Ghost(Order { valid: |_x: T| false, key: |_x: T| arbitrary(), no_later: |_a: K, _b: K| true }) }
            heap::arrange(kept, key_of, later);
        }
        return Offer::Kept;
    }
    let last = kept[0];
    if !later(key_of(last), key_of(item)) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|order: Order<T, K>|
                #[trigger] matches_order(key_of, later, order) && bounded(order, before, limit as nat) && (order.valid)(item)
                implies least(order, item, before) by {
                assert((order.valid)(before[0]));
                root_is_least(order, before);
                comparable(order, last, item);
                assert forall|i: int| 0 <= i < before.len() implies no_later(order, item, #[trigger] before[i]) by {
                    chained(order, item, last, before[i]);
                }
            }
        }
        return Offer::Refused;
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(Order { valid: |_x: T| false, key: |_x: T| arbitrary(), no_later: |_a: K, _b: K| true }) }
    let gone = heap::replace_least(kept, Some(item), key_of, later);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(before.contains(before[0]));
        before.to_multiset_ensures();
        kept@.to_multiset_ensures();
        assert(before.to_multiset().count(gone) > 0);
        assert forall|order: Order<T, K>|
            #[trigger] matches_order(key_of, later, order) && bounded(order, before, limit as nat) && (order.valid)(item) implies {
            &&& bounded(order, kept@, limit as nat)
            &&& offered(order, before, limit as nat, item, kept@, Offer::Replaced(gone))
        } by {
            assert((order.valid)(before[0]));
            root_is_least(order, before);
            comparable(order, last, item);
        }
    }
    Offer::Replaced(gone)
}

/// Every key must bind to a column and an order term, and one slot must remain for the incoming batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < limit < u32::MAX && types > 0 && types == terms && types == columns),
))]
pub(crate) fn heap_layout(limit: usize, types: usize, terms: usize, columns: usize) -> bool {
    limit != 0 && limit < u32::MAX as usize && types != 0 && types == terms && types == columns
}

/// Charge retained rows, the complete key layout and the fixed heap overhead before allocating.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> rows * item + keys * key + 512 <= usize::MAX,
        out matches Some(bytes) ==> bytes == rows * item + keys * key + 512,
))]
pub(crate) fn heap_bytes(rows: usize, item: usize, keys: usize, key: usize) -> Option<usize> {
    let payload = match rows.checked_mul(item) {
        Some(bytes) => bytes,
        None => return None,
    };
    let layout = match keys.checked_mul(key) {
        Some(bytes) => bytes,
        None => return None,
    };
    match payload.checked_add(layout) {
        Some(total) => total.checked_add(512),
        None => None,
    }
}

/// Grow the selection geometrically, with room for at least sixteen rows unless the limit is smaller.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= limit,
        used < limit ==> used < out,
        out == if limit <= 16 || limit <= used * 2 { limit as int }
            else if used < 8 { 16int } else { used * 2 },
))]
pub(crate) fn selection_capacity(used: usize, limit: usize) -> usize {
    if limit <= 16 { return limit; }
    if used < 8 { return 16; }
    match used.checked_mul(2) {
        Some(next) if next < limit => next,
        _ => limit,
    }
}

/// A full set of worker heaps must fit the input, using the saturating product at the address bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> workers > 1 && limit <= 65536 && (rows == usize::MAX || limit * workers <= rows),
))]
pub(crate) fn parallel_selection(workers: usize, limit: usize, rows: usize) -> bool {
    if workers <= 1 || limit > 65_536 { return false; }
    match limit.checked_mul(workers) {
        Some(count) => count <= rows,
        None => rows == usize::MAX,
    }
}

/// Compact above half the budget or when more than four sources hold more than four heaps of rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > budget / 2 || (sources > 4 && rows > limit * 4),
))]
pub(crate) fn needs_compaction(bytes: usize, budget: usize, sources: usize, rows: usize, limit: usize) -> bool {
    if bytes > budget / 2 { return true; }
    match limit.checked_mul(4) {
        Some(bound) => sources > 4 && rows > bound,
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_foreign_eviction_releases_a_source_reference() {
        let item = HeapItem { batch: 2, row: 5, seq: 42, word: Some(0) };
        assert_eq!(account_offer(1, 2, Offer::Replaced(item)), Some((1, None)));
        assert_eq!(account_offer(1, 3, Offer::Replaced(item)), Some((2, Some(2))));
        assert_eq!(account_offer(1, 3, Offer::Kept), Some((2, None)));
        assert_eq!(account_offer(1, 3, Offer::Refused), Some((1, None)));
        assert_eq!(account_offer(usize::MAX, 2, Offer::Replaced(item)), Some((usize::MAX, None)));
        assert_eq!(account_offer(usize::MAX, 3, Offer::Replaced(item)), None);
        assert_eq!(evict(2), Eviction::Keep(1));
        assert_eq!(evict(1), Eviction::Release);
        assert_eq!(evict(0), Eviction::Vacant);
    }

    #[test]
    fn compacting_in_heap_order_retains_arrivals_nulls_and_zero_words() {
        let mut items = [
            HeapItem { batch: 2, row: 5, seq: 42, word: Some(0) },
            HeapItem { batch: 1, row: 7, seq: 12, word: None },
        ];
        assert!(compact_positions(&mut items));
        assert_eq!(items, [
            HeapItem { batch: 0, row: 0, seq: 42, word: Some(0) },
            HeapItem { batch: 0, row: 1, seq: 12, word: None },
        ]);
        assert!(compact_positions(&mut []));
    }

    #[test]
    fn heap_layout_reserves_an_incoming_slot_and_charges_every_key() {
        assert!(heap_layout(u32::MAX as usize - 1, 2, 2, 2));
        assert!(!heap_layout(u32::MAX as usize, 2, 2, 2));
        assert!(!heap_layout(0, 1, 1, 1));
        assert!(!heap_layout(1, 0, 0, 0));
        assert!(!heap_layout(1, 2, 1, 2));
        assert!(!heap_layout(1, 2, 2, 1));
        assert_eq!(heap_bytes(2, 8, 3, 5), Some(543));
        assert_eq!(heap_bytes(usize::MAX - 513, 1, 1, 1), Some(usize::MAX));
        assert_eq!(heap_bytes(usize::MAX - 512, 1, 1, 1), None);
        assert_eq!(heap_bytes(usize::MAX, 2, 1, 1), None);
        assert_eq!(heap_bytes(1, 1, usize::MAX, 2), None);
        assert_eq!(heap_bytes(usize::MAX, 1, 1, 1), None);
    }

    #[test]
    fn the_kept_rows_are_the_first_of_the_sorted_input() {
        let rows: Vec<(u8, usize)> = [5, 1, 4, 1, 5, 9, 2, 6, 5, 3, 5, 0, 9, 1].into_iter().enumerate().map(|(at, key)| (key, at)).collect();
        for limit in 1..=rows.len() + 1 {
            let mut kept = Vec::new();
            let mut gone = Vec::new();
            for &row in &rows {
                match offer(&mut kept, limit, row, |row| row, |left: (u8, usize), right: (u8, usize)| left > right) {
                    Offer::Kept => {}
                    Offer::Replaced(other) => gone.push(other),
                    Offer::Refused => gone.push(row),
                }
                assert!(gone.iter().all(|gone| kept.iter().all(|kept| kept < gone)));
            }
            let mut expected = rows.clone();
            expected.sort();
            kept.sort();
            assert_eq!(kept, expected[..limit.min(rows.len())]);
            assert_eq!(kept.len() + gone.len(), rows.len());
        }
    }

    #[test]
    fn growth_and_worker_cost_saturate_at_the_address_bound() {
        assert_eq!(selection_capacity(0, 9), 9);
        assert_eq!(selection_capacity(7, 17), 16);
        assert_eq!(selection_capacity(9, 20), 18);
        assert_eq!(selection_capacity(usize::MAX - 1, usize::MAX), usize::MAX);
        assert!(parallel_selection(2, 65_536, 131_072));
        assert!(!parallel_selection(2, 65_536, 131_071));
        assert!(!parallel_selection(usize::MAX, 2, usize::MAX - 1));
        assert!(parallel_selection(usize::MAX, 2, usize::MAX));
    }

    #[test]
    fn compaction_thresholds_are_strict() {
        assert!(!needs_compaction(4, 9, 5, 16, 4));
        assert!(needs_compaction(5, 9, 0, 0, 4));
        assert!(!needs_compaction(4, 9, 4, 17, 4));
        assert!(needs_compaction(4, 9, 5, 17, 4));
        assert!(!needs_compaction(4, 9, 5, usize::MAX, usize::MAX));
    }
}
