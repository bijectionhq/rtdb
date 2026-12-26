//! The step of a bounded selection: which rows stay among the first `limit`.
//!
//! The kept rows are a heap with the last of them at the root ([`rtdb_value::algebra::heap`] under the reversed order), so
//! a row is refused or it takes the root's place. While fewer than `limit` rows are kept they stand in no order.
//! `verification/verus/top_rows` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::algebra::heap;

#[cfg(verus_keep_ghost)]
use rtdb_value::algebra::heap::{Order, all_valid, chained, comparable, compares, lawful, least, matches_order, no_later, ordered_from, reads, root_is_least};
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
