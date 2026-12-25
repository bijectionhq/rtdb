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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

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
}
