//! Where the event with a receipt stands among the events of its commit, which ascend by their receipts.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
use rtdb_storage_encoding::algebra::cut;
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The receipt read by the same projection that the search calls.
pub(super) open spec fn receipts<T, F: Fn(&T) -> [u8; 32]>(receipt: F) -> spec_fn(T) -> [u8; 32] {
    |item: T| choose|said: [u8; 32]| #[trigger] call_ensures(receipt, (&item,), said)
}

pub(super) open spec fn ascending<T>(items: Seq<T>, of: spec_fn(T) -> [u8; 32]) -> bool {
    forall|i: int, j: int| 0 <= i < j < items.len() ==> lex::before(of(#[trigger] items[i])@, of(#[trigger] items[j])@)
}

}

/// The place of the item with the receipt `sought`. In ascending items, `None` says that no item has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|item: &T| #[trigger] call_requires(receipt, (item,)),
        forall|item: &T, a: [u8; 32], b: [u8; 32]| #[trigger] call_ensures(receipt, (item,), a)
            && #[trigger] call_ensures(receipt, (item,), b) ==> a == b,
    ensures ({
        let of = receipts(receipt);
        &&& out matches Some(at) ==> at < items@.len() && of(items@[at as int])@ == sought@
        &&& out is None && ascending(items@, of) ==> forall|i: int| 0 <= i < items@.len() ==> of(#[trigger] items@[i])@ != sought@
    }),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
pub(super) fn place_of<T, F: Fn(&T) -> [u8; 32]>(items: &[T], sought: &[u8; 32], receipt: F) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost of = receipts(receipt); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|item: &T, said: [u8; 32]| #[trigger] call_ensures(receipt, (item,), said) implies said == of(*item) by {
            assert(call_ensures(receipt, (&*item,), said));
            assert(call_ensures(receipt, (&*item,), of(*item)));
        }
    }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == lex::before(of(*item)@, sought@)))]
        |item: &T| -> bool { matches!(lex_native::compare(receipt(item).as_slice(), sought.as_slice()), Ordering::Less) }
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost below = |item: T| lex::before(of(item)@, sought@); }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ascending(items@, of) {
            assert forall|i: int, j: int| 0 <= i < j < items@.len() && below(#[trigger] items@[j]) implies
                below(#[trigger] items@[i]) by { lex::transitive(of(items@[i])@, of(items@[j])@, sought@); }
            assert(cut::descends(items@, below, 0, items@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(below) }
    let at = cut::partition_point(items, test);
    if at < items.len() {
        let there = receipt(&items[at]);
        if matches!(lex_native::compare(there.as_slice(), sought.as_slice()), Ordering::Equal) {
            #[cfg(verus_keep_ghost)]
            proof! { lex::order(there@, sought@); }
            return Some(at);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if ascending(items@, of) {
            assert forall|i: int| 0 <= i < items@.len() implies of(#[trigger] items@[i])@ != sought@ by {
                if of(items@[i])@ == sought@ {
                    lex::order(sought@, sought@);
                    assert(!below(items@[i]));
                    assert(at <= i);
                    assert(!below(items@[at as int]));
                    lex::order(of(items@[at as int])@, sought@);
                    if at < i { assert(lex::before(of(items@[at as int])@, of(items@[i])@)); }
                }
            }
        }
    }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn local_slots_are_searched_by_receipt_independently_of_their_table() {
        let slots = [(2, [1; 32]), (0, [4; 32]), (1, [9; 32])];
        assert_eq!(place_of(&slots, &[4; 32], |slot| slot.1), Some(1));
        assert_eq!(place_of(&slots, &[3; 32], |slot| slot.1), None);
    }

    #[test]
    fn a_receipt_is_found_at_its_place_and_nowhere_else() {
        let items = [[1; 32], [3; 32], [5; 32]];
        assert_eq!([1, 3, 5].map(|n| place_of(&items, &[n; 32], |item| *item)), [Some(0), Some(1), Some(2)]);
        assert_eq!([0, 2, 6].map(|n| place_of(&items, &[n; 32], |item| *item)), [None; 3]);
    }
}
