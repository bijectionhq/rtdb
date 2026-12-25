//! Where the event with a receipt stands among the events of its commit, which ascend by their receipts.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
use rtdb_value::{algebra::cut, lex_native};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type ReceiptOf<T> = spec_fn(T) -> [u8; 32];

pub(super) open spec fn ascending<T>(items: Seq<T>, of: spec_fn(T) -> [u8; 32]) -> bool {
    forall|i: int, j: int| 0 <= i < j < items.len() ==> lex::before(of(#[trigger] items[i])@, of(#[trigger] items[j])@)
}

}

/// The place of the item with the receipt `sought`. In ascending items, `None` says that no item has it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(of): Ghost<ReceiptOf<T>>
    requires
        forall|item: &T| #[trigger] call_requires(receipt, (item,)),
        forall|item: &T, said: [u8; 32]| #[trigger] call_ensures(receipt, (item,), said) ==> said == of(*item),
    ensures
        out matches Some(at) ==> at < items@.len() && of(items@[at as int])@ == sought@,
        out is None && ascending(items@, of) ==> forall|i: int| 0 <= i < items@.len() ==> of(#[trigger] items@[i])@ != sought@,
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the index in bounds.")]
pub(super) fn place_of<T, F: Fn(&T) -> [u8; 32]>(items: &[T], sought: &[u8; 32], receipt: F) -> Option<usize> {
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
    fn a_receipt_is_found_at_its_place_and_nowhere_else() {
        let items = [[1; 32], [3; 32], [5; 32]];
        assert_eq!([1, 3, 5].map(|n| place_of(&items, &[n; 32], |item| *item)), [Some(0), Some(1), Some(2)]);
        assert_eq!([0, 2, 6].map(|n| place_of(&items, &[n; 32], |item| *item)), [None; 3]);
    }
}
