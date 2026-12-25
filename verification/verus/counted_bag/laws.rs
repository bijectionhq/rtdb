//! A bag says how many copies of each value there are, and nothing of the order in which they came.

use std::collections::BTreeMap;

use vstd::{prelude::*, std_specs::btree::*};

use crate::{bags::{adjust, an_entry_has_the_copies, consolidate_entry, copies, none_empty, all_held}, comparison::{comparison, same}, lookup::stands};

verus! {

/// COUNTED-BAG-1. Two changes of one commit in either order give each value the same copies. `one` and `other` are two copies
/// of the same bag.
fn two_changes_in_either_order<T: Ord>(
    one: &mut BTreeMap<T, i64>, other: &mut BTreeMap<T, i64>, first: (T, i64), second: (T, i64), again: (T, T),
) -> (out: bool)
    requires
        stands(old(one)), none_empty(old(one)@),
        stands(old(other)), none_empty(old(other)@),
        forall|value: T| #[trigger] copies(old(one)@, value) == copies(old(other)@, value),
        same(first.0, again.0), same(second.0, again.1),
    ensures
        out ==> forall|value: T| #[trigger] copies(final(one)@, value) == copies(final(other)@, value),
{
    proof { comparison::<T>(); }
    if consolidate_entry(one, first.0, first.1).is_err() { return false; }
    if consolidate_entry(one, second.0, second.1).is_err() { return false; }
    if consolidate_entry(other, again.1, second.1).is_err() { return false; }
    if consolidate_entry(other, again.0, first.1).is_err() { return false; }
    proof {
        assert forall|value: T| #[trigger] copies(one@, value) == copies(other@, value) by {
            assert(same(first.0, value) == same(again.0, value)) by {
                if same(first.0, value) { assert(same(again.0, first.0)); assert(same(again.0, value)); }
                if same(again.0, value) { assert(same(first.0, value)); }
            }
            assert(same(second.0, value) == same(again.1, value)) by {
                if same(second.0, value) { assert(same(again.1, second.0)); assert(same(again.1, value)); }
                if same(again.1, value) { assert(same(second.0, value)); }
            }
        }
    }
    true
}

/// COUNTED-BAG-2. A view drops a bag that has no entry. It holds nothing then, and a bag with an entry holds something.
fn an_empty_bag_holds_nothing<T: Ord>(bag: &BTreeMap<T, i64>) -> (out: bool)
    requires stands(bag), none_empty(bag@),
    ensures out == forall|value: T| #[trigger] copies(bag@, value) == 0,
{
    let empty = bag.is_empty();
    proof {
        if !empty {
            comparison::<T>();
            let key = choose|key: T| #[trigger] bag@.contains_key(key);
            assert(bag@.contains_key(key)) by {
                if forall|key: T| !#[trigger] bag@.contains_key(key) { assert(bag@ =~= Map::empty()); }
            }
            assert(same(key, key));
            an_entry_has_the_copies(bag, key, key);
            assert(copies(bag@, key) != 0);
        }
    }
    empty
}

/// COUNTED-BAG-3. A row that comes and leaves again leaves the copies of every value as they were.
fn a_row_that_leaves_leaves_nothing<T: Ord>(bag: &mut BTreeMap<T, i64>, row: T, again: T, delta: i64) -> (out: bool)
    requires stands(old(bag)), all_held(old(bag)@), same(row, again), delta > 0,
    ensures out ==> forall|value: T| #[trigger] copies(final(bag)@, value) == copies(old(bag)@, value),
{
    proof { comparison::<T>(); }
    if adjust(bag, row, delta).is_err() { return false; }
    if adjust(bag, again, -delta).is_err() { return false; }
    proof {
        assert forall|value: T| #[trigger] copies(bag@, value) == copies(old(bag)@, value) by {
            if same(row, value) { assert(same(again, row)); assert(same(again, value)); }
            if same(again, value) { assert(same(row, value)); }
        }
    }
    true
}

}
