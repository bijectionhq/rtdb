//! What masks may say of the rows of a table while the rows of some entries lie in the ledger alone.

use std::collections::BTreeMap;

use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp}, prelude::*, std_specs::btree::*};

use crate::{
    byte_order_keys::arrays_are_ordered, id::TableRef, identity_order::tables_are_ordered, left_step::answered,
    left_walk::{LeftInLedger, LeftKey, LeftOut, all_left, each_once, first_left, lies, listed_from, orderly},
};

verus! {

/// Masks whose maps were built under the order of their keys.
spec fn built(held: &BTreeMap<LeftKey, LeftOut>) -> bool {
    btree_map_inv(held) && forall|key: LeftKey| #[trigger] held@.contains_key(key) ==> btree_set_inv(&held@[key].positions)
}

proof fn left_entries_are_ordered()
    ensures obeys_cmp::<LeftKey>(), obeys_cmp::<u64>(),
{
    broadcast use group_laws_cmp;
    arrays_are_ordered::<16>();
    tables_are_ordered();
}

/// LEFT-ENTRIES-1: the masks give the rows of a table as all that erases named only if the question is about no entry of the table
/// whose rows they left out. Otherwise the answer is such an entry.
fn no_row_counts_as_never_erased_over_a_left_entry<R, F: Fn(LeftInLedger) -> bool>(
    held: &BTreeMap<LeftKey, LeftOut>, table: &TableRef, asks: F, rows: R,
) -> (out: Result<R, LeftInLedger>)
    requires built(held), forall|left: LeftInLedger| #[trigger] call_requires(asks, (left,)),
    ensures
        out is Ok ==> forall|key: LeftKey, position: u64| #[trigger] lies(held@, key, position) && key.1 == *table
            ==> call_ensures(asks, (LeftInLedger { issuer: key.0, position },), false),
        out matches Err(left) ==> call_ensures(asks, (left,), true)
            && exists|key: LeftKey| #[trigger] lies(held@, key, left.position) && key.0 == left.issuer
                && key.1.schema@ == table.schema@ && key.1.table@ == table.table@,
{
    proof { left_entries_are_ordered(); }
    let asks_g = Ghost(asks);
    let about = |of: &TableRef, left: LeftInLedger| -> (said: bool)
        ensures
            said ==> of.schema@ == table.schema@ && of.table@ == table.table@ && call_ensures(asks_g@, (left,), true),
            !said ==> *of != *table || call_ensures(asks_g@, (left,), false),
    { if *of == *table { asks(left) } else { false } };
    let left = first_left(held, about);
    proof {
        if left is None {
            assert forall|key: LeftKey, position: u64| #[trigger] lies(held@, key, position) && key.1 == *table
                implies call_ensures(asks, (LeftInLedger { issuer: key.0, position },), false) by {
                assert(call_ensures(about, (&key.1, LeftInLedger { issuer: key.0, position }), false));
            }
        }
    }
    answered(left, rows)
}

/// LEFT-ENTRIES-2: the list and the question tell the same. Where the list has an entry, the question about every table finds one.
fn the_list_and_the_question_agree(held: &BTreeMap<LeftKey, LeftOut>) -> (out: (usize, bool))
    requires built(held),
    ensures (out.0 == 0) == !out.1,
{
    proof { left_entries_are_ordered(); }
    let list = all_left(held);
    let every = |_of: &TableRef, _left: LeftInLedger| -> (said: bool) ensures said { true };
    let found = first_left(held, every);
    proof {
        if found is None && list@.len() > 0 {
            let key = (list@[0].1.issuer, *list@[0].0);
            assert(lies(held@, key, list@[0].1.position));
            assert(call_ensures(every, (&key.1, LeftInLedger { issuer: key.0, position: list@[0].1.position }), false));
        }
        if let Some(left) = found {
            let key = choose|key: LeftKey| #[trigger] lies(held@, key, left.position) && key.0 == left.issuer
                && call_ensures(every, (&key.1, left), true);
            assert(listed_from(list@, 0, key, left.position));
        }
    }
    (list.len(), found.is_some())
}

/// LEFT-ENTRIES-3: an entry that names rows of two tables is told for each, and no table is told of it twice.
proof fn an_entry_is_told_once_for_a_table(list: Seq<(&TableRef, LeftInLedger)>, i: int, j: int)
    requires each_once(list, 0), 0 <= i < list.len(), 0 <= j < list.len(), list[i].1 == list[j].1, *list[i].0 == *list[j].0,
    ensures i == j,
{
}

}
