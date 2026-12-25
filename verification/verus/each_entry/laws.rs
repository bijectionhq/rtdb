//! What a rule for one entry gives for a whole map, once a walk asks it about each.

use std::collections::BTreeMap;

use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

use crate::each_step::{each_counts_once, each_entry, each_is_served, entries_of, led, serves_each};

verus! {

/// EACH-ENTRY-1: what the step gives the entry that it takes, and never takes away, every entry of the map has at the end. So a
/// rule that is proved of one table holds of all.
fn a_rule_for_one_entry_holds_for_every_one<'a, K: Ord, V, A, E, F: Fn(A, (&'a K, &'a V)) -> Result<A, E>>(
    map: &'a BTreeMap<K, V>, start: A, step: F, Ghost(served): Ghost<spec_fn((&'a K, &'a V), A) -> bool>,
) -> (out: Result<A, E>)
    requires
        obeys_cmp::<K>(), btree_map_inv(map), serves_each(step, served),
        forall|state: A, entry: (&'a K, &'a V)| #[trigger] call_requires(step, (state, entry)),
    ensures out matches Ok(end) ==> forall|key: K| #[trigger] map@.contains_key(key) ==> served((&key, &map@[key]), end),
{
    let out = each_entry(map, start, step);
    proof {
        if out is Ok {
            let end = out->Ok_0;
            let items = choose|items: Seq<(&'a K, &'a V)>| #[trigger] led(step, start, end, items) && entries_of(items, map@);
            each_is_served(step, start, end, items, served);
            assert forall|key: K| #[trigger] map@.contains_key(key) implies served((&key, &map@[key]), end) by {
                let i = choose|i: int| 0 <= i < items.len() && *(#[trigger] items[i]).0 == key;
                assert(items[i] == (&key, &map@[key]));
            }
        }
    }
    out
}

/// EACH-ENTRY-2: the step is asked as often as the map has entries. With EACH-ENTRY-1, no entry is asked about twice.
fn the_step_is_asked_once_for_each_entry<K: Ord, V>(map: &BTreeMap<K, V>) -> (out: Result<u64, ()>)
    requires obeys_cmp::<K>(), btree_map_inv(map),
    ensures out matches Ok(asked) ==> asked == map@.dom().len(),
{
    let step = |asked: u64, _entry: (&K, &V)| -> (next: Result<u64, ()>)
        ensures next matches Ok(next) ==> next == asked + 1
    { if asked < u64::MAX { Ok(asked + 1) } else { Err(()) } };
    let out = each_entry(map, 0u64, step);
    proof {
        if out is Ok {
            let asked = out->Ok_0;
            let items = choose|items: Seq<(&K, &V)>| #[trigger] led(step, 0u64, asked, items) && entries_of(items, map@);
            each_counts_once(step, 0u64, asked, items, |asked: u64| asked as int);
        }
    }
    out
}

}
