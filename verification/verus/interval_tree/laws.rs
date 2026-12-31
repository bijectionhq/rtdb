use core::cmp::Ordering;
use vstd::prelude::*;

use crate::{
    interval_tree::{Entry, Order, Ranked, Tree, end_key, flip, has, holds, insert, lawful, level, probe, remove, sound},
    keyset::{a_chained_position, a_mirrored_position, between},
    position::{self, Keys},
};

verus! {

/// Positions of an ordered listing under the keys of one order.
#[verifier::reject_recursive_types(V)]
pub(crate) ghost struct Positions<V> { pub keys: Keys<V> }

impl<V> Ranked<Vec<V>> for Positions<V> {
    open spec fn rank(&self, a: Vec<V>, b: Vec<V>) -> Ordering { between(self.keys, a@, b@) }
}

/// The tree's premise holds of positions wherever the order of one value is lawful, which `join_key` proves of every value.
pub(crate) proof fn positions_serve_as_bounds<V>(by: Positions<V>)
    requires position::lawful(by.keys.ord),
    ensures lawful::<Vec<V>, Positions<V>>(by),
{
    reveal(lawful);
    assert forall|a: Vec<V>, b: Vec<V>| #[trigger] by.rank(a, b) == flip(by.rank(b, a)) by {
        a_mirrored_position(by.keys, a@, b@);
    }
    assert forall|a: Vec<V>, b: Vec<V>, c: Vec<V>|
        #[trigger] by.rank(a, b) != Ordering::Greater && #[trigger] by.rank(b, c) != Ordering::Greater implies
            by.rank(a, c) != Ordering::Greater
            && ((by.rank(a, c) == Ordering::Equal) == (by.rank(a, b) == Ordering::Equal && by.rank(b, c) == Ordering::Equal)) by {
        a_mirrored_position(by.keys, a@, b@);
        a_mirrored_position(by.keys, b@, c@);
        a_mirrored_position(by.keys, a@, c@);
        a_chained_position(by.keys, c@, b@, a@);
    }
}

/// A probe still finds an interval after edits at other starts or under other ids.
pub(crate) fn what_was_added_is_found<T, O: Order<T>>(
    by: &O, tree: Tree<T>, entry: Entry<T>, other: Entry<T>, gone: Entry<T>, key: &T,
) -> (out: Vec<u64>)
    requires
        lawful::<T, O>(*by), sound(*by, tree), holds(*by, entry, *key),
        !level(*by, entry, other), !level(*by, entry, gone),
    ensures out@.contains(entry.id),
{
    let first = Some(insert(by, tree, entry));
    assert(has(first, entry));
    let second = Some(insert(by, first, other));
    assert(has(second, entry));
    let last = remove(by, second, &gone);
    assert(has(last, entry));
    let mut found: Vec<u64> = Vec::new();
    probe(by, &last, key, &mut found);
    assert(found@.contains(entry.id));
    found
}

/// Removal clears the id at this start, regardless of the end, and preserves every other entry.
pub(crate) fn what_was_removed_is_gone<T, O: Order<T>>(by: &O, tree: Tree<T>, entry: Entry<T>) -> (out: Tree<T>)
    requires lawful::<T, O>(*by), sound(*by, tree),
    ensures
        !(has(out, entry)),
        forall|e: Entry<T>| #[trigger] has(out, e) == (has(tree, e) && !level(*by, e, entry)),
{
    proof {
        if entry.after is Some {
            reveal(lawful);
            let start = end_key(&entry.after->0);
            assert(by.rank(start, start) == flip(by.rank(start, start)));
        }
        assert(level(*by, entry, entry));
    }
    remove(by, tree, &entry)
}

}
