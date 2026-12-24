use crate::comparison::same;
use crate::lookup::{at, stands};
use std::collections::BTreeMap;
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*, std_specs::btree::*};

verus! {

/// The order of a number is lawful, and numbers that compare equal are one number.
pub proof fn numbers_are_ordered()
    ensures obeys_cmp::<u64>(), obeys_cmp_concrete_eq::<u64>(),
{
    reveal(obeys_cmp);
    reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
    reveal(vstd::laws_cmp::obeys_cmp_ord);
    reveal(obeys_cmp_concrete_eq);
}

// LAW: a map keyed by a number answers what it holds at exactly that number.
pub fn a_number_finds_its_own_entry<V>(map: &BTreeMap<u64, V>, key: u64) -> (out: Option<&V>)
    requires btree_map_inv(map),
    ensures
        out is Some <==> map@.contains_key(key),
        out matches Some(value) ==> *value == map@[key],
{
    proof { numbers_are_ordered(); }
    let out = at(map, &key);
    proof {
        assert forall|held: u64| same(key, held) == (key == held) by {}
        if map@.contains_key(key) && out is None { assert(same(key, key)); }
    }
    out
}

}
