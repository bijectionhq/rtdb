use crate::text_lookup::{texts_are_ordered, under};
use std::collections::BTreeMap;
use vstd::{prelude::*, std_specs::btree::*};

verus! {

// LAW: a map that holds one name answers its value under that name, and nothing under any other.
pub fn one_name_is_found_and_no_other(map: &BTreeMap<String, u64>, held: Ghost<String>, name: &str) -> (out: Option<u64>)
    requires
        texts_are_ordered(), btree_map_inv(map),
        map@.contains_key(held@),
        forall|key: String| #[trigger] map@.contains_key(key) ==> key == held@,
    ensures out == if held@@ == name@ { Some(map@[held@]) } else { None::<u64> },
{
    match under(map, name) {
        Some(value) => Some(*value),
        None => None,
    }
}

}
