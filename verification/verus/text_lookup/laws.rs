use crate::text_lookup::under;
use crate::text_order::texts_are_ordered;
use std::collections::BTreeMap;
use vstd::prelude::*;

verus! {

// LAW: a map that was given one name answers its value under that name, and nothing under any other.
pub fn one_name_is_found_and_no_other(held: String, value: u64, name: &str) -> (out: Option<u64>)
    ensures out == if held@ == name@ { Some(value) } else { None::<u64> },
{
    proof { texts_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<String, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match under(&map, name) {
        Some(value) => Some(*value),
        None => None,
    }
}

}
