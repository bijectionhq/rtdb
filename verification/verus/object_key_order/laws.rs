use crate::{lookup::at, order::object_keys_are_ordered, path::ObjectKey};
use std::collections::BTreeMap;
use vstd::prelude::*;

verus! {

// LAW: a map that was given one object answers its value under the same text, and nothing under any other key.
pub fn one_object_is_found_and_no_other(held: ObjectKey, value: u64, key: &ObjectKey) -> (out: Option<u64>)
    ensures out == if held.raw() == key.raw() { Some(value) } else { None::<u64> },
{
    proof { object_keys_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<ObjectKey, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

}
