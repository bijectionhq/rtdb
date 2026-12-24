use crate::byte_order_keys::{arrays_are_ordered, byte_strings_are_ordered};
use crate::lookup::at;
use std::collections::BTreeMap;
use vstd::{laws_cmp::obeys_cmp, prelude::*};

verus! {

// LAW: a map that was given one digest answers its value under that digest, and nothing under any other.
pub fn one_array_is_found_and_no_other(held: [u8; 32], value: u64, key: &[u8; 32]) -> (out: Option<u64>)
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    proof { arrays_are_ordered::<32>(); }
    let mut map: BTreeMap<[u8; 32], u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(held)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: the same of a map whose key is a string of bytes of any length.
pub fn one_byte_string_is_found_and_no_other(held: Vec<u8>, value: u64, key: &Vec<u8>) -> (out: Option<u64>)
    ensures out == if held@ == key@ { Some(value) } else { None::<u64> },
{
    proof { byte_strings_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: a key of several parts is ordered as soon as each part is.
pub proof fn an_epoch_with_a_digest_is_ordered()
    ensures obeys_cmp::<(u64, [u8; 32])>(),
{
    broadcast use vstd::laws_cmp::group_laws_cmp;
    arrays_are_ordered::<32>();
    assert(obeys_cmp::<u64>());
    assert(obeys_cmp::<[u8; 32]>());
}

}
