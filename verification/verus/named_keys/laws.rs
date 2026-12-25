use crate::{
    bound_key::{BoundKey, bounds_are_ordered, one_bound}, byte_order_keys::byte_strings_are_ordered, lookup::at,
    at_order::instants_are_ordered, scan::At, table_name::{TableName, names_are_ordered, one_name}, text_order::texts_are_ordered,
};
use std::collections::BTreeMap;
use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp, obeys_cmp_concrete_eq}, prelude::*};

verus! {

// LAW: a map that was given one table answers its value under a table of the same two names, and nothing under any other.
pub fn one_table_is_found_and_no_other(held: TableName, value: u64, key: &TableName) -> (out: Option<u64>)
    ensures out == if one_name(held, *key) { Some(value) } else { None::<u64> },
{
    proof { names_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<TableName, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: a charge that a batch keeps under a bound is found under the same table, index and scope, and under no other bound.
pub fn one_bound_is_found_and_no_other(held: BoundKey, value: u64, key: &BoundKey) -> (out: Option<u64>)
    ensures out == if one_bound(held, *key) { Some(value) } else { None::<u64> },
{
    proof { bounds_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<BoundKey, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: the change of a timed bound is kept at its own instant.
pub fn one_instant_is_found_and_no_other(held: At, value: u64, key: &At) -> (out: Option<u64>)
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    proof { instants_are_ordered(); assert(obeys_cmp_concrete_eq::<At>()); }
    let mut map: BTreeMap<At, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(held)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: the keys that the commit judge hands to `told::Told` and to `sweep_page::runs` meet what these ask of a key: a table, a
// row with its table, a deadline with its row, and a row as a sweep lends it.
pub proof fn the_judge_asks_with_lawful_keys()
    ensures
        obeys_cmp::<TableName>(),
        obeys_cmp::<(TableName, Vec<u8>)>(),
        obeys_cmp::<(TableName, Vec<u8>, String)>(),
        obeys_cmp::<(&TableName, &[u8])>(),
{
    broadcast use group_laws_cmp;
    names_are_ordered();
    texts_are_ordered();
    byte_strings_are_ordered();
    assert(obeys_cmp::<&TableName>());
}

}
