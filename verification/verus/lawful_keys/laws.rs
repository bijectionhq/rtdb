use crate::{coord::DatabaseId, id::TableRef, identity_order::*, lookup::at, key_id::KeyId};
use crate::{database_order::databases_are_ordered, storage_keys::units_are_ordered};
use std::collections::BTreeMap;
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_concrete_eq}, prelude::*};

verus! {

// LAW: a map that was given one table answers its value under a table of the same two names, and nothing under any other.
pub fn one_table_is_found_and_no_other(held: TableRef, value: u64, key: &TableRef) -> (out: Option<u64>)
    ensures out == if one_table(held, *key) { Some(value) } else { None::<u64> },
{
    hide(table_order);
    proof { tables_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<TableRef, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

fn one_key_is_found_and_no_other<K: Ord + Copy>(held: K, value: u64, key: &K) -> (out: Option<u64>)
    requires obeys_cmp::<K>(), obeys_cmp_concrete_eq::<K>(),
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    let mut map: BTreeMap<K, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(held)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: the same of a map whose key is a database, an erasure unit or a UUID. Equal is identical there.
pub fn one_database_is_found_and_no_other(held: DatabaseId, value: u64, key: &DatabaseId) -> (out: Option<u64>)
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    proof { databases_are_ordered(); }
    one_key_is_found_and_no_other(held, value, key)
}

pub fn one_unit_is_found_and_no_other(held: KeyId, value: u64, key: &KeyId) -> (out: Option<u64>)
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    proof { units_are_ordered(); }
    one_key_is_found_and_no_other(held, value, key)
}

pub fn one_uuid_is_found_and_no_other(held: UuidKey, value: u64, key: &UuidKey) -> (out: Option<u64>)
    ensures out == if held == *key { Some(value) } else { None::<u64> },
{
    proof { uuids_are_ordered(); }
    one_key_is_found_and_no_other(held, value, key)
}

}
