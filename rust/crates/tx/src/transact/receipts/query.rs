//! A query may discover a missing dependency after observing other
//! rows. Defer both positive and negative answers until all reads land.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::btree_set_insert_ensures};

/// A read-only query's answer, or the keys to prefetch before asking again.
pub enum Lookup<T, K> {
    Found(T),
    NeedReads(BTreeSet<K>),
}

/// A successful read of an empty row is still a successful read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        row matches Ok(value) ==> out == Some(value) && *final(misses) == *old(misses),
        row matches Err(key) ==> out is None && exists|added: bool|
            #[trigger] btree_set_insert_ensures(old(misses), final(misses), key, added),
))]
pub(crate) fn require<T, K: Ord>(row: Result<T, K>, misses: &mut BTreeSet<K>) -> Option<T> {
    match row {
        Ok(value) => Some(value),
        Err(key) => {
            misses.insert(key);
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if misses@.len() == 0 {
        match result { Ok(value) => Ok(Lookup::Found(value)), Err(error) => Err(error) }
    } else { Ok(Lookup::NeedReads(misses)) },
))]
pub(super) fn answer<T, E, K>(result: Result<T, E>, misses: BTreeSet<K>) -> Result<Lookup<T, K>, E> {
    if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
    match result {
        Ok(value) => Ok(Lookup::Found(value)),
        Err(error) => Err(error),
    }
}
