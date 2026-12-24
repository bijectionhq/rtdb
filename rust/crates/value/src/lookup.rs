//! What a map holds at a key.
//!
//! A lookup answers by the order of the key type, so its contract says what that order must be. It holds where the order is
//! proved: [`stands`] asks for a lawful order and a map that was built under it. For a key type whose order has no
//! specification, such as `String`, nothing is claimed.
//!
//! `verification/verus/map_lookup` mounts this file. Its law `a_number_finds_its_own_entry` shows how a caller proves the
//! premise for a key type and then reads the answer as an equality of keys.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use crate::comparison::same;
#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

#[cfg(verus_keep_ghost)]
verus! {

/// The keys have a lawful order, and the map was built under it.
pub open spec fn stands<K: Ord, V>(map: &BTreeMap<K, V>) -> bool { obeys_cmp::<K>() && btree_map_inv(map) }

}

/// What `map` holds at `key`, and nothing where it holds nothing there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stands(map) ==> match out {
        Some(value) => exists|held: K| #[trigger] map@.contains_key(held) && same(*key, held) && map@[held] == *value,
        None => forall|held: K| #[trigger] map@.contains_key(held) ==> !same(*key, held),
    },
))]
pub fn at<'a, K: Ord, V>(map: &'a BTreeMap<K, V>, key: &K) -> Option<&'a V> {
    let found = map.get(key);
    #[cfg(verus_keep_ghost)]
    proof! {
        if stands(map) {
            broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
            assert(vstd::laws_cmp::obeys_cmp::<&K>());
            if let Some(value) = found {
                let held = choose|held: K| #[trigger] map@.contains_key(held) && same(*key, held) && map@[held] == *value;
                assert(map@.contains_key(held) && same(*key, held) && map@[held] == *value);
            }
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_finds_its_own_entry_and_no_other() {
        let map = BTreeMap::from([(2_u64, "two"), (9, "nine")]);
        assert_eq!([at(&map, &2), at(&map, &9)], [Some(&"two"), Some(&"nine")]);
        assert_eq!([at(&map, &0), at(&map, &3), at(&map, &u64::MAX)], [None; 3]);
        assert_eq!(at(&BTreeMap::<u64, ()>::new(), &0), None);
    }
}
