//! What a map of named entries holds under a name.
//!
//! The key is found by its borrowed form, `str` for `String`. That both have one order is [`crate::text_order`].
//! `verification/verus/text_lookup` mounts this file. Its law `one_name_is_found_and_no_other` builds the map that it asks, so
//! nothing of the contract is left to a premise.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use crate::text_order::texts_are_ordered;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// What `map` holds under `name`, and nothing where it holds nothing there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_map_inv(map) ==> match out {
        Some(value) => exists|held: String| #[trigger] map@.contains_key(held) && held@ == name@ && map@[held] == *value,
        None => forall|held: String| #[trigger] map@.contains_key(held) ==> held@ != name@,
    },
))]
pub fn under<'a, V>(map: &'a BTreeMap<String, V>, name: &str) -> Option<&'a V> {
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::std_specs::borrow::axiom_string_borrow;
        texts_are_ordered();
    }
    map.get(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_finds_its_own_entry_and_no_other() {
        let map = BTreeMap::from([("cap".to_owned(), 1), ("capital".to_owned(), 2)]);
        assert_eq!([under(&map, "cap"), under(&map, "capital"), under(&map, "ca"), under(&map, "")], [Some(&1), Some(&2), None, None]);
    }
}
