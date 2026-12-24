//! What a map of named entries holds under a name.
//!
//! The key is found by its borrowed form, `str` for `String`. The standard library's specification gives neither of them an
//! order, so the contract names what it takes for granted ([`texts_are_ordered`]) and a caller can't prove it.
//! `verification/verus/text_lookup` mounts this file.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::{btree::*, cmp::OrdSpec}};

#[cfg(verus_keep_ghost)]
verus! {

/// Texts have a lawful order, a `String` is ordered as the text it holds, and only equal texts compare equal.
pub open spec fn texts_are_ordered() -> bool {
    &&& obeys_cmp::<String>()
    &&& obeys_cmp::<&str>()
    &&& borrowed_key_ordering_matches::<String, str>()
    &&& forall|a: &str, b: &str| (#[trigger] a.cmp_spec(b) is Equal) <==> a@ == b@
}

}

/// What `map` holds under `name`, and nothing where it holds nothing there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires texts_are_ordered(), btree_map_inv(map),
    ensures match out {
        Some(value) => exists|held: String| #[trigger] map@.contains_key(held) && held@ == name@ && map@[held] == *value,
        None => forall|held: String| #[trigger] map@.contains_key(held) ==> held@ != name@,
    },
))]
pub fn under<'a, V>(map: &'a BTreeMap<String, V>, name: &str) -> Option<&'a V> {
    #[cfg(verus_keep_ghost)]
    proof! { broadcast use vstd::std_specs::borrow::group_borrow_axioms; }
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
