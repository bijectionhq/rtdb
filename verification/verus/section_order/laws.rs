use crate::{SectionKey, key_order::sections_are_ordered, lookup::at};
use std::collections::BTreeMap;
use vstd::{laws_cmp::{group_laws_cmp, obeys_cmp}, prelude::*};

verus! {

// LAW: what is held of a projection is found under a key of the same table, identity and generation, and under no other one.
pub fn one_section_is_found_and_no_other(held: SectionKey, value: u64, key: &SectionKey) -> (out: Option<u64>)
    ensures out == if held.names() == key.names() { Some(value) } else { None::<u64> },
{
    proof { sections_are_ordered(); }
    let ghost given = held;
    let mut map: BTreeMap<SectionKey, u64> = BTreeMap::new();
    let _replaced = map.insert(held, value);
    proof { assert(map@.contains_key(given)); }
    match at(&map, key) {
        Some(value) => Some(*value),
        None => None,
    }
}

// LAW: an address, which is a section and the bytes of a place, is a lawful key too.
pub proof fn addresses_of_places_are_ordered()
    ensures obeys_cmp::<(SectionKey, Vec<u8>)>(),
{
    broadcast use group_laws_cmp;
    sections_are_ordered();
    crate::byte_order_keys::byte_strings_are_ordered();
}

}
