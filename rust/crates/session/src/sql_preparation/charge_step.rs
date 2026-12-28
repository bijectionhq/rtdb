//! Retained bytes of an installed or restored SQL preparation.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::byte_sum::ByteSum;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::byte_sum::addressable;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: session_admission = RTDB.Query.ExplicitSession.definitionBytes
pub(super) open spec fn definition_bytes(name: usize, source: usize, zone: usize) -> nat {
    name as nat + source as nat + zone as nat + 1024
}

// lean-link: session_admission = RTDB.Query.ExplicitSession.withSchema
pub(super) open spec fn schema_bytes(held: usize, capacity: usize) -> nat {
    held as nat + capacity as nat + 32
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == addressable(definition_bytes(name, source, zone)),
))]
pub(super) fn definition(name: usize, source: usize, zone: usize) -> Option<usize> {
    let base = ByteSum::of(name).plus(source).plus(zone).plus(1024);
    #[cfg(verus_keep_ghost)]
    proof! { assert(base.stands_for(definition_bytes(name, source, zone))); }
    base.get()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == addressable(schema_bytes(held, capacity)),
))]
pub(super) fn with_schema(held: usize, capacity: usize) -> Option<usize> {
    let total = ByteSum::of(held).plus(capacity).plus(32);
    #[cfg(verus_keep_ghost)]
    proof! { assert(total.stands_for(schema_bytes(held, capacity))); }
    total.get()
}

#[cfg(test)]
#[test]
fn each_search_path_entry_charges_its_capacity_and_slot_up_to_the_last_byte() {
    let held = definition(2, 8, 3).unwrap();
    assert_eq!(held, 1037);
    assert_eq!(with_schema(held, 0), Some(1069));
    assert_eq!(with_schema(1069, 5), Some(1106));
    assert_eq!(definition(0, usize::MAX - 1025, 1), Some(usize::MAX));
    assert_eq!(definition(1, usize::MAX - 1025, 1), None);
    assert_eq!(definition(1, usize::MAX, 0), None);
    assert_eq!(with_schema(usize::MAX - 33, 1), Some(usize::MAX));
    assert_eq!(with_schema(usize::MAX - 33, 2), None);
    assert_eq!(with_schema(usize::MAX, 1), None);
}
