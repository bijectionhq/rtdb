//! Read the receipt map once. A missing slot carries the complete
//! prefetch identity back to the caller, including ownership and place.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::{btree_map_get_ensures, btree_map_insert_ensures}};

pub(super) type Slot<A> = (A, Option<[u8; 32]>, Vec<u8>);

/// One inline map entry plus the owned key bytes. Event storage is
/// charged separately as the reader delivers each event.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as nat == if key@.len() + vstd::layout::size_of::<(Slot<A>, T)>() <= usize::MAX {
        key@.len() + vstd::layout::size_of::<(Slot<A>, T)>()
    } else { usize::MAX as nat },
))]
pub(super) fn retained_bytes<A, T>(key: &[u8]) -> usize {
    std::mem::size_of::<(Slot<A>, T)>().saturating_add(key.len())
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn retrieved<T, K>(result: Result<T, K>) -> Option<T> {
    match result { Ok(value) => Some(value), Err(_) => None }
}

pub(super) open spec fn read_as<A: Ord, T>(
    rows: &BTreeMap<Slot<A>, T>, anchor: A, namespace: Option<[u8; 32]>, key: Seq<u8>,
    slot: Slot<A>, result: Result<&T, Slot<A>>,
) -> bool {
    &&& slot.0 == anchor
    &&& slot.1 == namespace
    &&& slot.2@ == key
    &&& btree_map_get_ensures(rows, &slot, retrieved(result))
    &&& result matches Err(missing) ==> missing == slot
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == anchor, out.1 == namespace, out.2@ == key@,
))]
fn address<A>(anchor: A, namespace: Option<[u8; 32]>, key: &[u8]) -> Slot<A> {
    let mut bytes = Vec::with_capacity(key.len());
    bytes.extend_from_slice(key);
    (anchor, namespace, bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures exists|slot: Slot<A>, replaced: Option<T>|
        slot.0 == anchor && slot.1 == namespace && slot.2@ == key@
        && #[trigger] btree_map_insert_ensures(old(rows), final(rows), slot, value, replaced),
))]
pub(super) fn store<A: Ord, T>(
    rows: &mut BTreeMap<Slot<A>, T>, anchor: A, namespace: Option<[u8; 32]>, key: &[u8], value: T,
) {
    rows.insert(address(anchor, namespace, key), value);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures exists|slot: Slot<A>| #[trigger] read_as(rows, anchor, namespace, key@, slot, out),
))]
pub(super) fn probe<'a, A: Ord, T>(
    rows: &'a BTreeMap<Slot<A>, T>, anchor: A, namespace: Option<[u8; 32]>, key: &[u8],
) -> Result<&'a T, Slot<A>> {
    let slot = address(anchor, namespace, key);
    let result = match rows.get(&slot) {
        Some(value) => Ok(value),
        None => Err(slot),
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(btree_map_get_ensures(rows, &slot, retrieved(result)));
        assert(read_as(rows, anchor, namespace, key@, slot, result));
    }
    result
}
