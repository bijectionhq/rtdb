//! An ordered tuple prefix followed by its remaining sort key.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::index_key::ordered_spec;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: change_posting = RTDB.Core.ChangePosting.rowKey
pub open spec fn row_key_spec(place: Seq<u8>, id: Seq<u8>) -> Seq<u8> {
    ordered_spec(place) + id
}

/// The key of some row at `place`.
// lean-link: change_posting = RTDB.Core.ChangePosting.IsAt
pub open spec fn is_at(key: Seq<u8>, place: Seq<u8>) -> bool {
    exists|id: Seq<u8>| key == #[trigger] row_key_spec(place, id)
}

pub proof fn one_row(place: Seq<u8>, id: Seq<u8>, other: Seq<u8>, second: Seq<u8>)
    requires row_key_spec(place, id) == row_key_spec(other, second),
    ensures place == other, id == second,
{
    crate::index_key::place_read_back(place, id);
    crate::index_key::place_read_back(other, second);
}
}

/// Replace a scratch buffer with one storage key.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(key)@ == row_key_spec(place@, id@)))]
pub fn row_key_into(place: &[u8], id: &[u8], key: &mut Vec<u8>) {
    key.clear();
    crate::index_key::ordered_bytes(place, key);
    key.extend_from_slice(id);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= row_key_spec(place@, id@)); }
}

/// The place and id a storage key names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(named) ==> key@ == row_key_spec(named.0@, named.1@),
        out is None ==> forall|place: Seq<u8>, id: Seq<u8>| key@ == #[trigger] row_key_spec(place, id) ==> false,
))]
pub fn split_key(key: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    crate::index_key::split_ordered_place(key)
}
