//! An ordered tuple prefix followed by its remaining sort key.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::index_key::ordered_spec;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: change_posting = RTDB.Core.ChangePosting.rowKey
pub open spec fn row_key_spec(prefix: Seq<u8>, id: Seq<u8>) -> Seq<u8> {
    ordered_spec(prefix) + id
}

/// The key of some row at `prefix`.
// lean-link: change_posting = RTDB.Core.ChangePosting.IsAt
pub open spec fn is_at(key: Seq<u8>, prefix: Seq<u8>) -> bool {
    exists|id: Seq<u8>| key == #[trigger] row_key_spec(prefix, id)
}

pub proof fn one_row(prefix: Seq<u8>, id: Seq<u8>, other: Seq<u8>, second: Seq<u8>)
    requires row_key_spec(prefix, id) == row_key_spec(other, second),
    ensures prefix == other, id == second,
{
    crate::index_key::component_read_back(prefix, id);
    crate::index_key::component_read_back(other, second);
}
}

/// Replace a scratch buffer with one storage key.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(key)@ == row_key_spec(prefix@, id@)))]
pub fn row_key_into(prefix: &[u8], id: &[u8], key: &mut Vec<u8>) {
    key.clear();
    crate::index_key::ordered_bytes(prefix, key);
    key.extend_from_slice(id);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= row_key_spec(prefix@, id@)); }
}

/// The prefix and id a storage key names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(named) ==> key@ == row_key_spec(named.0@, named.1@),
        out is None ==> forall|prefix: Seq<u8>, id: Seq<u8>| key@ == #[trigger] row_key_spec(prefix, id) ==> false,
))]
pub fn split_key(key: &[u8]) -> Option<(Vec<u8>, &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! {
        crate::index_key::component_is_its_form(key@);
        assert forall|prefix: Seq<u8>, id: Seq<u8>| key@ == #[trigger] row_key_spec(prefix, id) implies
            crate::index_key::component_of(key@) is Some by {
            crate::index_key::component_read_back(prefix, id);
        }
    }
    crate::index_key::split_ordered_component(key)
}
