//! The bytes of a typed row's storage key: its place's length, its place and its id.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The storage key of the row `id` at `place`. A length past two bytes is written as the largest one.
// lean-link: change_posting = RTDB.Core.ChangePosting.rowKey
pub open spec fn row_key_spec(place: Seq<u8>, id: Seq<u8>) -> Seq<u8> {
    let length = if place.len() < 65535 { place.len() as nat } else { 65535 };
    seq![(length / 256) as u8, (length % 256) as u8] + place + id
}
}

/// Replace a scratch buffer with one storage key.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(key)@ == row_key_spec(place@, id@)))]
pub fn row_key_into(place: &[u8], id: &[u8], key: &mut Vec<u8>) {
    key.clear();
    key.reserve(place.len().saturating_add(id.len()).saturating_add(2));
    let length = if place.len() < 65535 { place.len() } else { 65535 };
    key.push((length / 256) as u8);
    key.push((length % 256) as u8);
    key.extend_from_slice(place);
    key.extend_from_slice(id);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= row_key_spec(place@, id@)); }
}

/// The place and id a storage key names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(named) ==> key@ == row_key_spec(named.0@, named.1@) && named.0@.len() <= 65535,
        out is None ==> forall|place: Seq<u8>, id: Seq<u8>| key@ == #[trigger] row_key_spec(place, id) ==> place.len() > 65535,
))]
pub fn split_key(key: &[u8]) -> Option<(&[u8], &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! { assert forall|place: Seq<u8>, id: Seq<u8>| (#[trigger] row_key_spec(place, id)).len() >= 2 by {} }
    if key.len() < 2 { return None; }
    let length = key[0] as usize * 256 + key[1] as usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|place: Seq<u8>, id: Seq<u8>| key@ == #[trigger] row_key_spec(place, id) && place.len() <= 65535
            implies place.len() == length by {
            assert(key@[0] == (place.len() / 256) as u8 && key@[1] == (place.len() % 256) as u8);
        }
    }
    if key.len() - 2 < length { return None; }
    let place = &key[2..2 + length];
    let id = &key[2 + length..];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(length <= 65535);
        assert((length / 256) as u8 == key@[0] && (length % 256) as u8 == key@[1]);
        assert(key@ =~= row_key_spec(place@, id@));
    }
    Some((place, id))
}
