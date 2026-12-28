//! Encoded seek bounds and the row identities recovered from secondary keys.

use rtdb_storage_encoding::key_span::after_row;
use rtdb_storage_encoding::{
    index_key::{KeyRange, ordered_component},
    row_key::split_key,
    signed_word::split_instant,
};
#[cfg(verus_keep_ghost)]
use {
    rtdb_storage_encoding::{index_key::ordered_spec, row_key::{one_row, row_key_spec}, signed_word::signed_spec},
    rtdb_value::big_endian,
    vstd::prelude::*,
};

/// The `places` entry of `place`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ordered_spec(place@),
))]
pub fn places_key(place: &[u8]) -> Vec<u8> { ordered_component(place) }

/// The `units` entry of the unit whose digest is `digest` on the row at storage key `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == digest@ + key@))]
pub fn posted_key(digest: &[u8; 32], key: &[u8]) -> Vec<u8> { rtdb_storage_encoding::key_span::unit_entry(digest, key) }

/// The storage key of the row a `units` entry names: the key after the entry's unit digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (entry@.len() > 32),
        out matches Some(key) ==> key@ == entry@.skip(32),
))]
pub fn unit_row(entry: &[u8]) -> Option<Vec<u8>> { rtdb_storage_encoding::key_span::entry_row(entry) }

/// Every key: the whole of a table or an index as one range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0@.len() == 0, out.1@.len() == 0))]
pub fn whole_range() -> KeyRange { (Vec::new(), Vec::new()) }

/// Recover the row key by removing the stamp between the ordered place and the opaque id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(row) ==> exists|p: Seq<u8>, tail: Seq<u8>|
            key@ == #[trigger] row_key_spec(p, tail) && skip <= tail.len()
                && row@ == row_key_spec(p, tail.skip(skip as int)),
        out is None ==> forall|p: Seq<u8>, tail: Seq<u8>|
            key@ == #[trigger] row_key_spec(p, tail) ==> tail.len() < skip,
))]
pub fn entry_row(key: &[u8], skip: usize) -> Option<Vec<u8>> {
    let (place, rest) = split_key(key)?;
    if rest.len() < skip {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Seq<u8>, tail: Seq<u8>| key@ == #[trigger] row_key_spec(p, tail)
                implies tail.len() < skip by {
                one_row(place@, rest@, p, tail);
            }
        }
        return None;
    }
    let (_, id) = rest.split_at(skip);
    let row = rtdb_schema::model::encode_row_key(&place, id);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(id@ =~= rest@.skip(skip as int));
        assert(row@ == row_key_spec(place@, rest@.skip(skip as int)));
    }
    Some(row)
}

/// The place, the expiry and the row id an `expires` entry names ([`super::expires_key`]).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some((place, instant, id)) ==>
            key@ == row_key_spec(place@, big_endian::bytes(signed_spec(instant)) + id@),
        out is None ==> forall|place: Seq<u8>, tail: Seq<u8>|
            key@ == #[trigger] row_key_spec(place, tail) ==> tail.len() < 8,
))]
pub fn split_expires_key(key: &[u8]) -> Option<(Vec<u8>, i64, &[u8])> {
    let (place, rest) = split_key(key)?;
    let Some((instant, id)) = split_instant(rest) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: Seq<u8>, tail: Seq<u8>| key@ == #[trigger] row_key_spec(p, tail)
                implies tail.len() < 8 by {
                one_row(place@, rest@, p, tail);
            }
        }
        return None;
    };
    Some((place, instant, id))
}

/// The storage keys of exactly the row at `key`: a point read as a key range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == key@, out.1@ == key@.push(0u8),
))]
pub fn row_point(key: &[u8]) -> KeyRange {
    let mut start = Vec::with_capacity(key.len());
    start.extend_from_slice(key);
    #[cfg(verus_keep_ghost)]
    proof! { assert(start@ =~= key@); }
    let end = after_row(key);
    (start, end)
}
