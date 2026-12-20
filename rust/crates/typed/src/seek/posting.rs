//! A put, delete and erase all publish the row identity at the batch position.

#![allow(unexpected_cfgs)]

use rtdb_value::index_key::ordered_bytes;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::ordered_spec;

/// One index entry a batch writes. Every entry names the `place` of the row it indexes: where its table is placed
/// (SHARD-v2), the entry lies at that place, as the row does.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub enum Entry<Table> {
    /// Puts the entry at `key` of `index`, naming the row at storage key `row`.
    Put { index: Table, key: Vec<u8>, row: Vec<u8>, place: Vec<u8> },
    /// Erases the entry at `key` of `index`.
    Erase { index: Table, key: Vec<u8>, place: Vec<u8> },
    /// Ends the entry at `key` of `index` from the batch on, as a delete ends a row: reads at earlier cuts keep it.
    End { index: Table, key: Vec<u8>, place: Vec<u8> },
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn position_spec(position: nat) -> Seq<u8> {
    seq![
        (position / 72057594037927936) as u8, (position / 281474976710656) as u8,
        (position / 1099511627776) as u8, (position / 4294967296) as u8,
        (position / 16777216) as u8, (position / 65536) as u8,
        (position / 256) as u8, position as u8,
    ]
}

pub open spec fn changes_key_spec(place: Seq<u8>, position: u64, id: Seq<u8>) -> Seq<u8> {
    ordered_spec(place) + position_spec(position as nat) + id
}

/// What the final mandatory entry publishes. The caller chooses the changes index.
pub open spec fn published_spec<Table>(
    changes: Table, place: Seq<u8>, position: u64, id: Seq<u8>, storage_key: Seq<u8>,
    index: Table, key: Seq<u8>, row: Seq<u8>, at_place: Seq<u8>,
) -> bool {
    index == changes && key == changes_key_spec(place, position, id)
        && row == storage_key && at_place == place
}
}

/// The `changes` entry of the row `id` at `place` for the batch at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == changes_key_spec(place@, position, id@),
))]
pub fn changes_key(place: &[u8], position: u64, id: &[u8]) -> Vec<u8> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((position >> 56) == position / 72057594037927936u64) by(bit_vector);
        assert((position >> 48) == position / 281474976710656u64) by(bit_vector);
        assert((position >> 40) == position / 1099511627776u64) by(bit_vector);
        assert((position >> 32) == position / 4294967296u64) by(bit_vector);
        assert((position >> 24) == position / 16777216u64) by(bit_vector);
        assert((position >> 16) == position / 65536u64) by(bit_vector);
        assert((position >> 8) == position / 256u64) by(bit_vector);
    }
    let mut key = Vec::with_capacity(place.len().saturating_add(10).saturating_add(id.len()));
    ordered_bytes(place, &mut key);
    key.extend_from_slice(&[
        (position >> 56) as u8, (position >> 48) as u8, (position >> 40) as u8, (position >> 32) as u8,
        (position >> 24) as u8, (position >> 16) as u8, (position >> 8) as u8, position as u8,
    ]);
    key.extend_from_slice(id);
    key
}

/// The mandatory entries of a row write. Only a put also records its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == if put_place.is_some() { 2nat } else { 1nat },
        match put_place { Some(entry) => out@[0] == entry, None => true },
        match out@.last() {
            Entry::Put { index, key, row, place: at_place } =>
                published_spec(changes, place@, position, id@, storage_key@, index, key@, row@, at_place@),
            _ => false,
        },
))]
pub(super) fn row_entries<Table>(
    changes: Table, place: &[u8], position: u64, id: &[u8], storage_key: &[u8], put_place: Option<Entry<Table>>,
) -> Vec<Entry<Table>> {
    let mut entries = Vec::new();
    if let Some(entry) = put_place {
        entries.push(entry);
    }
    let mut row = Vec::new();
    row.extend_from_slice(storage_key);
    let mut at_place = Vec::new();
    at_place.extend_from_slice(place);
    entries.push(Entry::Put {
        index: changes, key: changes_key(place, position, id), row, place: at_place,
    });
    #[cfg(verus_keep_ghost)]
    proof! {
        match entries@.last() {
            Entry::Put { index, key, row, place: at_place } => {
                assert(index == changes);
                assert(key@ == changes_key_spec(place@, position, id@));
                assert(row@ == storage_key@);
                assert(at_place@ == place@);
            }
            _ => { assert(false); }
        }
    }
    entries
}
