//! A put, delete and erase all publish the row identity at the batch position.

#![allow(unexpected_cfgs)]

use rtdb_value::index_key::ordered_bytes;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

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

impl<Table> Entry<Table> {
    /// Dispatch the exact table and owned bytes to their operation constructor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires match self {
            Entry::Put { index, key, row, place } => put.requires((index, key, row, place)),
            Entry::Erase { index, key, place } => erase.requires((index, key, place)),
            Entry::End { index, key, place } => end.requires((index, key, place)),
        },
        ensures match self {
            Entry::Put { index, key, row, place } => put.ensures((index, key, row, place), out),
            Entry::Erase { index, key, place } => out matches Ok(op) && erase.ensures((index, key, place), op),
            Entry::End { index, key, place } => out matches Ok(op) && end.ensures((index, key, place), op),
        },
    ))]
    pub fn lower<Op, Error>(
        self,
        put: impl FnOnce(Table, Vec<u8>, Vec<u8>, Vec<u8>) -> Result<Op, Error>,
        erase: impl FnOnce(Table, Vec<u8>, Vec<u8>) -> Op,
        end: impl FnOnce(Table, Vec<u8>, Vec<u8>) -> Op,
    ) -> Result<Op, Error> {
        match self {
            Entry::Put { index, key, row, place } => put(index, key, row, place),
            Entry::Erase { index, key, place } => Ok(erase(index, key, place)),
            Entry::End { index, key, place } => Ok(end(index, key, place)),
        }
    }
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

/// The change is mandatory. Unit and expiry entries follow it, never replacing it.
pub struct RowEntries<Table> {
    put_place: Option<Entry<Table>>,
    change: Entry<Table>,
    additional: Vec<Entry<Table>>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<Table> View for RowEntries<Table> {
    type V = Seq<Entry<Table>>;

    closed spec fn view(&self) -> Self::V {
        let mandatory = match self.put_place {
            Some(entry) => seq![entry, self.change],
            None => seq![self.change],
        };
        mandatory + self.additional@
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == additional@.len() + if put_place.is_some() { 2nat } else { 1nat },
        match put_place { Some(entry) => out@[0] == entry, None => true },
        out@.skip(if put_place.is_some() { 2 } else { 1 }) == additional@,
        match out@[if put_place.is_some() { 1 } else { 0 }] {
            Entry::Put { index, key, row, place: at_place } =>
                published_spec(changes, place@, position, id@, storage_key@, index, key@, row@, at_place@),
            _ => false,
        },
))]
pub(super) fn row_entries<Table>(
    changes: Table, place: &[u8], position: u64, id: &[u8], storage_key: &[u8],
    put_place: Option<Entry<Table>>, additional: Vec<Entry<Table>>,
) -> RowEntries<Table> {
    let mut row = Vec::new();
    row.extend_from_slice(storage_key);
    let mut at_place = Vec::new();
    at_place.extend_from_slice(place);
    let key = changes_key(place, position, id);
    let change = Entry::Put { index: changes, key, row, place: at_place };
    let entries = RowEntries { put_place, change, additional };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(row@ == storage_key@);
        assert(at_place@ == place@);
        assert(entries@[if put_place.is_some() { 1 } else { 0 }] == change);
        assert(entries@.skip(if put_place.is_some() { 2 } else { 1 }) =~= additional@);
    }
    entries
}

impl<Table> RowEntries<Table> {
    /// Append the places entry (put only), the change and all additional entries in order.
    /// On error the caller discards the batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|entry: Entry<Table>| #[trigger] lower.requires((entry,)),
        ensures out is Ok ==> {
            let start = old(ops)@.len();
            &&& final(ops)@.take(start as int) == old(ops)@
            &&& final(ops)@.len() == start + self@.len()
            &&& forall|i: int| 0 <= i < self@.len() ==>
                #[trigger] lower.ensures((self@[i],), Ok(final(ops)@[start + i]))
        },
    ))]
    pub fn try_lower<Op, Error>(
        self, ops: &mut Vec<Op>, lower: impl Fn(Entry<Table>) -> Result<Op, Error>,
    ) -> Result<(), Error> {
        if let Some(entry) = self.put_place {
            ops.push(lower(entry)?);
        }
        ops.push(lower(self.change)?);
        let mut pending = self.additional.into_iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost start = old(ops)@.len();
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(invariant
            start == old(ops)@.len(),
            ops@.take(start as int) == old(ops)@,
            start <= ops@.len() <= start + self@.len(),
            IteratorSpec::remaining(&pending) == self@.skip(ops@.len() - start),
            IteratorSpec::obeys_prophetic_iter_laws(&pending),
            IteratorSpec::decrease(&pending) is Some,
            forall|entry: Entry<Table>| #[trigger] lower.requires((entry,)),
            forall|i: int| 0 <= i < ops@.len() - start ==>
                #[trigger] lower.ensures((self@[i],), Ok(ops@[start + i])),
            decreases IteratorSpec::decrease(&pending)->Some_0,
        ))]
        loop {
            let Some(entry) = pending.next() else { return Ok(()) };
            #[cfg(verus_keep_ghost)]
            proof! { assert(entry == self@[ops@.len() - start]); };
            ops.push(lower(entry)?);
        }
    }
}
