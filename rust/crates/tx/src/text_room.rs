//! Whether the counts of a text index still fit the one record in which the first write of a fork, or of a restored database,
//! has to count them again (`index_settlement::require_counts_fit`).
//!
//! Only a report asks. No decision and no replay reads the answer.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::history::DbHead;
use rtdb_index::section::SectionKey;
use rtdb_log::segment_log::RecordRoom;
use rtdb_text_epochs::epochs::Counted;
use rtdb_value::id::TableRef;

use crate::{index_derive::TERM_BYTES, index_settlement::FIRST_WRITE_BYTES, transact::ResolvedTransact};

/// The places of text indexes whose counts a write changed.
pub type TextPlaces = BTreeSet<(SectionKey, Vec<u8>)>;

/// What a definition leaves for the counts of the rows that are there, so an index that could not be defined over these rows
/// is told of here.
const ROOM: usize = RecordRoom::STORED - FIRST_WRITE_BYTES;

/// The least that the identity of one row takes in a record.
const ROW_BYTES: usize = 16;

pub fn counted_places(tx: &ResolvedTransact) -> TextPlaces {
    let Some(updates) = tx.text_writes() else { return TextPlaces::new() };
    let typed = updates.projections().iter().flat_map(|(key, places)| places.keys().map(move |place| (key.clone(), place.clone())));
    let sql = updates.sql_projections().iter().flat_map(|(key, places)| places.keys().map(move |place| (key.clone(), place.clone())));
    typed.chain(sql).collect()
}

/// The tables with a place among `places` whose counts at `meta` are too large, each with the bytes of its largest one.
///
/// One record counts every index of a place, so these are added up. The bytes are those of the digests before compression, which
/// takes little off them unless the rows share most terms.
pub fn outgrown(meta: &DbHead, places: &TextPlaces) -> BTreeMap<TableRef, usize> {
    let mut sizes = BTreeMap::<(&TableRef, &[u8]), usize>::new();
    for (key, place) in places {
        let Some(epochs) = meta.text_epochs(key, place) else { continue };
        let size = sizes.entry((&key.table, place.as_slice())).or_default();
        *size = size.saturating_add(bytes(epochs.counted()));
    }
    let mut tables = BTreeMap::<TableRef, usize>::new();
    for ((table, _), size) in sizes.into_iter().filter(|(_, size)| *size > ROOM) {
        let largest = tables.entry(table.clone()).or_default();
        *largest = size.max(*largest);
    }
    tables
}

fn bytes(counted: Counted) -> usize {
    let part = |count: i128, each: usize| usize::try_from(count).unwrap_or(usize::MAX).saturating_mul(each);
    part(counted.rows, ROW_BYTES).saturating_add(part(counted.terms, TERM_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bytes_of_counts_never_wrap() {
        assert_eq!(bytes(Counted { rows: 2, terms: 5 }), 2 * ROW_BYTES + 5 * TERM_BYTES);
        assert_eq!(bytes(Counted { rows: i128::MAX, terms: i128::MAX }), usize::MAX);
    }
}
