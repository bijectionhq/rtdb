//! Whether the counts of a text index still fit the one record in which the first write of a fork, or of a restored database,
//! has to count them again (`index_settlement::require_counts_fit`).
//!
//! Only a report asks. No decision and no replay reads the answer.

#[path = "text_room_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_room_step;
use text_room_step as step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::history::DbHead;
use rtdb_index::section::SectionKey;
use crate::record_codec::RecordRoom;
use rtdb_text_epochs::epochs::Counted;
use rtdb_storage_encoding::id::TableRef;

use crate::{index_derive::{ROW_BYTES, TERM_BYTES}, index_settlement::FIRST_WRITE_BYTES, transact::ResolvedTransact};

/// The places of text indexes whose counts a write changed.
pub type TextPlaces = BTreeSet<(SectionKey, Vec<u8>)>;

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
    let room = step::available(RecordRoom::STORED, FIRST_WRITE_BYTES);
    let mut tables = BTreeMap::<TableRef, usize>::new();
    for ((table, _), size) in place_sizes(meta, places).into_iter().filter(|(_, size)| step::outgrown(*size, room)) {
        let largest = tables.entry(table.clone()).or_default();
        *largest = step::largest(*largest, size);
    }
    tables
}

/// The bytes that the counts of every index take at each place.
fn place_sizes<'p>(meta: &DbHead, places: &'p TextPlaces) -> BTreeMap<(&'p TableRef, &'p [u8]), usize> {
    let mut sizes = BTreeMap::<(&TableRef, &[u8]), usize>::new();
    for (key, place) in places {
        let Some(epochs) = meta.text_epochs(key, place) else { continue };
        let size = sizes.entry((&key.table, place.as_slice())).or_default();
        *size = step::combined(*size, bytes(epochs.counted()));
    }
    sizes
}

fn bytes(counted: Counted) -> usize {
    step::index_bytes(counted.rows, counted.terms, ROW_BYTES, TERM_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bytes_of_counts_never_wrap() {
        assert_eq!(bytes(Counted { rows: 2, terms: 5 }), 2 * ROW_BYTES + 5 * TERM_BYTES);
        assert_eq!(bytes(Counted { rows: i128::MAX, terms: i128::MAX }), usize::MAX);
        assert_eq!(bytes(Counted { rows: -1, terms: 0 }), usize::MAX);
        assert_eq!(bytes(Counted { rows: 0, terms: -1 }), usize::MAX);
        assert!(!step::outgrown(64, 64));
        assert!(step::outgrown(step::combined(64, 1), 64));
    }
}
