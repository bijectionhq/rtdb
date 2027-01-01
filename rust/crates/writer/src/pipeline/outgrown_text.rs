//! Tells an operator of a table that a fork or a restore would leave without writes, before anybody makes one.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_tx::text_room::{TextPlaces, outgrown};
use rtdb_storage_encoding::id::TableRef;

use super::WriterCore;

/// Passive: the tables that this writer has told.
#[derive(Default)]
pub(super) struct OutgrownText(BTreeSet<TableRef>);

impl WriterCore {
    /// The tables of `places` whose counts are too large for the record that begins a fork. None where the seat holds no prefix.
    fn outgrown_tables(&self, places: &TextPlaces) -> Option<BTreeMap<TableRef, usize>> {
        if places.is_empty() { return None; }
        self.seat.phase.prefix().map(|state| outgrown(&state.transactions.head().meta, places))
    }

    /// Looks at the counts of `places`, which an acknowledged and installed group changed. The head holds their sums, so nothing
    /// is read.
    pub(super) fn report_outgrown_text(&mut self, places: &TextPlaces) {
        let Some(tables) = self.outgrown_tables(places) else { return };
        let Some(writer) = self.seat.phase.writer_mut() else { return };
        for (table, bytes) in tables {
            if !writer.outgrown_text.0.insert(table.clone()) { continue; }
            tell_outgrown(&self.options, &table, bytes);
        }
    }
}

fn tell_outgrown(options: &super::WriterOptions, table: &TableRef, bytes: usize) {
    let database = options.database;
    options.incidents.record(rtdb_observe::Incident::new(
        crate::incidents::TEXT_COUNTS_OUTGROWN_TOTAL, crate::errors::TEXT_COUNTS_OUTGROWN.name,
        format!("The text indexes of {table} count about {bytes} bytes. A fork or a restore begins without these counts, and one log \
            record can be too small for them. There every write to the table is then refused until its text indexes are dropped. \
            This database goes on"),
    ).with_database(database.to_string()));
    tracing::warn!(metric = crate::incidents::TEXT_COUNTS_OUTGROWN_TOTAL, %database, %table, bytes,
        "A fork or a restore of this database can refuse writes to a table until its text indexes are dropped");
}
