//! How a table is owned once a database has more than one stream (SHARD-v1 §1, §7).

use rtdb_value::id::TableRef;

use super::time_map::batches_table;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableClass {
    /// A system table owned by the stream that writes it, keyed by version and never placed: each shard holds its own
    /// rows, and merging two shards takes the union of theirs. `rtdb$batches` is the one such table.
    StreamLocal,
    /// A table of keyed rows, each owned by its place's shard: `HOME` for an undeclared table, as every table is at one
    /// stream.
    Keyed,
}

/// The class of `table`, fixed by its name.
pub fn table_class(table: &TableRef) -> TableClass {
    if *table == batches_table() { TableClass::StreamLocal } else { TableClass::Keyed }
}

/// A table whose rows placement routes to their place's owner. A stream-local table is never one, so no placed path
/// can be handed `rtdb$batches`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacedTable(TableRef);

impl PlacedTable {
    /// `table` as a placed table, or `None` for a stream-local table.
    pub fn new(table: TableRef) -> Option<Self> {
        match table_class(&table) {
            TableClass::Keyed => Some(Self(table)),
            TableClass::StreamLocal => None,
        }
    }

    pub fn table(&self) -> &TableRef { &self.0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::time_map::receipts_table;

    #[test]
    fn the_batch_table_is_stream_local_and_no_placed_path_can_route_it() {
        assert_eq!(table_class(&batches_table()), TableClass::StreamLocal);
        assert_eq!(PlacedTable::new(batches_table()), None);
        for table in [receipts_table(), TableRef::new("public", "orders"), TableRef::new("xt", "idempotency_receipts")] {
            assert_eq!(table_class(&table), TableClass::Keyed, "{table:?}");
            assert_eq!(PlacedTable::new(table.clone()).map(|placed| placed.table().clone()), Some(table));
        }
    }
}
