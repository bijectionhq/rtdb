//! How a table is owned once a database has more than one stream (SHARD-v1 §1, §7).

use rtdb_storage_encoding::id::TableRef;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub const SCHEMA: &str = "rtdb";
pub const BATCHES: &str = "batches";

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn stream_local(table: TableRef) -> bool {
    table.schema@ == SCHEMA@ && table.table@ == BATCHES@
}
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TableClass {
    /// A system table owned by the stream that writes it, keyed by version and never placed: each shard holds its own
    /// rows, and merging two shards takes the union of theirs. `rtdb$batches` is the one such table.
    StreamLocal,
    /// A table of keyed rows, each owned by its place's shard: `HOME` for an undeclared table, as every table is at one
    /// stream.
    Keyed,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (table.schema@ == schema@ && table.table@ == name@),
))]
pub(super) fn matches_name(table: &TableRef, schema: &str, name: &str) -> bool {
    table.schema.as_str() == schema && table.table.as_str() == name
}

/// The class of `table`, fixed by its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is StreamLocal) == stream_local(*table),
    (out is Keyed) == !stream_local(*table),
))]
pub fn table_class(table: &TableRef) -> TableClass {
    if matches_name(table, SCHEMA, BATCHES) { TableClass::StreamLocal } else { TableClass::Keyed }
}

/// A table whose rows placement routes to their place's owner. A stream-local table is never one, so no placed path
/// can be handed `rtdb$batches`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PlacedTable(TableRef);

#[cfg(verus_keep_ghost)]
verus! {
impl PlacedTable {
    pub closed spec fn inner(self) -> TableRef { self.0 }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PlacedTable {
    /// `table` as a placed table, or `None` for a stream-local table.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is None) == stream_local(table),
        out matches Some(placed) ==> placed.inner() == table,
    ))]
    pub fn new(table: TableRef) -> Option<Self> {
        match table_class(&table) {
            TableClass::Keyed => Some(Self(table)),
            TableClass::StreamLocal => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.inner()))]
    pub fn table(&self) -> &TableRef { &self.0 }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::time_map::{batches_table, is_receipts_table, receipts_table};

    #[test]
    fn only_the_receipt_table_in_its_own_schema_carries_dependencies() {
        assert!(is_receipts_table(&receipts_table()));
        assert!(!is_receipts_table(&batches_table()));
        assert!(!is_receipts_table(&TableRef::new("public", "receipts")));
        assert!(!is_receipts_table(&TableRef::new("rtdb", "receipts$idx")));
    }

    #[test]
    fn the_batch_table_is_stream_local_and_no_placed_path_can_route_it() {
        assert_eq!(table_class(&batches_table()), TableClass::StreamLocal);
        assert_eq!(PlacedTable::new(batches_table()), None);
        for table in [
            receipts_table(), TableRef::new("public", "orders"), TableRef::new("xt", "idempotency_receipts"),
            TableRef::new("public", "batches"), TableRef::new("rtdb", "batches$idx"),
        ] {
            assert_eq!(table_class(&table), TableClass::Keyed, "{table:?}");
            assert_eq!(PlacedTable::new(table.clone()).map(|placed| placed.table().clone()), Some(table));
        }
    }
}
