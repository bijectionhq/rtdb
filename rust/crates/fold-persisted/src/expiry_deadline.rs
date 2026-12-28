//! The row that automatic expiry deletes next, and when.

use rtdb_storage_encoding::id::TableRef;

/// The storage key of a typed row with a recorded expiry.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct RowAddress {
    pub table: TableRef,
    pub row_key: Vec<u8>,
}

/// Ordered by time across all folded expiry tables.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct ExpiryDeadline {
    pub at_micros: i64,
    pub row: RowAddress,
}

impl ExpiryDeadline {
    pub fn row(row: RowAddress, at_micros: i64) -> Self { Self { at_micros, row } }
}
