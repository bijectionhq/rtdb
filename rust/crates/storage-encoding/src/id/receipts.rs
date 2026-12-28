//! The table retained across a restore.

use rtdb_value::id::TableRef;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The table of the retry receipts. It has no index table.
pub const RECEIPTS_SCHEMA: &str = "rtdb";
pub const RECEIPTS_NAME: &str = "receipts";

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn is_receipts(table: TableRef) -> bool { table.schema@ == RECEIPTS_SCHEMA@ && table.table@ == RECEIPTS_NAME@ }

}

/// Only retry receipts survive an in-place restore beyond its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_receipts(*table)))]
pub fn survives_restore(table: &TableRef) -> bool {
    table.schema.as_str() == RECEIPTS_SCHEMA && table.table.as_str() == RECEIPTS_NAME
}
