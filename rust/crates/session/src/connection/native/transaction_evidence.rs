#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
use arrow_array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
#[cfg(not(verus_keep_ghost))]
use rtdb_columnar::selected_cell;
#[cfg(not(verus_keep_ghost))]
use rtdb_value::{error::Result, position::TransactionKey};

/// A confirmation or decision observation must identify the requested
/// transaction and history revision in the same unique row.
#[cfg_attr(verus_keep_ghost, verus_spec(matches => ensures
    matches == (rows == 1 && !seen && position == Some(requested_position)
        && revision == Some(requested_revision)),
))]
pub(super) fn exact_transaction_row(
    rows: usize, seen: bool, position: Option<i64>, revision: Option<i64>,
    requested_position: i64, requested_revision: i64,
) -> bool {
    rows == 1 && !seen && position == Some(requested_position)
        && revision == Some(requested_revision)
}

#[cfg(not(verus_keep_ghost))]
pub(super) fn matches_transaction_result(batch: &RecordBatch, seen: bool, expected: TransactionKey) -> Result<bool> {
    let rows = batch.num_rows();
    let (position, revision) = if rows == 1 && batch.num_columns() >= 2 {
        let position = selected_cell(batch.schema_ref().field(0), batch.column(0).as_ref(), 0)?
            .and_then(|(_, column, row)| column.as_any().downcast_ref::<Int64Array>()
                .map(|column| column.value(row)));
        let revision = selected_cell(batch.schema_ref().field(1), batch.column(1).as_ref(), 0)?
            .and_then(|(_, column, row)| column.as_any().downcast_ref::<TimestampMicrosecondArray>()
                .map(|column| column.value(row)));
        (position, revision)
    } else {
        (None, None)
    };
    Ok(exact_transaction_row(rows, seen, position, revision, expected.tx_id.0, expected.system_time.0))
}
