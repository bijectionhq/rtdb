//! Prefetched evidence and cancellation for folded deadline slots.

use super::*;

/// The folded deadline table's key ranges that hold the deadlines of the row at storage key `key` of `table`, with the
/// markers that end them, or with no key every row's of `table`.
pub(super) fn deadline_ranges(table: &TableRef, key: Option<&[u8]>) -> Vec<KeyRange> {
    use rtdb_fold_persisted::row_deadlines::{folded_row_ranges, folded_table_range};
    match key {
        Some(key) => folded_row_ranges(table, key).into_iter().collect(),
        None => vec![folded_table_range(table)],
    }
}

/// The row deadlines armed at the view's head on the row at `key` of `table`, or with no key on every row of `table`:
/// the slots its folded entries leave live ([`rtdb_history::row_deadline::armings::live_folded_slots`]), each read at the
/// commit that wrote it. A fire changes no folded entry, so a fired, unclaimed deadline is among them.
pub(super) fn held_deadlines(view: &View<'_>, table: &TableRef, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>> {
    use rtdb_fold_persisted::row_deadlines::{ROW_DEADLINE_VALUE_COLUMN, decode_folded_row_deadline, row_deadlines_table};
    use rtdb_history::row_deadline::armings::{SlotWrite, live_folded_slots};
    let folded = row_deadlines_table();
    if !view.head.catalog().tables().any(|existing| *existing == folded) && !view.head.snapshot().contains_table(&folded) {
        return Ok(Vec::new());
    }
    let mut entries = Vec::new();
    for sought in seeks(view, &folded, deadline_ranges(table, key))? {
        for (_, events) in sought {
            let Some(StoredOperation::Put(cells)) = events.first().map(|event| &event.operation) else { continue };
            let Some(rtdb_value::value::Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { continue };
            entries.push((SlotWrite::from(events[0].header()), decode_folded_row_deadline(bytes)?));
        }
    }
    Ok(live_folded_slots(entries).into_iter()
        .filter(|(row, _)| row.table == *table && key.is_none_or(|key| row.row_key == key))
        .flat_map(|(row, slots)| slots.into_iter().filter_map(move |(role, armed)| Some(HeldDeadline {
            row_key: row.row_key.clone(), role, armed: view.reads.deadline_identity(armed)?,
        })))
        .collect())
}

/// The cancellation evidence of a write with no typed submit frame, in row and role order.
pub(in crate::transact) fn cancelled_deadlines(
    view: &View<'_>, removals: &rtdb_fold_persisted::row_deadlines::RowRemovals,
) -> Result<Vec<adapter::CancelledDeadline>> {
    let rows = removals.rows.iter().filter(|row| !removals.tables.contains(&row.table))
        .map(|row| (&row.table, Some(row.row_key.as_slice())));
    let tables = removals.tables.iter().map(|table| (table, None));
    let held = all_read(rows.chain(tables).map(|(table, key)| Ok((table, held_deadlines(view, table, key)?))))?;
    let mut cancelled: Vec<_> = held.into_iter().flat_map(|(table, slots)| slots.into_iter().map(move |slot| {
        adapter::CancelledDeadline {
            address: adapter::RowDeadlineAddress {
                key: adapter::Key { table: table.clone(), bytes: slot.row_key.into() }, role: slot.role,
            },
            armed: slot.armed,
        }
    })).collect();
    cancelled.sort_by(|left, right| (&left.address.key, &left.address.role).cmp(&(&right.address.key, &right.address.role)));
    Ok(cancelled)
}
