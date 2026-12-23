//! Prefetched evidence and cancellation for folded deadline slots.

use super::*;
use rtdb_history::row_deadline::armings::FoldedRow;

/// The folded deadline table's key ranges that hold the deadlines of the row at storage key `key` of `table`, placed by
/// `class`, with the markers that end them, or with no key every row's of `table`. A key that names no place in a placed
/// table names no row, so nothing holds a deadline of it.
pub(super) fn deadline_ranges(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &rtdb_value::id::PlacementClass, table: &TableRef, key: Option<&[u8]>,
) -> Vec<KeyRange> {
    use rtdb_row_deadlines::{folded_row_ranges, folded_table_range};
    match key {
        Some(key) => db_writer::folded_row(lineage_keys, class, table, key)
            .map_or_else(|_| Vec::new(), |row| folded_row_ranges(&row).into_iter().collect()),
        None => vec![folded_table_range(table)],
    }
}

/// The storage key of `row` as a version no erase covers names it, which the decision reads the row for. `None` for an
/// erased row, whose deadlines ended with it.
fn row_key(view: &View<'_>, row: &FoldedRow) -> Result<Option<Vec<u8>>> {
    let named = |events: &[StoredEvent]| rtdb_fold_persisted::persisted::stored_row_key(
        unmasked_generation(view, &row.table, 0, events).iter().map(|event| &**event));
    let standing = view.reads.believed(&row.table, row.iid, Timestamp::MIN)?;
    if standing.is_empty() { return Ok(None); }
    // A delete that settles the row hides the put that names its key.
    match named(standing) {
        Some(key) => Ok(Some(key)),
        None => Ok(named(view.reads.point(&row.table, row.iid)?)),
    }
}

/// The row deadlines armed at the view's head on the row at `key` of `table`, or with no key on every row of `table`:
/// the slots its folded entries leave live ([`rtdb_history::row_deadline::armings::live_folded_slots`]), each read at the
/// commit that wrote it. A fire changes no folded entry, so a fired, unclaimed deadline is among them.
///
/// A folded entry names its row by iid, so the row is read for its key. That read also makes the decision's receipt,
/// which lists the key, depend on the row: a later erase of the row redacts the receipt.
pub(super) fn held_deadlines(view: &View<'_>, table: &TableRef, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>> {
    use rtdb_row_deadlines::{ROW_DEADLINE_VALUE_COLUMN, decode_folded_row_deadline, row_deadlines_table};
    use rtdb_history::row_deadline::armings::{SlotWrite, live_folded_slots};
    let folded = row_deadlines_table();
    if !view.head.catalog().tables().any(|existing| *existing == folded) && !view.head.snapshot().contains_table(&folded) {
        return Ok(Vec::new());
    }
    let mut entries = Vec::new();
    let snapshot = view.head.snapshot();
    for sought in seeks(view, &folded, deadline_ranges(snapshot.lineage_keys(), snapshot.placement(table), table, key))? {
        for (_, events) in sought {
            let Some(event) = events.first() else { continue };
            let StoredOperation::Put(cells) = &event.operation else { continue };
            let Some(rtdb_value::value::Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { continue };
            entries.push((SlotWrite::from(event.header()), decode_folded_row_deadline(bytes)?));
        }
    }
    let mut rows = all_read(live_folded_slots(entries).into_iter().map(|(row, slots)| Ok((row_key(view, &row)?, slots))))?;
    // The iids order the entries. The judge and the receipt list the rows by key.
    rows.sort_by(|(left, _), (right, _)| left.cmp(right));
    Ok(rows.into_iter()
        .filter_map(|(row_key, slots)| Some((row_key?, slots)))
        .flat_map(|(row_key, slots)| slots.into_iter().filter_map(move |(role, armed)| Some(HeldDeadline {
            row_key: row_key.clone(), role, armed: view.reads.deadline_identity(armed)?,
        })))
        .collect())
}

/// The cancellation evidence of a write with no typed submit frame, in row and role order.
pub(in crate::transact) fn cancelled_deadlines(
    view: &View<'_>, removals: &rtdb_row_deadlines::RowRemovals,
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
