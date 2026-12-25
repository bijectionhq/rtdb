//! Prefetched evidence and cancellation for folded deadline slots.

use super::*;
use crate::typed::derive::RowHistories;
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
/// erased row, whose deadlines ended with it. Only the names of the versions are asked, so no other cell that a version lacks
/// keeps the row from its erase.
fn row_key(view: &View<'_>, row: &FoldedRow) -> Result<Option<Vec<u8>>> {
    let named = |events: &[StoredEvent]| rtdb_fold_persisted::persisted::stored_row_key(
        unmasked_generation(view, &row.table, 0, events).iter().map(|event| &**event));
    let standing = RowHistories::standing(view.reads, &row.table, row.iid, Timestamp::MIN)?;
    if standing.is_empty() { return Ok(None); }
    // A delete that settles the row hides the put that names its key.
    match named(standing) {
        Some(key) => Ok(Some(key)),
        None => Ok(named(view.reads.retained(&row.table, row.iid)?)),
    }
}

/// The row deadlines armed at the view's head on the row at `key` of `table`, or with no key on every row of `table`:
/// the slots its folded entries leave live ([`rtdb_history::row_deadline::armings::live_folded_slots`]), each read at the
/// commit that wrote it. A fire changes no folded entry, so a fired, unclaimed deadline is among them.
///
/// A folded entry names its row by iid, so the row is read for its key. That read also makes the decision's receipt,
/// which lists the key, depend on the row: a later erase of the row redacts the receipt.
pub(super) fn held_deadlines(view: &View<'_>, table: &TableRef, key: Option<&[u8]>) -> Result<Vec<HeldDeadline>> {
    let mut rows = all_read(folded_slots(view, table, key)?.0.into_iter().map(|(row, slots)| Ok((row_key(view, &row)?, slots))))?;
    // The iids order the entries. The judge and the receipt list the rows by key.
    rows.sort_by(|(left, _), (right, _)| left.cmp(right));
    Ok(rows.into_iter()
        .filter_map(|(row_key, slots)| Some((row_key?, slots)))
        .flat_map(|(row_key, slots)| slots.into_iter().filter_map(move |(role, armed)| Some(HeldDeadline {
            row_key: row_key.clone(), role, armed: view.reads.deadline_identity(armed)?,
        })))
        .collect())
}

/// The slots that the folded deadline table leaves live on the row at `key` of `table`, or on every row of it, with the time
/// at which each was armed.
fn folded_slots(
    view: &View<'_>, table: &TableRef, key: Option<&[u8]>,
) -> Result<(rtdb_history::row_deadline::armings::FoldedArmings, BTreeMap<uuid::Uuid, i64>)> {
    use rtdb_row_deadlines::{ROW_DEADLINE_VALUE_COLUMN, decode_folded_row_deadline, row_deadlines_table};
    use rtdb_history::row_deadline::armings::{SlotWrite, armed_times, live_folded_slots};
    let folded = row_deadlines_table();
    if !view.head.catalog().tables().any(|existing| *existing == folded) && !view.head.snapshot().contains_table(&folded) {
        return Ok(Default::default());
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
    let armed_at = armed_times(&entries);
    Ok((live_folded_slots(entries), armed_at))
}

/// The deadlines of a row that a write leaves in place, for the question which of them have ended.
#[derive(Default)]
pub(super) struct AskedRow {
    /// Each deadline, and whether the row showed an erased version since its arm.
    held: Vec<(HeldDeadline, bool)>,
    /// The versions that the row can still show and that no erase takes.
    standing: BTreeSet<EraseMark>,
}

impl AskedRow {
    /// The deadlines that had ended, and all of them where an erase of `erased` leaves the row without a version that stands.
    pub(super) fn ended(&self, erased: &BTreeSet<EraseMark>) -> Vec<HeldDeadline> {
        let taken: Vec<_> = self.standing.iter().map(|version| erased.contains(version)).collect();
        let nothing_left = !erased.is_empty() && !rtdb_history::row_deadline::removal::names_row(&taken);
        self.held.iter().filter(|(_, ended)| nothing_left || *ended).map(|(held, _)| held.clone()).collect()
    }
}

/// The row at `key` of `table` as a write at `now` finds it. A row without a deadline costs only the read of its slots.
pub(super) fn asked_row(view: &View<'_>, table: &TableRef, key: &[u8], now: Timestamp) -> Result<AskedRow> {
    use rtdb_history::row_deadline::ended_slot::has_ended;
    let (folded, armed_at) = folded_slots(view, table, Some(key))?;
    let Some((row, slots)) = folded.into_iter().find(|(row, _)| row.table == *table) else { return Ok(AskedRow::default()) };
    let (every, standing) = (view.reads.retained(table, row.iid), RowHistories::standing(view.reads, table, row.iid, Timestamp::MIN));
    let slices = view.head.row_slices(table, every?, view.cut);
    let standing = unmasked(view, table, standing?).iter().filter(|event| matches!(event.operation, StoredOperation::Put(_)))
        .map(|event| EraseMark {
            time: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
        }).collect();
    let held = slots.into_iter().filter_map(|(role, armed)| {
        let ended = armed_at.get(&armed.event_id).is_some_and(|at| has_ended(*at, now.0, &slices));
        Some((HeldDeadline { row_key: key.to_vec(), role, armed: view.reads.deadline_identity(armed)? }, ended))
    }).collect();
    Ok(AskedRow { held, standing })
}

/// Whether an erase may name a version of the row at `key` of `table`. No deadline of another row ends by the clock. Rows that
/// the masks left in the ledger may be this one. The answer only saves reads: [`asked_row`] judges the versions that the files
/// hold, and they hold none that such an entry names.
pub(super) fn erase_names_row(view: &View<'_>, table: &TableRef, key: &[u8]) -> bool {
    let snapshot = view.head.snapshot();
    // A key that names no place in a placed table names no row.
    let Ok(row) = db_writer::folded_row(snapshot.lineage_keys(), snapshot.placement(table), table, key) else { return false };
    snapshot.lineage_erasures().may_name_version_of(table, row.iid)
}

/// The cancellation evidence of a write with no typed submit frame, in row and role order.
pub(in crate::transact) fn cancelled_deadlines(
    view: &View<'_>, removals: &rtdb_row_deadlines::RowRemovals, effects: &[Effect], now: Timestamp,
) -> Result<Vec<adapter::CancelledDeadline>> {
    let rows = removals.rows.iter().filter(|row| !removals.tables.contains(&row.table))
        .map(|row| (&row.table, Some(row.row_key.as_slice())));
    let tables = removals.tables.iter().map(|table| (table, None));
    let held = all_read(rows.chain(tables).map(|(table, key)| Ok((table, held_deadlines(view, table, key)?))))?;
    let mut written = BTreeMap::<(&TableRef, Vec<u8>), BTreeSet<EraseMark>>::new();
    for effect in effects {
        let (table, id, erased): (_, _, &[EraseMark]) = match effect {
            Effect::Put { table, cells, .. } => (table, cells.get("_id").and_then(|id| id.entity_id().ok()), &[][..]),
            Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } => (table, Some(id.clone()), &[][..]),
            Effect::EraseVersions { table, id, versions, .. } => (table, Some(id.clone()), versions.as_slice()),
            _ => continue,
        };
        let Some(rtdb_value::id::EntityId::Binary(key)) = id else { continue };
        let row = rtdb_history::row_deadline::RowAddress { table: table.clone(), row_key: key };
        if !rtdb_typed::model::typed_table(&table.schema, &table.table) || removals.removes(&row) { continue; }
        if erased.is_empty() && !erase_names_row(view, table, &row.row_key) { continue; }
        written.entry((table, row.row_key)).or_default().extend(erased);
    }
    let ended = all_read(written.into_iter().map(|((table, key), erased)| Ok((table, asked_row(view, table, &key, now)?.ended(&erased)))))?;
    let mut cancelled: Vec<_> = held.into_iter().chain(ended).flat_map(|(table, slots)| slots.into_iter().map(move |slot| {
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
