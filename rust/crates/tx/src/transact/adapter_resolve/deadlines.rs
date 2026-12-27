//! Prefetched evidence and cancellation for folded deadline slots.

#[path = "deadlines_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadlines_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadlines_w41_step;

use super::*;
use crate::typed::derive::RowHistories;
use rtdb_history::row_deadline::armings::FoldedRow;

/// The folded deadline table's key ranges that hold the deadlines of the row at storage key `key` of `table`, placed by
/// `class`, with the markers that end them, or with no key every row's of `table`. A key that names no place in a placed
/// table names no row, so nothing holds a deadline of it.
pub(super) fn deadline_ranges(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, class: &rtdb_value::id::PlacementClass, table: &TableRef, key: Option<&[u8]>,
) -> Vec<KeyRange> {
    use rtdb_row_deadline_store::{folded_row_ranges, folded_table_range};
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
    if !deadlines_step::has_versions(standing.len()) { return Ok(None); }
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

fn slot_value(events: &[StoredEvent]) -> Option<(&StoredEvent, &[u8])> {
    use rtdb_row_deadline_store::ROW_DEADLINE_VALUE_COLUMN;
    let event = events.first()?;
    let StoredOperation::Put(cells) = &event.operation else { return None };
    let rtdb_value::value::Value::Binary(bytes) = cells.get(ROW_DEADLINE_VALUE_COLUMN)? else { return None };
    Some((event, bytes))
}

/// The slots that the folded deadline table leaves live on the row at `key` of `table`, or on every row of it, with the time
/// at which each was armed.
fn folded_slots(
    view: &View<'_>, table: &TableRef, key: Option<&[u8]>,
) -> Result<(rtdb_history::row_deadline::armings::FoldedArmings, BTreeMap<uuid::Uuid, i64>)> {
    use rtdb_row_deadline_store::{decode_folded_row_deadline, row_deadlines_table};
    use rtdb_history::row_deadline::armings::{SlotWrite, armed_times, live_folded_slots};
    let folded = row_deadlines_table();
    if !deadlines_step::table_present(
        view.head.catalog().tables().any(|existing| *existing == folded), view.head.snapshot().contains_table(&folded),
    ) {
        return Ok(Default::default());
    }
    let mut entries = Vec::new();
    let snapshot = view.head.snapshot();
    let ranges = deadline_ranges(snapshot.lineage_keys(), snapshot.placement(table), table, key);
    for (_, events) in seeks(view, &folded, ranges)?.into_iter().flatten() {
        let Some((event, bytes)) = slot_value(events) else { continue };
        entries.push((SlotWrite::from(event.header()), decode_folded_row_deadline(bytes)?));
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
        let nothing_left = deadlines_step::row_gone(erased.len(), rtdb_history::row_deadline::removal::names_row(&taken));
        self.held.iter().filter(|(_, ended)| deadlines_step::ends_slot(nothing_left, *ended)).map(|(held, _)| held.clone()).collect()
    }
}

/// The row at `key` of `table` as a write at `now` finds it. A row without a deadline costs only the read of its slots.
pub(super) fn asked_row(view: &View<'_>, table: &TableRef, key: &[u8], now: Timestamp) -> Result<AskedRow> {
    use rtdb_history::row_deadline::ended_slot::has_ended;
    let (folded, armed_at) = folded_slots(view, table, Some(key))?;
    let Some((row, slots)) = folded.into_iter().find(|(row, _)| row.table == *table) else { return Ok(AskedRow::default()) };
    let (every, standing) = (view.reads.retained(table, row.iid), standing_versions(view, table, row.iid));
    let slices = view.head.row_slices(table, every?, view.cut);
    let standing = standing?;
    let held = slots.into_iter().filter_map(|(role, armed)| {
        let ended = deadlines_step::clock_ended(armed_at.get(&armed.event_id).map(|at| has_ended(*at, now.0, &slices)));
        Some((HeldDeadline { row_key: key.to_vec(), role, armed: view.reads.deadline_identity(armed)? }, ended))
    }).collect();
    Ok(AskedRow { held, standing })
}

/// The versions that a row can still show and that no erase takes.
fn standing_versions(view: &View<'_>, table: &TableRef, iid: rtdb_value::id::Iid) -> Result<BTreeSet<EraseMark>> {
    let standing = RowHistories::standing(view.reads, table, iid, Timestamp::MIN)?;
    Ok(unmasked(view, table, standing).iter().filter(|event| matches!(event.operation, StoredOperation::Put(_)))
        .map(|event| EraseMark {
            time: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
        }).collect())
}

/// The rows that the erases among `effects` leave without a version, though none of the versions was visible. The effect of an
/// erase that takes the visible version says so itself. A change interest on such a row has no event in the folded table, so
/// nothing else tells that it ends.
pub(in crate::transact) fn emptied_rows(
    view: &View<'_>, effects: &[Effect],
) -> Result<BTreeSet<rtdb_history::row_deadline::RowAddress>> {
    let mut erased = BTreeMap::<(&TableRef, &Vec<u8>, rtdb_value::id::Iid), BTreeSet<EraseMark>>::new();
    for effect in effects {
        let Effect::EraseVersions { table, id: rtdb_value::id::EntityId::Binary(key), iid, versions, ends_visible, .. } = effect
            else { continue };
        if deadlines_w41_step::may_empty(db_writer::typed_data_table(table), *ends_visible) { erased.entry((table, key, *iid)).or_default().extend(versions); }
    }
    let rows = all_read(erased.into_iter().map(|((table, key, iid), erased)| {
        let taken: Vec<_> = standing_versions(view, table, iid)?.iter().map(|version| erased.contains(version)).collect();
        let gone = deadlines_step::row_gone(erased.len(), rtdb_history::row_deadline::removal::names_row(&taken));
        Ok(gone.then(|| rtdb_history::row_deadline::RowAddress { table: table.clone(), row_key: key.clone() }))
    }))?;
    Ok(rows.into_iter().flatten().collect())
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

fn written_row(effect: &Effect) -> Option<(&TableRef, Vec<u8>, &[EraseMark])> {
    use rtdb_value::id::EntityId;
    let (table, id, erased): (_, _, &[EraseMark]) = match effect {
        Effect::Put { table, cells, .. } => (table, cells.get("_id")?.entity_id().ok()?, &[][..]),
        Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } => (table, id.clone(), &[][..]),
        Effect::EraseVersions { table, id, versions, .. } => (table, id.clone(), versions.as_slice()),
        _ => return None,
    };
    let EntityId::Binary(key) = id else { return None };
    Some((table, key, erased))
}

fn needs_history(
    view: &View<'_>, removals: &rtdb_row_deadlines::RowRemovals,
    row: &rtdb_history::row_deadline::RowAddress, erased: &[EraseMark],
) -> bool {
    use deadlines_step::HistoryRead;
    let table = &row.table;
    let typed = rtdb_typed_model::model::typed_table(&table.schema, &table.table);
    match deadlines_step::history_read(typed, removals.removes(row), erased.len()) {
        HistoryRead::Skip => false,
        HistoryRead::ConsultLedger => erase_names_row(view, table, &row.row_key),
        HistoryRead::Read => true,
    }
}

fn written_rows<'a>(
    view: &View<'_>, removals: &rtdb_row_deadlines::RowRemovals, effects: &'a [Effect],
) -> BTreeMap<(&'a TableRef, Vec<u8>), BTreeSet<EraseMark>> {
    let mut written = BTreeMap::<(&TableRef, Vec<u8>), BTreeSet<EraseMark>>::new();
    for (table, key, erased) in effects.iter().filter_map(written_row) {
        let row = rtdb_history::row_deadline::RowAddress { table: table.clone(), row_key: key };
        if !needs_history(view, removals, &row, erased) { continue; }
        written.entry((table, row.row_key)).or_default().extend(erased);
    }
    written
}

/// The cancellation evidence of a write with no typed submit frame, in row and role order.
pub(in crate::transact) fn cancelled_deadlines(
    view: &View<'_>, removals: &rtdb_row_deadlines::RowRemovals, effects: &[Effect], now: Timestamp,
) -> Result<Vec<adapter::CancelledDeadline>> {
    let rows = removals.rows.iter().filter(|row| deadlines_step::read_separately(removals.tables.contains(&row.table)))
        .map(|row| (&row.table, Some(row.row_key.as_slice())));
    let tables = removals.tables.iter().map(|table| (table, None));
    let held = all_read(rows.chain(tables).map(|(table, key)| Ok((table, held_deadlines(view, table, key)?))))?;
    let written = written_rows(view, removals, effects);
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

#[cfg(test)]
#[test]
fn explicit_erases_need_history_before_the_ledger_names_the_row() {
    use deadlines_step::{HistoryRead, history_read};
    assert!(matches!(history_read(true, false, 1), HistoryRead::Read));
    assert!(matches!(history_read(true, false, 0), HistoryRead::ConsultLedger));
    assert!(matches!(history_read(true, true, 1), HistoryRead::Skip));
    assert!(matches!(history_read(false, false, 1), HistoryRead::Skip));
}
