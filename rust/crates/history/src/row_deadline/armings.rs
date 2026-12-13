//! Reconstructs application armings at an admitted history cut.

use std::collections::BTreeMap;

use rtdb_value::{id::TableRef, position::TxId, time::EventHeader, timestamp::Timestamp};
use serde::{Deserialize, Serialize};

use super::{Armed, RowAddress, Slots};

pub type Armings = BTreeMap<RowAddress, BTreeMap<String, Armed>>;

/// One entry of the folded row-deadline table.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FoldedRowDeadline {
    /// The slot `role` of `row` armed at the entry's system time.
    Armed { row: RowAddress, role: String, armed: Armed },
    /// `row` was removed at the entry's system time.
    Cleared(RowAddress),
    /// `table` was dropped at the entry's system time.
    TableCleared(TableRef),
}

/// The commit that wrote a folded slot or its removal marker.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SlotWrite {
    time: Timestamp,
    version: Option<TxId>,
}

impl SlotWrite {
    pub fn coordinate(self) -> (Timestamp, u64) {
        (self.time, self.version.and_then(|version| u64::try_from(version.0).ok()).unwrap_or_default())
    }
}

impl From<EventHeader> for SlotWrite {
    fn from(event: EventHeader) -> Self {
        Self { time: event.system_from, version: event.position.map(|position| position.transaction) }
    }
}

/// An armed slot stays unless its row's or table's removal marker was committed later.
/// Within one commit, removals take effect before its own arms.
pub fn live_folded_slots(entries: impl IntoIterator<Item = (SlotWrite, FoldedRowDeadline)>) -> Armings {
    let mut armed = Vec::new();
    let mut rows: BTreeMap<RowAddress, SlotWrite> = BTreeMap::new();
    let mut tables: BTreeMap<TableRef, SlotWrite> = BTreeMap::new();
    for (at, entry) in entries {
        match entry {
            FoldedRowDeadline::Armed { row, role, armed: slot } => armed.push((at, row, role, slot)),
            FoldedRowDeadline::Cleared(row) => { rows.entry(row).and_modify(|time| *time = (*time).max(at)).or_insert(at); }
            FoldedRowDeadline::TableCleared(table) => { tables.entry(table).and_modify(|time| *time = (*time).max(at)).or_insert(at); }
        }
    }
    collect_armings(armed.into_iter().filter_map(|(at, row, role, slot)| {
        let removed = rows.get(&row).into_iter().chain(tables.get(&row.table)).any(|removed| *removed > at);
        (!removed).then_some((row, role, slot))
    }))
}

/// Projects the same arming facts from settled slots retained at the selected version.
/// The snapshot already contains its ordered clears and edits.
pub fn snapshot_armings<'a>(
    rows: impl IntoIterator<Item = (&'a RowAddress, &'a Slots)>,
    mut keep: impl FnMut(Armed) -> bool,
) -> Armings {
    collect_armings(rows.into_iter().flat_map(|(row, slots)| {
        slots.folded_armings().map(move |(role, armed)| (row, role, armed))
    }).filter(|(_, _, armed)| keep(*armed)).map(|(row, role, armed)| (row.clone(), role.to_owned(), armed)))
}

fn collect_armings(armed: impl IntoIterator<Item = (RowAddress, String, Armed)>) -> Armings {
    let mut live = Armings::new();
    for (row, role, slot) in armed {
        live.entry(row).or_default().insert(role, slot);
    }
    live
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row_in(table: &TableRef, key: &[u8]) -> RowAddress {
        RowAddress { table: table.clone(), row_key: key.to_vec() }
    }

    #[test]
    fn a_folded_slot_is_cancelled_by_a_later_version_even_at_the_same_time() {
        let seats = TableRef::new("app", "seats");
        let arm = |key: &[u8], event: u128| FoldedRowDeadline::Armed {
            row: row_in(&seats, key), role: "expire".into(), armed: Armed { at_micros: 9, event_id: Uuid::from_u128(event) },
        };
        let cleared = |key: &[u8]| FoldedRowDeadline::Cleared(row_in(&seats, key));
        let at = |version| SlotWrite { time: Timestamp(10), version: Some(TxId(version)) };
        let live = live_folded_slots([
            (at(1), arm(b"deleted", 1)), (at(2), cleared(b"deleted")),
            (at(2), arm(b"recreated", 2)), (at(2), cleared(b"recreated")),
            (at(1), arm(b"kept", 3)), (at(3), cleared(b"other")),
        ]);
        assert_eq!(live.keys().map(|row| row.row_key.as_slice()).collect::<Vec<_>>(), vec![b"kept".as_slice(), b"recreated"]);
        let dropped = live_folded_slots([
            (at(1), arm(b"a", 1)), (at(4), arm(b"b", 2)), (at(3), FoldedRowDeadline::TableCleared(seats.clone())),
            (at(1), FoldedRowDeadline::Armed { row: row_in(&TableRef::new("app", "kept"), b"a"), role: "expire".into(), armed: Armed { at_micros: 9, event_id: Uuid::from_u128(3) } }),
        ]);
        assert_eq!(dropped.keys().cloned().collect::<Vec<_>>(), vec![row_in(&TableRef::new("app", "kept"), b"a"), row_in(&seats, b"b")]);
    }

    #[test]
    fn a_retained_snapshot_and_ordered_clears_supply_the_same_original_armings() {
        use super::super::Slot;
        use uuid::Uuid;

        let table = TableRef::new("app", "seats");
        let removed = row_in(&table, b"removed");
        let recreated = row_in(&table, b"recreated");
        let old = Armed { at_micros: 10, event_id: Uuid::from_u128(1) };
        let original = Armed { at_micros: 20, event_id: Uuid::from_u128(2) };
        let effective = Armed { event_id: Uuid::from_u128(3), ..original };
        let masked = Armed { at_micros: 30, event_id: Uuid::from_u128(4) };
        let masked_effective = Armed { event_id: Uuid::from_u128(5), ..masked };
        let at = |version| SlotWrite { time: Timestamp(10), version: Some(TxId(version)) };
        let arm = |row: &RowAddress, armed| FoldedRowDeadline::Armed {
            row: row.clone(), role: "due".into(), armed,
        };
        let from_history = live_folded_slots([
            (at(1), arm(&removed, old)),
            (at(2), FoldedRowDeadline::TableCleared(table)),
            (at(2), arm(&recreated, original)),
        ]);
        let mut slots = Slots::default();
        slots.insert_restored("due".into(), original, Slot::Armed(effective), 3);
        slots.insert_restored("masked".into(), masked, Slot::Armed(masked_effective), 3);
        slots.fire("due", effective.event_id, 20).unwrap();

        let from_snapshot = snapshot_armings([(&recreated, &slots)], |armed| armed.event_id != masked.event_id);
        assert_eq!(from_history, BTreeMap::from([(recreated, BTreeMap::from([("due".into(), original)]))]));
        assert_eq!(from_snapshot, from_history);
    }
}
