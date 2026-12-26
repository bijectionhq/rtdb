//! Reconstructs application armings at an admitted history cut.

use std::collections::BTreeMap;

use rtdb_value::{coord::Version, id::{Iid, TableRef}, position::TxId, time::EventHeader, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Armed, RowAddress, Slots, removal::{self, Written}};

#[path = "armings_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod armings_step;

pub type Armings = BTreeMap<RowAddress, BTreeMap<String, Armed>>;

/// The armings live at a history cut, with the version that wrote each.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct WrittenArmings {
    pub rows: Armings,
    written: BTreeMap<Uuid, Version>,
}

impl WrittenArmings {
    pub fn new(rows: Armings, written: BTreeMap<Uuid, Version>) -> Self { Self { rows, written } }

    /// Drops every arming written at or below `floor`.
    pub fn retain_above(&mut self, floor: Version) {
        let written = &self.written;
        self.rows.retain(|_, roles| {
            roles.retain(|_, armed| removal::written_above(written.get(&armed.event_id).map(|at| at.0), floor.0));
            armings_step::keeps_row(roles.len())
        });
    }
}

/// Armings of a single line, none of them written below a floor.
impl From<Armings> for WrittenArmings {
    fn from(rows: Armings) -> Self { Self::new(rows, BTreeMap::new()) }
}

/// A row as the folded row-deadline table names it: by the iid its lineage keys give its storage key, never by the key.
/// The table is history that no erase rewrites, so a key in it would outlive the row's erase. The application row holds
/// the key, and an erase of that row leaves an iid which only a holder of the lineage secret can relate to a key.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct FoldedRow {
    pub table: TableRef,
    pub iid: Iid,
}

/// The armings the folded table leaves live, before the application rows name their keys.
pub type FoldedArmings = BTreeMap<FoldedRow, BTreeMap<String, Armed>>;

/// One entry of the folded row-deadline table.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum FoldedRowDeadline {
    /// The slot `role` of `row` armed at the entry's system time.
    Armed { row: FoldedRow, role: String, armed: Armed },
    /// `row` was removed at the entry's system time.
    Cleared(FoldedRow),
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
        (self.time, armings_step::place(self.version.map(|version| version.0)))
    }

    fn written(self) -> Written { (self.time.0, self.version.map(|version| version.0)) }
}

impl From<EventHeader> for SlotWrite {
    fn from(event: EventHeader) -> Self {
        Self { time: event.system_from, version: event.position.map(|position| position.transaction) }
    }
}

/// The arms of the folded table, beside the newest removal of each row and of each table.
#[derive(Default)]
struct Folded {
    armed: Vec<(SlotWrite, FoldedRow, String, Armed)>,
    rows: BTreeMap<FoldedRow, Written>,
    tables: BTreeMap<TableRef, Written>,
}

impl Folded {
    fn read(entries: impl IntoIterator<Item = (SlotWrite, FoldedRowDeadline)>) -> Self {
        let mut folded = Self::default();
        for (at, entry) in entries {
            match entry {
                FoldedRowDeadline::Armed { row, role, armed } => folded.armed.push((at, row, role, armed)),
                FoldedRowDeadline::Cleared(row) => mark(&mut folded.rows, row, at),
                FoldedRowDeadline::TableCleared(table) => mark(&mut folded.tables, table, at),
            }
        }
        folded
    }
}

/// Notes that `removed` was removed at `at`, where no later removal of it is known.
fn mark<Name: Ord>(removals: &mut BTreeMap<Name, Written>, removed: Name, at: SlotWrite) {
    let newest = armings_step::newest(removals.get(&removed).copied(), at.written());
    removals.insert(removed, newest);
}

/// An armed slot stays unless its row's or table's removal marker was committed later.
/// Within one commit, removals take effect before its own arms ([`removal::stands`]).
pub fn live_folded_slots(entries: impl IntoIterator<Item = (SlotWrite, FoldedRowDeadline)>) -> FoldedArmings {
    let Folded { armed, rows, tables } = Folded::read(entries);
    collect_armings(armed.into_iter().filter_map(|(at, row, role, slot)| {
        let marker = |removed: Option<&Written>| removed.copied();
        removal::stands(at.written(), marker(rows.get(&row)), marker(tables.get(&row.table))).then_some((row, role, slot))
    }))
}

/// The time of the commit that wrote each arm of `entries`, by the event that the arm names: from where on
/// [`super::ended_slot::has_ended`] asks.
pub fn armed_times<'a>(entries: impl IntoIterator<Item = &'a (SlotWrite, FoldedRowDeadline)>) -> BTreeMap<Uuid, i64> {
    entries.into_iter().filter_map(|(at, entry)| match entry {
        FoldedRowDeadline::Armed { armed, .. } => Some((armed.event_id, at.time.0)),
        FoldedRowDeadline::Cleared(_) | FoldedRowDeadline::TableCleared(_) => None,
    }).collect()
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

fn collect_armings<Row: Ord>(armed: impl IntoIterator<Item = (Row, String, Armed)>) -> BTreeMap<Row, BTreeMap<String, Armed>> {
    let mut live = BTreeMap::<Row, BTreeMap<String, Armed>>::new();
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

    fn folded_in(table: &TableRef, row: u8) -> FoldedRow {
        FoldedRow { table: table.clone(), iid: Iid([row; 16]) }
    }

    #[test]
    fn a_folded_slot_is_cancelled_by_a_later_version_even_at_the_same_time() {
        let seats = TableRef::new("app", "seats");
        let arm = |row: u8, event: u128| FoldedRowDeadline::Armed {
            row: folded_in(&seats, row), role: "expire".into(), armed: Armed { at_micros: 9, event_id: Uuid::from_u128(event) },
        };
        let cleared = |row: u8| FoldedRowDeadline::Cleared(folded_in(&seats, row));
        let (kept, recreated, deleted, other) = (1, 2, 3, 4);
        let at = |version| SlotWrite { time: Timestamp(10), version: Some(TxId(version)) };
        let live = live_folded_slots([
            (at(1), arm(deleted, 1)), (at(2), cleared(deleted)),
            (at(2), arm(recreated, 2)), (at(2), cleared(recreated)),
            (at(1), arm(kept, 3)), (at(3), cleared(other)),
        ]);
        assert_eq!(live.keys().cloned().collect::<Vec<_>>(), vec![folded_in(&seats, kept), folded_in(&seats, recreated)]);
        let dropped = live_folded_slots([
            (at(1), arm(1, 1)), (at(4), arm(2, 2)), (at(3), FoldedRowDeadline::TableCleared(seats.clone())),
            (at(1), FoldedRowDeadline::Armed { row: folded_in(&TableRef::new("app", "kept"), 1), role: "expire".into(), armed: Armed { at_micros: 9, event_id: Uuid::from_u128(3) } }),
        ]);
        assert_eq!(dropped.keys().cloned().collect::<Vec<_>>(), vec![folded_in(&TableRef::new("app", "kept"), 1), folded_in(&seats, 2)]);
    }

    #[test]
    fn a_floor_drops_the_armings_written_at_or_below_it() {
        let armed = |event| Armed { at_micros: 9, event_id: Uuid::from_u128(event) };
        let table = TableRef::new("app", "seats");
        let rows = Armings::from([
            (row_in(&table, b"inherited"), BTreeMap::from([("due".to_owned(), armed(1))])),
            (row_in(&table, b"both"), BTreeMap::from([("due".to_owned(), armed(2)), ("own".to_owned(), armed(3))])),
        ]);
        let written = BTreeMap::from([1, 2, 3].map(|event| (Uuid::from_u128(event), Version(event as u64 + 2))));
        let mut armings = WrittenArmings::new(rows, written);
        armings.retain_above(Version(4));
        assert_eq!(armings.rows, Armings::from([
            (row_in(&table, b"both"), BTreeMap::from([("own".to_owned(), armed(3))])),
        ]));
    }

    #[test]
    fn a_retained_snapshot_and_ordered_clears_supply_the_same_original_armings() {
        use super::super::Slot;

        let table = TableRef::new("app", "seats");
        let recreated = row_in(&table, b"recreated");
        let (removed_row, recreated_row) = (folded_in(&table, 1), folded_in(&table, 2));
        let old = Armed { at_micros: 10, event_id: Uuid::from_u128(1) };
        let original = Armed { at_micros: 20, event_id: Uuid::from_u128(2) };
        let effective = Armed { event_id: Uuid::from_u128(3), ..original };
        let masked = Armed { at_micros: 30, event_id: Uuid::from_u128(4) };
        let masked_effective = Armed { event_id: Uuid::from_u128(5), ..masked };
        let at = |version| SlotWrite { time: Timestamp(10), version: Some(TxId(version)) };
        let arm = |row: &FoldedRow, armed| FoldedRowDeadline::Armed {
            row: row.clone(), role: "due".into(), armed,
        };
        let from_history = live_folded_slots([
            (at(1), arm(&removed_row, old)),
            (at(2), FoldedRowDeadline::TableCleared(table)),
            (at(2), arm(&recreated_row, original)),
        ]);
        let mut slots = Slots::default();
        slots.insert_restored("due".into(), original, Slot::Armed(effective), 3);
        slots.insert_restored("masked".into(), masked, Slot::Armed(masked_effective), 3);
        slots.fire("due", effective.event_id, 20).unwrap();

        let from_snapshot = snapshot_armings([(&recreated, &slots)], |armed| armed.event_id != masked.event_id);
        let slots = BTreeMap::from([("due".to_owned(), original)]);
        assert_eq!(from_history, BTreeMap::from([(recreated_row, slots.clone())]));
        assert_eq!(from_snapshot, BTreeMap::from([(recreated, slots)]));
    }
}
