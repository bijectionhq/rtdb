//! Per-group row counts of each grouped count constraint, kept as rows of [`group_counts_table`] so that checking one
//! is a point read and fold metadata stays bounded however many groups a table has.
//!
//! A group's count is a step function over valid time: the sum of the steps at or below `t` is how many rows count
//! towards the group at `t`. Steps below the writing transaction's system time are merged into one at
//! `Timestamp::MIN`, since a constraint is checked at the head or later, or at its own fixed `valid_at`, whose rows
//! are counted there.
//!
//! A count row is keyed by its constraint's counting epoch, the position since which the fold has kept that
//! constraint's counts. Redefining the rule, dropping the table or starting a new generation starts a new epoch,
//! so the rows of the previous one are never read again.
//!
//! A count row names its group by the lineage's keyed hash of the group key, never the key itself.
//! The row is shared by every subject in the group, so an erase cannot puncture it without corrupting the others'
//! counts; keyed, it neither holds nor confirms the erased value, as the iids of erased rows do not.

#[path = "group_counts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod group_counts_step;
use group_counts_step as step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod name_parts;

use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value},
    rtdb_keys::lineage::LineageKeys,
};
use serde::{Deserialize, Serialize};

use crate::meta::BranchTable;

use super::{Definitions, group_steps};

/// The most steps one group's row holds; a write that would exceed it is refused `Busy`.
pub const MAX_GROUP_COUNT_STEPS: usize = 4096;

const STEPS_COLUMN: &str = "steps";

pub fn group_counts_table() -> TableRef { TableRef::new("store", "group_counts") }

pub const GROUP_COUNT_COLUMNS: [&str; 2] = ["_id", STEPS_COLUMN];

/// One constraint's group in one counting epoch, as its count row is keyed.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CountedGroup {
    pub table: TableRef,
    pub constraint: String,
    pub epoch: u64,
    /// [`LineageKeys::counted_group`] of the group key.
    pub group: [u8; 32],
}

impl CountedGroup {
    pub fn keyed(keys: &LineageKeys, table: &TableRef, constraint: &str, epoch: u64, group: &[u8]) -> Self {
        Self { table: table.clone(), constraint: constraint.into(), epoch, group: keys.counted_group(table, constraint, group) }
    }

    /// The row that counts what the constraint of `self` lost sight of: rows that an erase took while no reader could decode the
    /// cell that names their group. The count of one of its groups is then wrong, and nobody knows of which. The lineage's hash
    /// of a group is not all zero, but by the chance that two groups share one.
    pub fn unplaced(&self) -> Self { Self { group: [0; 32], ..self.clone() } }

    pub fn is_unplaced(&self) -> bool { step::unplaced(&self.group) }

    /// The count row's `_id`: every part length-prefixed, so distinct groups never share one.
    pub fn id(&self) -> EntityId { EntityId::Binary(self.id_bytes()) }

    fn id_bytes(&self) -> Vec<u8> {
        name_parts::count_id(
            self.table.schema.as_bytes(), self.table.table.as_bytes(), self.constraint.as_bytes(), &self.group, self.epoch,
        )
    }

    /// The table whose rows the count row keyed `id` counts.
    pub(crate) fn counted_table(id: &[u8]) -> Option<TableRef> {
        let (schema, table) = name_parts::schema_and_table(id)?;
        Some(TableRef::new(std::str::from_utf8(schema).ok()?, std::str::from_utf8(table).ok()?))
    }
}

/// Ascending by time, with no zero steps.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupCount(Vec<(Timestamp, i64)>);

impl GroupCount {
    pub fn at(&self, at: Timestamp) -> u64 { group_steps::count_at(&self.0, at) }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    /// Its steps, ascending by time, none zero.
    pub fn steps(&self) -> &[(Timestamp, i64)] { &self.0 }

    /// The count of `steps`, refusing steps out of ascending time order or a zero step.
    pub fn from_steps(steps: Vec<(Timestamp, i64)>) -> Result<Self> {
        if !group_steps::stands(&steps) {
            return Err(Anomaly::from_code(crate::errors::GROUP_COUNT_ROW, "A group count's steps are out of order or zero"));
        }
        Ok(Self(steps))
    }

    /// This count with `steps` added, the steps below `floor` merged into one at the start of time.
    pub fn merged(&self, steps: &[(Timestamp, i64)], floor: Timestamp) -> Result<Self> {
        let merged = group_steps::merge(&self.0, steps, floor).ok_or_else(out_of_range)?;
        if !step::steps_fit(merged.len(), MAX_GROUP_COUNT_STEPS) {
            return Err(Anomaly::from_code(crate::errors::GROUP_COUNT_FULL, "The group's count holds too many future steps"));
        }
        Ok(Self(merged))
    }

    /// Whether `steps` raise a count at some instant. Only then does the constraint have to judge them.
    pub fn raises(steps: &[(Timestamp, i64)]) -> bool { group_steps::raises(steps) }

    /// The count of one more row that no group is known of.
    pub fn one_more(&self) -> Result<Self> { self.merged(&[(Timestamp::MIN, 1)], Timestamp::MIN) }

    /// The count row of `group`.
    pub fn cells(&self, group: &CountedGroup) -> StructFields<Value> {
        // Each allocated (Timestamp, i64) already occupies at least sixteen bytes.
        let mut steps = Vec::with_capacity(step::step_bytes(self.0.len()));
        for (time, step) in &self.0 {
            steps.extend_from_slice(&time.0.to_be_bytes());
            steps.extend_from_slice(&step.to_be_bytes());
        }
        StructFields::from([("_id".into(), Value::Binary(group.id_bytes())), (STEPS_COLUMN.into(), Value::Binary(steps))])
    }

    /// The count a row holds; no cells, as for a deleted row, count nothing.
    pub fn from_cells(cells: Option<&StructFields<Value>>) -> Result<Self> {
        let Some(cells) = cells else { return Ok(Self::default()); };
        let invalid = || Anomaly::from_code(crate::errors::GROUP_COUNT_ROW, "A group count row is malformed");
        let Some(Value::Binary(steps)) = cells.get(STEPS_COLUMN) else { return Err(invalid()); };
        let (words, bytes) = steps.as_chunks::<8>();
        let (pairs, odd) = words.as_chunks::<2>();
        if !step::complete_pairs(bytes.len(), odd.len()) { return Err(invalid()); }
        let steps = pairs.iter()
            .map(|&[time, step]| (Timestamp(i64::from_be_bytes(time)), i64::from_be_bytes(step))).collect::<Vec<_>>();
        Self::from_steps(steps).map_err(|_| invalid())
    }
}

fn out_of_range() -> Anomaly {
    Anomaly::from_code(crate::errors::GROUP_COUNT, "A grouped count would fall below zero or leave its range")
}

impl Definitions {
    /// The position since which the fold has kept the counts of `table`'s `constraint` at the head: the newest
    /// definition from which every later one kept them. `None` where the table, live, has no such constraint.
    pub fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64> {
        let history = self.tables.get(table)?;
        let newest = history.last()?;
        let mut current = &newest.definition;
        if !step::counts_rule(current.dropped, current.grouped_constraints.contains_key(constraint)) { return None; }
        let mut oldest = newest;
        for defined in history.iter().rev().skip(1) {
            if !keeps_group_counts(Some(&defined.definition), current, constraint) { return Some(oldest.basis.position()); }
            oldest = defined;
            current = &defined.definition;
        }
        // The run reaches the oldest retained definition, which carries any start eviction took from before it.
        Some(step::epoch_start(oldest.carried.count_epochs.get(constraint).copied(), oldest.basis.position()))
    }
}

/// Whether a table's live definition going from `previous` to `next` keeps the counts of `constraint`: the table is
/// neither dropped nor given a new generation, and the rule is unchanged.
pub fn keeps_group_counts(previous: Option<&BranchTable>, next: &BranchTable, constraint: &str) -> bool {
    previous.is_some_and(|previous| {
        let rule = previous.grouped_constraints.get(constraint)
            .map(|rule| next.grouped_constraints.get(constraint) == Some(rule));
        step::keeps_epoch(next.dropped, previous.generation, next.generation, rule)
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_storage_encoding::coord::Cut as Basis;

    use super::*;
    use crate::{history::DbHead, meta::GroupedCount};
    use rtdb_storage_encoding::coord::TimedCut as Cut;

    const DATABASE_ID: [u8; 16] = [3; 16];

    fn table() -> TableRef { TableRef::new("public", "seats") }

    fn at(meta: &DbHead, position: u64) -> DbHead {
        meta.advance(Cut { basis: Basis::new(DATABASE_ID, position), system_time: Timestamp(position as i64) }).unwrap()
    }

    fn definition(n: u64) -> BranchTable {
        let rule = GroupedCount { column: "room".into(), prefix_bytes: None, equals: BTreeMap::new(), valid_at: None, n };
        BranchTable { grouped_constraints: BTreeMap::from([("per_room".into(), rule)]), ..BranchTable::default() }
    }

    fn define(meta: &DbHead, position: u64, definition: BranchTable) -> DbHead {
        at(meta, position).define(table(), definition, Timestamp::MIN).unwrap()
    }

    #[test]
    fn a_group_count_is_the_sum_of_its_steps_up_to_the_time_asked() -> Result<()> {
        let count = GroupCount::default().merged(&[(Timestamp::MIN, 2), (Timestamp(50), -1)], Timestamp(10))?;
        assert_eq!(count.at(Timestamp(10)), 2);
        assert_eq!(count.at(Timestamp(50)), 1, "a row whose valid time ends stops counting");
        assert!(count.merged(&[(Timestamp::MIN, -1)], Timestamp(60))?.is_empty(), "steps below the floor merge away");
        Ok(())
    }

    #[test]
    fn a_count_below_zero_is_a_fault_and_too_many_steps_are_busy() {
        assert!(GroupCount::default().merged(&[(Timestamp::MIN, -1)], Timestamp(10)).is_err());
        let steps = (0..=MAX_GROUP_COUNT_STEPS as i64).map(|time| (Timestamp(100 + time), 1)).collect::<Vec<_>>();
        assert_eq!(GroupCount::default().merged(&steps, Timestamp(10)).unwrap_err().code.name, "rtdb/group-count-full");
    }

    #[test]
    fn count_ids_frame_each_name_and_keep_the_full_epoch() {
        let group = CountedGroup {
            table: TableRef::new("a", "bc"), constraint: "d".into(), group: [0; 32], epoch: u64::MAX,
        };
        let mut bytes = Vec::new();
        for part in [b"a".as_slice(), b"bc", b"d", &[0; 32]] {
            bytes.extend_from_slice(&(part.len() as u64).to_be_bytes());
            bytes.extend_from_slice(part);
        }
        bytes.extend_from_slice(&u64::MAX.to_be_bytes());
        assert_eq!(group.id_bytes(), bytes);
        assert_eq!(CountedGroup::counted_table(&bytes), Some(group.table.clone()));
        assert_ne!(group.id(), CountedGroup { table: TableRef::new("ab", "c"), ..group.clone() }.id());
        assert_ne!(group.id(), CountedGroup { epoch: 0, ..group.clone() }.id());
        assert_ne!(group.id(), CountedGroup { group: [1; 32], ..group.clone() }.id());
    }

    #[test]
    fn a_count_row_reads_back_as_the_count_it_was_written_from() -> Result<()> {
        let group = CountedGroup::keyed(&rtdb_keys::memory::lineage_keys(), &table(), "per_room", 7, b"r1");
        let count = GroupCount::default().merged(&[(Timestamp::MIN, 2), (Timestamp(50), -1)], Timestamp(10))?;
        let cells = count.cells(&group);
        assert_eq!(cells.get("_id").unwrap().owned_entity_id()?, group.id());
        assert_eq!(GroupCount::from_cells(Some(&cells))?, count);
        assert_eq!(GroupCount::from_cells(None)?, GroupCount::default());
        Ok(())
    }

    #[test]
    fn only_steps_that_add_a_row_at_some_instant_raise_a_count() {
        let steps = |steps: &[(i64, i64)]| GroupCount::raises(&steps.iter().map(|&(at, step)| (Timestamp(at), step)).collect::<Vec<_>>());
        assert!(steps(&[(5, 1)]) && steps(&[(1, -1), (5, 2)]));
        assert!(!steps(&[]) && !steps(&[(5, -1)]) && !steps(&[(1, -1), (5, 1)]), "a row that is gone for a time adds none");
    }

    #[test]
    fn the_rows_without_a_known_group_are_counted_apart_from_every_group() -> Result<()> {
        let group = CountedGroup::keyed(&rtdb_keys::memory::lineage_keys(), &table(), "per_room", 7, b"r1");
        assert!(group.unplaced().is_unplaced() && !group.is_unplaced() && group.id() != group.unplaced().id());
        assert_eq!(GroupCount::default().one_more()?.one_more()?.at(Timestamp::MIN), 2);
        Ok(())
    }

    #[test]
    fn a_count_row_holds_no_group_key() {
        let group = CountedGroup::keyed(&rtdb_keys::memory::lineage_keys(), &table(), "per_room", 7, b"room-salary");
        let encoded = bincode::serialize(&group).unwrap();
        assert!(!encoded.windows(b"room-salary".len()).any(|window| window == b"room-salary"));
        let EntityId::Binary(id) = group.id() else { panic!("a count row is keyed by bytes") };
        assert!(!id.windows(b"room-salary".len()).any(|window| window == b"room-salary"));
    }

    #[test]
    fn changing_or_dropping_a_grouped_constraint_starts_a_new_counting_epoch() {
        let meta = define(&DbHead::genesis(DATABASE_ID), 1, definition(2));
        assert_eq!(meta.definitions().group_count_epoch(&table(), "per_room"), Some(1));
        let kept = define(&meta, 2, definition(2));
        assert_eq!(kept.definitions().group_count_epoch(&table(), "per_room"), Some(1));
        let changed = define(&kept, 3, definition(3));
        assert_eq!(changed.definitions().group_count_epoch(&table(), "per_room"), Some(3));
        let restored = define(&changed, 4, definition(2));
        assert_eq!(restored.definitions().group_count_epoch(&table(), "per_room"), Some(4), "a restored rule does not read its old counts");
        let dropped = define(&restored, 5, BranchTable { generation: 2, dropped: true, ..BranchTable::default() });
        assert_eq!(dropped.definitions().group_count_epoch(&table(), "per_room"), None);
    }
}
