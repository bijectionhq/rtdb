//! Per-group row counts of each grouped count constraint, so that checking one is a point read.
//!
//! A group's count is a step function over valid time: the sum of the steps at or below `t` is how many rows count
//! towards the group at `t`. Steps below the head's system time are merged into one at `Timestamp::MIN`, since a
//! constraint is checked at the head or later, or at its own fixed `valid_at`, whose rows are folded there.

use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef, Timestamp};
use serde::{Deserialize, Serialize};

use super::{BranchTable, FoldMeta};

/// One constraint's group, as the fold keys its count.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CountedGroup {
    pub table: TableRef,
    pub constraint: String,
    pub group: Vec<u8>,
}

/// Ascending by time, with no zero steps.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct GroupCount(Vec<(Timestamp, i64)>);

impl GroupCount {
    fn at(&self, at: Timestamp) -> u64 {
        let total: i64 = self.0.iter().take_while(|(time, _)| *time <= at).map(|(_, step)| step).sum();
        u64::try_from(total).unwrap_or(0)
    }

    fn merged(&self, steps: &[(Timestamp, i64)], floor: Timestamp) -> Result<Self> {
        let mut merged = std::collections::BTreeMap::<Timestamp, i64>::new();
        for &(time, step) in self.0.iter().chain(steps) {
            let time = if time < floor { Timestamp::MIN } else { time };
            let sum = merged.entry(time).or_default();
            *sum = sum.checked_add(step).ok_or_else(negative)?;
        }
        merged.retain(|_, step| *step != 0);
        let mut running = 0i64;
        for step in merged.values() {
            running += step;
            if running < 0 { return Err(negative()); }
        }
        Ok(Self(merged.into_iter().collect()))
    }
}

fn negative() -> Anomaly {
    Anomaly::fault("rtdb/group-count", "A grouped count would fall below zero")
}

impl FoldMeta {
    /// How many rows count towards `group` at valid time `at`; `at` is the head's system time or later, or the
    /// constraint's own `valid_at`.
    pub fn group_count(&self, group: &CountedGroup, at: Timestamp) -> u64 {
        self.group_counts.get(group).map_or(0, |count| count.at(at))
    }

    pub(super) fn apply_group_count(&mut self, group: CountedGroup, steps: &[(Timestamp, i64)]) -> Result<()> {
        let count = self.group_counts.get(&group).cloned().unwrap_or_default().merged(steps, self.head.system_time)?;
        if count.0.len() > self.limits.steps_per_count_group {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/fold-meta-full", "The group's count budget is full")
                .with_context("map", "count-group-steps".into()));
        }
        if count.0.is_empty() {
            self.group_counts.remove(&group);
        } else {
            self.group_counts.insert(group, count);
        }
        Ok(())
    }

    /// Forgets the counts of `table`'s grouped constraints whose counts `next` does not keep.
    pub(super) fn prune_group_counts(&mut self, table: &TableRef, previous: Option<&BranchTable>, next: &BranchTable) {
        let stale = self.group_counts.keys()
            .filter(|counted| counted.table == *table && !keeps_group_counts(previous, next, &counted.constraint))
            .cloned().collect::<Vec<_>>();
        for counted in stale { self.group_counts.remove(&counted); }
    }
}

/// Whether a table's live definition going from `previous` to `next` keeps the counts of `constraint`: the table is
/// neither dropped nor given a new generation, and the rule is unchanged.
pub fn keeps_group_counts(previous: Option<&BranchTable>, next: &BranchTable, constraint: &str) -> bool {
    previous.is_some_and(|previous| {
        !next.dropped && previous.generation == next.generation
            && previous.grouped_constraints.get(constraint).is_some_and(|rule| next.grouped_constraints.get(constraint) == Some(rule))
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rtdb_types::rtdb_v1::Basis;

    use super::*;
    use crate::fold_meta::{Cut, FoldMetaEffect, FoldMetaLimits, GroupedCount};

    const INCARNATION: [u8; 16] = [3; 16];

    fn group() -> CountedGroup {
        CountedGroup { table: TableRef::new("public", "seats"), constraint: "per_room".into(), group: b"r1".to_vec() }
    }

    fn at(meta: &FoldMeta, position: u64, time: i64) -> FoldMeta {
        meta.advance(Cut { basis: Basis::new(INCARNATION, position), system_time: Timestamp(time) }).unwrap()
    }

    fn definition(n: u64) -> BranchTable {
        let rule = GroupedCount { column: "room".into(), prefix_bytes: None, equals: BTreeMap::new(), valid_at: None, n };
        BranchTable { grouped_constraints: BTreeMap::from([("per_room".into(), rule)]), ..BranchTable::default() }
    }

    #[test]
    fn a_group_count_is_the_sum_of_its_steps_up_to_the_time_asked() -> Result<()> {
        let meta = at(&FoldMeta::new(INCARNATION), 1, 10)
            .apply(FoldMetaEffect::CountGroup { group: group(), steps: vec![(Timestamp::MIN, 2), (Timestamp(50), -1)] })?;
        assert_eq!(meta.group_count(&group(), Timestamp(10)), 2);
        assert_eq!(meta.group_count(&group(), Timestamp(50)), 1, "a row whose valid time ends stops counting");
        let meta = at(&meta, 2, 60).apply(FoldMetaEffect::CountGroup { group: group(), steps: vec![(Timestamp::MIN, -1)] })?;
        assert_eq!(meta.group_count(&group(), Timestamp(60)), 0);
        assert_eq!(meta.group_counts.len(), 0, "a group that counts nothing at or after the head leaves the fold");
        Ok(())
    }

    #[test]
    fn a_count_below_zero_is_a_fold_fault() {
        let meta = at(&FoldMeta::new(INCARNATION), 1, 10);
        assert!(meta.apply(FoldMetaEffect::CountGroup { group: group(), steps: vec![(Timestamp::MIN, -1)] }).is_err());
    }

    #[test]
    fn a_group_count_budget_refusal_identifies_its_map() {
        let limits = FoldMetaLimits { steps_per_count_group: 0, ..FoldMetaLimits::default() };
        let meta = at(&FoldMeta::new(INCARNATION).with_limits(limits), 1, 10);
        let refusal = meta.apply(FoldMetaEffect::CountGroup { group: group(), steps: vec![(Timestamp::MIN, 1)] }).unwrap_err();
        assert_eq!(refusal.code, "rtdb/fold-meta-full");
        assert_eq!(refusal.context["map"], "count-group-steps");
    }

    #[test]
    fn changing_or_dropping_a_grouped_constraint_forgets_its_counts() -> Result<()> {
        let table = group().table;
        let meta = at(&FoldMeta::new(INCARNATION), 1, 10)
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: definition(2) })?
            .apply(FoldMetaEffect::CountGroup { group: group(), steps: vec![(Timestamp::MIN, 1)] })?;
        let kept = at(&meta, 2, 20).apply(FoldMetaEffect::Define { table: table.clone(), definition: definition(2) })?;
        assert_eq!(kept.group_count(&group(), Timestamp(20)), 1);
        let changed = at(&meta, 2, 20).apply(FoldMetaEffect::Define { table: table.clone(), definition: definition(3) })?;
        assert_eq!(changed.group_count(&group(), Timestamp(20)), 0);
        let dropped = BranchTable { generation: 2, dropped: true, ..BranchTable::default() };
        let dropped = at(&meta, 2, 20).apply(FoldMetaEffect::Define { table, definition: dropped })?;
        assert_eq!(dropped.group_count(&group(), Timestamp(20)), 0);
        Ok(())
    }
}
