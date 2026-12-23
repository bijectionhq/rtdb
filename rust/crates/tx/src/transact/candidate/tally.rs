//! The tallies a candidate's row writes move: the counts of grouped constraints, kept as a row that the candidate
//! reads by point lookup and rewrites once per record.

use rtdb_fold_persisted::meta::{BranchTable, GroupedCount};
use rtdb_fold_persisted::history::{CountedGroup, GroupCount, keeps_group_counts};
use rtdb_fold_persisted::history::group_counts_table;
use rtdb_value::{id::{EntityId, TableRef}, error::Result, time::Interval, timestamp::Timestamp, value::Value};

use super::super::db_writer::{Version, visible};
use super::super::state::{Rows, current_generation};
use super::*;

type Steps = BTreeMap<Timestamp, i64>;

impl Candidate<'_> {
    /// Whether a write to `table` moves a tally, so its prior history has to be kept until [`Self::fold_tallies`].
    pub(super) fn tallied(&self, table: &TableRef) -> bool {
        self.meta.table(table).is_some_and(|definition| !definition.grouped_constraints.is_empty())
    }

    /// The least valid time at which a grouped constraint of `table` counts a row.
    fn counted_from(&self, table: &TableRef) -> Timestamp {
        self.meta.table(table).into_iter().flat_map(|definition| definition.grouped_constraints.values())
            .filter_map(|rule| rule.valid_at).fold(self.cut.system_time, Timestamp::min)
    }

    /// Keeps the versions of `id` that stood before this candidate's first write to it since the last fold.
    pub(super) fn remember(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        if !self.tallied(table) || self.before.contains_key(&(table.clone(), id.clone())) { return Ok(()); }
        let history = self.standing(table, id, self.counted_from(table))?;
        self.before.insert((table.clone(), id.clone()), history);
        Ok(())
    }

    /// The count of `group` as this candidate stands: its own tally, else the group's row.
    fn group_count(&self, group: &CountedGroup) -> Result<GroupCount> {
        if let Some(count) = self.counts.get(group) { return Ok(count.clone()); }
        let history = self.view.reads.standing(&group_counts_table(), &group.id(), self.cut.system_time)?;
        GroupCount::from_cells(visible(&history, self.cut.system_time).and_then(|version| version.cells.as_ref()))
    }

    /// Folds what the remembered writes did to the grouped counts into this candidate's tallies.
    pub(super) fn fold_tallies(&mut self) -> Result<()> {
        let now = self.cut.system_time;
        let mut groups = BTreeMap::<CountedGroup, Steps>::new();
        let keys = self.view.head.snapshot().lineage_keys();
        for ((table, id), before) in std::mem::take(&mut self.before) {
            let after = self.standing(&table, &id, self.counted_from(&table))?;
            let Some(definition) = self.meta.table(&table) else { continue; };
            for (constraint, rule) in &definition.grouped_constraints {
                let Some(epoch) = self.meta.group_count_epoch(&table, constraint) else { continue; };
                for (sign, history) in [(-1, &before), (1, &after)] {
                    for (group, steps) in contribution(rule, history, now)? {
                        let into = groups.entry(CountedGroup::keyed(keys, &table, constraint, epoch, &group)).or_default();
                        for (time, step) in steps { *into.entry(time).or_default() += sign * step; }
                    }
                }
            }
        }
        for (group, steps) in groups {
            let steps = steps.into_iter().filter(|(_, step)| *step != 0).collect::<Vec<_>>();
            if steps.is_empty() { continue; }
            let count = self.group_count(&group)?.merged(&steps, now)?;
            self.counts.insert(group, count);
        }
        Ok(())
    }

    /// Counts every row of `table` under the grouped constraints whose counts the fold did not keep across
    /// `previous` becoming `definition`, each in the counting epoch the definition starts.
    pub(super) fn count_declared_groups(&mut self, table: &TableRef, previous: Option<&BranchTable>, definition: &BranchTable) -> Result<()> {
        let now = self.cut.system_time;
        let declared = definition.grouped_constraints.iter()
            .filter(|(name, _)| !keeps_group_counts(previous, definition, name))
            .filter_map(|(name, rule)| Some((name.clone(), self.meta.group_count_epoch(table, name)?, rule.clone())))
            .collect::<Vec<_>>();
        if declared.is_empty() || definition.dropped { return Ok(()); }
        self.counts.retain(|counted, _| !(counted.table == *table
            && declared.iter().any(|(name, epoch, _)| counted.constraint == *name && counted.epoch == *epoch)));
        let mut groups = BTreeMap::<CountedGroup, Steps>::new();
        let keys = self.view.head.snapshot().lineage_keys();
        for (_, history) in self.entities(table)? {
            for (constraint, epoch, rule) in &declared {
                for (group, steps) in contribution(rule, &history, now)? {
                    let into = groups.entry(CountedGroup::keyed(keys, table, constraint, *epoch, &group)).or_default();
                    for (time, step) in steps { *into.entry(time).or_default() += step; }
                }
            }
        }
        for (group, steps) in groups {
            let steps = steps.into_iter().filter(|(_, step)| *step != 0).collect::<Vec<_>>();
            if steps.is_empty() { continue; }
            let count = GroupCount::default().merged(&steps, now)?;
            self.counts.insert(group, count);
        }
        Ok(())
    }

    /// Recomputes census secondary-index bytes for surviving pre-existing rows of `table`
    /// when a declaration adds or drops an ordered or ranked secondary index.
    pub(super) fn recount_declared_indexes(&mut self, table: &TableRef, definition: &BranchTable) -> Result<()> {
        if !rtdb_fold_persisted::census::includes(table) {
            return Ok(());
        }
        if definition.dropped {
            self.census_indexes.remove(table);
            return Ok(());
        }
        let initial = self.view.meta().table(table);
        let unchanged = initial.is_some_and(|prior| {
            !prior.dropped && prior.indexes == definition.indexes && prior.side_indexes == definition.side_indexes
        }) || (initial.is_none() && definition.indexes.is_empty() && definition.side_indexes.is_empty());
        if unchanged {
            self.census_indexes.remove(table);
            return Ok(());
        }
        let now = self.cut.system_time;
        let span = Interval::new(now, Timestamp::MAX)?;
        let mut rows = Vec::new();
        for (iid, history) in self.view.reads.table_iids(table)? {
            let history = current_generation(self.view.meta(), table, history);
            if history.is_empty() { continue; }
            let mut segments = Vec::new();
            for (from, to, version) in visible_segments(&history, span) {
                let Some(cells) = &version.cells else { return Err(crate::errors::invalid_record()) };
                let (_, size) = rtdb_fold_persisted::census::measure(table, Some(definition), cells.clone())?;
                segments.push((Interval::new(from, to)?, size.index_bytes));
            }
            if !segments.is_empty() {
                rows.push((iid, segments));
            }
        }
        if rows.is_empty() {
            self.census_indexes.remove(table);
        } else {
            self.census_indexes.insert(table.clone(), rows);
        }
        Ok(())
    }

    fn constrained_groups(&self) -> impl Iterator<Item = (&CountedGroup, &GroupedCount, &GroupCount)> {
        self.counts.iter().filter_map(|(counted, count)| {
            let rule = self.meta.table(&counted.table)?.grouped_constraints.get(&counted.constraint)?;
            (self.meta.group_count_epoch(&counted.table, &counted.constraint) == Some(counted.epoch))
                .then_some((counted, rule, count))
        })
    }

    pub(super) fn check_grouped_clearance(&self, visibility: &DecisionVisibility) -> Result<()> {
        for (counted, rule, _) in self.constrained_groups() {
            let label = self.meta.visibility(&counted.table);
            let fixed_label = label.and_then(|label| rule.equals.get(&label.column)).map(Vec::as_slice);
            require_constraint_clearance(visibility, label.is_some(), fixed_label)?;
        }
        Ok(())
    }

    /// Checks the groups this candidate moved against their constraints.
    pub(super) fn check_grouped_counts(&self) -> Result<()> {
        for (_, rule, count) in self.constrained_groups() {
            if count.at(rule.valid_at.unwrap_or(self.cut.system_time)) > rule.n {
                return Err(Anomaly::capacity_exceeded());
            }
        }
        Ok(())
    }
}

/// What one entity's history adds to each group of `rule`, as steps over valid time. A segment that ends at or
/// before `now` cancels out once the fold merges the steps below the head, so it is not evaluated.
fn contribution(rule: &GroupedCount, history: &[Version], now: Timestamp) -> Result<BTreeMap<Vec<u8>, Steps>> {
    let mut groups = BTreeMap::<Vec<u8>, Steps>::new();
    let mut add = |version: &Version, from: Timestamp, until: Option<Timestamp>| -> Result<()> {
        let Some(cells) = version.cells.as_ref() else { return Ok(()); };
        let Some(group) = rule.group(cells)? else { return Ok(()); };
        let steps = groups.entry(group.to_vec()).or_default();
        *steps.entry(from).or_default() += 1;
        if let Some(until) = until { *steps.entry(until).or_default() -= 1; }
        Ok(())
    };
    if let Some(at) = rule.valid_at {
        if let Some(version) = visible(history, at) { add(version, Timestamp::MIN, None)?; }
    } else if now < Timestamp::MAX {
        for (start, end, version) in visible_segments(history, Interval::new(now, Timestamp::MAX)?) {
            let (from, until) = segment_steps::steps(start.0, end.0, now.0);
            add(version, Timestamp(from), until.map(Timestamp))?;
        }
    }
    Ok(groups)
}

#[cfg(test)]
mod tests {
    use rtdb_value::{time::Interval, ordered::StructFields};

    use super::*;

    fn rule(valid_at: Option<Timestamp>) -> GroupedCount {
        GroupedCount { column: "room".into(), prefix_bytes: None, equals: BTreeMap::new(), valid_at, n: 1 }
    }

    #[test]
    fn ordered_capacity_requires_clearance_of_the_declared_domain() {
        use rtdb_value::{error::{ForbiddenKind, Kind}, labels::ReaderScope};
        let low = ReaderScope::scoped(LabelScope {
            read: [b"low".to_vec()].into(), write: [b"low".to_vec()].into(),
        }).for_decision();
        let forbidden = Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter);
        assert!(require_constraint_clearance(&low, false, None).is_ok());
        assert!(require_constraint_clearance(&low, true, Some(b"low")).is_ok());
        assert_eq!(require_constraint_clearance(&low, true, None).unwrap_err().kind, forbidden);
        assert_eq!(require_constraint_clearance(&low, true, Some(b"high")).unwrap_err().kind, forbidden);
        assert!(require_constraint_clearance(&DecisionVisibility::unrestricted(), true, None).is_ok());
    }

    fn put(room: &[u8], from: i64, until: Timestamp) -> Version {
        Version {
            system_from: Timestamp(from), position: None, valid: Interval::new(Timestamp(from), until).unwrap(),
            cells: Some(StructFields::from([("room".into(), Value::Binary(room.to_vec()))])),
        }
    }

    #[test]
    fn interval_sweep_matches_newest_first_probes_across_deletes_and_ties() {
        let deleted = Version { cells: None, ..put(b"", 3, Timestamp(6)) };
        let history = [deleted, put(b"a", 1, Timestamp(8)), put(b"b", 3, Timestamp(5)),
            put(b"c", 6, Timestamp(9)), put(b"d", -2, Timestamp(10))];
        let span = Interval::new(Timestamp(0), Timestamp(11)).unwrap();
        let segments: Vec<_> = visible_segments(&history, span).collect();
        for t in (0..11).map(Timestamp) {
            let actual = segments.iter().find(|(from, to, _)| *from <= t && t < *to).map(|(_, _, version)| *version);
            assert_eq!(actual, visible(&history, t));
        }
        assert_eq!(segments.iter().map(|(from, to, _)| (from.0, to.0)).collect::<Vec<_>>(),
            [(0, 1), (1, 3), (6, 8), (8, 9), (9, 10)]);
    }

    #[test]
    fn a_row_counts_from_the_head_until_its_valid_time_ends() -> Result<()> {
        let history = [put(b"a", 10, Timestamp(90))];
        assert_eq!(contribution(&rule(None), &history, Timestamp(20))?,
            BTreeMap::from([(b"a".to_vec(), Steps::from([(Timestamp::MIN, 1), (Timestamp(90), -1)]))]));
        assert!(contribution(&rule(None), &history, Timestamp(90))?.is_empty(), "a row that ended before the head counts nowhere");
        Ok(())
    }

    #[test]
    fn a_row_moving_group_in_the_future_counts_in_each_from_when_it_is_visible_there() -> Result<()> {
        let history = [put(b"b", 50, Timestamp::MAX), put(b"a", 10, Timestamp::MAX)];
        let groups = contribution(&rule(None), &history, Timestamp(20))?;
        assert_eq!(groups, BTreeMap::from([
            (b"a".to_vec(), Steps::from([(Timestamp::MIN, 1), (Timestamp(50), -1)])),
            (b"b".to_vec(), Steps::from([(Timestamp(50), 1)])),
        ]));
        Ok(())
    }

    #[test]
    fn a_fixed_valid_time_rule_counts_only_what_is_visible_then() -> Result<()> {
        let history = [put(b"a", 10, Timestamp(30))];
        assert_eq!(contribution(&rule(Some(Timestamp(15))), &history, Timestamp(100))?,
            BTreeMap::from([(b"a".to_vec(), Steps::from([(Timestamp::MIN, 1)]))]));
        assert!(contribution(&rule(Some(Timestamp(40))), &history, Timestamp(100))?.is_empty());
        Ok(())
    }
}
