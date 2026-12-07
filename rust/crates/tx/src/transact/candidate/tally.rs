//! The tallies a candidate's row writes move: the store's byte balances and the counts of grouped constraints, each
//! kept as a row that the candidate reads by point lookup and rewrites once per record.

use rtdb_fold_persisted::store::{VALUE_COLUMN, sizes::SizeBalance, sizes::SizeBucket, sizes::SizeDelta, sizes::size_change, sizes::store_sizes_table};
use rtdb_fold_persisted::meta::store_rows::store_table;
use rtdb_fold_persisted::meta::{FoldMetaView, BranchTable, CountedGroup, GroupCount, GroupedCount, keeps_group_counts};
use rtdb_fold_persisted::meta::group_counts_table;
use rtdb_value::{id::{EntityId, TableRef}, error::Result, time::Interval, timestamp::Timestamp, value::Value};

use super::super::db_writer::{Version, visible};
use super::super::state::{Rows, current_generation};
use super::*;

type Steps = BTreeMap<Timestamp, i64>;

impl Candidate<'_> {
    /// Whether a write to `table` moves a tally, so its prior history has to be kept until [`Self::fold_tallies`].
    pub(super) fn tallied(&self, table: &TableRef) -> bool {
        *table == store_table() || self.meta.table(table).is_some_and(|definition| !definition.grouped_constraints.is_empty())
    }

    /// Keeps the history `id` had before this candidate's first write to it since the last fold.
    pub(super) fn remember(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        if !self.tallied(table) || self.before.contains_key(&(table.clone(), id.clone())) { return Ok(()); }
        let history = self.history(table, id)?;
        self.before.insert((table.clone(), id.clone()), history);
        Ok(())
    }

    /// The balance of `bucket` as this candidate stands: its own tally, else the bucket's row.
    fn size_balance(&self, bucket: &SizeBucket) -> Result<SizeBalance> {
        if let Some(balance) = self.sizes.get(bucket) { return Ok(*balance); }
        let history = self.view.reads.history(&store_sizes_table(), &bucket.id())?;
        SizeBalance::from_cells(visible(&history, self.cut.system_time).and_then(|version| version.cells.as_ref()))
    }

    /// The count of `group` as this candidate stands: its own tally, else the group's row.
    fn group_count(&self, group: &CountedGroup) -> Result<GroupCount> {
        if let Some(count) = self.counts.get(group) { return Ok(count.clone()); }
        let history = self.view.reads.history(&group_counts_table(), &group.id())?;
        GroupCount::from_cells(visible(&history, self.cut.system_time).and_then(|version| version.cells.as_ref()))
    }

    /// Folds what the remembered writes did to the store's balances and the grouped counts into this candidate's
    /// tallies.
    pub(super) fn fold_tallies(&mut self) -> Result<()> {
        let now = self.cut.system_time;
        let mut sizes = BTreeMap::<SizeBucket, SizeDelta>::new();
        let mut groups = BTreeMap::<CountedGroup, Steps>::new();
        let keys = self.view.head.snapshot.lineage_keys().clone();
        for ((table, id), before) in std::mem::take(&mut self.before) {
            let after = self.history(&table, &id)?;
            if table == store_table() {
                let EntityId::Binary(key) = &id else { continue; };
                let (was, is) = (value_len(&before, now), value_len(&after, now));
                if was.is_none() && is.is_some() { self.effects.push(Effect::StoreKey(key.clone())); }
                if let Some((bucket, delta)) = size_change(key, was, is)? {
                    let sum = sizes.entry(bucket).or_default();
                    *sum = sum.plus(delta)?;
                }
                continue;
            }
            let rules = self.meta.table(&table).map(|definition| definition.grouped_constraints.clone()).unwrap_or_default();
            for (constraint, rule) in rules {
                let Some(epoch) = self.meta.group_count_epoch(&table, &constraint) else { continue; };
                for (sign, history) in [(-1, &before), (1, &after)] {
                    for (group, steps) in contribution(&rule, history, now)? {
                        let into = groups.entry(CountedGroup::keyed(&keys, &table, &constraint, epoch, &group)).or_default();
                        for (time, step) in steps { *into.entry(time).or_default() += sign * step; }
                    }
                }
            }
        }
        for (bucket, delta) in sizes {
            if delta.is_zero() { continue; }
            let balance = self.size_balance(&bucket)?.apply(delta)?;
            self.sizes.insert(bucket, balance);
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
        let keys = self.view.head.snapshot.lineage_keys();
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
        if !rtdb_fold_persisted::census::includes(table) || *table == store_table() {
            return Ok(());
        }
        if definition.dropped {
            self.census_indexes.remove(table);
            return Ok(());
        }
        let initial = self.view.meta().table(table);
        let unchanged = initial.is_some_and(|prior| {
            !prior.dropped && prior.indexes == definition.indexes && prior.ranked_indexes == definition.ranked_indexes
        }) || (initial.is_none() && definition.indexes.is_empty() && definition.ranked_indexes.is_empty());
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
            let points = super::endpoints(&history, span);
            let mut segments = Vec::new();
            for pair in points.windows(2) {
                let interval = Interval::new(pair[0], pair[1])?;
                if let Some(cells) = visible(&history, pair[0]).and_then(|version| version.cells.as_ref()) {
                    let (_, size) = rtdb_fold_persisted::census::measure(table, Some(definition), cells.clone())?;
                    segments.push((interval, size.index_bytes));
                }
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

    /// Checks the groups this candidate moved against their constraints.
    pub(super) fn check_grouped_counts(&self) -> Result<()> {
        for (counted, count) in &self.counts {
            let Some(rule) = self.meta.table(&counted.table).and_then(|definition| definition.grouped_constraints.get(&counted.constraint)) else { continue; };
            if self.meta.group_count_epoch(&counted.table, &counted.constraint) != Some(counted.epoch) { continue; }
            if count.at(rule.valid_at.unwrap_or(self.cut.system_time)) > rule.n {
                return Err(conflict("rtdb/grouped-count-constraint", format!("Grouped count constraint {} failed", counted.constraint)));
            }
        }
        Ok(())
    }
}

fn value_len(history: &[Version], now: Timestamp) -> Option<usize> {
    match visible(history, now)?.cells.as_ref()?.get(VALUE_COLUMN)? {
        Value::Binary(value) => Some(value.len()),
        _ => None,
    }
}

/// What one entity's history adds to each group of `rule`, as steps over valid time. A segment that ends at or
/// before `now` cancels out once the fold merges the steps below the head, so it is not evaluated.
fn contribution(rule: &GroupedCount, history: &[Version], now: Timestamp) -> Result<BTreeMap<Vec<u8>, Steps>> {
    let mut groups = BTreeMap::<Vec<u8>, Steps>::new();
    let mut add = |at: Timestamp, from: Timestamp, until: Option<Timestamp>| -> Result<()> {
        let Some(cells) = visible(history, at).and_then(|version| version.cells.as_ref()) else { return Ok(()); };
        let Some(group) = rule.group(cells)? else { return Ok(()); };
        let steps = groups.entry(group.to_vec()).or_default();
        *steps.entry(from).or_default() += 1;
        if let Some(until) = until { *steps.entry(until).or_default() -= 1; }
        Ok(())
    };
    if let Some(at) = rule.valid_at {
        add(at, Timestamp::MIN, None)?;
        return Ok(groups);
    }
    let mut bounds = history.iter().flat_map(|version| [version.valid.lower(), version.valid.upper()])
        .filter(|bound| *bound > now)
        .collect::<BTreeSet<_>>();
    bounds.insert(now);
    let bounds = bounds.into_iter().collect::<Vec<_>>();
    for (index, &start) in bounds.iter().enumerate() {
        if start == Timestamp::MAX { break; }
        let end = bounds.get(index + 1).copied().filter(|end| *end != Timestamp::MAX);
        add(start, if start == now { Timestamp::MIN } else { start }, end)?;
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

    fn put(room: &[u8], from: i64, until: Timestamp) -> Version {
        Version {
            system_from: Timestamp(from), valid: Interval::new(Timestamp(from), until).unwrap(),
            cells: Some(StructFields::from([("room".into(), Value::Binary(room.to_vec()))])),
        }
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
