//! The tallies a candidate's row writes move: the counts of grouped constraints, kept as a row that the candidate
//! reads by point lookup and rewrites once per record.

#[path = "tally_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tally_step;
use tally_step as step;

use rtdb_fold_persisted::meta::{BranchTable, GroupedCount};
use rtdb_fold_persisted::history::{CountedGroup, GroupCount, keeps_group_counts};
use rtdb_fold_persisted::history::group_counts_table;
use rtdb_fold_persisted::meta::Sighting;
use {rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value}, rtdb_value::{error::Result, time::Interval, timestamp::Timestamp}};

use super::super::db_writer::{Version, visible};
use super::super::state::{Rows, current_generation};
use super::*;

type Steps = BTreeMap<Timestamp, i64>;

/// The versions of a tallied row before a write.
#[derive(Default)]
pub(super) struct Before {
    versions: Vec<Version>,
    /// The columns that the version of the same place lacks, because no reader decodes them. Only an erase goes on with such a
    /// row, and for any other write this is empty.
    aside: Vec<BTreeSet<String>>,
}

/// What a row adds to the groups of a constraint.
#[derive(Default)]
struct Contribution {
    groups: BTreeMap<Vec<u8>, Steps>,
    /// The versions that count towards a group nobody can read, each from when and until when it shows.
    unplaced: Vec<(Timestamp, Option<Timestamp>, Version)>,
}

impl Candidate<'_> {
    /// Whether a write to `table` moves a tally, so its prior history has to be kept until [`Self::fold_tallies`].
    pub(super) fn tallied(&self, table: &TableRef) -> bool {
        step::tallied(self.meta.table(table).map(|definition| definition.grouped_constraints.len()))
    }

    /// The least valid time at which a grouped constraint of `table` counts a row.
    fn counted_from(&self, table: &TableRef) -> Timestamp {
        self.meta.table(table).into_iter().flat_map(|definition| definition.grouped_constraints.values())
            .filter_map(|rule| rule.valid_at).fold(self.cut.system_time, |held, at| Timestamp(step::earliest(held.0, at.0)))
    }

    /// Keeps the versions of `id` that stood before this candidate's first write to it since the last fold.
    pub(super) fn remember(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        let tallied = self.tallied(table);
        let saved = tallied && !self.before.is_empty() && self.before.contains_key(&(table.clone(), id.clone()));
        if !step::remember(tallied, saved) { return Ok(()); }
        let versions = self.standing(table, id, self.counted_from(table))?;
        self.before.insert((table.clone(), id.clone()), Before { versions, aside: Vec::new() });
        Ok(())
    }

    /// As [`Self::remember`] for a write that erases versions of the row, which goes on whatever its cells hold.
    pub(super) fn remember_erased(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        let tallied = self.tallied(table);
        let saved = tallied && !self.before.is_empty() && self.before.contains_key(&(table.clone(), id.clone()));
        if !step::remember(tallied, saved) { return Ok(()); }
        let before = self.tolerant(table, id)?;
        self.before.insert((table.clone(), id.clone()), before);
        Ok(())
    }

    /// The versions of a row as this candidate stands, with the columns that each lacks.
    fn tolerant(&self, table: &TableRef, id: &EntityId) -> Result<Before> {
        let mut aside: Vec<(Version, BTreeSet<String>)> = Vec::new();
        let versions = self.over(table, id, |reads, table, id| {
            aside = reads.erased_standing(table, id, self.counted_from(table))?;
            Ok(aside.iter().map(|(version, _)| version.clone()).collect())
        })?;
        // The candidate's own versions come first, and they lack nothing.
        let own = step::own_prefix(versions.len(), aside.len());
        let lacks = std::iter::repeat_n(BTreeSet::new(), own).chain(aside.into_iter().map(|(_, lacks)| lacks));
        let generation = self.meta.table(table).map_or(0, |definition| definition.generation);
        let (versions, aside) = versions.into_iter().zip(lacks)
            .filter(|(version, lacks)| step::keep_version(lacks.contains(rtdb_schema_vocab::SystemColumn::WrittenBasis.name()), version.in_generation(generation))).unzip();
        Ok(Before { versions, aside })
    }

    /// The count of `group` as this candidate stands: its own tally, else the group's row.
    fn group_count(&self, group: &CountedGroup) -> Result<GroupCount> {
        if let Some(count) = self.counts.get(group) { return Ok(count.clone()); }
        let history = self.view.reads.standing(&group_counts_table(), &group.id(), self.cut.system_time)?;
        GroupCount::from_cells(visible(&history, self.cut.system_time).and_then(|version| version.cells.as_ref()))
    }

    /// Folds what the remembered writes did to the grouped counts into this candidate's tallies.
    pub(super) fn fold_tallies(&mut self) -> Result<()> {
        let mut groups = BTreeMap::<CountedGroup, Steps>::new();
        for ((table, id), before) in std::mem::take(&mut self.before) {
            let after = self.after_write(&table, &id, &before)?;
            let Some(definition) = self.meta.table(&table) else { continue; };
            for (constraint, rule) in &definition.grouped_constraints {
                let debt = self.fold_constraint(&table, constraint, rule, &before, &after, &mut groups)?;
                self.counts.extend(debt);
            }
        }
        self.merge_tallies(groups, self.cut.system_time)
    }

    /// Adds to `groups` what one row moves under one constraint. Answers the count of the rows that no group is known of, where the
    /// write changes it.
    fn fold_constraint(
        &self, table: &TableRef, constraint: &str, rule: &GroupedCount, before: &Before, after: &Before, groups: &mut BTreeMap<CountedGroup, Steps>,
    ) -> Result<Option<(CountedGroup, GroupCount)>> {
        let Some(epoch) = self.meta.group_count_epoch(table, constraint) else { return Ok(None); };
        let (now, keys) = (self.cut.system_time, self.view.head.snapshot().lineage_keys());
        let key = |group: &[u8]| CountedGroup::keyed(keys, table, constraint, epoch, group);
        let (left, stays) = (contribution(rule, before, now)?, contribution(rule, after, now)?);
        let debt = step::unplaced_debt(left.unplaced != stays.unplaced, || self.one_more_unplaced(key(&[]).unplaced()))?;
        accumulate(groups, left, -1, key);
        accumulate(groups, stays, 1, key);
        Ok(debt)
    }

    /// One of the constraint's counts is wrong from here on, and nobody can say which. A version that shows just as before is still
    /// counted where it was.
    fn one_more_unplaced(&self, any: CountedGroup) -> Result<(CountedGroup, GroupCount)> {
        tracing::error!(table = %any.table, constraint = %any.constraint,
            "An erase takes a row whose group no reader decodes. The constraint's counts are not known from here on, \
             and it refuses each write that adds a row to a group, until it is dropped and declared again");
        let count = self.group_count(&any)?.one_more()?;
        Ok((any, count))
    }

    fn after_write(&self, table: &TableRef, id: &EntityId, before: &Before) -> Result<Before> {
        if step::needs_tolerant(&before.aside, |lacks| !lacks.is_empty()) { return self.tolerant(table, id); }
        Ok(Before { versions: self.standing(table, id, self.counted_from(table))?, aside: Vec::new() })
    }

    fn merge_tallies(&mut self, groups: BTreeMap<CountedGroup, Steps>, now: Timestamp) -> Result<()> {
        for (group, steps) in moving_groups(groups) {
            let held = self.group_count(&group);
            // Asked for before the first refusal, so that one round brings both rows.
            let check = GroupCount::raises(&steps).then(|| self.group_count(&group.unplaced()).map(|_| ()));
            let (held, raised) = step::prepare_merge(held, check);
            if raised { self.raised.insert(group.clone()); }
            let count = held?.merged(&steps, now)?;
            self.counts.insert(group, count);
        }
        Ok(())
    }

    /// Counts every row of `table` under the grouped constraints whose counts the fold did not keep across
    /// `previous` becoming `definition`, each in the counting epoch the definition starts.
    pub(super) fn count_declared_groups(&mut self, table: &TableRef, previous: Option<&BranchTable>, definition: &BranchTable) -> Result<()> {
        let declared = self.declared_rules(table, previous, definition);
        if !step::count_declared(declared.len(), definition.dropped) { return Ok(()); }
        self.counts.retain(|counted, _| !redeclared(counted, table, &declared));
        let groups = self.declared_steps(table, &declared)?;
        self.install_declared(groups, self.cut.system_time)
    }

    /// The constraints of `definition` whose counts start anew, each with its counting epoch.
    fn declared_rules(
        &self, table: &TableRef, previous: Option<&BranchTable>, definition: &BranchTable,
    ) -> Vec<(String, u64, GroupedCount)> {
        definition.grouped_constraints.iter()
            .filter(|(name, _)| !keeps_group_counts(previous, definition, name))
            .filter_map(|(name, rule)| Some((name.clone(), self.meta.group_count_epoch(table, name)?, rule.clone())))
            .collect()
    }

    /// What every row of `table` adds to the groups of the `declared` constraints.
    fn declared_steps(&self, table: &TableRef, declared: &[(String, u64, GroupedCount)]) -> Result<BTreeMap<CountedGroup, Steps>> {
        let (now, keys) = (self.cut.system_time, self.view.head.snapshot().lineage_keys());
        let mut groups = BTreeMap::new();
        for (_, history) in self.entities(table)? {
            let before = Before { versions: history, aside: Vec::new() };
            for (constraint, epoch, rule) in declared {
                let moved = contribution(rule, &before, now)?;
                accumulate(&mut groups, moved, 1, |group| CountedGroup::keyed(keys, table, constraint, *epoch, group));
            }
        }
        Ok(groups)
    }

    fn install_declared(&mut self, groups: BTreeMap<CountedGroup, Steps>, now: Timestamp) -> Result<()> {
        for (group, steps) in moving_groups(groups) {
            let count = GroupCount::default().merged(&steps, now)?;
            self.counts.insert(group, count);
        }
        Ok(())
    }

    /// Recomputes census secondary-index bytes for surviving pre-existing rows of `table`
    /// when a declaration adds or drops an ordered or ranked secondary index.
    pub(super) fn recount_declared_indexes(&mut self, table: &TableRef, definition: &BranchTable) -> Result<()> {
        let included = rtdb_fold_persisted::census::includes(table);
        let rows = match step::index_action(included, definition.dropped, || self.keeps_indexes(table, definition)) {
            step::IndexAction::Ignore => return Ok(()),
            step::IndexAction::Clear => Vec::new(),
            step::IndexAction::Measure => self.index_rows(table, definition)?,
        };
        if rows.is_empty() {
            self.census_indexes.remove(table);
        } else {
            self.census_indexes.insert(table.clone(), rows);
        }
        Ok(())
    }

    /// Whether `definition` declares the indexes that the table has at the head.
    fn keeps_indexes(&self, table: &TableRef, definition: &BranchTable) -> bool {
        match self.view.meta().table(table) {
            Some(prior) => step::indexes_unchanged(prior.dropped, prior.indexes == definition.indexes, prior.side_indexes == definition.side_indexes),
            None => step::indexes_unchanged(false, definition.indexes.is_empty(), definition.side_indexes.is_empty()),
        }
    }

    fn index_rows(&self, table: &TableRef, definition: &BranchTable) -> Result<Vec<(rtdb_storage_encoding::id::Iid, Vec<(Interval, u64)>)>> {
        let span = Interval::new(self.cut.system_time, Timestamp::MAX)?;
        let mut rows = Vec::new();
        for (iid, history) in self.view.reads.table_iids(table)? {
            let history = current_generation(self.view.meta(), table, history);
            let segments = index_segments(table, definition, &history, span)?;
            if !segments.is_empty() { rows.push((iid, segments)); }
        }
        Ok(rows)
    }

    fn constrained_groups(&self) -> impl Iterator<Item = (&CountedGroup, &GroupedCount, &GroupCount)> {
        self.counts.iter().filter_map(|(counted, count)| {
            let rule = self.meta.table(&counted.table)?.grouped_constraints.get(&counted.constraint)?;
            let current = self.meta.group_count_epoch(&counted.table, &counted.constraint);
            step::counted(counted.is_unplaced(), current, counted.epoch).then_some((counted, rule, count))
        })
    }

    pub(super) fn check_grouped_clearance(&self, visibility: &DecisionScope) -> Result<()> {
        if self.constrained_groups().next().is_some() {
            require_constraint_clearance(visibility)?;
        }
        Ok(())
    }

    /// Checks the groups this candidate moved against their constraints.
    ///
    /// A constraint that lost a group's count from sight can judge no write that adds a row, so it refuses those by name. An erase
    /// and any other write that only takes rows away go on.
    pub(super) fn check_grouped_counts(&self) -> Result<()> {
        for (counted, rule, count) in self.constrained_groups() {
            match step::capacity(
                self.raised.contains(counted),
                || self.group_count(&counted.unplaced()).map(|unknown| !unknown.is_empty()),
                || count.at(self.counted_at(rule)),
                rule.n,
            )? {
                step::Capacity::Unknown => return Err(unknown_counts(counted)),
                step::Capacity::Exceeded => return Err(Anomaly::capacity_exceeded()),
                step::Capacity::Fits => {}
            }
        }
        Ok(())
    }

    /// The valid time at which `rule` is checked: its own, or that of this candidate.
    fn counted_at(&self, rule: &GroupedCount) -> Timestamp { rule.valid_at.unwrap_or(self.cut.system_time) }
}

fn unknown_counts(counted: &CountedGroup) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::GROUP_COUNT_UNKNOWN, format!(
        "The counts of the constraint {} are not known, since an erase took a row whose group cannot be read. Drop the \
         constraint and declare it again, and it counts the table anew", counted.constraint,
    )).with_table(&counted.table)
}

/// The steps of each group that moves its count. The others are left out.
fn moving_groups(groups: BTreeMap<CountedGroup, Steps>) -> impl Iterator<Item = (CountedGroup, Vec<(Timestamp, i64)>)> {
    groups.into_iter().filter_map(|(group, steps)| {
        let steps = steps.into_iter().filter(|(_, delta)| step::moves_count(*delta)).collect::<Vec<_>>();
        (!steps.is_empty()).then_some((group, steps))
    })
}

/// The bytes that one row takes in the indexes of `definition`, for each of its visible segments in `span`.
fn index_segments(table: &TableRef, definition: &BranchTable, history: &[Version], span: Interval) -> Result<Vec<(Interval, u64)>> {
    let mut segments = Vec::new();
    for (from, to, version) in visible_segments(history, span) {
        let cells = version.cells.as_ref().ok_or_else(crate::errors::invalid_record)?;
        let (_, size) = rtdb_fold_persisted::census::measure(table, Some(definition), cells.clone())?;
        segments.push((Interval::new(from, to)?, size.index_bytes));
    }
    Ok(segments)
}

fn redeclared(counted: &CountedGroup, table: &TableRef, declared: &[(String, u64, GroupedCount)]) -> bool {
    counted.table == *table && declared.iter().any(|(name, epoch, _)| {
        counted.constraint == *name && counted.epoch == *epoch
    })
}

fn accumulate(groups: &mut BTreeMap<CountedGroup, Steps>, moved: Contribution, sign: i64, key: impl Fn(&[u8]) -> CountedGroup) {
    for (group, steps) in moved.groups {
        let into = groups.entry(key(&group)).or_default();
        for (time, delta) in steps { *into.entry(time).or_default() += sign * delta; }
    }
}

/// What one entity's history adds to each group of `rule`, as steps over valid time. A segment that ends at or
/// before `now` cancels out once the fold merges the steps below the head, so it is not evaluated.
fn contribution(rule: &GroupedCount, history: &Before, now: Timestamp) -> Result<Contribution> {
    let mut found = Contribution::default();
    match step::counting(rule.valid_at.map(|at| at.0), now.0, Timestamp::MAX.0) {
        step::Counting::Fixed(at) => {
            if let Some(version) = visible(&history.versions, Timestamp(at)) {
                add_segment(&mut found, rule, history, version, Timestamp::MIN, None)?;
            }
        }
        step::Counting::Sweep => sweep(&mut found, rule, history, now)?,
        step::Counting::Empty => {}
    }
    Ok(found)
}

fn sweep(found: &mut Contribution, rule: &GroupedCount, history: &Before, now: Timestamp) -> Result<()> {
    for (start, end, version) in visible_segments(&history.versions, Interval::new(now, Timestamp::MAX)?) {
        let (from, until) = segment_steps::steps(start.0, end.0, now.0);
        add_segment(found, rule, history, version, Timestamp(from), until.map(Timestamp))?;
    }
    Ok(())
}

fn add_segment(found: &mut Contribution, rule: &GroupedCount, history: &Before, version: &Version, from: Timestamp, until: Option<Timestamp>) -> Result<()> {
    match sighted(rule, history, version)? {
        Sighting::Outside => {}
        Sighting::Unread => found.unplaced.push((from, until, version.clone())),
        Sighting::In(group) => {
            let steps = found.groups.entry(group.to_vec()).or_default();
            *steps.entry(from).or_default() += 1;
            if let Some(until) = until { *steps.entry(until).or_default() -= 1; }
        }
    }
    Ok(())
}

/// Where `rule` counts one version of `history`. A deletion is outside every group.
fn sighted<'a>(rule: &GroupedCount, history: &Before, version: &'a Version) -> Result<Sighting<'a>> {
    let Some(cells) = version.cells.as_ref() else { return Ok(Sighting::Outside); };
    let none = BTreeSet::new();
    let lacks = history.versions.iter().position(|held| std::ptr::eq(held, version))
        .and_then(|at| history.aside.get(at)).unwrap_or(&none);
    rule.sighted(cells, lacks)
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use {rtdb_value::time::Interval, rtdb_storage_encoding::ordered::StructFields};

    use super::*;

    fn rule(valid_at: Option<Timestamp>) -> GroupedCount {
        GroupedCount { column: "room".into(), prefix_bytes: None, equals: BTreeMap::new(), valid_at, n: 1 }
    }

    #[test]
    fn one_missing_column_selects_tolerance_and_only_changed_history_increments_debt() {
        let missing = |n: &usize| *n != 0;
        assert!(!step::needs_tolerant(&[], missing));
        assert!(!step::needs_tolerant(&[0, 0], missing));
        assert!(step::needs_tolerant(&[0, 0, 1], missing));
        assert!(step::needs_tolerant(&[1, 0, 0], missing));
        assert_eq!(step::unplaced_debt::<u64, u8, _>(false, || unreachable!()), Ok(None));
        assert_eq!(step::unplaced_debt(true, || Err::<u64, u8>(7)), Err(7));
        assert_eq!(step::unplaced_debt(true, || Ok::<u64, u8>(8)), Ok(Some(8)));
    }

    #[test]
    fn only_a_live_change_needs_a_row_walk() {
        use step::{IndexAction, index_action, indexes_unchanged};
        assert_eq!(index_action(false, true, || unreachable!()), IndexAction::Ignore);
        assert_eq!(index_action(true, true, || unreachable!()), IndexAction::Clear);
        assert_eq!(index_action(true, false, || indexes_unchanged(false, true, true)), IndexAction::Clear);
        for (prior_drop, ordered, ranked) in [(true, true, true), (false, true, false), (false, false, true)] {
            assert_eq!(index_action(true, false, || indexes_unchanged(prior_drop, ordered, ranked)), IndexAction::Measure);
        }
    }

    #[test]
    fn unplaced_failure_precedes_a_missing_group_and_only_a_completed_raise_is_marked() {
        let missing: std::result::Result<u64, u8> = Err(4);
        assert_eq!(step::prepare_merge(missing, Some(Err(7))), (Err(7), false));
        assert_eq!(step::prepare_merge(missing, Some(Ok(()))), (Err(4), true));
        assert_eq!(step::prepare_merge(missing, None), (Err(4), false));
        assert_eq!(step::prepare_merge(Ok::<_, u8>(9), Some(Ok(()))), (Ok(9), true));
        assert!(!step::counted(true, Some(9), 9));
        assert!(!step::counted(false, Some(8), 9));
        assert!(step::counted(false, Some(9), 9));
    }

    #[test]
    fn a_raise_checks_unplaced_rows_before_capacity_and_a_removal_does_not_read_them() {
        use step::{Capacity, capacity};
        assert_eq!(capacity(true, || Err(7u8), || unreachable!(), 0), Err(7));
        assert_eq!(capacity(true, || Ok::<_, u8>(true), || unreachable!(), 0), Ok(Capacity::Unknown));
        assert_eq!(capacity(true, || Ok::<_, u8>(false), || 4, 4), Ok(Capacity::Fits));
        assert_eq!(capacity(true, || Ok::<_, u8>(false), || 5, 4), Ok(Capacity::Exceeded));
        assert_eq!(capacity::<u8, _, _>(false, || unreachable!(), || 0, 0), Ok(Capacity::Fits));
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

    fn sound(versions: &[Version]) -> Before { Before { versions: versions.to_vec(), aside: Vec::new() } }

    #[test]
    fn a_row_whose_group_cannot_be_read_is_placed_in_none_and_told() -> Result<()> {
        let mut damaged = put(b"", 10, Timestamp(90));
        damaged.cells = Some(StructFields::new());
        let lacking = |column: &str, versions: Vec<Version>| {
            let mut aside = vec![BTreeSet::new(); versions.len()];
            aside[versions.len() - 1] = BTreeSet::from([column.to_owned()]);
            Before { versions, aside }
        };
        let alone = contribution(&rule(None), &lacking("room", vec![damaged.clone()]), Timestamp(20))?;
        assert!(alone.unplaced.len() == 1 && alone.groups.is_empty());
        let beside = contribution(&rule(None), &lacking("during", vec![put(b"a", 10, Timestamp(90))]), Timestamp(20))?;
        assert!(beside.unplaced.is_empty() && beside.groups.contains_key(&b"a"[..]), "a cell that the rule does not read changes nothing");
        let covered = contribution(&rule(None), &lacking("room", vec![put(b"a", 10, Timestamp::MAX), damaged.clone()]), Timestamp(20))?;
        assert!(covered.unplaced.is_empty(), "a version that shows nothing any more counts nowhere");
        let mut elsewhere = rule(None);
        elsewhere.equals.insert("kind".into(), b"seat".to_vec());
        damaged.cells = Some(StructFields::from([("kind".into(), Value::Binary(b"desk".to_vec()))]));
        assert!(contribution(&elsewhere, &lacking("room", vec![damaged]), Timestamp(20))?.unplaced.is_empty(), "the row does not qualify");
        Ok(())
    }

    #[test]
    fn a_damaged_version_that_an_erase_leaves_as_it_was_moves_no_count() -> Result<()> {
        let damaged = Version { cells: Some(StructFields::new()), ..put(b"", 10, Timestamp(50)) };
        let of = |others: &[Version]| {
            let versions = [others, std::slice::from_ref(&damaged)].concat();
            let mut aside = vec![BTreeSet::new(); others.len()];
            aside.push(BTreeSet::from(["room".to_owned()]));
            contribution(&rule(None), &Before { versions, aside }, Timestamp(20)).map(|found| found.unplaced)
        };
        let alone = of(&[])?;
        assert_eq!(of(&[put(b"a", 50, Timestamp(90))])?, alone, "the other version takes nothing from it");
        assert_ne!(of(&[put(b"a", 30, Timestamp(90))])?, alone, "it shows for longer once the other version is gone");
        Ok(())
    }

    #[test]
    fn a_row_counts_from_the_head_until_its_valid_time_ends() -> Result<()> {
        let history = [put(b"a", 10, Timestamp(90))];
        assert_eq!(contribution(&rule(None), &sound(&history), Timestamp(20))?.groups,
            BTreeMap::from([(b"a".to_vec(), Steps::from([(Timestamp::MIN, 1), (Timestamp(90), -1)]))]));
        assert!(contribution(&rule(None), &sound(&history), Timestamp(90))?.groups.is_empty(), "a row that ended before the head counts nowhere");
        Ok(())
    }

    #[test]
    fn a_row_moving_group_in_the_future_counts_in_each_from_when_it_is_visible_there() -> Result<()> {
        let history = [put(b"b", 50, Timestamp::MAX), put(b"a", 10, Timestamp::MAX)];
        let groups = contribution(&rule(None), &sound(&history), Timestamp(20))?.groups;
        assert_eq!(groups, BTreeMap::from([
            (b"a".to_vec(), Steps::from([(Timestamp::MIN, 1), (Timestamp(50), -1)])),
            (b"b".to_vec(), Steps::from([(Timestamp(50), 1)])),
        ]));
        Ok(())
    }

    #[test]
    fn a_fixed_valid_time_rule_counts_only_what_is_visible_then() -> Result<()> {
        let history = [put(b"a", 10, Timestamp(30))];
        assert_eq!(contribution(&rule(Some(Timestamp(15))), &sound(&history), Timestamp(100))?.groups,
            BTreeMap::from([(b"a".to_vec(), Steps::from([(Timestamp::MIN, 1)]))]));
        assert!(contribution(&rule(Some(Timestamp(40))), &sound(&history), Timestamp(100))?.groups.is_empty());
        assert!(contribution(&rule(None), &sound(&history), Timestamp::MAX)?.groups.is_empty());
        assert!(!contribution(&rule(Some(Timestamp(15))), &sound(&history), Timestamp::MAX)?.groups.is_empty());
        Ok(())
    }
}
