//! The typed aggregate inputs observed by a signed-section witness.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod quiet;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod summary_witness_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::{section::{ContributorDigest, SignedEntry, WideSummary}, total::Overflow};
use rtdb_index_witness::{footprint::Effect, witness::{SummaryMatch, TotalWitness}};
use rtdb_value::{error::{Anomaly, Result}, index_key::{KeyRange, KeySpan, ordered_field, skip_ordered_field, skip_ordered_place, successor}};
use serde::{Deserialize, Serialize};

use quiet::{Extreme, outdone, watched};
use summary_witness_w41_step::{Outcome, has_least, outcome};
use witness_step::{EntryRole, anchors, column_is_quiet, count_stands, ends_first, entry_role, fields_before, minimum_moved, moves, net_count};

use crate::{
    filter::Filter,
    count_contributors::shown_columns,
    maintained::{coverage::patch_counts, shown::Shown},
    model::Value,
    query::{AggregateFold, Group, LiveRows, Measure, tuple_expr::{GroupKey, compare_values, distinct_bytes, group_key}},
    workspace::Workspace,
    seek::AggregateFields,
};

type Fields = BTreeMap<String, Value>;

/// The columns that an index entry holds, compared by the bytes that they show.
pub(crate) type Tuple = Shown<Fields>;
pub(crate) type GroupInputs = rtdb_value::keyed::SharedMap<(GroupKey, Tuple), i64>;

/// Only a tuple that no memory holds has no bytes.
pub(crate) fn tuple(fields: Fields) -> Option<Tuple> {
    let bytes = shown_columns(&fields)?;
    Some(Shown::new(fields, bytes))
}

/// What stands before every tuple: it has no bytes, and each tuple has some.
fn before_tuples() -> Tuple { Shown::new(Fields::new(), Vec::new()) }

impl Serialize for Shown<Fields> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> { self.held().serialize(serializer) }
}

impl<'de> Deserialize<'de> for Shown<Fields> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        tuple(Fields::deserialize(deserializer)?).ok_or_else(|| serde::de::Error::custom("An index tuple has no bytes"))
    }
}

/// The group of one tuple. Only a key that no memory holds has none.
pub(crate) fn input_group(keys: &[String], fields: &Fields) -> Option<GroupKey> {
    group_key(keys.iter().map(|name| fields.get(name).cloned().unwrap_or(Value::Null)).collect())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoveredInputs {
    fields: AggregateFields,
    residual: Option<Filter>,
}

impl CoveredInputs {
    pub(crate) fn new(fields: AggregateFields, residual: Option<Filter>) -> Self { Self { fields, residual } }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SummaryWitness {
    Count { covered: Option<CoveredInputs>, count: u64, contributors: ContributorDigest },
    Groups {
        covered: CoveredInputs, keys: Vec<String>, measures: Vec<Measure>, inputs: GroupInputs, contributors: ContributorDigest,
    },
    Total(TotalWitness),
    Minimum(MinimumWitness),
    EmptyRange { after: rtdb_value::coord::Version },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MinimumWitness {
    fields: AggregateFields,
    column: String,
    value: Option<Value>,
    contributors: ContributorDigest,
}

impl MinimumWitness {
    pub(crate) fn new(fields: AggregateFields, column: String, value: Option<Value>, contributors: ContributorDigest) -> Self {
        Self { fields, column, value, contributors }
    }

    pub(crate) fn contributes(&self, value: Option<&Value>) -> bool {
        has_least(self.value.as_ref().map(|minimum| Some(minimum) == value))
    }

    pub(crate) fn contributor_range(&self, range: &KeyRange) -> Result<Option<KeyRange>> {
        let Some(value) = &self.value else { return Ok(None); };
        let invalid = || Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "The minimum witness has an invalid ordered prefix");
        let (lo, hi) = range;
        let mut suffix = skip_ordered_place(lo).ok_or_else(invalid)?;
        for _ in 0..fields_before(self.fields.width()) {
            suffix = skip_ordered_field(suffix).ok_or_else(invalid)?;
        }
        let mut start = crate::seek::consumed(lo, suffix).ok_or_else(invalid)?.to_vec();
        if !ordered_field(&value.field(), &mut start) { return Err(invalid()); }
        let mut end = successor(&start);
        if ends_first(hi.is_empty(), end.is_empty(), hi < &end) { end.clone_from(hi); }
        if lo > &start { start.clone_from(lo); }
        Ok(KeySpan::new(&start, &end).is_open().then_some((start, end)))
    }

    /// The measured value of an entry. Only an entry of another form has none.
    fn measured(&self, entry: &SignedEntry) -> Option<Value> {
        let mut prefix = self.fields.prefix(&entry.key)?;
        prefix.fields.remove(&self.column)
    }

    fn role(&self, value: &Value) -> EntryRole {
        let at = self.value.as_ref().map(|minimum| compare_values(value, minimum));
        entry_role(value.is_null(), watched(at), at.is_some_and(std::cmp::Ordering::is_eq))
    }

    fn changed<'a>(&self, entries: impl Iterator<Item = &'a SignedEntry>) -> bool {
        let mut change = MinimumChange { ties: 0, contributors: self.contributors, lower: BTreeMap::new() };
        for entry in entries {
            let Some(value) = self.measured(entry) else { return true; };
            if change.count(self.role(&value), &value, entry).is_none() { return true; }
        }
        minimum_moved(change.ties, change.contributors == self.contributors, change.lower.into_values().any(moves))
    }
}

/// What the entries of one commit do to the rows of the least value and to those of each value that would be lower.
struct MinimumChange {
    ties: i128,
    contributors: ContributorDigest,
    lower: BTreeMap<Vec<u8>, i128>,
}

impl MinimumChange {
    /// Only a value that no memory holds is not counted.
    fn count(&mut self, role: EntryRole, value: &Value, entry: &SignedEntry) -> Option<()> {
        let rows = entry.signed_summary().rows;
        match role {
            EntryRole::Skip => {}
            EntryRole::Tie => {
                self.ties += rows;
                self.contributors = self.contributors.combine(ContributorDigest::signed(entry));
            }
            EntryRole::Lower => *self.lower.entry(distinct_bytes(value)?).or_default() += rows,
        }
        Some(())
    }
}

impl SummaryWitness {
    pub(crate) fn total(total: &WideSummary, overflow: Overflow, contributors: ContributorDigest) -> Self {
        Self::Total(TotalWitness::new(total, overflow, contributors))
    }
}

type GroupDelta = BTreeMap<Tuple, i128>;

type Changes = BTreeMap<(GroupKey, Tuple), i128>;

/// The first tuple of a group stays where no edit reaches it. It then keeps
/// the group, and excludes strictly worse extrema, even when some other
/// untouched tuple actually wins. An index entry holds no decimal, so the key
/// of a group has one form.
fn tail_is_quiet(inputs: &GroupInputs, changes: &Changes, group: &GroupKey, measures: &[Measure]) -> bool {
    let start = (group.clone(), before_tuples());
    let Some(((owner, first), rows)) = inputs.range(start.clone()..).next() else { return false; };
    if !anchors(owner == group, *rows) { return false; }
    let mut count = 0i128;
    for ((candidate, fields), delta) in changes.range(start..) {
        if candidate != group { break; }
        let Some(next) = net_count(count, *delta) else { return false; };
        count = next;
        if !tuple_is_quiet(measures, first, fields) { return false; }
    }
    count_stands(count, measures.contains(&Measure::Count))
}

/// Whether a changed tuple stands behind `first` and no measure of it beats that of `first`.
fn tuple_is_quiet(measures: &[Measure], first: &Tuple, changed: &Tuple) -> bool {
    first < changed && measures.iter().all(|measure| measure_is_quiet(measure, first, changed))
}

/// The value that a tuple has in a column, if it has one.
fn valued<'a>(tuple: &'a Tuple, column: &str) -> Option<&'a Value> {
    tuple.held().get(column).filter(|value| !value.is_null())
}

/// Whether a changed tuple leaves a measure as it is while `first` keeps the group. The count is judged over all changes.
fn measure_is_quiet(measure: &Measure, first: &Tuple, changed: &Tuple) -> bool {
    let (column, extreme) = match measure {
        Measure::Count => return true,
        Measure::Min(name) => (name, Some(Extreme::Least)),
        Measure::Max(name) => (name, Some(Extreme::Greatest)),
        Measure::Sum(name) => (name, None),
    };
    let value = valued(changed, column);
    let beaten = value.zip(valued(first, column)).zip(extreme)
        .map(|((value, anchor), extreme)| outdone(extreme, compare_values(anchor, value)));
    column_is_quiet(value.is_some(), beaten)
}

fn maintain_groups(inputs: &mut GroupInputs, keys: &[String], measures: &[Measure], deltas: Option<GroupDelta>) -> bool {
    let Some(deltas) = deltas else { return false; };
    let changes: Option<Changes> = deltas.into_iter().filter(|(_, rows)| *rows != 0)
        .map(|(fields, rows)| Some(((input_group(keys, fields.held())?, fields), rows))).collect();
    let Some(changes) = changes else { return false; };
    if changes.is_empty() { return true; }
    keep_groups(inputs, keys, measures, changes)
}

/// Patches the counts if every group that a change reaches keeps its answer.
fn keep_groups(inputs: &mut GroupInputs, keys: &[String], measures: &[Measure], changes: Changes) -> bool {
    let mut affected: BTreeSet<_> = changes.keys().map(|(group, _)| group.clone()).collect();
    affected.retain(|group| !tail_is_quiet(inputs, &changes, group, measures));
    if affected.is_empty() { return patch_counts(inputs, Some(changes), |_| true); }

    let answer = |inputs: &GroupInputs| groups_answer(inputs, keys, measures, &affected);
    let Some(before) = answer(inputs) else { return false; };
    patch_counts(inputs, Some(changes), |next| answer(next).is_some_and(|after| after == before))
}

/// The answer of the `affected` groups alone.
fn groups_answer(inputs: &GroupInputs, keys: &[String], measures: &[Measure], affected: &BTreeSet<GroupKey>) -> Option<Vec<Group>> {
    // The empty field map is the inclusive lower bound even for a global
    // count. Preserve tuple order within a group, including losing extrema.
    let mut state = Workspace::unlimited();
    let mut aggregate = AggregateFold::new(keys, measures);
    for group in affected {
        for ((candidate, fields), rows) in inputs.range((group.clone(), before_tuples())..) {
            if candidate != group { break; }
            aggregate.push_repeated(fields.held(), LiveRows::new(*rows)?, &mut state).ok()?;
        }
    }
    Some(aggregate.finish())
}

fn effect(changed: bool) -> Effect {
    match outcome(changed) {
        Outcome::Stands => Effect::Stable,
        Outcome::Asked => Effect::Recheck,
    }
}

fn count_changed<'a>(
    covered: Option<&CoveredInputs>, contributors: ContributorDigest, mut entries: impl Iterator<Item = &'a SignedEntry>,
) -> bool {
    let mut after = contributors;
    let delta = entries.try_fold(0i128, |delta, entry| {
        if let Some(covered) = covered {
            let prefix = covered.fields.prefix(&entry.key)?;
            if covered.residual.as_ref().is_some_and(|filter| !prefix.matches(filter)) { return Some(delta); }
        }
        let next = net_count(delta, entry.signed_summary().rows)?;
        after = after.combine(ContributorDigest::signed(entry));
        Some(next)
    });
    witness_step::count_moved(delta, after == contributors)
}

fn group_changes<'a>(
    covered: &CoveredInputs, mut after: ContributorDigest, mut entries: impl Iterator<Item = &'a SignedEntry>,
) -> (Option<GroupDelta>, ContributorDigest) {
    let deltas = entries.try_fold(GroupDelta::new(), |mut deltas, entry| {
        let prefix = covered.fields.prefix(&entry.key)?;
        if covered.residual.as_ref().is_none_or(|filter| prefix.matches(filter)) {
            let rows = deltas.entry(tuple(prefix.fields)?).or_insert(0i128);
            *rows = net_count(*rows, entry.signed_summary().rows)?;
            after = after.combine(ContributorDigest::signed(entry));
        }
        Some(deltas)
    });
    (deltas, after)
}

impl SummaryMatch for SummaryWitness {
    fn receives_kept_counts(&self) -> bool { matches!(self, Self::Total(_)) }

    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>, kept_rows: i128) -> Effect {
        let changed = match self {
            Self::Count { covered, contributors, .. } => count_changed(covered.as_ref(), *contributors, entries),
            Self::Groups { covered, keys, measures, inputs, contributors } => {
                let (deltas, after) = group_changes(covered, *contributors, entries);
                if after != *contributors { return Effect::Recheck; }
                !maintain_groups(inputs, keys, measures, deltas)
            }
            Self::Total(total) => return total.commit(entries, kept_rows),
            Self::Minimum(minimum) => minimum.changed(entries),
            Self::EmptyRange { .. } => moves(entries.map(|entry| entry.signed_summary().rows).sum()),
        };
        effect(changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bincode::Options;
    use rtdb_index_witness::witness::witness_encoding;

    fn seed(keys: &[String], rows: impl IntoIterator<Item = (Tuple, i64)>) -> GroupInputs {
        rows.into_iter().map(|(fields, n)| ((input_group(keys, fields.held()).unwrap(), fields), n)).collect()
    }

    #[test]
    fn quiet_replacement_changes_which_minimum_a_later_retraction_exposes() {
        let fields = |n| tuple(BTreeMap::from([("n".into(), Value::Int64(n))])).unwrap();
        let mut inputs = seed(&[], [(fields(1), 1), (fields(2), 1)]);
        let measures = [Measure::Min("n".into())];
        assert!(!maintain_groups(&mut inputs, &[], &measures, None));
        assert!(maintain_groups(&mut inputs, &[], &measures, Some(GroupDelta::new())));
        let replacement = [(fields(2), -1), (fields(3), 1)].into();
        assert!(maintain_groups(&mut inputs, &[], &measures, Some(replacement)));
        let replaced = seed(&[], [(fields(1), 1), (fields(3), 1)]);
        assert_eq!(inputs, replaced);
        assert!(!maintain_groups(&mut inputs, &[], &measures, Some([(fields(1), -1)].into())));
        assert_eq!(inputs, replaced);
    }

    #[test]
    fn hot_tail_reloads_and_replays_without_spending_an_invalid_patch() {
        let row = |n| tuple(Fields::from([("n".into(), Value::Int64(n))])).unwrap();
        let measures = [Measure::Count, Measure::Min("n".into())];
        let original = seed(&[], (0..4096).map(|n| (row(n), 1)));
        let group = crate::query::tuple_expr::whole_key();
        let delta = |n, m| GroupDelta::from([(row(n), -1), (row(m), 1)]);
        let changes = |n, m| Changes::from([((group.clone(), row(n)), -1), ((group.clone(), row(m)), 1)]);
        assert!(tail_is_quiet(&original, &changes(1, 5000), &group, &measures));
        assert!(!tail_is_quiet(&original, &changes(0, 5000), &group, &measures));
        let mut live = original.clone();
        assert!(live.ptr_eq(&original));
        assert!(!maintain_groups(&mut live, &[], &measures, Some(delta(6000, 5000))));
        assert!(live.ptr_eq(&original));
        assert!(maintain_groups(&mut live, &[], &measures, Some(delta(1, 5000))));
        assert!(original.contains_key(&(group.clone(), row(1))));
        let bytes = witness_encoding().serialize(&live).unwrap();
        let mut opened: GroupInputs = witness_encoding().deserialize(&bytes).unwrap();
        assert_eq!(opened, live);
        assert!(!maintain_groups(&mut opened, &[], &measures, Some(delta(1, 6000))));
        assert!(!maintain_groups(&mut opened, &[], &measures, Some(delta(0, 6000))));
        assert!(maintain_groups(&mut opened, &[], &measures, Some(delta(5000, 6000))));
        assert_eq!(opened, seed(&[], (0..4096).filter(|&n| n != 1).chain([6000]).map(|n| (row(n), 1))));
    }

    #[test]
    fn moving_a_last_member_rechecks_even_when_the_global_count_is_constant() {
        let fields = |n| tuple(BTreeMap::from([("group".into(), Value::Int64(n))])).unwrap();
        let mut inputs = seed(&["group".into()], [(fields(1), 1), (fields(2), 1)]);
        let before = inputs.clone();
        let delta = [(fields(1), -1), (fields(2), 1)].into();
        assert!(!maintain_groups(&mut inputs, &["group".into()], &[Measure::Count], Some(delta)));
        assert_eq!(inputs, before);
    }

    #[test]
    fn indexed_replacements_match_a_full_fold_and_roll_back_across_groups() {
        let keys = ["g".into()];
        let measures = [Measure::Min("v".into()), Measure::Max("v".into()), Measure::Count];
        let row = |g, v| tuple(Fields::from([("g".into(), Value::Int64(g)), ("v".into(), Value::Int64(v))])).unwrap();
        let full = |rows: &BTreeMap<Tuple, i64>| {
            let mut fold = AggregateFold::new(&keys, &measures);
            for (fields, count) in rows {
                fold.push_repeated(fields.held(), LiveRows::new(*count).unwrap(), &mut Workspace::unlimited()).unwrap();
            }
            fold.finish()
        };
        let mut rows: BTreeMap<_, _> = (0..128).flat_map(|g| [(row(g, 1), 2), (row(g, 3), 1)]).collect();
        let mut inputs = seed(&keys, rows.clone());
        let before = full(&rows);
        for g in [3, 117] {
            rows.insert(row(g, 1), 1);
            rows.insert(row(g, 2), 1);
        }
        let delta = [(row(117, 2), 1), (row(3, 1), -1), (row(117, 1), -1), (row(3, 2), 1)];
        assert_eq!(before, full(&rows));
        assert!(maintain_groups(&mut inputs, &keys, &measures, Some(delta.into())));
        assert_eq!(inputs, seed(&keys, rows.clone()));
        for invalid in [-2, i128::MAX] {
            let delta = [(row(3, 1), -1), (row(117, 1), invalid)];
            assert!(!maintain_groups(&mut inputs, &keys, &measures, Some(delta.into())));
            assert_eq!(inputs, seed(&keys, rows.clone()));
        }
        rows.remove(&row(117, 1));
        assert_ne!(before, full(&rows));
        assert!(!maintain_groups(&mut inputs, &keys, &measures, Some([(row(117, 1), -1)].into())));
    }

    #[test]
    fn a_group_begins_behind_its_bound_and_a_witness_keeps_its_tuples_whole() {
        let tuples = [Fields::new(), Fields::from([("v".into(), Value::Null)]), Fields::from([("v".into(), Value::Int64(-1))])]
            .map(|fields| tuple(fields).unwrap());
        assert!(tuples.iter().all(|held| before_tuples() < *held));
        let inputs = seed(&[], tuples.map(|held| (held, 1)));
        let opened: GroupInputs = witness_encoding().deserialize(&witness_encoding().serialize(&inputs).unwrap()).unwrap();
        assert_eq!(opened, inputs);
        let held = |inputs: &GroupInputs| inputs.keys().map(|(_, fields)| fields.held().clone()).collect::<Vec<_>>();
        assert_eq!(held(&opened), held(&inputs));
    }

    #[test]
    fn total_witness_preserves_the_positional_encoding() {
        let sums = vec![[0xff_u8; 32]];
        let overflow = Overflow::Clamp;
        let sealed_body = witness_encoding().serialize(&(2u32, &sums, overflow, ContributorDigest::default())).unwrap();
        let summary: SummaryWitness = witness_encoding().deserialize(&sealed_body).unwrap();
        assert!(matches!(summary, SummaryWitness::Total(_)));
        assert_eq!(witness_encoding().serialize(&summary).unwrap(), sealed_body);
    }
}
