//! The typed aggregate inputs observed by a signed-section witness.

use std::collections::BTreeMap;

use rtdb_index::{section::{ContributorDigest, SignedEntry, WideSummary}, total::Overflow};
use rtdb_index_witness::{footprint::Effect, witness::{SummaryMatch, TotalWitness}};
use rtdb_value::{error::{Anomaly, Result}, index_key::{KeyRange, ordered_field, skip_ordered_field, split_ordered_place, successor}};
use serde::{Deserialize, Serialize};

use crate::{
    filter::Filter,
    model::Value,
    query::{AggregateFold, LiveRows, Measure},
    workspace::Workspace,
    seek::AggregateFields,
};

pub(crate) type GroupInputs = BTreeMap<BTreeMap<String, Value>, i64>;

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
        self.value.as_ref().is_some_and(|minimum| Some(minimum) == value)
    }

    pub(crate) fn contributor_range(&self, range: &KeyRange) -> Result<Option<KeyRange>> {
        let Some(value) = &self.value else { return Ok(None); };
        let invalid = || Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "The minimum witness has an invalid ordered prefix");
        let (lo, hi) = range;
        let (_, mut suffix) = split_ordered_place(lo).ok_or_else(invalid)?;
        for _ in 1..self.fields.width() {
            suffix = skip_ordered_field(suffix).ok_or_else(invalid)?;
        }
        let mut start = lo[..lo.len() - suffix.len()].to_vec();
        if !ordered_field(&value.field(), &mut start) { return Err(invalid()); }
        let mut end = successor(&start);
        if !hi.is_empty() && (end.is_empty() || hi < &end) { end.clone_from(hi); }
        if lo > &start { start.clone_from(lo); }
        Ok((end.is_empty() || start < end).then_some((start, end)))
    }

    fn changed<'a>(&self, entries: impl Iterator<Item = &'a SignedEntry>) -> bool {
        let mut lower = BTreeMap::<Value, i128>::new();
        let mut contributors = self.contributors;
        let mut ties = 0i128;
        for entry in entries {
            let Some(mut prefix) = self.fields.prefix(&entry.key) else { return true; };
            let Some(value) = prefix.fields.remove(&self.column) else { return true; };
            if value.is_null() { continue; }
            let rows = entry.signed_summary().rows;
            match self.value.as_ref().map(|minimum| value.cmp(minimum)) {
                None | Some(std::cmp::Ordering::Less) => *lower.entry(value).or_default() += rows,
                Some(std::cmp::Ordering::Equal) => {
                    ties += rows;
                    contributors = contributors.combine(ContributorDigest::signed(entry));
                }
                Some(std::cmp::Ordering::Greater) => {}
            }
        }
        ties != 0 || contributors != self.contributors || lower.into_values().any(|rows| rows != 0)
    }
}

impl SummaryWitness {
    pub(crate) fn total(total: &WideSummary, overflow: Overflow, contributors: ContributorDigest) -> Self {
        Self::Total(TotalWitness::new(total, overflow, contributors))
    }
}

impl SummaryMatch for SummaryWitness {
    fn receives_kept_counts(&self) -> bool { matches!(self, Self::Total(_)) }

    fn commit<'a>(&mut self, entries: impl Iterator<Item = &'a SignedEntry>, kept_rows: i128) -> Effect {
        let changed = match self {
            Self::Count { covered, count, contributors } => {
                let mut delta = 0i128;
                let mut after = *contributors;
                for entry in entries {
                    if let Some(covered) = covered {
                        let Some(prefix) = covered.fields.prefix(&entry.key) else { return Effect::Recheck; };
                        if covered.residual.as_ref().is_some_and(|filter| !prefix.matches(filter)) { continue; }
                    }
                    delta += entry.signed_summary().rows;
                    after = after.combine(ContributorDigest::signed(entry));
                }
                (i128::from(*count) + delta, after) != (i128::from(*count), *contributors)
            }
            Self::Groups { covered, keys, measures, inputs, contributors } => {
                let mut deltas = BTreeMap::<_, i128>::new();
                let mut after = *contributors;
                for entry in entries {
                    let Some(prefix) = covered.fields.prefix(&entry.key) else { return Effect::Recheck; };
                    if covered.residual.as_ref().is_some_and(|filter| !prefix.matches(filter)) { continue; }
                    *deltas.entry(prefix.fields).or_default() += entry.signed_summary().rows;
                    after = after.combine(ContributorDigest::signed(entry));
                }
                // A different contributor set already requires a fresh read,
                // even when its signed changes cancel in every group.
                if after != *contributors { return Effect::Recheck; }
                deltas.retain(|_, rows| *rows != 0);
                if deltas.is_empty() {
                    return Effect::Stable;
                }
                let answer = |inputs: &GroupInputs| {
                    let mut state = Workspace::unlimited();
                    let mut aggregate = AggregateFold::new(keys, measures);
                    for (fields, rows) in inputs {
                        if let Some(rows) = LiveRows::new(*rows) { aggregate.push_repeated(fields, rows, &mut state).ok()?; }
                    }
                    Some(aggregate.finish())
                };
                let Some(before) = answer(inputs) else { return Effect::Recheck; };
                for (fields, delta) in deltas {
                    let rows = inputs.entry(fields).or_default();
                    let Ok(next) = i64::try_from(i128::from(*rows) + delta) else { return Effect::Recheck; };
                    if next < 0 { return Effect::Recheck; }
                    *rows = next;
                }
                inputs.retain(|_, rows| *rows > 0);
                answer(inputs).is_none_or(|after| after != before)
            }
            Self::Total(total) => return total.commit(entries, kept_rows),
            Self::Minimum(minimum) => minimum.changed(entries),
            Self::EmptyRange { .. } => entries.map(|entry| entry.signed_summary().rows).sum::<i128>() != 0,
        };
        if changed { Effect::Recheck } else { Effect::Stable }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bincode::Options;
    use rtdb_index_witness::witness::witness_encoding;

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
