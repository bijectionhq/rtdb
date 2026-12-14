//! A projection read's dependencies and their matching against one complete signed commit.

use std::sync::Arc;

use rtdb_text::score::stability::{TextStability, TextStatistics};
use rtdb_value::index_key::{KeyRange, ordered_place, prefix_range, split_ordered_place};
use serde::{Deserialize, Serialize};

use rtdb_index::section::{Sign, SignedEntry};

/// A read's candidate key ranges and, for text, the ranges supplying its corpus statistics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Footprint {
    candidates: Vec<KeyRange>,
    text: Option<TextFootprint>,
}

impl Footprint {
    pub fn keys(candidates: Vec<KeyRange>) -> Self {
        Self { candidates: union(candidates), text: None }
    }

    /// Each frequency axis consists of the same term's posting ranges across all selected partitions.
    /// Additional candidates admit new pattern terms and matches supported by document entries.
    pub fn text(
        documents: Vec<KeyRange>, terms: Vec<Vec<KeyRange>>, mut candidates: Vec<KeyRange>, stability: TextStability,
    ) -> Self {
        assert_eq!(terms.len(), stability.center().frequencies.len());
        candidates.extend(terms.iter().flatten().cloned());
        Self {
            candidates: union(candidates),
            text: Some(TextFootprint { documents: union(documents), terms: terms.into_iter().map(union).collect(), stability }),
        }
    }

    /// All ranges whose writes can matter, for indexing subscriptions and loading retained evidence.
    pub fn ranges(&self) -> impl Iterator<Item = &KeyRange> {
        self.candidates.iter().chain(self.text.iter().flat_map(|text| &text.documents))
    }

    pub(crate) fn contains_candidate(&self, key: &[u8]) -> bool { contains(&self.candidates, key) }

    pub fn ranges_in<'a>(&'a self, (lo, hi): &'a KeyRange) -> impl Iterator<Item = &'a KeyRange> + 'a {
        let overlaps = move |ranges: &'a [KeyRange]| {
            let start = ranges.partition_point(|(_, end)| !end.is_empty() && end <= lo);
            ranges[start..].iter().take_while(move |(start, _)| hi.is_empty() || start < hi)
        };
        overlaps(&self.candidates).chain(self.text.iter().flat_map(move |text| overlaps(&text.documents)))
    }

    /// Merge one pair per adjacent pair in a place, without crossing a place boundary.
    pub(crate) fn merge_neighbours(&mut self) -> bool {
        let mut merged = Vec::new();
        let mut pending = self.candidates.iter().peekable();
        while let Some(range) = pending.next() {
            let place = containing_place(range);
            if let Some(next) = pending.peek().filter(|next| place.is_some() && place == containing_place(next)) {
                merged.push((range.0.clone(), next.1.clone()));
                pending.next();
            } else {
                merged.push(range.clone());
            }
        }
        if merged.len() == self.candidates.len() { return false; }
        self.candidates = merged;
        true
    }

    /// Drop candidate suffixes after the intermediate covers have been tried.
    /// The ranges and axes used to compute text statistics keep their exact meaning.
    pub(crate) fn cover_places(&mut self) -> bool {
        let covered = union(self.candidates.iter().map(|range| containing_place(range).unwrap_or_else(|| range.clone())).collect());
        if covered == self.candidates { return false; }
        self.candidates = covered;
        true
    }

    pub fn matcher(self: &Arc<Self>, use_as: Use) -> Matcher {
        Matcher { footprint: Arc::clone(self), use_as, statistics: self.text.as_ref().map(|text| text.stability.center().clone()) }
    }
}

fn containing_place((lo, hi): &KeyRange) -> Option<KeyRange> {
    let (place, _) = split_ordered_place(lo)?;
    let range = prefix_range(ordered_place(&place));
    (!hi.is_empty() && *hi <= range.1).then_some(range)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TextFootprint {
    documents: Vec<KeyRange>,
    terms: Vec<Vec<KeyRange>>,
    stability: TextStability,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Use {
    Live,
    Unchanged,
}

/// A live registration folds successive commits until its read is evaluated again.
/// A guard folds the same evidence in commit order and uses its first conflict.
pub struct Matcher {
    footprint: Arc<Footprint>,
    use_as: Use,
    statistics: Option<TextStatistics>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Effect {
    Stable,
    Recheck,
}

impl Matcher {
    /// `entries` contains both signs and only changes visible under this read's authority and temporal selection.
    /// Supply all partitions of the projection before asking for a verdict so their contributions can cancel.
    /// `residual` tests candidate changes (such as a covered filter or a distance bound).
    /// Corpus changes bypass it. Erase, generation and placement invalidations are supplied separately by the owner.
    pub fn commit<'e>(
        &mut self,
        entries: impl IntoIterator<Item = &'e SignedEntry>,
        invalidated: bool,
        mut residual: impl FnMut(&SignedEntry) -> bool,
    ) -> Effect {
        if invalidated { return Effect::Recheck; }
        let before = self.statistics.clone();
        let mut candidate = false;
        for entry in entries {
            candidate |= contains(&self.footprint.candidates, &entry.key) && residual(entry);
            if let (Some(text), Some(statistics)) = (&self.footprint.text, &mut self.statistics) {
                let sign = match entry.sign { Sign::Plus => 1, Sign::Minus => -1 };
                if contains(&text.documents, &entry.key) {
                    statistics.documents += sign * i128::from(entry.summary.rows);
                    statistics.length += sign * i128::from(entry.summary.length);
                }
                for (ranges, frequency) in text.terms.iter().zip(&mut statistics.frequencies) {
                    if contains(ranges, &entry.key) { *frequency += sign * i128::from(entry.summary.rows); }
                }
            }
        }
        let drifted = match self.use_as {
            Use::Unchanged => self.statistics != before,
            Use::Live => self.footprint.text.as_ref().zip(self.statistics.as_ref())
                .is_some_and(|(text, now)| !text.stability.contains(now)),
        };
        if candidate || drifted { Effect::Recheck } else { Effect::Stable }
    }
}

fn union(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.sort_unstable();
    let mut merged: Vec<KeyRange> = Vec::new();
    for (lo, hi) in ranges {
        if !hi.is_empty() && lo >= hi { continue; }
        if let Some((_, end)) = merged.last_mut() {
            if end.is_empty() { break; }
            if lo <= *end {
                if hi.is_empty() || hi > *end { *end = hi; }
                continue;
            }
        }
        merged.push((lo, hi));
    }
    merged
}

fn contains(ranges: &[KeyRange], key: &[u8]) -> bool {
    let at = ranges.partition_point(|(lo, _)| lo.as_slice() <= key);
    at > 0 && (ranges[at - 1].1.is_empty() || key < ranges[at - 1].1.as_slice())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_text::score::stability::TextCandidate;
    use rtdb_index::{projection::VersionId, section::Summary};
    use rtdb_value::index_key::prefix_range;

    fn entry(key: &[u8], sign: Sign, length: i64) -> SignedEntry {
        SignedEntry {
            key: key.to_vec(), sign, at: 1, time: 1, payload: vec![],
            version: VersionId { iid: [0; 16], system_from: 1, version: 0, ordinal: 0 },
            summary: Summary { rows: 1, length, sums: vec![] },
        }
    }

    fn text() -> Arc<Footprint> {
        let center = TextStatistics { documents: 200, length: 10_000, frequencies: vec![30] };
        let strong = TextCandidate { length: 40, frequencies: vec![(0, 20)] };
        let weak = TextCandidate { length: 90, frequencies: vec![(0, 1)] };
        Arc::new(Footprint::text(
            vec![prefix_range(b"documents/".to_vec())],
            vec![vec![prefix_range(b"postings/query/".to_vec())]],
            Vec::new(),
            TextStability::centered(center, &[strong, weak], 1),
        ))
    }

    #[test]
    fn one_matcher_checks_both_signs_range_ends_and_residuals() {
        let mut matcher = Arc::new(Footprint::keys(vec![(b"b".to_vec(), b"d".to_vec())])).matcher(Use::Unchanged);
        let removed = entry(b"c", Sign::Minus, 0);
        assert_eq!(matcher.commit([&removed], false, |_| false), Effect::Stable);
        assert_eq!(matcher.commit([&entry(b"d", Sign::Plus, 0)], false, |_| true), Effect::Stable);
        assert_eq!(matcher.commit([&removed], false, |_| true), Effect::Recheck);
        assert_eq!(matcher.commit([], true, |_| false), Effect::Recheck);
    }

    #[test]
    fn live_text_accumulates_drift_while_unchanged_guards_exact_statistics() {
        let footprint = text();
        let mut live = footprint.matcher(Use::Live);
        let mut guard = footprint.matcher(Use::Unchanged);
        let non_hit = entry(b"documents/added", Sign::Plus, 50);
        for _ in 0..3 {
            assert_eq!(live.commit([&non_hit], false, |_| false), Effect::Stable);
        }
        assert_eq!(live.commit([&non_hit], false, |_| false), Effect::Recheck);
        assert_eq!(guard.commit([&non_hit], false, |_| false), Effect::Recheck);
        let posting = entry(b"postings/query/hit", Sign::Minus, 1);
        assert_eq!(footprint.matcher(Use::Live).commit([&posting], false, |_| true), Effect::Recheck);
    }

    #[test]
    fn equal_signed_statistics_in_one_commit_cancel_before_either_verdict() {
        let footprint = text();
        let before = entry(b"documents/old", Sign::Minus, 50);
        let after = entry(b"documents/new", Sign::Plus, 50);
        for use_as in [Use::Live, Use::Unchanged] {
            assert_eq!(footprint.matcher(use_as).commit([&before, &after], false, |_| false), Effect::Stable);
        }
    }

    #[test]
    fn an_empty_live_text_result_waits_for_a_candidate_even_as_its_corpus_grows() {
        let center = TextStatistics { documents: 0, length: 0, frequencies: vec![0] };
        let footprint = Arc::new(Footprint::text(
            vec![prefix_range(b"documents/".to_vec())],
            vec![vec![prefix_range(b"postings/query/".to_vec())]],
            Vec::new(),
            TextStability::centered(center, &[], 0),
        ));
        let mut live = footprint.matcher(Use::Live);
        let mut guard = footprint.matcher(Use::Unchanged);
        drop(footprint);
        let other = entry(b"documents/other", Sign::Plus, 12);
        assert_eq!(live.commit([&other], false, |_| true), Effect::Stable);
        assert_eq!(guard.commit([&other], false, |_| true), Effect::Recheck);
        let added = entry(b"documents/hit", Sign::Plus, 3);
        let posting = entry(b"postings/query/hit", Sign::Plus, 1);
        assert_eq!(live.commit([&added, &posting], false, |_| true), Effect::Recheck);
    }
}
