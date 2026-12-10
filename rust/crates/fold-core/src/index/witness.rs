//! A projection read's dependencies and their matching against one complete signed commit.

use std::sync::Arc;

use rtdb_format::index_key::KeyRange;
use serde::{Deserialize, Serialize};

use super::section::{Sign, SignedEntry};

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
    pub fn text(documents: Vec<KeyRange>, terms: Vec<Vec<KeyRange>>, stability: TextStability) -> Self {
        assert_eq!(terms.len(), stability.center.frequencies.len());
        Self {
            candidates: union(terms.iter().flatten().cloned().collect()),
            text: Some(TextFootprint { documents: union(documents), terms: terms.into_iter().map(union).collect(), stability }),
        }
    }

    /// All ranges whose writes can matter, for indexing subscriptions and loading retained evidence.
    pub fn ranges(&self) -> impl Iterator<Item = &KeyRange> {
        self.candidates.iter().chain(self.text.iter().flat_map(|text| &text.documents))
    }

    pub fn ranges_in<'a>(&'a self, (lo, hi): &'a KeyRange) -> impl Iterator<Item = &'a KeyRange> + 'a {
        let overlaps = move |ranges: &'a [KeyRange]| {
            let start = ranges.partition_point(|(_, end)| !end.is_empty() && end <= lo);
            ranges[start..].iter().take_while(move |(start, _)| hi.is_empty() || start < hi)
        };
        overlaps(&self.candidates).chain(self.text.iter().flat_map(move |text| overlaps(&text.documents)))
    }

    pub fn matcher(self: &Arc<Self>, use_as: Use) -> Matcher {
        Matcher { footprint: Arc::clone(self), use_as, statistics: self.text.as_ref().map(|text| text.stability.center.clone()) }
    }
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

/// Exact signed corpus totals. Frequencies follow the read's query term order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextStatistics {
    pub documents: i128,
    pub length: i128,
    pub frequencies: Vec<i128>,
}

impl TextStatistics {
    fn valid(&self) -> bool {
        self.documents >= 0 && self.length >= 0
            && self.frequencies.iter().all(|&frequency| (0..=self.documents).contains(&frequency))
    }

    pub fn average(&self) -> f64 {
        if self.documents == 0 { 0.0 } else { self.length as f64 / self.documents as f64 }
    }

    pub fn idf(&self, term: usize) -> Option<f64> {
        let frequency = self.frequencies[term];
        (frequency > 0).then(|| idf(self.documents, frequency))
    }
}

fn idf(documents: i128, frequency: i128) -> f64 {
    (1.0 + ((documents - frequency).max(0) as f64 + 0.5) / (frequency as f64 + 0.5)).ln()
}

/// The scorer and the interval calculation evaluate the same monotone factors.
pub fn bm25(idf: f64, average: f64, frequency: f64, length: f64) -> f64 {
    const K1: f64 = 1.2;
    const B: f64 = 0.75;
    let norm = 1.0 - B + B * length / average;
    idf * frequency * (K1 + 1.0) / (frequency + K1 * norm)
}

/// A candidate's scoring inputs in query term order. A zero frequency contributes no score.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextCandidate {
    pub length: u32,
    pub frequencies: Vec<(usize, u32)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct CountBand { min: i128, max: i128 }

impl CountBand {
    pub(super) fn around(value: i128, divisor: i128) -> Self {
        let radius = (value / divisor).max(1);
        Self { min: value.saturating_sub(radius).max(0), max: value.saturating_add(radius) }
    }

    pub(super) fn contains(self, value: i128) -> bool { (self.min..=self.max).contains(&value) }
}

/// A recentered box on document count, average length and each query term's frequency.
/// An exact center is used when the candidate order cannot be certified in a wider box.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextStability {
    center: TextStatistics,
    bounds: Option<TextBounds>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TextBounds {
    documents: CountBand,
    length: CountBand,
    frequencies: Vec<CountBand>,
}

impl TextStability {
    /// `candidates` is in current rank order, with the retained prefix first and every outsider afterwards.
    /// Equal scoring inputs preserve their tie order across the box. A prefix member and a distinct
    /// scoring input must have strictly separated score intervals wherever their order matters.
    pub fn centered(center: TextStatistics, candidates: &[TextCandidate], prefix: usize) -> Self {
        let prefix = prefix.min(candidates.len());
        let bounds = if candidates.is_empty() {
            let all = CountBand { min: 0, max: i128::MAX };
            Some(TextBounds { documents: all, length: all, frequencies: vec![all; center.frequencies.len()] })
        } else if center.valid() && center.documents > 0 && center.length > 0 {
            [64, 128, 256, 512, 1024, 2048, 4096].into_iter()
                .map(|divisor| TextBounds::around(&center, divisor))
                .find(|bounds| bounds.proves_order(candidates, prefix))
        } else {
            None
        };
        Self { center, bounds }
    }

    fn contains(&self, now: &TextStatistics) -> bool {
        now.valid() && match &self.bounds {
            None => self.center == *now,
            Some(bounds) => bounds.documents.contains(now.documents)
                && bounds.average().contains(&now.average())
                && now.frequencies.iter().zip(&bounds.frequencies).all(|(&value, band)| band.contains(value)),
        }
    }
}

impl TextBounds {
    fn around(center: &TextStatistics, divisor: i128) -> Self {
        let documents = CountBand::around(center.documents, divisor);
        let length = CountBand::around(center.length, divisor);
        let frequencies = center.frequencies.iter().map(|&frequency| CountBand::around(frequency, divisor)).collect();
        Self { documents, length, frequencies }
    }

    fn average(&self) -> std::ops::RangeInclusive<f64> {
        self.length.min as f64 / self.documents.max as f64
            ..=self.length.max as f64 / self.documents.min.max(1) as f64
    }

    fn score(&self, candidate: &TextCandidate) -> Option<(f64, f64)> {
        let average = self.average();
        if *average.start() == 0.0 || self.documents.min == 0 { return None; }
        let mut lower = 0.0;
        let mut upper = 0.0;
        for &(term, frequency) in &candidate.frequencies {
            let band = self.frequencies.get(term)?;
            let frequency = f64::from(frequency);
            let length = f64::from(candidate.length);
            let lowest_idf = if band.min == 0 { 0.0 } else { idf(self.documents.min, band.max) };
            lower += bm25(lowest_idf, *average.start(), frequency, length);
            upper += bm25(idf(self.documents.max, band.min.max(1)), *average.end(), frequency, length);
        }
        Some((lower, upper))
    }

    fn proves_order(&self, candidates: &[TextCandidate], prefix: usize) -> bool {
        let Some((last, retained)) = candidates[..prefix].split_last() else { return true; };
        let Some((lower, mut upper)) = self.score(last) else { return false; };
        for outsider in &candidates[prefix..] {
            if outsider == last { continue; }
            if self.score(outsider).is_none_or(|(_, outside)| lower <= outside) { return false; }
        }
        let mut next = last;
        for candidate in retained.iter().rev() {
            if candidate == next { continue; }
            let Some((new_lower, new_upper)) = self.score(candidate) else { return false; };
            if new_lower <= upper { return false; }
            upper = new_upper;
            next = candidate;
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::{projection::VersionId, section::Summary};
    use rtdb_format::index_key::prefix_range;

    fn entry(key: &[u8], sign: Sign, length: i64) -> SignedEntry {
        SignedEntry {
            key: key.to_vec(), sign, at: 1, time: 1, payload: vec![],
            version: VersionId { iid: [0; 16], system_from: 1, ordinal: 0 },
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
