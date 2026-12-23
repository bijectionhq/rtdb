//! BM25 rank stability across signed changes to the corpus.

use serde::{Deserialize, Serialize};

use super::weights::{contribution, idf};

/// Corpus totals for scoring or an exact stability witness, with frequencies in the read's term order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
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

    pub(super) fn term_idf(&self, frequency: i128) -> f64 {
        if self.documents > 0 { idf(self.documents, frequency) } else { 0.0 }
    }

    pub fn accumulate(&mut self, part: Self) {
        self.documents += part.documents;
        self.length += part.length;
        for (total, local) in self.frequencies.iter_mut().zip(part.frequencies) { *total += local; }
    }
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
    /// `candidates` holds the retained prefix first, in current rank order, then every outsider in any order.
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

    pub fn center(&self) -> &TextStatistics { &self.center }

    pub fn contains(&self, now: &TextStatistics) -> bool {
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
            let lowest_idf = if band.min == 0 { 0.0 } else { idf(self.documents.min.max(band.max), band.max) };
            lower += contribution(lowest_idf, Some(*average.start()), frequency, candidate.length);
            upper += contribution(idf(self.documents.max, band.min), Some(*average.end()), frequency, candidate.length);
        }
        Some((lower, upper))
    }

    fn proves_order(&self, candidates: &[TextCandidate], prefix: usize) -> bool {
        let (prefix, outsiders) = candidates.split_at(prefix);
        let Some((last, retained)) = prefix.split_last() else { return true; };
        let Some((lower, mut upper)) = self.score(last) else { return false; };
        for outsider in outsiders {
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
