//! BM25 rank stability across signed changes to the corpus.
//!
//! A box holds an order only if the scorer's own arithmetic keeps it at each corpus in the box. The box is scored by the
//! functions of the scorer, in the same term order. Rounding to the nearest value never turns two results around, so each
//! rounded sum, product, quotient and conversion rises or falls with its inputs as the exact one does. The logarithm is not
//! rounded to the nearest value, and [`LOG_SLACK`] widens it. What is left errs only to a fresh read.

use serde::{Deserialize, Serialize};

pub use super::counts::TextStatistics;
use super::counts::{TextBounds, can_center, divisors, every_outsider, every_winner, rank_partition, retained};
#[cfg(test)]
use super::counts::{Climb, CountBand, climb, keeps_order, valid_counts, within_bands};
use super::weights::{contribution, idf};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stability_step;
use stability_step::Boxing;

/// By how much, relative to itself, a computed logarithm is widened. `libm::log` errs by less than one unit in the last
/// place, so its results for two arguments can stand the wrong way round by two such units. Four hold them, with the
/// rounding of the widening itself.
///
/// The bound is the error analysis that FreeBSD's `e_log.c` (Sun Microsystems, 1993) states under "Accuracy", and
/// `libm` 0.2.16 carries that function and statement. Its `log` has no variant for a target or a feature, so each target
/// runs the same operations. The manifest pins the release: a new one needs this bound checked again.
const LOG_SLACK: f64 = 4.0 * f64::EPSILON;

impl TextStatistics {
    pub fn average(&self) -> f64 {
        match self.mean() {
            None => 0.0,
            Some((length, documents)) => length as f64 / documents as f64,
        }
    }

    pub(super) fn term_idf(&self, frequency: i128) -> f64 {
        match self.idf_counts(frequency) {
            None => 0.0,
            Some((documents, held)) => idf(documents, held),
        }
    }
}

/// A candidate's scoring inputs in query term order. A zero frequency contributes no score.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextCandidate {
    pub length: u32,
    pub frequencies: Vec<(usize, u32)>,
}

/// A recentered box on document count, average length and each query term's frequency.
/// An exact center is used when the candidate order cannot be certified in a wider box.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TextStability {
    center: TextStatistics,
    bounds: Option<TextBounds>,
}

impl TextStability {
    /// `candidates` holds the retained prefix first, in current rank order, then every outsider in any order.
    /// Equal scoring inputs preserve their tie order across the box. A prefix member and a distinct
    /// scoring input must have strictly separated score intervals wherever their order matters.
    pub fn centered(center: TextStatistics, candidates: &[TextCandidate], prefix: usize) -> Self {
        let prefix = retained(prefix, candidates.len());
        let centers = can_center(center.documents, center.length, &center.frequencies);
        let bounds = match stability_step::boxing(candidates.len(), centers) {
            Boxing::Unbounded => Some(TextBounds::uniform(center.frequencies.len(), stability_step::every_count())),
            Boxing::Narrowed => TextBounds::widest_proving(&center, candidates, prefix),
            Boxing::Exact => None,
        };
        Self { center, bounds }
    }

    pub fn center(&self) -> &TextStatistics { &self.center }

    /// The scorer reads the document count, each frequency and the rounded average, and each is compared as the scorer reads
    /// it.
    pub fn contains(&self, now: &TextStatistics) -> bool {
        match &self.bounds {
            None => self.center.exact_center(now),
            Some(bounds) => bounds.inside_box(
                now, self.center.frequencies.len(), bounds.average().contains(&now.average()),
            ),
        }
    }
}

impl TextBounds {
    /// The widest box around `center` that proves the order of the retained `prefix`.
    fn widest_proving(center: &TextStatistics, candidates: &[TextCandidate], prefix: usize) -> Option<Self> {
        divisors().into_iter()
            .map(|divisor| Self::centered_on(center, divisor))
            .find(|bounds| bounds.proves_order(candidates, prefix))
    }

    fn average(&self) -> std::ops::RangeInclusive<f64> {
        let ((short, many), (long, few)) = self.average_corners();
        short as f64 / many as f64..=long as f64 / few as f64
    }

    /// Bounds of the score that the scorer computes for `candidate` at any corpus in the box.
    fn score(&self, candidate: &TextCandidate) -> Option<(f64, f64)> {
        let average = self.average();
        if !self.scoreable(*average.start() == 0.0) { return None; }
        let mut lower = 0.0;
        let mut upper = 0.0;
        for &(term, frequency) in &candidate.frequencies {
            let band = self.frequencies.get(term)?;
            let counted = self.lowest_idf_counts(*band).map(|(documents, held)| idf(documents, held));
            let lowest_idf = stability_step::lower_weight(counted, 0.0);
            lower += contribution(lowest_idf * (1.0 - LOG_SLACK), Some(*average.start()), frequency, candidate.length);
            let (documents, held) = self.highest_idf_counts(*band);
            let highest_idf = idf(documents, held) * (1.0 + LOG_SLACK);
            upper += contribution(highest_idf, Some(*average.end()), frequency, candidate.length);
        }
        Some((lower, upper))
    }

    fn distinct_score(&self, candidate: &TextCandidate, next: &TextCandidate) -> (bool, Option<(f64, f64)>) {
        if candidate == next { (true, None) } else { (false, self.score(candidate)) }
    }

    fn proves_order(&self, candidates: &[TextCandidate], prefix: usize) -> bool {
        let Some((retained, last, outsiders)) = rank_partition(candidates, prefix) else { return true; };
        let Some((lower, upper)) = self.score(last) else { return false; };
        every_outsider(outsiders, |outsider| {
            let (tied, score) = self.distinct_score(outsider, last);
            (tied, score.map(|(_, outside)| lower > outside))
        }) && every_winner(retained, last, upper, |candidate, next, upper| {
            let (tied, score) = self.distinct_score(candidate, next);
            (tied, score.map(|(low, high)| (low > upper, high)))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::score::Scorer;

    #[test]
    fn a_tie_carries_the_last_distinct_winner_and_its_upper_bound() {
        use std::cell::RefCell;
        let visits = RefCell::new(Vec::new());
        let walk = |rows: &[u32]| every_winner(rows, &10, 10, |&candidate, &next, upper| {
            visits.borrow_mut().push((candidate, next, upper));
            (candidate / 10 == next / 10, Some((candidate > upper, candidate)))
        });
        assert!(walk(&[40, 33, 30, 20]));
        assert_eq!(*visits.borrow(), [(20, 10, 10), (30, 20, 20), (33, 30, 30), (40, 30, 30)]);
        visits.borrow_mut().clear();
        assert!(!walk(&[50, 20, 30, 20]));
        assert_eq!(*visits.borrow(), [(20, 10, 10), (30, 20, 20), (20, 30, 30)]);
        assert!(walk(&[]));
    }

    #[test]
    fn the_last_outsider_can_refuse_a_box_after_a_tie() {
        let center = TextStatistics { documents: 200, length: 10_000, frequencies: vec![7] };
        let bounds = TextBounds::centered_on(&center, 64);
        let winner = TextCandidate { length: 1, frequencies: vec![(0, 1)] };
        let missing = TextCandidate { length: 1, frequencies: vec![(1, 1)] };
        let rows = [winner.clone(), winner, missing];
        assert!(bounds.proves_order(&rows, 0));
        assert!(!bounds.proves_order(&rows, 1));
        assert!(!bounds.proves_order(&rows, 2));
        assert!(!bounds.proves_order(&rows, 3));
        assert_eq!(rank_partition(&rows, 2), Some((&rows[..1], &rows[1], &rows[2..])));
        assert_eq!(rank_partition(&rows, 0), None);
        assert!(bounds.proves_order(&rows[..2], 2));
    }

    #[test]
    fn signed_parts_change_only_the_paired_term_slots() {
        let mut totals = TextStatistics { documents: 10, length: 60, frequencies: vec![3, 5, 7] };
        totals.accumulate(TextStatistics { documents: -2, length: -9, frequencies: vec![-1, -2] });
        assert_eq!(totals, TextStatistics { documents: 8, length: 51, frequencies: vec![2, 3, 7] });
        totals.accumulate(TextStatistics { documents: 4, length: 18, frequencies: vec![3, 0, 1, i128::MAX] });
        assert_eq!(totals, TextStatistics { documents: 12, length: 69, frequencies: vec![5, 3, 8] });
        totals.accumulate(TextStatistics { documents: 1, length: 4, frequencies: vec![] });
        assert_eq!(totals, TextStatistics { documents: 13, length: 73, frequencies: vec![5, 3, 8] });
    }

    #[test]
    fn successively_tighter_boxes_keep_the_center_at_both_saturation_limits() {
        assert_eq!((retained(0, 3), retained(usize::MAX, 3)), (0, 3));
        for value in [0, 1, 63, 128, 4096, i128::MAX] {
            let mut last = CountBand { min: 0, max: i128::MAX };
            for divisor in divisors() {
                let band = CountBand::around(value, divisor);
                assert!(last.contains(band.min) && last.contains(band.max) && band.contains(value));
                last = band;
            }
        }
    }

    #[test]
    fn signed_counts_and_closed_band_endpoints() {
        assert!(can_center(2, 1, &[0, 2]));
        assert!(!can_center(2, 0, &[0, 2]));
        assert!(!can_center(0, 1, &[]));
        assert!(!can_center(2, 1, &[3]));
        assert!(valid_counts(2, 0, &[0, 2]));
        assert!(!valid_counts(2, 0, &[0, 3]));
        assert!(!valid_counts(2, 0, &[-1]));
        assert!(!valid_counts(-1, 0, &[]));
        assert!(!valid_counts(0, -1, &[]));
        let band = CountBand::around(128, 64);
        assert!(band.contains(126) && band.contains(130));
        assert!(!band.contains(125) && !band.contains(131));
        let bands = [band, CountBand::around(0, 64)];
        assert!(within_bands(&[130, 1], &bands));
        assert!(within_bands(&[], &[]));
        assert!(!within_bands(&[130], &bands));
        assert!(!within_bands(&[130, 1, 200], &bands));
        assert!(!within_bands(&[126, 2], &bands));
        assert!(!within_bands(&[1, 130], &bands));
        assert!(CountBand::around(i128::MAX, 64).contains(i128::MAX));
        assert!(!CountBand::around(i128::MIN, 64).contains(0));
        assert_eq!(CountBand::around(0, 64), CountBand { min: 0, max: 1 });
    }

    #[test]
    fn integer_witnesses_preserve_term_order_and_refuse_invalid_corpora() {
        let center = TextStatistics { documents: 200, length: 10_000, frequencies: vec![0, 64, 200] };
        let bounds = TextBounds::centered_on(&center, 64);
        assert_eq!(bounds.documents, CountBand { min: 197, max: 203 });
        assert_eq!(bounds.length, CountBand { min: 9844, max: 10156 });
        assert_eq!(bounds.frequencies, vec![
            CountBand { min: 0, max: 1 }, CountBand { min: 63, max: 65 }, CountBand { min: 197, max: 203 },
        ]);
        assert!(bounds.admits_counts(&center, 3));
        assert!(!bounds.admits_counts(&center, 2));
        assert!(!bounds.admits_counts(&TextStatistics { documents: 199, ..center.clone() }, 3));
        assert!(!bounds.admits_counts(&TextStatistics { documents: 204, ..center.clone() }, 3));
        assert!(!bounds.admits_counts(&TextStatistics { frequencies: vec![64, 0, 200], ..center.clone() }, 3));
        assert!(!bounds.admits_counts(&TextStatistics { length: -1, ..center.clone() }, 3));
        let exact = TextStability { center: center.clone(), bounds: None };
        assert!(exact.contains(&center));
        assert!(!exact.contains(&TextStatistics { frequencies: vec![0, 64], ..center.clone() }));
        assert!(!exact.contains(&TextStatistics { frequencies: vec![0, 65, 200], ..center.clone() }));
        assert!(!exact.contains(&TextStatistics { documents: 201, ..center.clone() }));
        assert!(!bounds.inside_box(&center, 3, false));
        assert!(!bounds.inside_box(&center, 2, true));
        assert!(!exact.contains(&TextStatistics { length: 10_001, ..center }));
    }

    #[test]
    fn averages_and_term_weights_take_their_own_counts() {
        let mut totals = TextStatistics { documents: 0, length: 10, frequencies: vec![] };
        assert_eq!(totals.mean(), None);
        assert_eq!(totals.idf_counts(3), None);
        totals.documents = -2;
        assert_eq!(totals.mean(), Some((10, -2)));
        assert_eq!(totals.idf_counts(3), None);
        totals.documents = 4;
        assert_eq!(totals.average(), 2.5);
        assert_eq!(totals.term_idf(3), idf(4, 3));
    }

    #[test]
    fn opposite_corners_and_retained_ties_preserve_the_score_bounds() {
        let bounds = TextBounds {
            documents: CountBand { min: 0, max: 17 },
            length: CountBand { min: 20, max: 70 },
            frequencies: Vec::new(),
        };
        assert_eq!(bounds.average_corners(), ((20, 17), (70, 1)));
        assert_eq!(bounds.lowest_idf_counts(CountBand { min: 0, max: 7 }), None);
        assert_eq!(bounds.lowest_idf_counts(CountBand { min: 2, max: 7 }), Some((0, 7)));
        assert_eq!(bounds.highest_idf_counts(CountBand { min: 2, max: 7 }), (17, 2));
        assert_eq!(climb::<u32>(true, None), Climb::Tied);
        assert_eq!(climb::<u32>(false, None), Climb::Unproved);
        assert_eq!(climb(false, Some((false, 13))), Climb::Unproved);
        assert_eq!(climb(false, Some((true, 13))), Climb::Above(13));
    }

    #[test]
    fn an_unscoreable_outsider_cannot_certify_a_strict_order() {
        let invalid = TextStatistics { documents: 1, length: 10, frequencies: vec![2] };
        assert!(!invalid.exact_center(&invalid));
        let center = TextStatistics { documents: 200, length: 10_000, frequencies: vec![7] };
        let bounds = TextBounds::centered_on(&center, 64);
        let last = TextCandidate { length: 1, frequencies: vec![(0, 1)] };
        let outsider = TextCandidate { length: 1, frequencies: vec![(1, 1)] };
        assert!(bounds.proves_order(&[last.clone(), last.clone()], 1));
        assert!(bounds.proves_order(&[last.clone(), last.clone()], 2));
        assert!(!bounds.proves_order(&[outsider.clone(), last.clone()], 2));
        assert!(!bounds.proves_order(&[last, outsider], 1));
        assert!(keeps_order(true, None));
        assert!(!keeps_order(false, None));
        assert!(keeps_order(true, Some(false)));
        assert!(!keeps_order(false, Some(false)));
        assert!(keeps_order(false, Some(true)));
    }

    #[test]
    fn every_corpus_in_the_box_scores_strictly_inside_the_bounds() {
        let center = TextStatistics { documents: 200, length: 10_000, frequencies: vec![30, 150] };
        let bounds = TextBounds::centered_on(&center, 64);
        for frequencies in [vec![(0, 1)], vec![(1, 7)], vec![(0, 3), (1, 20)]] {
            let candidate = TextCandidate { length: 40, frequencies };
            let (lower, upper) = bounds.score(&candidate).unwrap();
            let mut counts = [0; 2];
            for &(term, frequency) in &candidate.frequencies { counts[term] = frequency; }
            for documents in bounds.documents.min..=bounds.documents.max {
                for length in [bounds.length.min, center.length, bounds.length.max] {
                    for rare in bounds.frequencies[0].min..=bounds.frequencies[0].max {
                        for common in bounds.frequencies[1].min..=bounds.frequencies[1].max {
                            let now = TextStatistics { documents, length, frequencies: vec![rare, common] };
                            let score = Scorer::for_postings(&now, [true, true]).score(&counts, candidate.length);
                            assert!(lower < score && score < upper, "{now:?}: {lower} {score} {upper}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_stability_witness_with_missing_or_surplus_bands_requires_a_recheck() {
        let center = TextStatistics { documents: 200, length: 10_000, frequencies: vec![30, 150] };
        let mut bounds = TextBounds::centered_on(&center, 64);
        let admits = |bounds| TextStability { center: center.clone(), bounds: Some(bounds) }.contains(&center);
        assert!(admits(bounds.clone()));
        bounds.frequencies.push(CountBand::around(0, 64));
        assert!(!admits(bounds.clone()));
        bounds.frequencies.truncate(1);
        assert!(!admits(bounds));
    }

    #[test]
    fn an_empty_ranking_still_requires_exactly_the_declared_valid_counts() {
        let center = TextStatistics { documents: 0, length: 0, frequencies: vec![0, 0, 0] };
        let witness = TextStability::centered(center.clone(), &[], usize::MAX);
        assert!(witness.contains(&center));
        let full = TextStatistics { documents: i128::MAX, length: i128::MAX, frequencies: vec![0, 1, i128::MAX] };
        assert!(witness.contains(&full));
        assert!(!witness.contains(&TextStatistics { frequencies: vec![0, 1], ..full.clone() }));
        assert!(!witness.contains(&TextStatistics { frequencies: vec![0, 1, 0, 0], ..full.clone() }));
        assert!(!witness.contains(&TextStatistics { frequencies: vec![0, 1, -1], ..full }));
        assert!(!witness.contains(&TextStatistics { frequencies: vec![0, 0, 1], ..center }));
        let empty = TextStatistics::default();
        assert_eq!(empty, TextStatistics { documents: 0, length: 0, frequencies: vec![] });
        assert!(TextStability::centered(empty.clone(), &[], 0).contains(&empty));
    }

    #[test]
    fn a_corpus_with_another_number_of_terms_is_outside_every_box() {
        let center = TextStatistics { documents: 200, length: 10_000, frequencies: vec![30] };
        let stability = TextStability::centered(center.clone(), &[TextCandidate { length: 40, frequencies: vec![(0, 3)] }], 1);
        assert!(stability.contains(&center));
        assert!(!stability.contains(&TextStatistics { frequencies: vec![30, 1], ..center.clone() }));
        assert!(!stability.contains(&TextStatistics { frequencies: Vec::new(), ..center }));
    }
}
