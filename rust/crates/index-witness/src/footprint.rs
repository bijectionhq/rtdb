//! A projection read's dependencies and their matching against one complete signed commit.

use std::sync::Arc;

use rtdb_text::score::stability::{TextStability, TextStatistics};
use rtdb_storage_encoding::index_key::{KeyRange, consumed, prefix_range, skip_ordered_component};
use serde::{Deserialize, Serialize};

use crate::{cover::encloses, reach::candidates, spans::Spans, written::{Measure, Written}};
use rtdb_index::section::{Sign, SignedEntry};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod footprint_step;

/// A read's candidate key ranges and, for text, the ranges supplying its corpus statistics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Footprint {
    candidates: Spans,
    text: Option<TextFootprint>,
}

impl Footprint {
    pub fn keys(candidates: Vec<KeyRange>) -> Self {
        Self { candidates: candidates.into(), text: None }
    }

    /// Each frequency axis consists of the same term's posting ranges across all selected partitions.
    /// `dictionary` admits new pattern terms, and `every_document` a match that holds no operand of the query.
    pub fn text(
        documents: Vec<KeyRange>, terms: Vec<Vec<KeyRange>>, dictionary: &[KeyRange], every_document: bool,
        stability: TextStability,
    ) -> Self {
        assert!(footprint_step::axes_agree(terms.len(), stability.center().frequencies.len()), "Each frequency axis has its own term");
        Self {
            candidates: Self::text_candidates(&documents, &terms, dictionary, every_document),
            text: Some(TextFootprint { documents: documents.into(), terms: terms.into_iter().map(Spans::from).collect(), stability }),
        }
    }

    /// A text read whose published epochs stand for its corpus statistics.
    pub fn published_text(documents: &[KeyRange], terms: &[Vec<KeyRange>], dictionary: &[KeyRange], every_document: bool) -> Self {
        Self { candidates: Self::text_candidates(documents, terms, dictionary, every_document), text: None }
    }

    fn text_candidates(documents: &[KeyRange], terms: &[Vec<KeyRange>], dictionary: &[KeyRange], every_document: bool) -> Spans {
        candidates(dictionary, documents, every_document, terms).into_iter().cloned().collect::<Vec<_>>().into()
    }

    /// All ranges whose writes can matter, for indexing subscriptions and loading retained evidence.
    pub fn ranges(&self) -> impl Iterator<Item = &KeyRange> {
        self.candidates.iter().chain(self.text.iter().flat_map(|text| text.documents.iter()))
    }

    pub(crate) fn contains_candidate(&self, key: &[u8]) -> bool { self.candidates.contains(key) }

    pub fn ranges_in<'a>(&'a self, range: &'a KeyRange) -> impl Iterator<Item = &'a KeyRange> + 'a {
        self.candidates.sharing(range).chain(self.text.iter().flat_map(move |text| text.documents.sharing(range)))
    }

    /// Merge one pair per adjacent pair in a place, without crossing a place boundary.
    pub(crate) fn merge_neighbours(&mut self) -> bool {
        let before = self.candidates.len();
        self.candidates.pair_neighbours(|range, next| {
            let place = containing_place(range);
            // The component is prefix-free, so every range inside these bounds is in this place.
            footprint_step::joins_in_place(place.is_some(), place.as_ref().is_some_and(|p| encloses(p, next)))
        });
        footprint_step::joined_any(before, self.candidates.len())
    }

    /// Drop candidate suffixes after the intermediate covers have been tried.
    /// The ranges and axes used to compute text statistics keep their exact meaning.
    pub(crate) fn cover_places(&mut self) -> bool {
        let covered = Spans::from(self.candidates.iter().map(|range| containing_place(range).unwrap_or_else(|| range.clone())).collect::<Vec<_>>());
        if covered == self.candidates { return false; }
        self.candidates = covered;
        true
    }

    pub fn matcher(self: &Arc<Self>, use_as: Use) -> Matcher {
        Matcher { footprint: Arc::clone(self), use_as, statistics: self.text.as_ref().map(|text| text.stability.center().clone()) }
    }
}

/// The range of the place that holds the whole of `range`.
fn containing_place(range: &KeyRange) -> Option<KeyRange> {
    let tail = skip_ordered_component(&range.0)?;
    let place = prefix_range(consumed(&range.0, tail)?.to_vec());
    footprint_step::holding_place(encloses(&place, range), place)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TextFootprint {
    documents: Spans,
    terms: Vec<Spans>,
    stability: TextStability,
}

impl TextFootprint {
    /// Whether a total changed after all signs in the commit, or none if a sum did not fit.
    fn fold(&self, statistics: &mut TextStatistics, written: &[Written<'_>]) -> Option<bool> {
        let mut fits = true;
        let mut changed = false;
        let mut add = |total: &mut i128, ranges: &Spans, by| {
            let sum = ranges.totalled(*total, written, by);
            let next = footprint_step::tallied(*total, sum);
            changed |= next != *total;
            *total = next;
            fits = footprint_step::still_fits(fits, sum);
        };
        add(&mut statistics.documents, &self.documents, Measure::Rows);
        add(&mut statistics.length, &self.documents, Measure::Length);
        for (ranges, frequency) in self.terms.iter().zip(&mut statistics.frequencies) { add(frequency, ranges, Measure::Rows); }
        fits.then_some(changed)
    }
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
    /// This judges the signed point, successor and statistic questions only. Definition, erase, placement and family
    /// membership changes are the owner's channels: it judges them first and does not fold a commit one of them fired on.
    pub fn commit<'e>(&mut self, entries: impl IntoIterator<Item = &'e SignedEntry>) -> Effect {
        let (Some(text), Some(statistics)) = (&self.footprint.text, &mut self.statistics) else {
            let mut candidate = false;
            // The input can run the owner's admission checks even after the first match.
            for entry in entries {
                if !candidate { candidate = self.footprint.contains_candidate(&entry.key); }
            }
            return if footprint_step::rechecks(candidate, false, true) { Effect::Recheck } else { Effect::Stable };
        };
        let written: Vec<Written<'_>> = entries.into_iter().map(|entry| Written {
            key: &entry.key, new: entry.sign == Sign::Plus, rows: entry.summary.rows, length: entry.summary.length,
        }).collect();
        let candidate = self.footprint.candidates.met_by(&written);
        let changed = text.fold(statistics, &written);
        let drifted = match self.use_as {
            Use::Unchanged => changed == Some(true),
            Use::Live => footprint_step::left_band(Some(text.stability.contains(statistics))),
        };
        if footprint_step::rechecks(candidate, drifted, changed.is_some()) { Effect::Recheck } else { Effect::Stable }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_text::score::stability::TextCandidate;
    use rtdb_index::{projection::VersionId, section::Summary};
    use rtdb_storage_encoding::index_key::{ordered_component, prefix_range, split_ordered_component};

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
            &[],
            false,
            TextStability::centered(center, &[strong, weak], 1),
        ))
    }

    #[test]
    fn repeated_joins_move_outer_bounds_and_stop_at_escaped_place_edges() {
        let place = ordered_component(b"a");
        let escaped = ordered_component(b"a\0");
        let interval = |prefix: &[u8], n: u8| ([prefix, &[n]].concat(), [prefix, &[n + 1]].concat());
        let ranges = vec![
            interval(&place, 0), interval(&place, 2), interval(&place, 4),
            interval(&escaped, 0), interval(&escaped, 2),
        ];
        let lo = ranges[0].0.as_ptr();
        let hi = ranges[2].1.as_ptr();
        let mut footprint = Footprint::keys(ranges.clone());
        let mut owned = Footprint::keys(ranges);
        assert!(owned.merge_neighbours());
        assert_eq!(owned.candidates.len(), 3);
        assert!(owned.merge_neighbours());
        assert!(!owned.merge_neighbours());
        let held = owned.ranges().collect::<Vec<_>>();
        assert_eq!(held.len(), 2);
        assert_eq!((held[0].0.as_ptr(), held[0].1.as_ptr()), (lo, hi));
        assert_eq!(held[0].0, interval(&place, 0).0);
        assert_eq!(held[0].1, interval(&place, 4).1);
        assert_eq!(held[1].0, interval(&escaped, 0).0);
        assert_eq!(held[1].1, interval(&escaped, 2).1);
        assert!(owned.cover_places());
        assert!(footprint.cover_places());
        assert_eq!(owned, footprint);
        assert!(!owned.cover_places());
    }

    #[test]
    fn place_prefixes_match_decoded_bounds_including_crossing_and_malformed_ranges() {
        let mut bounds = vec![vec![], vec![0], vec![0, 0], vec![0, 2], vec![255, 0, 255]];
        for place in [b"".as_slice(), b"\0", b"\0\xff", b"a", b"a\0", b"\xff\xff"] {
            let (low, high) = prefix_range(ordered_component(place));
            bounds.push([low.as_slice(), b"suffix"].concat());
            bounds.extend([low, high]);
        }
        for lo in &bounds {
            for hi in &bounds {
                let range = (lo.clone(), hi.clone());
                let expected = split_ordered_component(lo).map(|(place, _)| prefix_range(ordered_component(&place)))
                    .filter(|place| encloses(place, &range));
                assert_eq!(containing_place(&range), expected);
            }
        }
    }

    #[test]
    fn one_matcher_checks_both_signs_and_range_ends() {
        let mut matcher = Arc::new(Footprint::keys(vec![(b"b".to_vec(), b"d".to_vec())])).matcher(Use::Unchanged);
        let removed = entry(b"c", Sign::Minus, 0);
        assert_eq!(matcher.commit([&entry(b"d", Sign::Plus, 0)]), Effect::Stable);
        assert_eq!(matcher.commit([&entry(b"b", Sign::Plus, 0)]), Effect::Recheck);
        assert_eq!(matcher.commit([&removed]), Effect::Recheck);
    }

    #[test]
    fn key_only_commits_consume_every_admission_even_after_the_first_hit() {
        let ranges = vec![(b"b".to_vec(), b"d".to_vec()), (b"x".to_vec(), Vec::new())];
        let commits = [
            entry(b"b", Sign::Minus, 0), entry(b"d", Sign::Plus, 0),
            entry(b"x", Sign::Minus, 0), entry(b"z", Sign::Plus, 0),
        ];
        let footprint = Arc::new(Footprint::keys(ranges));
        for use_as in [Use::Live, Use::Unchanged] {
            let mut matcher = footprint.matcher(use_as);
            for mask in 0u8..16 {
                let mut visited = Vec::new();
                let admitted = commits.iter().enumerate().filter_map(|(at, entry)| {
                    visited.push(at);
                    (mask & (1 << at) != 0).then_some(entry)
                });
                let expected = if mask & 0b1101 == 0 { Effect::Stable } else { Effect::Recheck };
                assert_eq!(matcher.commit(admitted), expected);
                assert_eq!(visited, [0, 1, 2, 3]);
            }
        }
    }

    #[test]
    fn text_changes_compare_each_axis_after_cancellation_and_keep_fitting_totals_on_overflow() {
        let mut totals = TextStatistics { documents: 10, length: 92, frequencies: vec![3, 5] };
        let footprint = Footprint::text(
            vec![prefix_range(b"d/".to_vec())],
            vec![vec![prefix_range(b"a/".to_vec())], vec![prefix_range(b"b/".to_vec())]],
            &[], false, TextStability::centered(totals.clone(), &[], 0),
        );
        let text = footprint.text.unwrap();
        let plus = Written { key: b"b/new", new: true, rows: 1, length: 0 };
        let minus = Written { key: b"b/old", new: false, ..plus };
        let add_doc = Written { key: b"d/new", length: 4, ..plus };
        let drop_doc = Written { key: b"d/old", length: 4, ..minus };
        assert_eq!(text.fold(&mut totals, &[plus, add_doc, minus, drop_doc]), Some(false));
        assert_eq!(text.fold(&mut totals, &[plus, add_doc, drop_doc]), Some(true));
        assert_eq!(totals.frequencies, [3, 6]);
        let longer = Written { length: 5, ..add_doc };
        assert_eq!(text.fold(&mut totals, &[drop_doc, longer]), Some(true));
        assert_eq!((totals.documents, totals.length), (10, 93));
        totals.length = i128::MAX;
        assert_eq!(text.fold(&mut totals, &[add_doc, minus]), None);
        assert_eq!((totals.documents, totals.length), (11, i128::MAX));
        assert_eq!(totals.frequencies, [3, 5]);
    }

    #[test]
    fn live_text_accumulates_drift_while_unchanged_guards_exact_statistics() {
        let footprint = text();
        let mut live = footprint.matcher(Use::Live);
        let mut guard = footprint.matcher(Use::Unchanged);
        let non_hit = entry(b"documents/added", Sign::Plus, 50);
        for _ in 0..3 {
            assert_eq!(live.commit([&non_hit]), Effect::Stable);
        }
        assert_eq!(live.commit([&non_hit]), Effect::Recheck);
        assert_eq!(guard.commit([&non_hit]), Effect::Recheck);
        let posting = entry(b"postings/query/hit", Sign::Minus, 1);
        assert_eq!(footprint.matcher(Use::Live).commit([&posting]), Effect::Recheck);
    }

    #[test]
    fn equal_signed_statistics_in_one_commit_cancel_before_either_verdict() {
        let footprint = text();
        let before = entry(b"documents/old", Sign::Minus, 50);
        let after = entry(b"documents/new", Sign::Plus, 50);
        for use_as in [Use::Live, Use::Unchanged] {
            assert_eq!(footprint.matcher(use_as).commit([&before, &after]), Effect::Stable);
        }
    }

    #[test]
    fn statistics_that_do_not_fit_end_the_answer() {
        let center = TextStatistics { documents: 1, length: i128::MAX, frequencies: vec![0] };
        let footprint = Arc::new(Footprint::text(
            vec![prefix_range(b"documents/".to_vec())], vec![Vec::new()], &[], false, TextStability::centered(center, &[], 0),
        ));
        let added = entry(b"documents/other", Sign::Plus, 1);
        for use_as in [Use::Live, Use::Unchanged] {
            assert_eq!(footprint.matcher(use_as).commit([&added]), Effect::Recheck);
        }
    }

    #[test]
    fn an_empty_live_text_result_waits_for_a_candidate_even_as_its_corpus_grows() {
        let center = TextStatistics { documents: 0, length: 0, frequencies: vec![0] };
        let footprint = Arc::new(Footprint::text(
            vec![prefix_range(b"documents/".to_vec())],
            vec![vec![prefix_range(b"postings/query/".to_vec())]],
            &[],
            false,
            TextStability::centered(center, &[], 0),
        ));
        let mut live = footprint.matcher(Use::Live);
        let mut guard = footprint.matcher(Use::Unchanged);
        drop(footprint);
        let other = entry(b"documents/other", Sign::Plus, 12);
        assert_eq!(live.commit([&other]), Effect::Stable);
        assert_eq!(guard.commit([&other]), Effect::Recheck);
        let added = entry(b"documents/hit", Sign::Plus, 3);
        let posting = entry(b"postings/query/hit", Sign::Plus, 1);
        assert_eq!(live.commit([&added, &posting]), Effect::Recheck);
    }
}
