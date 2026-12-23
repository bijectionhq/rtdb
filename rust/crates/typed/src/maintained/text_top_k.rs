//! Exact BM25 text top-k incremental maintenance with explicit global corpus-drift guards.
//!
//! BM25 scores depend on global corpus statistics `(documents = N, length = sum(L), df(t))`
//! over ALL visible documents in the selected places before row filtering. This operator
//! maintains exact snapshot equivalence (`X16-G1`) under three airtight regimes:
//!
//! 1. **Zero corpus drift (`ΔΣ == 0`):** Non-text edits, filter-column edits, or balanced
//!    mutations leaving `(N, length, df)` identical never alter any unseen document's BM25
//!    score; post-filter row upserts/deletes step directly through [`MaintainedTopK`].
//! 2. **Complete exact candidate set (`complete == true && mode == Exact`):** Every matching
//!    document is resident in the bounded buffer with its exact [`TextCandidate`] `(length, tf)`.
//!    When global `(N, length, df)` shifts, all resident candidates are rescored with RTDB's
//!    exact [`Scorer::for_postings`] before applying batch changes and eviction, yielding
//!    bit-for-bit identical BM25 scores, ties, and order.
//! 3. **Global drift with unseen candidates or published epochs (`ΔΣ != 0 && (!complete || PublishedEpoch)`):**
//!    Immediately zeroes retained state, poisons, and returns
//!    [`ExactTextStep::NeedsRefill(RefillReason::CorpusStatsDrifted)`] — never applying stale
//!    local deltas when global IDF or `avgdl` shifted (`C06-1`).
//!
//! Pattern queries (wildcards / fuzzy terms) are excluded because newly inserted tokens can
//! dynamically expand the scoring term dictionary.

use std::collections::BTreeMap;

use rtdb_index::projection::analyze_document;
pub use rtdb_text::{
    Analyzer as TextAnalyzerKind,
    query::Query as TextQuery,
    score::stability::{TextCandidate, TextStatistics},
};
use rtdb_text::{query::Query, score::Scorer};

use crate::model::{F64, Row};

use super::top_k::{
    MaintainedTopK, PriorRowState, RankedIndexVersion, RankedRowKey, RefillReason, TopKChange,
    TopKDelta, TopKOrder, TopKStep,
};

/// Whether the baseline text read used exact signed-entry statistics or published epoch statistics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextCorpusMode {
    /// Exact signed-entry corpus statistics (`N`, `length`, `df` reflect every committed row).
    Exact,
    /// Published epoch statistics (`AxisHistory` drift bands): any corpus delta could cross
    /// an epoch publication or rare-term threshold and forces [`RefillReason::CorpusStatsDrifted`].
    PublishedEpoch,
}

/// One literal query term in `Query::literal_terms()` order (matching `TextRead::new`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextTermSpec {
    pub term: String,
    pub scoring: bool,
}

impl TextTermSpec {
    /// Extract literal terms in exact `TextRead::new` order.
    /// Returns `None` for pattern (wildcard/fuzzy) queries, which are ineligible for
    /// incremental top-k maintenance because new tokens can expand the term dictionary.
    pub fn from_query(query: &Query) -> Option<Vec<Self>> {
        if query.has_patterns() {
            return None;
        }
        Some(
            query
                .literal_terms()
                .map(|(term, scoring)| Self { term: term.to_owned(), scoring })
                .collect(),
        )
    }
}

/// Analyzed corpus contribution and post-filter match status of one row version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TextRowAnalysis {
    /// Exact raw token count from `analyze_document(analyzer, text)` (matching `TextRead`).
    pub length: u32,
    /// `(term_index, term_frequency)` for every literal query term present (`tf > 0`).
    pub term_frequencies: Vec<(usize, u32)>,
    /// True iff the row passes BOTH the post-filter row predicate AND `query.matches_text(text)`.
    pub matched: bool,
}

impl TextRowAnalysis {
    /// Extract the [`TextCandidate`] storing only scoring terms for exact BM25 rescoring.
    pub fn into_candidate(self, terms: &[TextTermSpec]) -> TextCandidate {
        let frequencies = self
            .term_frequencies
            .into_iter()
            .filter(|&(index, tf)| tf > 0 && terms.get(index).is_some_and(|spec| spec.scoring))
            .collect();
        TextCandidate { length: self.length, frequencies }
    }
}

/// Analyze one row using RTDB's exact text analyzer and post-filter predicate.
pub fn analyze_text_row(
    query: &Query,
    terms: &[TextTermSpec],
    column: &str,
    row: &Row,
    row_matches: impl Fn(&Row) -> bool,
) -> TextRowAnalysis {
    analyze_text_str(query, terms, crate::text::document(row, column), row_matches(row))
}

/// Analyze a raw text column value directly using RTDB's exact analyzer and query matcher.
/// Enables host wrappers with their own `Row` type to share exact token length and TF analysis.
pub fn analyze_text_str(
    query: &Query,
    terms: &[TextTermSpec],
    text: Option<&str>,
    row_matches: bool,
) -> TextRowAnalysis {
    let (length, document_terms) = analyze_document(query.analyzer(), text.unwrap_or(""));
    let term_frequencies = terms
        .iter()
        .enumerate()
        .filter_map(|(index, spec)| {
            let tf = *document_terms.get(&spec.term)?;
            (tf > 0).then_some((index, tf))
        })
        .collect();
    let matched = row_matches && crate::text::matches_document(query, text);
    TextRowAnalysis { length, term_frequencies, matched }
}

/// Resident entry pairing the row payload with its exact [`TextCandidate`] for BM25 rescoring.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StoredTextEntry<R> {
    candidate: TextCandidate,
    row: R,
}

/// One admitted row change in an exact text watch batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExactTextChange<R> {
    Upsert {
        id: Vec<u8>,
        place: Vec<u8>,
        before: PriorRowState<TextRowAnalysis>,
        after: TextRowAnalysis,
        row: R,
    },
    Delete {
        id: Vec<u8>,
        place: Vec<u8>,
        before: PriorRowState<TextRowAnalysis>,
    },
}

/// Result of stepping [`MaintainedExactTextTopK`] over one consolidated commit batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExactTextStep<R> {
    /// Certified top-`k` rows, exact BM25 scores, `truncated` flag, and corpus statistics are unchanged.
    Quiet,
    /// Certified top-`k` rows, exact BM25 scores, order, `truncated` flag, or corpus statistics changed.
    Changed {
        deltas: Vec<TopKDelta<F64, RankedRowKey, R>>,
        top: Vec<(RankedRowKey, F64, R)>,
        truncated: bool,
        statistics: TextStatistics,
    },
    /// Maintenance ended (corpus stats drifted with unseen docs/epochs, lookahead exhausted,
    /// missing prior image, index version change, erasure, or restore). Caller must refill natively.
    NeedsRefill(RefillReason),
}

/// Passive bounded top-k operator for exact pattern-free BM25 text queries.
pub struct MaintainedExactTextTopK<R> {
    index_version: RankedIndexVersion,
    mode: TextCorpusMode,
    terms: Vec<TextTermSpec>,
    statistics: TextStatistics,
    operator: MaintainedTopK<F64, RankedRowKey, StoredTextEntry<R>>,
}

impl<R: Clone + PartialEq> MaintainedExactTextTopK<R> {
    /// Seed from admitted post-filter baseline text candidates and exact baseline [`TextStatistics`].
    #[allow(clippy::too_many_arguments)]
    pub fn seed<F>(
        index_version: RankedIndexVersion,
        mode: TextCorpusMode,
        terms: Vec<TextTermSpec>,
        statistics: TextStatistics,
        limit: usize,
        lookahead: usize,
        max_bytes: u64,
        items: impl IntoIterator<Item = (RankedRowKey, TextCandidate, R)>,
        exhausted: bool,
        unseen_cutoff: Option<(F64, RankedRowKey)>,
        measure_bytes: F,
    ) -> Result<Self, RefillReason>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        if index_version.router_generation.is_some() {
            return Err(RefillReason::InvalidSeed);
        }
        if !stats_valid(&statistics, terms.len()) {
            return Err(RefillReason::InvalidSeed);
        }
        let scorer = Scorer::for_postings(&statistics, terms.iter().map(|spec| spec.scoring));
        let has_documents = statistics.documents > 0;

        let mut scored_items = Vec::new();
        for (key, candidate, row) in items {
            let score = score_candidate(&scorer, &terms, has_documents, &candidate);
            scored_items.push((key, score, StoredTextEntry { candidate, row }));
        }

        let operator = MaintainedTopK::seed(
            TopKOrder::Descending,
            limit,
            lookahead,
            max_bytes,
            scored_items,
            exhausted,
            unseen_cutoff,
            |key, score, entry| stored_entry_bytes(&measure_bytes, key, score, entry),
        )?;

        Ok(Self {
            index_version,
            mode,
            terms,
            statistics,
            operator,
        })
    }

    pub fn index_version(&self) -> &RankedIndexVersion { &self.index_version }

    pub fn mode(&self) -> TextCorpusMode { self.mode }

    pub fn terms(&self) -> &[TextTermSpec] { &self.terms }

    pub fn statistics(&self) -> &TextStatistics { &self.statistics }

    pub fn limit(&self) -> usize { self.operator.limit() }

    pub fn lookahead(&self) -> usize { self.operator.lookahead() }

    pub fn retained_bytes(&self) -> u64 { self.operator.retained_bytes() }

    pub fn buffered_len(&self) -> usize { self.operator.buffered_len() }

    pub fn is_complete(&self) -> bool { self.operator.is_complete() }

    pub fn is_poisoned(&self) -> bool { self.operator.is_poisoned() }

    pub fn truncated(&self) -> bool { self.operator.truncated() }

    pub fn cutoff(&self) -> Option<(&F64, &RankedRowKey)> { self.operator.cutoff() }

    pub fn resident_entries(&self) -> impl Iterator<Item = (&RankedRowKey, &F64, &R)> {
        let active = !self.operator.is_poisoned();
        self.operator
            .resident_entries()
            .filter(move |_| active)
            .map(|(key, score, entry)| (key, score, &entry.row))
    }

    pub fn top_entries(&self) -> impl Iterator<Item = (&RankedRowKey, &F64, &R)> {
        self.operator
            .top_entries()
            .map(|(key, score, entry)| (key, score, &entry.row))
    }

    pub fn snapshot(&self) -> Vec<(RankedRowKey, F64, R)> {
        self.operator
            .snapshot()
            .into_iter()
            .map(|(key, score, entry)| (key, score, entry.row))
            .collect()
    }

    pub fn snapshot_bytes<F>(&self, measure_bytes: F) -> u64
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        self.operator
            .snapshot_bytes(|key, score, entry| stored_entry_bytes(&measure_bytes, key, score, entry))
    }

    pub fn snapshot_bytes_checked<F>(&self, measure_bytes: F) -> Result<u64, RefillReason>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        self.operator.snapshot_bytes_checked(|key, score, entry| {
            stored_entry_bytes(&measure_bytes, key, score, entry)
        })
    }

    /// Verify table generation and index projection identity; poisons immediately on drift.
    pub fn check_index_version(&mut self, current: &RankedIndexVersion) -> Result<(), RefillReason> {
        if self.operator.is_poisoned() {
            return Err(RefillReason::Poisoned);
        }
        if *current != self.index_version {
            self.invalidate_with(RefillReason::IndexVersionChanged);
            return Err(RefillReason::IndexVersionChanged);
        }
        Ok(())
    }

    pub fn invalidate_erasure(&mut self) {
        self.invalidate_with(RefillReason::ErasureInvalidated);
    }

    pub fn invalidate_restore(&mut self) {
        self.invalidate_with(RefillReason::RestoreInvalidated);
    }

    pub fn invalidate_with(&mut self, reason: RefillReason) {
        self.operator.invalidate_with(reason);
        self.statistics = TextStatistics::default();
    }

    /// Apply one consolidated commit batch atomically, accounting for corpus-wide BM25
    /// score changes (`N`, `length`, `df`) and explicitly rebaselining when global invariants fail.
    pub fn apply_batch<F>(
        &mut self,
        changes: impl IntoIterator<Item = ExactTextChange<R>>,
        measure_bytes: F,
    ) -> ExactTextStep<R>
    where
        F: Fn(&RankedRowKey, &F64, &R) -> u64,
    {
        if self.operator.is_poisoned() {
            return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
        }

        let mut consolidated: BTreeMap<
            RankedRowKey,
            (PriorRowState<TextRowAnalysis>, Option<(TextRowAnalysis, R)>),
        > = BTreeMap::new();
        for change in changes {
            match change {
                ExactTextChange::Upsert { id, place, before, after, row } => {
                    let key = (id, place);
                    match consolidated.get_mut(&key) {
                        Some((_, final_after)) => *final_after = Some((after, row)),
                        None => {
                            consolidated.insert(key, (before, Some((after, row))));
                        }
                    }
                }
                ExactTextChange::Delete { id, place, before } => {
                    let key = (id, place);
                    match consolidated.get_mut(&key) {
                        Some((_, final_after)) => *final_after = None,
                        None => {
                            consolidated.insert(key, (before, None));
                        }
                    }
                }
            }
        }
        if consolidated.is_empty() {
            return ExactTextStep::Quiet;
        }

        // Resident rows updated without a before-image must fail closed rather than
        // double-counting corpus documents (`N += 1`).
        for (key, (before, _)) in &consolidated {
            if self.operator.contains_key(key) && matches!(before, PriorRowState::Absent) {
                self.invalidate_with(RefillReason::MissingPriorImage);
                return ExactTextStep::NeedsRefill(RefillReason::MissingPriorImage);
            }
        }

        // In `PublishedEpoch` mode, `TextRead::complete_statistics` records `0` for
        // non-scoring terms, so checking per-row corpus touches BEFORE subtracting `df`
        // ensures deletes/edits affecting non-scoring terms cleanly return
        // `CorpusStatsDrifted` (never spurious `Poisoned`), while pure filter-column
        // updates leaving document text unchanged (`length` and `term_frequencies` equal)
        // still step incrementally.
        let (next_stats, stats_changed) = if self.mode == TextCorpusMode::PublishedEpoch {
            for (before, after) in consolidated.values() {
                match (before, after) {
                    (PriorRowState::Unknown, _) => {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return ExactTextStep::NeedsRefill(RefillReason::MissingPriorImage);
                    }
                    (PriorRowState::Known(old), Some((new_analysis, _)))
                        if old.length == new_analysis.length
                            && old.term_frequencies == new_analysis.term_frequencies => {}
                    _ => {
                        self.invalidate_with(RefillReason::CorpusStatsDrifted);
                        return ExactTextStep::NeedsRefill(RefillReason::CorpusStatsDrifted);
                    }
                }
            }
            (self.statistics.clone(), false)
        } else {
            let mut next_stats = self.statistics.clone();
            for (before, after) in consolidated.values() {
                match before {
                    PriorRowState::Unknown => {
                        self.invalidate_with(RefillReason::MissingPriorImage);
                        return ExactTextStep::NeedsRefill(RefillReason::MissingPriorImage);
                    }
                    PriorRowState::Absent => {}
                    PriorRowState::Known(old) => {
                        let Some(docs) = next_stats.documents.checked_sub(1) else {
                            self.invalidate_with(RefillReason::Poisoned);
                            return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
                        };
                        let Some(len) = next_stats.length.checked_sub(i128::from(old.length)) else {
                            self.invalidate_with(RefillReason::Poisoned);
                            return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
                        };
                        next_stats.documents = docs;
                        next_stats.length = len;
                        for &(term_index, tf) in &old.term_frequencies {
                            if tf > 0 {
                                let Some(slot) = next_stats.frequencies.get_mut(term_index) else {
                                    self.invalidate_with(RefillReason::InvalidSeed);
                                    return ExactTextStep::NeedsRefill(RefillReason::InvalidSeed);
                                };
                                let Some(next_df) = slot.checked_sub(1) else {
                                    self.invalidate_with(RefillReason::Poisoned);
                                    return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
                                };
                                *slot = next_df;
                            }
                        }
                    }
                }
                if let Some((new_analysis, _)) = after {
                    let Some(docs) = next_stats.documents.checked_add(1) else {
                        self.invalidate_with(RefillReason::Poisoned);
                        return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
                    };
                    let Some(len) = next_stats.length.checked_add(i128::from(new_analysis.length)) else {
                        self.invalidate_with(RefillReason::Poisoned);
                        return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
                    };
                    next_stats.documents = docs;
                    next_stats.length = len;
                    for &(term_index, tf) in &new_analysis.term_frequencies {
                        if tf > 0 {
                            let Some(slot) = next_stats.frequencies.get_mut(term_index) else {
                                self.invalidate_with(RefillReason::InvalidSeed);
                                return ExactTextStep::NeedsRefill(RefillReason::InvalidSeed);
                            };
                            let Some(next_df) = slot.checked_add(1) else {
                                self.invalidate_with(RefillReason::Poisoned);
                                return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
                            };
                            *slot = next_df;
                        }
                    }
                }
            }

            if !stats_valid(&next_stats, self.terms.len()) {
                self.invalidate_with(RefillReason::Poisoned);
                return ExactTextStep::NeedsRefill(RefillReason::Poisoned);
            }

            let stats_changed = next_stats != self.statistics;
            if stats_changed && !self.operator.is_complete() {
                self.invalidate_with(RefillReason::CorpusStatsDrifted);
                return ExactTextStep::NeedsRefill(RefillReason::CorpusStatsDrifted);
            }
            (next_stats, stats_changed)
        };

        let scorer = Scorer::for_postings(&next_stats, self.terms.iter().map(|spec| spec.scoring));
        let has_documents = next_stats.documents > 0;
        let mut top_k_changes = Vec::with_capacity(consolidated.len());
        for (key, (_, after)) in consolidated {
            match after {
                Some((analysis, row)) if analysis.matched => {
                    let candidate = analysis.into_candidate(&self.terms);
                    let score = score_candidate(&scorer, &self.terms, has_documents, &candidate);
                    top_k_changes.push(TopKChange::Upsert {
                        key,
                        score,
                        row: StoredTextEntry { candidate, row },
                    });
                }
                _ => {
                    top_k_changes.push(TopKChange::Delete { key });
                }
            }
        }

        let terms = &self.terms;
        let step = if stats_changed {
            self.operator.rescore_complete_then_apply(
                |_, entry| score_candidate(&scorer, terms, has_documents, &entry.candidate),
                top_k_changes,
                |key, score, entry| stored_entry_bytes(&measure_bytes, key, score, entry),
            )
        } else {
            self.operator.apply_batch(
                top_k_changes,
                |key, score, entry| stored_entry_bytes(&measure_bytes, key, score, entry),
            )
        };

        match step {
            TopKStep::NeedsRefill(reason) => {
                self.statistics = TextStatistics::default();
                ExactTextStep::NeedsRefill(reason)
            }
            TopKStep::Quiet => {
                self.statistics = next_stats;
                if stats_changed {
                    ExactTextStep::Changed {
                        deltas: Vec::new(),
                        top: self.snapshot(),
                        truncated: self.truncated(),
                        statistics: self.statistics.clone(),
                    }
                } else {
                    ExactTextStep::Quiet
                }
            }
            TopKStep::Changed { deltas, top, truncated } => {
                self.statistics = next_stats;
                ExactTextStep::Changed {
                    deltas: deltas
                        .into_iter()
                        .map(|d| TopKDelta {
                            key: d.key,
                            score: d.score,
                            row: d.row.row,
                            weight: d.weight,
                        })
                        .collect(),
                    top: top
                        .into_iter()
                        .map(|(key, score, entry)| (key, score, entry.row))
                        .collect(),
                    truncated,
                    statistics: self.statistics.clone(),
                }
            }
        }
    }
}

fn stats_valid(stats: &TextStatistics, term_count: usize) -> bool {
    stats.documents >= 0
        && stats.length >= 0
        && stats.frequencies.len() == term_count
        && stats
            .frequencies
            .iter()
            .all(|&df| (0..=stats.documents).contains(&df))
}

fn score_candidate(
    scorer: &Scorer<()>,
    terms: &[TextTermSpec],
    has_documents: bool,
    candidate: &TextCandidate,
) -> F64 {
    if !has_documents {
        return F64(0.0);
    }
    let mut score = 0.0;
    for &(term_index, tf) in &candidate.frequencies {
        if terms.get(term_index).is_some_and(|spec| spec.scoring) {
            score += scorer.term_score(term_index, tf, candidate.length);
        }
    }
    F64(score)
}

pub(crate) fn score_text_candidate(
    statistics: &TextStatistics,
    terms: &[TextTermSpec],
    candidate: &TextCandidate,
) -> F64 {
    let scorer = Scorer::for_postings(statistics, terms.iter().map(|spec| spec.scoring));
    score_candidate(&scorer, terms, statistics.documents > 0, candidate)
}

pub(crate) fn text_candidate_overhead_bytes(candidate: &TextCandidate) -> Option<u64> {
    let freq_bytes = candidate
        .frequencies
        .len()
        .checked_mul(std::mem::size_of::<(usize, u32)>())?
        .checked_add(24)?;
    u64::try_from(freq_bytes).ok()
}

pub(crate) fn stored_text_entry_extra_size<R>() -> usize {
    std::mem::size_of::<StoredTextEntry<R>>().saturating_sub(std::mem::size_of::<R>())
}

fn stored_entry_bytes<R>(
    measure_bytes: &impl Fn(&RankedRowKey, &F64, &R) -> u64,
    key: &RankedRowKey,
    score: &F64,
    entry: &StoredTextEntry<R>,
) -> u64 {
    let candidate_bytes = text_candidate_overhead_bytes(&entry.candidate).unwrap_or(u64::MAX);
    candidate_bytes.saturating_add(measure_bytes(key, score, &entry.row))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_text::Analyzer;

    use super::*;
    use crate::model::{ValidTime, Value};

    fn version() -> RankedIndexVersion {
        RankedIndexVersion {
            table_generation: 5,
            projection_identity: [11u8; 32],
            router_generation: None,
        }
    }

    fn flat_bytes(_: &RankedRowKey, _: &F64, row: &String) -> u64 {
        row.len() as u64
    }

    fn key(id: &str, place: &str) -> RankedRowKey {
        (id.as_bytes().to_vec(), place.as_bytes().to_vec())
    }

    fn doc_row(id: &str, place: &str, body: &str, tag: &str) -> Row {
        Row {
            id: id.as_bytes().to_vec(),
            place: place.as_bytes().to_vec(),
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: BTreeMap::from([
                ("body".to_owned(), Value::Utf8(body.to_owned())),
                ("tag".to_owned(), Value::Utf8(tag.to_owned())),
            ]),
        }
    }

    fn fresh_bm25(
        query: &Query,
        terms: &[TextTermSpec],
        rows: &[Row],
        filter: impl Fn(&Row) -> bool,
        limit: usize,
    ) -> (Vec<(RankedRowKey, F64, String)>, bool, TextStatistics) {
        let mut stats = TextStatistics {
            documents: 0,
            length: 0,
            frequencies: vec![0; terms.len()],
        };
        let mut analyzed = Vec::new();
        for row in rows {
            let a = analyze_text_row(query, terms, "body", row, &filter);
            stats.documents += 1;
            stats.length += i128::from(a.length);
            for &(idx, tf) in &a.term_frequencies {
                if tf > 0 {
                    stats.frequencies[idx] += 1;
                }
            }
            analyzed.push((row, a));
        }
        let scorer = Scorer::for_postings(&stats, terms.iter().map(|t| t.scoring));
        let mut scored: Vec<_> = analyzed
            .into_iter()
            .filter_map(|(row, a)| {
                if !a.matched {
                    return None;
                }
                let cand = a.into_candidate(terms);
                let score = score_candidate(&scorer, terms, stats.documents > 0, &cand);
                let id = String::from_utf8(row.id.clone()).unwrap();
                Some(((row.id.clone(), row.place.clone()), score, id))
            })
            .collect();
        scored.sort_by(|l, r| r.1.cmp(&l.1).then_with(|| l.0.cmp(&r.0)));
        let truncated = scored.len() > limit;
        scored.truncate(limit);
        (scored, truncated, stats)
    }

    #[test]
    fn negation_distinguishes_empty_text_from_null_and_sparse_documents() {
        let analyzer = crate::model::TextAnalyzer(Analyzer::Simple);
        let read = crate::text::TextRead::new(analyzer, "NOT spam", &crate::filter::ValidSelect::All, 0).unwrap();
        let query = Query::analyzed(analyzer.0, "NOT spam").unwrap();
        let terms = TextTermSpec::from_query(&query).unwrap();
        let mut row = doc_row("a", "p", "", "pub");
        for (body, hit) in [(Some(Value::Utf8(String::new())), true), (Some(Value::Null), false), (None, false)] {
            row.columns.remove("body");
            if let Some(value) = body {
                row.columns.insert("body".into(), value);
            }
            let analysis = analyze_text_row(&query, &terms, "body", &row, |_| true);
            assert_eq!(analysis.length, 0);
            assert_eq!(analysis.matched, hit);
            assert_eq!(read.matches_row(&row, "body"), hit);
        }
    }

    #[test]
    fn pattern_query_is_rejected_by_term_spec_extraction() {
        let wildcard = Query::analyzed(Analyzer::Simple, "rep*").unwrap();
        assert!(TextTermSpec::from_query(&wildcard).is_none());
        let plain = Query::analyzed(Analyzer::Simple, "report audit").unwrap();
        assert_eq!(TextTermSpec::from_query(&plain).unwrap().len(), 2);
    }

    #[test]
    fn complete_exact_text_watch_rescores_identically_on_unrelated_corpus_drift() {
        let query = Query::analyzed(Analyzer::Simple, "report audit").unwrap();
        let terms = TextTermSpec::from_query(&query).unwrap();
        let filter = |row: &Row| matches!(row.columns.get("tag"), Some(Value::Utf8(t)) if t == "pub");

        let r1 = doc_row("d1", "p1", "report report extra words here", "pub");
        let r2 = doc_row("d2", "p1", "audit", "pub");
        let r3 = doc_row("d3", "p1", "report audit", "pub");
        let mut corpus = vec![r1.clone(), r2.clone(), r3.clone()];

        let (_, _, init_stats) = fresh_bm25(&query, &terms, &corpus, filter, 2);
        let seed_items: Vec<_> = corpus
            .iter()
            .filter_map(|row| {
                let a = analyze_text_row(&query, &terms, "body", row, filter);
                a.matched.then(|| (
                    (row.id.clone(), row.place.clone()),
                    a.into_candidate(&terms),
                    String::from_utf8(row.id.clone()).unwrap(),
                ))
            })
            .collect();

        let mut watch = MaintainedExactTextTopK::seed(
            version(),
            TextCorpusMode::Exact,
            terms.clone(),
            init_stats,
            2,
            2,
            1 << 20,
            seed_items,
            true,
            None,
            flat_bytes,
        )
        .unwrap();
        assert!(watch.is_complete());

        // Inserting an UNRELATED long document shifts global N and avgdl, changing every resident BM25 score!
        let unrelated = doc_row(
            "noise",
            "p1",
            "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu",
            "hidden",
        );
        corpus.push(unrelated.clone());
        let after_noise = analyze_text_row(&query, &terms, "body", &unrelated, filter);
        assert!(!after_noise.matched);

        let step = watch.apply_batch(
            [ExactTextChange::Upsert {
                id: unrelated.id.clone(),
                place: unrelated.place.clone(),
                before: PriorRowState::Absent,
                after: after_noise,
                row: "noise".to_owned(),
            }],
            flat_bytes,
        );
        let (expected_top, expected_trunc, expected_stats) = fresh_bm25(&query, &terms, &corpus, filter, 2);
        match step {
            ExactTextStep::Changed { top, truncated, statistics, .. } => {
                assert_eq!(top, expected_top);
                assert_eq!(truncated, expected_trunc);
                assert_eq!(statistics, expected_stats);
            }
            other => panic!("expected exact BM25 rescore Changed, got {other:?}"),
        }
    }

    #[test]
    fn incomplete_text_watch_rebaselines_on_corpus_drift_but_steps_on_zero_drift_filter_edit() {
        let query = Query::analyzed(Analyzer::Simple, "report").unwrap();
        let terms = TextTermSpec::from_query(&query).unwrap();
        let filter = |row: &Row| matches!(row.columns.get("tag"), Some(Value::Utf8(t)) if t == "pub");

        let docs = vec![
            doc_row("a", "p1", "report report report", "pub"),
            doc_row("b", "p1", "report report", "pub"),
            doc_row("c", "p1", "report", "pub"),
            doc_row("d", "p1", "report x y z", "pub"),
        ];
        let (_, _, init_stats) = fresh_bm25(&query, &terms, &docs, filter, 2);
        let seed_items: Vec<_> = docs
            .iter()
            .map(|row| {
                let a = analyze_text_row(&query, &terms, "body", row, filter);
                (
                    (row.id.clone(), row.place.clone()),
                    a.into_candidate(&terms),
                    String::from_utf8(row.id.clone()).unwrap(),
                )
            })
            .collect();

        // limit=2, lookahead=1 -> buffers 3 docs, evicts 4th ("d") -> !complete.
        let mut watch = MaintainedExactTextTopK::seed(
            version(),
            TextCorpusMode::Exact,
            terms.clone(),
            init_stats,
            2,
            1,
            1 << 20,
            seed_items,
            true,
            None,
            flat_bytes,
        )
        .unwrap();
        assert!(!watch.is_complete());

        // Filter-column edit on "b" (tag pub -> draft) with UNCHANGED text has ΔΣ == 0 -> exact incremental promotion!
        let b_before = analyze_text_row(&query, &terms, "body", &docs[1], filter);
        let b_updated = doc_row("b", "p1", "report report", "draft");
        let b_after = analyze_text_row(&query, &terms, "body", &b_updated, filter);
        assert!(!b_after.matched);
        // Deleting "b" from post-filter leaves 2 entries == limit while !complete -> F13-Q12 LookaheadExhausted!
        assert_eq!(
            watch.apply_batch(
                [ExactTextChange::Upsert {
                    id: b"b".to_vec(),
                    place: b"p1".to_vec(),
                    before: PriorRowState::Known(b_before),
                    after: b_after,
                    row: "b".to_owned(),
                }],
                flat_bytes,
            ),
            ExactTextStep::NeedsRefill(RefillReason::LookaheadExhausted),
        );

        // Fresh incomplete watch: inserting an unrelated document shifts N/avgdl -> MUST return CorpusStatsDrifted (C06-1)!
        let (_, _, init_stats2) = fresh_bm25(&query, &terms, &docs, filter, 2);
        let seed_items2: Vec<_> = docs
            .iter()
            .map(|row| {
                let a = analyze_text_row(&query, &terms, "body", row, filter);
                (
                    (row.id.clone(), row.place.clone()),
                    a.into_candidate(&terms),
                    String::from_utf8(row.id.clone()).unwrap(),
                )
            })
            .collect();
        let mut watch2 = MaintainedExactTextTopK::seed(
            version(),
            TextCorpusMode::Exact,
            terms.clone(),
            init_stats2,
            2,
            1,
            1 << 20,
            seed_items2,
            true,
            None,
            flat_bytes,
        )
        .unwrap();
        let unrelated = doc_row("u", "p1", "completely unrelated tokens", "draft");
        let u_after = analyze_text_row(&query, &terms, "body", &unrelated, filter);
        assert_eq!(
            watch2.apply_batch(
                [ExactTextChange::Upsert {
                    id: b"u".to_vec(),
                    place: b"p1".to_vec(),
                    before: PriorRowState::Absent,
                    after: u_after,
                    row: "u".to_owned(),
                }],
                flat_bytes,
            ),
            ExactTextStep::NeedsRefill(RefillReason::CorpusStatsDrifted),
        );
        assert!(watch2.is_poisoned());
        assert_eq!(watch2.retained_bytes(), 0);
    }

    #[test]
    fn published_epoch_text_watch_rebaselines_on_any_corpus_delta_even_when_complete() {
        let query = Query::analyzed(Analyzer::Simple, "report").unwrap();
        let terms = TextTermSpec::from_query(&query).unwrap();
        let filter = |_: &Row| true;
        let doc = doc_row("a", "p1", "report", "pub");
        let a = analyze_text_row(&query, &terms, "body", &doc, filter);
        let stats = TextStatistics { documents: 1, length: 1, frequencies: vec![1] };

        let mut watch = MaintainedExactTextTopK::seed(
            version(),
            TextCorpusMode::PublishedEpoch,
            terms.clone(),
            stats,
            2,
            2,
            1 << 20,
            vec![(key("a", "p1"), a.into_candidate(&terms), "a".to_owned())],
            true,
            None,
            flat_bytes,
        )
        .unwrap();
        assert!(watch.is_complete());

        let new_doc = doc_row("b", "p1", "unrelated", "pub");
        let b_after = analyze_text_row(&query, &terms, "body", &new_doc, filter);
        assert_eq!(
            watch.apply_batch(
                [ExactTextChange::Upsert {
                    id: b"b".to_vec(),
                    place: b"p1".to_vec(),
                    before: PriorRowState::Absent,
                    after: b_after,
                    row: "b".to_owned(),
                }],
                flat_bytes,
            ),
            ExactTextStep::NeedsRefill(RefillReason::CorpusStatsDrifted),
        );
    }

    #[test]
    fn published_epoch_delete_with_non_scoring_term_reports_corpus_drift_and_filter_only_steps() {
        // Negated term "spam" is non-scoring; `TextRead::complete_statistics` records df=0 for it.
        let query = Query::analyzed(Analyzer::Simple, "report -spam").unwrap();
        let terms = TextTermSpec::from_query(&query).unwrap();
        let filter = |row: &Row| matches!(row.columns.get("tag"), Some(Value::Utf8(t)) if t == "pub");

        let d1 = doc_row("a", "p1", "report", "pub");
        let d2 = doc_row("b", "p1", "report spam", "pub");
        let a1 = analyze_text_row(&query, &terms, "body", &d1, filter);
        let a2 = analyze_text_row(&query, &terms, "body", &d2, filter);
        // Simulate `TextRead::complete_statistics`: non-scoring term frequency is 0.
        let stats = TextStatistics {
            documents: 2,
            length: 3,
            frequencies: terms.iter().map(|t| if t.scoring { 2 } else { 0 }).collect(),
        };

        let mut watch = MaintainedExactTextTopK::seed(
            version(),
            TextCorpusMode::PublishedEpoch,
            terms.clone(),
            stats.clone(),
            2,
            2,
            1 << 20,
            vec![(key("a", "p1"), a1.clone().into_candidate(&terms), "a".to_owned())],
            true,
            None,
            flat_bytes,
        )
        .unwrap();

        // Filter-only edit leaving text unchanged steps incrementally even in PublishedEpoch mode.
        let d1_hidden = doc_row("a", "p1", "report", "draft");
        let a1_hidden = analyze_text_row(&query, &terms, "body", &d1_hidden, filter);
        match watch.apply_batch(
            [ExactTextChange::Upsert {
                id: b"a".to_vec(),
                place: b"p1".to_vec(),
                before: PriorRowState::Known(a1.clone()),
                after: a1_hidden,
                row: "a".to_owned(),
            }],
            flat_bytes,
        ) {
            ExactTextStep::Changed { top, .. } => assert!(top.is_empty()),
            other => panic!("expected incremental filter-only step, got {other:?}"),
        }

        // Deleting a document with a non-scoring term must return CorpusStatsDrifted, not Poisoned.
        assert_eq!(
            watch.apply_batch(
                [ExactTextChange::Delete {
                    id: b"b".to_vec(),
                    place: b"p1".to_vec(),
                    before: PriorRowState::Known(a2),
                }],
                flat_bytes,
            ),
            ExactTextStep::NeedsRefill(RefillReason::CorpusStatsDrifted),
        );

        // Updating a resident key with `PriorRowState::Absent` must refuse with MissingPriorImage.
        let mut exact_watch = MaintainedExactTextTopK::seed(
            version(),
            TextCorpusMode::Exact,
            terms.clone(),
            stats,
            2,
            2,
            1 << 20,
            vec![(key("a", "p1"), a1.clone().into_candidate(&terms), "a".to_owned())],
            true,
            None,
            flat_bytes,
        )
        .unwrap();
        assert_eq!(
            exact_watch.apply_batch(
                [ExactTextChange::Upsert {
                    id: b"a".to_vec(),
                    place: b"p1".to_vec(),
                    before: PriorRowState::Absent,
                    after: a1,
                    row: "a".to_owned(),
                }],
                flat_bytes,
            ),
            ExactTextStep::NeedsRefill(RefillReason::MissingPriorImage),
        );
    }
}
