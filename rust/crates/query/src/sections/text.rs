//! A typed text read over the signed document and posting ranges of a pinned cut.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_w35_step;

use rtdb_typed_model::{
    filter::{Filter, ValidSelect},
    query::{ranked::rank_prefix, RankedPosition, Staged},
    summary_witness::SummaryWitness,
};
use rtdb_typed_index::index_projection::CoveredFilter;
use rtdb_schema::model::{F64, Row, TextAnalyzer, Value};
use crate::sections::query::RankedWindow;
use sha2::{Digest, Sha256};
use std::{cmp::Ordering, collections::{BTreeMap, BTreeSet}};

use rtdb_index::{projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId, analyze_document}, section::{SignedEntry, ValidSlice, WideSummary}};
use rtdb_index_witness::footprint::Footprint;
use rtdb_index::section::SectionKey;
use rtdb_storage_encoding::{
    index_key::{KeyRange, KeyRanges, ordered_bytes, ordered_component, prefix_range, split_ordered_component, successor},
    row_key::{row_key, with_row_key},
};
use rtdb_text::{
    query::Query,
    score::{Scorer, stability::{TextCandidate, TextStability, TextStatistics}},
};
use rtdb_value::error::Result;
use rtdb_index::section::IndexRead;

use rtdb_text_epochs::{corrupt_document, corrupt_posting, epochs};

use rtdb_index::{derive::sliced_entry_key, ranked_sections::RankedSectionSource};
use rtdb_index_witness::witness::DerivedFootprint;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod chunk_step;
use chunk_step::Progress;

/// One text candidate with its score at the read cut.
pub struct Hit<'r> {
    pub document: Document<'r>,
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub score: F64,
    candidate: TextCandidate,
}

/// The score of each stored slice, by its row, its version and its valid time.
type StoredScores = BTreeMap<(Vec<u8>, Vec<u8>, VersionId, ValidSlice), (f64, TextCandidate)>;

struct StagedDocument<'r> {
    row: &'r Row,
    length: u32,
    terms: Vec<(usize, u32)>,
    matched: bool,
}

/// One corpus for every place's scoring phase, including admitted staged additions exactly once.
pub struct TextCorpus<'r> {
    statistics: TextStatistics,
    scorer: Scorer<()>,
    added: Vec<StagedDocument<'r>>,
}

/// Every scored candidate in enumeration order, with the corpus that scored them.
pub struct ScoredText<'r> {
    hits: Vec<Hit<'r>>,
    statistics: TextStatistics,
}

impl<'r> ScoredText<'r> {
    /// The candidates in enumeration order, which carries no rank order.
    pub fn candidates(&self) -> &[Hit<'r>] { &self.hits }

    /// The corpus statistics that scored these candidates.
    pub fn statistics(&self) -> &TextStatistics { &self.statistics }

    /// Every candidate in rank order.
    pub fn into_ordered(self) -> Vec<Hit<'r>> {
        let mut hits = self.hits;
        hits.sort_unstable_by(rank_order);
        hits
    }

    /// Bind a cursor to the candidate multiset with its scores and coordinates after erasure, visibility and staged edits.
    /// The rank comparator totally orders those fields, so the multiset fixes the rank order without ordering it.
    /// Each candidate's hash is summed modulo 2^256, then the sum and count are hashed once.
    pub fn ranking_digest(&self, slices: bool) -> [u8; 32] {
        let mut sum = [0u64; 4];
        for hit in &self.hits {
            let element = hit.candidate_digest(slices);
            let mut carry = false;
            for (limb, bytes) in sum.iter_mut().zip(element.as_chunks::<8>().0.iter().rev()) {
                (*limb, carry) = text_step::digest_limb(*limb, u64::from_be_bytes(*bytes), carry);
            }
        }
        let mut digest = Sha256::new_with_prefix(b"rtdb.typed-text.cursor.ranking.v2\0");
        if slices { digest.update(b"valid-slices\0"); }
        digest.update((self.hits.len() as u64).to_be_bytes());
        for limb in sum.iter().rev() { digest.update(limb.to_be_bytes()); }
        digest.finalize().into()
    }

    /// Keep the entire equal prefix for logical slice and hydrated origin comparison.
    #[allow(clippy::indexing_slicing, reason = "`index` counts the hits, and `resumed` never passes it.")]
    pub fn rank(self, after: Option<&RankedPosition>) -> RankedText<'r> {
        let cursor = after.map(|p| rank_prefix(p.score, &p.key.suffix, &p.key.prefix));
        let Self { mut hits, statistics } = self;
        let mut resumed = 0;
        for index in 0..hits.len() {
            if cursor.is_some_and(|key| hits[index].prefix() < key) {
                hits.swap(resumed, index);
                resumed += 1;
            }
        }
        hits[..resumed].sort_unstable_by(rank_order);
        RankedText { hits, ordered: resumed, consumed: resumed, resumed, statistics }
    }
}

/// Candidates whose rank prefix is ordered on demand. Exact BM25 still scores every candidate,
/// but only the positions through the consumed page and its lookahead are ordered.
pub struct RankedText<'r> {
    /// `hits[..ordered]` is in rank order and ranks before every later hit, which stays unordered.
    hits: Vec<Hit<'r>>,
    ordered: usize,
    /// Ordered through the last issued chunk, excluding speculative selection.
    consumed: usize,
    /// Base for geometric selection growth after the cursor.
    resumed: usize,
    statistics: TextStatistics,
}

impl<'r> RankedText<'r> {
    /// The corpus statistics that scored these candidates.
    pub fn statistics(&self) -> &TextStatistics { &self.statistics }

    /// The initial physical head has no ordering evidence. Subsequent
    /// chunks start inside the sorted prefix or at its first excluded pivot.
    pub(crate) fn next_chunk<R: Clone>(&mut self, window: &RankedWindow<'_, R>) -> &[Hit<'r>] {
        self.take_chunk(128, |hit| window.beyond_page(hit.score, &hit.id, &hit.place))
    }

    #[allow(clippy::indexing_slicing, reason = "Verus proves that the chunk and the selection end within the hits, and the chunk is not empty.")]
    fn take_chunk(&mut self, count: usize, beyond: impl Fn(&Hit<'r>) -> bool) -> &[Hit<'r>] {
        let from = self.consumed;
        let chunk_step::Step { end, take, led } = chunk_step::step(
            Progress { len: self.hits.len(), ordered: self.ordered, consumed: from, resumed: self.resumed }, count);
        if from == end { return &[]; }
        if led && beyond(&self.hits[from]) { return &[]; }
        if take > 0 {
            let tail = &mut self.hits[self.ordered..];
            if take < tail.len() {
                // Leave the least outsider in place for the next stop decision.
                tail.select_nth_unstable_by(take, rank_order);
            }
            tail[..take].sort_unstable_by(rank_order);
            self.ordered += take;
        }
        let chunk = &self.hits[from..end];
        if !led && beyond(&chunk[0]) { return &[]; }
        self.consumed = end;
        chunk
    }

    /// Certify the order through the lookahead, including any candidates skipped by a residual row check.
    pub fn footprint<'a>(
        self, partitions: impl Iterator<Item = (&'a SectionKey, TextRanges<'a>)>,
        epochs: Option<epochs::TextEpochs>,
    ) -> DerivedFootprint<SummaryWitness> {
        let mut dictionary = Vec::new();
        let mut every_document = false;
        let mut documents = Vec::new();
        let mut terms = vec![Vec::new(); self.statistics.frequencies.len()];
        let mut places = BTreeMap::<_, BTreeSet<_>>::new();
        for (key, ranges) in partitions {
            places.entry(key.clone()).or_default().extend(ranges.places.iter().cloned());
            dictionary.extend(ranges.dictionary);
            every_document = text_step::extend_coverage(every_document, ranges.include_documents);
            documents.extend(ranges.documents);
            for (term, posting) in terms.iter_mut().zip(ranges.postings) {
                term.extend(posting);
            }
        }
        if let Some(epochs) = epochs {
            let footprint = Footprint::published_text(&documents, &terms, &dictionary, every_document);
            return DerivedFootprint::new(places, footprint).with_text_epochs(epochs);
        }
        let footprint = if text_step::key_only(terms.len(), dictionary.len(), documents.len(), every_document) {
            Footprint::keys(Vec::new())
        } else {
            let hits: Vec<_> = self.hits.into_iter().map(|hit| hit.candidate).collect();
            let stability = TextStability::centered(self.statistics, &hits, self.consumed);
            Footprint::text(documents, terms, &dictionary, every_document, stability)
        };
        DerivedFootprint::new(places, footprint)
    }
}

#[derive(Clone, Copy)]
pub enum Document<'r> {
    /// Point-read this version in its originating partition.
    Stored { version: VersionId, partition: usize, slice: ValidSlice },
    Staged(&'r Row),
}

impl Document<'_> {
    fn slice_order(self) -> (i64, i64, u64, u64) {
        match self {
            Self::Stored { version, slice, .. } => (slice.from, version.system_from, version.version, version.ordinal),
            Self::Staged(row) => text_step::staged_order(row.valid.from),
        }
    }
}

struct Term {
    name: String,
    prefix: Vec<u8>,
    scoring: bool,
}

impl Term {
    fn new(name: String, scoring: bool) -> Self {
        let mut prefix = vec![TEXT_TERM];
        ordered_bytes(name.as_bytes(), &mut prefix);
        Self { name, prefix, scoring }
    }
}

pub(crate) fn document<'a>(row: &'a Row, column: &str) -> Option<&'a str> {
    match row.columns.get(column) {
        Some(Value::Utf8(text)) => Some(text.as_str()),
        _ => None,
    }
}

/// A missing document contributes zero tokens to the corpus, but never a hit.
/// An actual empty string can match a query with only negated operands.
pub(crate) fn matches_document(query: &Query, text: Option<&str>) -> bool {
    text.is_some_and(|text| query.matches_text(text))
}

/// A query's terms, valid selector and expiry instant are shared across its pinned partitions.
pub struct TextRead<'a> {
    terms: Vec<Term>,
    query: Query,
    dictionary: Vec<Vec<u8>>,
    include_documents: bool,
    valid: ValidSelect,
    window: ValidSlice,
    now: i64,
    covered: CoveredFilter<'a>,
}

/// The places selected on one partition of the pinned cut.
pub struct TextRanges<'p> {
    places: &'p BTreeSet<Vec<u8>>,
    documents: Vec<KeyRange>,
    postings: Vec<Vec<KeyRange>>,
    dictionary: Vec<KeyRange>,
    include_documents: bool,
}

impl<'a> TextRead<'a> {
    pub fn new(analyzer: TextAnalyzer, text: &str, valid: &ValidSelect, now: i64) -> Result<Self> {
        let query = Query::analyzed(analyzer.0, text)?;
        let terms = query.literal_terms().map(|(name, scoring)| Term::new(name.to_owned(), scoring)).collect();
        let include_documents = query.matches_without_terms();
        let mut dictionary = Vec::<Vec<u8>>::new();
        let prefixes: BTreeSet<_> = query.pattern_prefixes().collect();
        for token in prefixes {
            let mut prefix = vec![TEXT_TERM];
            ordered_bytes(token.as_bytes(), &mut prefix);
            prefix.truncate(text_step::prefix_length(prefix.len()));
            if dictionary.last().is_none_or(|parent| !prefix.starts_with(parent)) {
                dictionary.push(prefix);
            }
        }
        Ok(Self {
            terms, query, dictionary, include_documents, valid: *valid, window: valid.section_window(), now,
            covered: CoveredFilter::new(&[], None),
        })
    }

    /// Expand against admitted terms at the pinned cut and admitted staged documents.
    /// The caller charges each inspected dictionary term and the expanded posting ranges against the read budget.
    pub fn expand<'s, 'r, S: RankedSectionSource + 's>(
        &mut self, sources: impl IntoIterator<Item = &'s S>, staged: &Staged, additions: impl Iterator<Item = &'r Row>,
        column: &str, mut charge: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        if self.dictionary.is_empty() { return Ok(()); }

        let mut terms: BTreeMap<_, _> = self.query.literal_terms().map(|(name, scoring)| (name.to_owned(), scoring)).collect();
        let mut places = 0u64;
        let mut place_bytes = 0u64;
        for source in sources {
            let place = ordered_component(source.place());
            places += 1;
            place_bytes += place.len() as u64;
            self.expand_source(source, &place, staged, &mut terms, &mut charge)?;
        }
        self.expand_rows(additions, column, &mut terms, &mut charge)?;
        let terms: Vec<_> = terms.into_iter().map(|(term, scoring)| Term::new(term, scoring)).collect();
        for term in &terms {
            let per_place = text_step::range_bytes(term.prefix.len() as u64, std::mem::size_of::<KeyRange>() as u64);
            charge(places.saturating_mul(per_place).saturating_add(text_step::place_endpoints(place_bytes)))?;
        }
        self.terms = terms;
        Ok(())
    }

    fn is_masked(staged: &Staged, place: &[u8], rest: &[u8]) -> Result<bool> {
        if staged.is_empty() { return Ok(false); }
        let (id, _) = split_ordered_component(rest).ok_or_else(corrupt_posting)?;
        Ok(with_row_key(place, &id, |key| staged.edits(key)))
    }

    fn expand_source(
        &self, source: &impl RankedSectionSource, place: &[u8], staged: &Staged,
        terms: &mut BTreeMap<String, bool>, charge: &mut impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let posting_prefix = [place, &[TEXT_TERM]].concat();
        let read = source.sections();
        for dictionary in &self.dictionary {
            let mut range = prefix_range([place, dictionary].concat());
            while let Some(entry) = read.scan_valid(&range, self.window, self.now).next() {
                let rest = entry.key.strip_prefix(posting_prefix.as_slice()).ok_or_else(corrupt_posting)?;
                let (token, rest) = split_ordered_component(rest).ok_or_else(corrupt_posting)?;
                let token = String::from_utf8(token).map_err(|_| corrupt_posting())?;
                charge(text_step::term_bytes(std::mem::size_of::<Term>(), token.len()))?;
                // A masked document cannot introduce a term. Skip its entire
                // timeline, but leave later documents of this term in range.
                let masked = Self::is_masked(staged, source.place(), rest)?;
                range.0 = if masked {
                    successor(sliced_entry_key(&entry.key).ok_or_else(corrupt_posting)?)
                } else {
                    self.add_expansion(terms, &token);
                    successor(rtdb_storage_encoding::index_key::consumed(&entry.key, rest).ok_or_else(corrupt_posting)?)
                };
                if range.0 >= range.1 { break; }
            }
        }
        Ok(())
    }

    fn expand_rows<'r>(
        &self, additions: impl Iterator<Item = &'r Row>, column: &str,
        terms: &mut BTreeMap<String, bool>, charge: &mut impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        for row in additions.filter(|row| self.valid.admits(&row.valid)) {
            if let Some(Value::Utf8(text)) = row.columns.get(column) {
                let mut admitted = Ok(());
                self.query.analyzer().visit_tokens(text, |token| {
                    if admitted.is_ok() {
                        admitted = charge(text_step::term_bytes(std::mem::size_of::<Term>(), token.len()));
                        if admitted.is_ok() {
                            self.add_expansion(terms, token);
                        }
                    }
                });
                admitted?;
            }
        }
        Ok(())
    }

    fn add_expansion(&self, terms: &mut BTreeMap<String, bool>, token: &str) {
        if let Some(scoring) = self.query.pattern_match(token) {
            if let Some(existing) = terms.get_mut(token) {
                *existing = text_step::scoring_union(*existing, scoring);
            } else {
                terms.insert(token.to_owned(), scoring);
            }
        }
    }

    pub fn matches_row(&self, row: &Row, column: &str) -> bool {
        matches_document(&self.query, document(row, column))
    }

    /// True iff the text query includes any wildcard or fuzzy pattern term.
    pub fn has_patterns(&self) -> bool {
        self.query.has_patterns()
    }

    pub fn with_filter(mut self, fields: &'a [String], filter: Option<&'a Filter>) -> Self {
        self.covered = CoveredFilter::new(fields, filter);
        self
    }

    pub fn ranges<'p>(&self, places: &'p BTreeSet<Vec<u8>>) -> TextRanges<'p> {
        let prefixes: Vec<_> = places.iter().map(|place| ordered_component(place)).collect();
        let documents = if self.query.is_empty() { Vec::new() } else { ranges(&prefixes, &[TEXT_DOCUMENT]) };
        let postings = self.terms.iter().map(|term| ranges(&prefixes, &term.prefix)).collect();
        let dictionary = self.dictionary.iter().flat_map(|prefix| ranges(&prefixes, prefix)).collect();
        TextRanges { places, documents, postings, dictionary, include_documents: self.include_documents }
    }

    /// Gather the keys whose versions must be admitted before the corpus fold.
    pub(crate) fn collect_document_rows(
        &self, source: &impl RankedSectionSource, keys: &mut BTreeSet<Vec<u8>>, mut charge: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let mut prefix = ordered_component(source.place());
        prefix.push(TEXT_DOCUMENT);
        let range = prefix_range(prefix);
        for entry in source.sections().scan_valid(&range, self.window, self.now) {
            // Fund the key, point-range endpoints and set storage before retaining the lookup.
            charge(text_w35_step::lookup_charge(entry.key.len()))?;
            let (place, id) = document_key(entry)?;
            keys.insert(row_key(&place, &id));
        }
        Ok(())
    }

    fn summary(&self, source: &impl RankedSectionSource, staged: &Staged, suffix: &[u8]) -> WideSummary {
        let prefix = [ordered_component(source.place()).as_slice(), suffix].concat();
        let read = source.sections();
        // The ranked postings enumerate valid slices. The corpus counts the
        // same slices, including those that share a source version.
        let all = read.summary_slices(&prefix_range(prefix.clone()), self.window, self.now, 0);
        let removed = staged.keys().filter(|(place, _)| *place == source.place()).fold(WideSummary::default(), |sum, (_, id)| {
            let mut key = prefix.clone();
            ordered_bytes(id, &mut key);
            sum.add(&read.summary_slices(&prefix_range(key), self.window, self.now, 0))
        });
        all.add(&removed.negate())
    }

    pub fn scoring_terms(&self) -> impl Iterator<Item = &[u8]> {
        self.terms.iter().filter(|term| term.scoring).map(|term| term.name.as_bytes())
    }

    /// Mixed frequency modes need the labels of only the rows in those posting ranges.
    pub fn mixed_statistics_rows(
        &self, source: &impl RankedSectionSource, published: &epochs::PublishedStatistics,
    ) -> Result<BTreeSet<Vec<u8>>> {
        let mut keys = BTreeSet::new();
        let place = ordered_component(source.place());
        let index = source.sections();
        for (term, mode) in self.terms.iter().filter(|term| term.scoring).zip(&published.rare) {
            if !matches!(mode, epochs::RareTerm::Except(_)) { continue; }
            let range = prefix_range([place.as_slice(), term.prefix.as_slice()].concat());
            for entry in index.scan_valid(&range, self.window, self.now) {
                let Posting { place, id, .. } = posting(entry)?;
                keys.insert(row_key(&place, &id));
            }
        }
        Ok(keys)
    }

    pub fn complete_statistics(
        &self, source: &impl RankedSectionSource, published: epochs::PublishedStatistics,
        labels: &BTreeMap<VersionId, epochs::TextLabel>,
    ) -> Result<TextStatistics> {
        let epochs::PublishedStatistics { statistics, rare, .. } = published;
        let mut scored = statistics.frequencies.into_iter().zip(rare);
        let mut frequencies = Vec::with_capacity(self.terms.len());
        let place = ordered_component(source.place());
        let index = source.sections();
        for term in &self.terms {
            if !term.scoring {
                frequencies.push(0);
                continue;
            }
            let (df, mode) = scored.next().ok_or_else(corrupt_posting)?;
            frequencies.push(self.complete_frequency(index, &place, term, df, &mode, labels)?);
        }
        Ok(TextStatistics { frequencies, ..statistics })
    }

    /// The documents that hold `term`: the `published` ones, and those that the page summaries leave to its postings.
    fn complete_frequency(
        &self, index: &IndexRead<'_>, place: &[u8], term: &Term, published: i128, mode: &epochs::RareTerm,
        labels: &BTreeMap<VersionId, epochs::TextLabel>,
    ) -> Result<i128> {
        let mut df = published;
        if !mode.needs_postings() { return Ok(df); }
        let range = prefix_range([place, term.prefix.as_slice()].concat());
        match mode {
            epochs::RareTerm::Exact => df += index.summary_valid(&range, self.window, self.now).rows,
            epochs::RareTerm::Except(_) => {
                for entry in index.scan_valid(&range, self.window, self.now) {
                    let label = labels.get(&entry.version).copied().ok_or_else(corrupt_posting)?;
                    if mode.admits(label) { df += 1; }
                }
            }
            // The page summaries alone count such a term.
            epochs::RareTerm::Published => {}
        }
        Ok(df)
    }

    /// The exact signed corpus for one admitted place, after retractions and before the row filter.
    pub fn statistics(&self, source: &impl RankedSectionSource, staged: &Staged) -> TextStatistics {
        let documents = self.summary(source, staged, &[TEXT_DOCUMENT]);
        let frequencies = self.terms.iter().map(|term| self.summary(source, staged, &term.prefix).rows).collect();
        TextStatistics { documents: documents.rows, length: documents.length, frequencies }
    }

    /// Combine disjoint selected places, then add all admitted staged additions, including at staged-only places.
    pub fn combine_statistics<'r>(
        &self, parts: impl IntoIterator<Item = TextStatistics>, additions: impl Iterator<Item = &'r Row>, column: &str,
    ) -> TextCorpus<'r> {
        let mut statistics = TextStatistics { documents: 0, length: 0, frequencies: vec![0; self.terms.len()] };
        for part in parts { statistics.accumulate(part); }
        let added = additions.filter(|row| self.valid.admits(&row.valid)).map(|row| {
            let document = document(row, column).unwrap_or("");
            let (length, document_terms) = analyze_document(self.query.analyzer(), document);
            statistics.documents += 1;
            statistics.length += i128::from(length);
            let terms = self.terms.iter().zip(&mut statistics.frequencies).enumerate().filter_map(|(index, (term, documents))| {
                let frequency = *document_terms.get(&term.name)?;
                *documents += 1;
                Some((index, frequency))
            }).collect();
            StagedDocument { row, length, terms, matched: self.matches_row(row, column) }
        }).collect();
        let scorer = Scorer::for_postings(&statistics, self.terms.iter().map(|term| term.scoring));
        TextCorpus { statistics, scorer, added }
    }

    /// Every admitted stored document of the place, where the query can match one without a term of it.
    fn score_documents(&self, read: &IndexRead<'_>, prefix: &[u8], staged: &Staged, scores: &mut StoredScores) -> Result<()> {
        if !self.include_documents { return Ok(()); }
        let range = prefix_range([prefix, &[TEXT_DOCUMENT]].concat());
        for entry in read.scan_valid_slices(&range, self.window, self.now) {
            let (place, id) = document_key(entry)?;
            if with_row_key(&place, &id, |key| staged.edits(key)) { continue; }
            if !self.covered.matches(&id, &entry.payload).ok_or_else(corrupt_document)? { continue; }
            let length = text_w35_step::document_length(entry.summary.length).ok_or_else(corrupt_document)?;
            let (_, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt_document)?;
            scores.insert((id, place, entry.version, slice), (0.0, TextCandidate { length, frequencies: Vec::new() }));
        }
        Ok(())
    }

    /// Adds what the term at `index` scores in each admitted stored posting of the place.
    fn score_postings(
        &self, read: &IndexRead<'_>, prefix: &[u8], staged: &Staged, corpus: &TextCorpus<'_>, (index, term): (usize, &Term),
        scores: &mut StoredScores,
    ) -> Result<()> {
        let scored = text_step::score_term(corpus.statistics.documents, term.scoring);
        let range = prefix_range([prefix, term.prefix.as_slice()].concat());
        for entry in read.scan_valid_slices(&range, self.window, self.now) {
            let Posting { place, id, frequency, length, fields } = posting(entry)?;
            if !staged.is_empty() && with_row_key(&place, &id, |key| staged.edits(key)) { continue; }
            if !self.covered.matches(&id, fields).ok_or_else(corrupt_posting)? { continue; }
            let (_, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt_posting)?;
            let (score, candidate) = scores.entry((id, place, entry.version, slice))
                .or_insert_with(|| (0.0, TextCandidate { length, frequencies: Vec::new() }));
            if scored {
                *score += corpus.scorer.term_score(index, frequency, length);
                candidate.frequencies.push((index, frequency));
            }
        }
        Ok(())
    }

    /// Score stored postings from the same pinned place against the combined corpus.
    pub fn score<'r>(
        &self, source: &impl RankedSectionSource, corpus: &TextCorpus<'r>, staged: &Staged, partition: usize,
    ) -> Result<Vec<Hit<'r>>> {
        let prefix = ordered_component(source.place());
        let read = source.sections();
        let mut scores = StoredScores::new();
        self.score_documents(read, &prefix, staged, &mut scores)?;
        for term in self.terms.iter().enumerate() {
            self.score_postings(read, &prefix, staged, corpus, term, &mut scores)?;
        }
        Ok(scores.into_iter().map(|((id, place, version, slice), (score, candidate))| {
            Hit { document: Document::Stored { version, partition, slice }, id, place, score: F64(score), candidate }
        }).collect())
    }

    /// Add scored staged documents once. Paging orders only the rank prefix it reaches.
    pub fn finish<'r>(&self, corpus: TextCorpus<'r>, mut hits: Vec<Hit<'r>>) -> ScoredText<'r> {
        let documents = corpus.statistics.documents;
        hits.extend(corpus.added.into_iter().filter_map(|StagedDocument { row, length, mut terms, matched }| {
            if !matched || !self.covered.matches_row(row) { return None; }
            let mut score = 0.0;
            terms.retain(|&(index, frequency)| {
                if !text_step::score_term(documents, self.terms.get(index).is_some_and(|term| term.scoring)) { return false; }
                score += corpus.scorer.term_score(index, frequency, length);
                true
            });
            Some(Hit {
                document: Document::Staged(row), id: row.key.suffix.clone(), place: row.key.prefix.clone(), score: F64(score),
                candidate: TextCandidate { length, frequencies: terms },
            })
        }));
        ScoredText { hits, statistics: corpus.statistics }
    }
}

impl Hit<'_> {
    fn candidate_digest(&self, slices: bool) -> [u8; 32] {
        // `candidate` holds what `score` was computed of.
        let Hit { document, id, place, score, candidate: _ } = self;
        let mut element = Sha256::new_with_prefix(b"rtdb.typed-text.cursor.candidate\0");
        for key in [id, place] {
            element.update((key.len() as u64).to_be_bytes());
            element.update(key);
        }
        match document {
            // The id and the place name the row, and the partition is where it lies.
            Document::Stored { version: VersionId { iid: _, system_from, version, ordinal }, partition: _, slice } => {
                element.update([0]);
                element.update(system_from.to_be_bytes());
                element.update(version.to_be_bytes());
                element.update(ordinal.to_be_bytes());
                let ValidSlice { from, to } = slice;
                if slices {
                    element.update(from.to_be_bytes());
                    element.update(to.to_be_bytes());
                }
            }
            // The query's own digest holds the staged row.
            Document::Staged(row) => {
                element.update([1]);
                element.update(row.valid.from.to_be_bytes());
            }
        }
        element.update(score.0.to_bits().to_be_bytes());
        element.finalize().into()
    }

    fn prefix(&self) -> (std::cmp::Reverse<F64>, &[u8], &[u8]) {
        rank_prefix(self.score, &self.id, &self.place)
    }
}

/// Descending score, then ascending ID, place, valid start, originating version and ordinal.
/// Stored candidates are distinct by ID, place, version and slice, and staged edits remove stored candidates at
/// their keys, so this is a total order over one read's candidates.
fn rank_order(left: &Hit<'_>, right: &Hit<'_>) -> Ordering {
    left.prefix().cmp(&right.prefix())
        .then_with(|| left.document.slice_order().cmp(&right.document.slice_order()))
}

#[cfg(test)]
impl TextRead<'_> {
    pub(crate) fn rank<'r>(
        &self, partitions: &[(&TextRanges<'_>, IndexRead<'_>)], staged: &Staged,
        additions: impl Iterator<Item = &'r Row>, column: &str,
    ) -> Result<ScoredText<'r>> {
        use rtdb_index::ranked_sections::RankedSectionsAtPlace;

        let sources: Vec<_> = partitions.iter().enumerate().flat_map(|(partition, (ranges, sections))| {
            ranges.places.iter().map(move |place| (partition, RankedSectionsAtPlace { place, sections: *sections }))
        }).collect();
        let corpus = self.combine_statistics(sources.iter().map(|(_, source)| self.statistics(source, staged)), additions, column);
        let mut hits = Vec::new();
        for (partition, source) in sources { hits.extend(self.score(&source, &corpus, staged, partition)?); }
        Ok(self.finish(corpus, hits))
    }
}

impl TextRanges<'_> {
    /// Every key the read can visit: the list of rows, the postings of its words and the words that a pattern can match.
    /// A query without words visits none.
    pub fn sought(&self) -> KeyRanges {
        if self.documents.is_empty() { return KeyRanges::default(); }
        KeyRanges::of(self.documents.iter().chain(self.postings.iter().flatten()).chain(&self.dictionary))
    }
}

fn ranges(prefixes: &[Vec<u8>], suffix: &[u8]) -> Vec<KeyRange> {
    let mut ranges: Vec<_> = prefixes.iter().map(|prefix| prefix_range([prefix.as_slice(), suffix].concat())).collect();
    ranges.sort_unstable();
    ranges
}

fn document_key(entry: &SignedEntry) -> Result<(Vec<u8>, Vec<u8>)> {
    let decode = || {
        let (place, rest) = split_ordered_component(sliced_entry_key(&entry.key)?)?;
        let (id, rest) = split_ordered_component(rest.strip_prefix(&[TEXT_DOCUMENT])?)?;
        rest.is_empty().then_some((place, id))
    };
    decode().ok_or_else(corrupt_document)
}

struct Posting<'a> {
    place: Vec<u8>,
    id: Vec<u8>,
    frequency: u32,
    length: u32,
    fields: &'a [u8],
}

fn posting(entry: &SignedEntry) -> Result<Posting<'_>> {
    fn decode(entry: &SignedEntry) -> Option<Posting<'_>> {
        let (key, _) = ValidSlice::split(&entry.key)?;
        let (place, rest) = split_ordered_component(key)?;
        let (_, rest) = split_ordered_component(rest.strip_prefix(&[TEXT_TERM])?)?;
        let (id, rest) = split_ordered_component(rest)?;
        let (fields, suffix) = entry.payload.split_at_checked(text_step::posting_fields(entry.payload.len())?)?;
        let stored::PostingSuffix { frequency, length, .. } = rtdb_value::codec::read_image(suffix).ok()?;
        (rest.len() == VersionId::ENCODED).then_some(Posting {
            place, id, frequency, length, fields,
        })
    }
    decode(entry).ok_or_else(corrupt_posting)
}

#[cfg(test)]
mod tests {
    use rtdb_typed_model::query::ranked::rank_prefix;
    use rtdb_typed_index::index_projection::Image;
    use rtdb_schema::model::ValidTime;
    use rtdb_index::section::Sign;
    use rtdb_index::{
        derive::{IndexTarget, signed}, projection::{Kind, Projection}, section::{EraseMask, Section},
    };
    use rtdb_storage_encoding::id::TableRef;

    use super::*;

    #[test]
    fn negation_matches_empty_text_but_never_null_or_absent_text() {
        let read = TextRead::new(TextAnalyzer::default(), "NOT spam", &ValidSelect::All, 0).unwrap();
        let mut row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: vec![1], suffix: vec![1] }, units: BTreeSet::new(), valid: ValidTime::ALWAYS,
            expires: None, columns: BTreeMap::new(),
        };
        assert!(!read.matches_row(&row, "body"));
        row.columns.insert("body".into(), Value::Null);
        assert!(!read.matches_row(&row, "body"));
        row.columns.insert("body".into(), Value::Utf8(String::new()));
        assert!(read.matches_row(&row, "body"));
    }

    #[test]
    fn posting_suffix_reads_the_projection_counts_then_the_signed_expiry() {
        use rtdb_value::codec::{image, read_image};

        let mut bytes = 0x0102_0304u32.to_be_bytes().to_vec();
        bytes.extend_from_slice(&0x8090_a0b0u32.to_be_bytes());
        bytes.extend_from_slice(&(-7i64).to_be_bytes());
        assert_eq!(text_step::posting_fields(bytes.len()), Some(0));
        let suffix = read_image::<stored::PostingSuffix>(&bytes).unwrap();
        assert_eq!((suffix.frequency, suffix.length, suffix.expiry), (0x0102_0304, 0x8090_a0b0, -7));
        assert_eq!(image(&suffix), bytes);
        bytes.pop();
        assert!(read_image::<stored::PostingSuffix>(&bytes).is_err());
    }

    #[test]
    fn scoped_bm25_uses_only_admitted_documents_lengths_and_postings() {
        let analyzer = TextAnalyzer::default();
        let target = IndexTarget::new(TableRef::new("public", "docs"), 0, Projection {
            kind: Kind::Text { column: "body".into(), analyzer: analyzer.0 },
            filters: Vec::new(), partitions: Vec::new(), sums: Vec::new(), typed_recipe: None,
        }, &[]);
        let document = |id, body: &str| Image {
            version: VersionId { iid: [id; 16], system_from: 1, version: 1, ordinal: u64::from(id) },
            row: Row {
                key: rtdb_schema::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![id] }, units: Default::default(), valid: ValidTime::ALWAYS,
                expires: None, columns: [("body".into(), Value::Utf8(body.into()))].into(),
            },
        };
        let hit = document(1, "one report");
        let non_hit = document(2, "extra");
        let retracted = document(3, "report report");
        let hidden = document(4, "report report report classified filler");
        let mut baseline = Vec::new();
        for doc in [&hit, &non_hit, &retracted] {
            signed(&target, (1, 1), doc, Sign::Plus, &[(0, i64::MAX)], true, &mut baseline);
        }
        signed(&target, (2, 2), &retracted, Sign::Minus, &[(0, i64::MAX)], true, &mut baseline);
        let mut insertion = Vec::new();
        signed(&target, (2, 2), &hidden, Sign::Plus, &[(0, i64::MAX)], true, &mut insertion);

        let sections = [Section::new(baseline), Section::new(insertion)];
        let mask = EraseMask::default();
        let places = BTreeSet::from([b"one".to_vec()]);
        let text = TextRead::new(analyzer, "report", &ValidSelect::At(2), 2).unwrap();
        let ranges = text.ranges(&places);
        let staged = Staged::default();
        let allowed = BTreeSet::from([hit.version, non_hit.version, retracted.version]);
        let rank = |sections, admitted| text.rank(
            &[(&ranges, IndexRead::new(sections, 2, &mask).with_admitted_versions(admitted))],
            &staged, std::iter::empty(), "body",
        ).unwrap();
        let before = rank(&sections[..1], Some(&allowed));
        let after = rank(&sections, Some(&allowed));
        let all = rank(&sections, None);

        let expected = TextStatistics { documents: 2, length: 3, frequencies: vec![1] };
        assert_eq!(before.statistics, expected);
        assert_eq!(after.statistics, expected);
        assert_eq!(after.hits.len(), 1);
        let only_hit = BTreeSet::from([hit.version]);
        let narrowed = rank(&sections, Some(&only_hit));
        assert_eq!(narrowed.statistics, TextStatistics { documents: 1, length: 2, frequencies: vec![1] });
        assert_eq!(narrowed.hits.len(), 1);
        assert_eq!(narrowed.hits[0].id, after.hits[0].id);
        assert_ne!(narrowed.hits[0].score, after.hits[0].score);
        assert_ne!(narrowed.ranking_digest(false), after.ranking_digest(false));
        assert_eq!(before.hits[0].score.0.to_be_bytes(), after.hits[0].score.0.to_be_bytes());
        assert_eq!(all.statistics, TextStatistics { documents: 3, length: 8, frequencies: vec![2] });
        let hit_in_all = all.hits.iter().find(|candidate| candidate.id == hit.row.key.suffix).unwrap();
        assert_ne!(hit_in_all.score.0.to_be_bytes(), after.hits[0].score.0.to_be_bytes());

        let mut successor = document(1, "classified report");
        successor.version.system_from = 2;
        successor.version.version = 2;
        let mut old = Vec::new();
        signed(&target, (1, 1), &hit, Sign::Plus, &[(0, i64::MAX)], true, &mut old);
        let mut update = Vec::new();
        signed(&target, (2, 2), &hit, Sign::Minus, &[(0, i64::MAX)], true, &mut update);
        signed(&target, (2, 2), &successor, Sign::Plus, &[(0, i64::MAX)], true, &mut update);
        let history = [Section::new(old), Section::new(update)];
        assert_eq!(rank(&history[..1], Some(&allowed)).hits.len(), 1);
        let past = text.rank(
            &[(&ranges, IndexRead::new(&history, 1, &mask).with_admitted_versions(Some(&allowed)))],
            &staged, std::iter::empty(), "body",
        ).unwrap();
        assert_eq!(past.hits.len(), 1);
        assert_eq!(past.hits[0].id, hit.row.key.suffix);
        let reversed = [history[1].clone(), history[0].clone()];
        let empty = rank(&history, Some(&allowed));
        let reordered = rank(&reversed, Some(&allowed));
        assert_eq!(reordered.statistics, empty.statistics);
        assert!(reordered.hits.is_empty());
        let none = BTreeSet::new();
        let hidden_run = rank(&history[..1], Some(&none));
        assert_eq!(hidden_run.statistics, empty.statistics);
        assert!(hidden_run.hits.is_empty());
        assert!(empty.hits.is_empty());
        assert_eq!(empty.statistics.documents, 0);
        assert!(empty.rank(None).take_chunk(1, |_| false).is_empty());

        let replacement = Staged::new(vec![hit.row.clone()], vec![]).unwrap();
        let replaced = text.rank(
            &[(&ranges, IndexRead::new(&sections, 2, &mask).with_admitted_versions(Some(&allowed)))],
            &replacement, replacement.additions(2), "body",
        ).unwrap();
        assert_eq!(replaced.statistics, after.statistics);
        assert_eq!(replaced.hits.len(), 1);
        assert_eq!(ranked_key(&replaced.hits[0]), ranked_key(&after.hits[0]));
        assert!(matches!(replaced.hits[0].document, Document::Staged(_)));
        assert_ne!(replaced.ranking_digest(false), after.ranking_digest(false));

        let masked = Staged::new(vec![], vec![(hit.row.key.prefix.clone(), hit.row.key.suffix.clone())]).unwrap();
        let masked_past = text.rank(
            &[(&ranges, IndexRead::new(&history, 1, &mask).with_admitted_versions(Some(&allowed)))],
            &masked, masked.additions(2), "body",
        ).unwrap();
        assert!(masked_past.hits.is_empty());
        assert_eq!(masked_past.statistics.documents, 0);
        for (admission, expected) in [(Some(&allowed), vec!["zebra"]), (None, vec!["report", "zebra"])] {
            let source = rtdb_index::ranked_sections::RankedSectionsAtPlace {
                place: b"one", sections: IndexRead::new(&sections, 2, &mask).with_admitted_versions(admission),
            };
            let mut pattern = TextRead::new(analyzer, "rep* OR zebra", &ValidSelect::At(2), 2).unwrap();
            pattern.expand([&source], &masked, masked.additions(2), "body", |_| Ok(())).unwrap();
            let terms = pattern.scoring_terms().map(|term| std::str::from_utf8(term).unwrap()).collect::<Vec<_>>();
            assert_eq!(terms, expected);
            let ranges = pattern.ranges(&places);
            assert!(!ranges.dictionary.is_empty());
            assert_eq!(ranges.postings.len(), pattern.statistics(&source, &masked).frequencies.len());
            for (name, axis) in expected.iter().zip(&ranges.postings) {
                let key = [ordered_component(b"one"), Term::new((*name).into(), true).prefix].concat();
                assert_eq!(axis, &vec![prefix_range(key)]);
            }
        }

        let damaged = |word: &str| {
            let range = prefix_range([ordered_component(b"one"), Term::new(word.into(), true).prefix].concat());
            let mut entries = Vec::new();
            signed(&target, (1, 1), &hit, Sign::Plus, &[(0, i64::MAX)], true, &mut entries);
            let entry = entries.iter_mut().find(|entry| range.0 <= entry.key && entry.key < range.1).unwrap();
            entry.payload = i64::MAX.to_be_bytes().to_vec();
            [Section::new(entries)]
        };
        let over = |sections: &[Section]| text.rank(
            &[(&ranges, IndexRead::new(sections, 2, &mask))], &replacement, replacement.additions(2), "body",
        );
        assert_eq!(over(&damaged("report")).err().unwrap().code, corrupt_posting().code);
        assert_eq!(over(&damaged("one")).unwrap().hits.len(), 1, "the search reads no posting of a word it was not asked for");
    }

    #[test]
    fn a_search_over_the_ranges_it_sought_ranks_as_over_the_whole_index() {
        // The first and the last word of the alphabet are among them, and so is a word that no row holds.
        const WORDS: [&str; 7] = ["aaaa", "bench", "bent", "motor", "river", "zinc", "zzzz"];
        const QUERIES: [&str; 6] = ["aaaa", "zzzz", "aaaa OR zzzz", "ben* OR zinc", "motor river", "absent OR bench"];
        const PLACES: [&[u8]; 4] = [b"", b"a", b"m", b"zz"];
        let analyzer = TextAnalyzer::default();
        let target = IndexTarget::new(TableRef::new("public", "docs"), 0, Projection {
            kind: Kind::Text { column: "body".into(), analyzer: analyzer.0 },
            filters: Vec::new(), partitions: Vec::new(), sums: Vec::new(), typed_recipe: None,
        }, &[]);
        let (mask, staged) = (EraseMask::default(), Staged::default());
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut draw = |below: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % below as u64) as usize
        };
        for _ in 0..40 {
            let mut runs = [Vec::new(), Vec::new()];
            for id in 0..30_u8 {
                let body = (0..1 + draw(6)).map(|_| WORDS[draw(WORDS.len())]).collect::<Vec<_>>().join(" ");
                let image = Image {
                    version: VersionId { iid: [id; 16], system_from: 1, version: 1, ordinal: u64::from(id) },
                    row: Row {
                        key: rtdb_schema::model::PrimaryKey { prefix: PLACES[draw(PLACES.len())].to_vec(), suffix: vec![id] }, units: Default::default(),
                        valid: ValidTime::ALWAYS, expires: None, columns: [("body".into(), Value::Utf8(body))].into(),
                    },
                };
                signed(&target, (1, 1), &image, Sign::Plus, &[(0, i64::MAX)], true, &mut runs[0]);
                if draw(5) == 0 { signed(&target, (2, 2), &image, Sign::Minus, &[(0, i64::MAX)], true, &mut runs[1]); }
            }
            let whole = runs.map(Section::new);
            let places: BTreeSet<_> = (0..1 + draw(3)).map(|_| PLACES[draw(PLACES.len())].to_vec()).collect();
            for query in QUERIES {
                let rank = |sections: &[Section]| {
                    let mut text = TextRead::new(analyzer, query, &ValidSelect::At(2), 2).unwrap();
                    let read = IndexRead::new(sections, 2, &mask);
                    let sources: Vec<_> = places.iter()
                        .map(|place| rtdb_index::ranked_sections::RankedSectionsAtPlace { place, sections: read }).collect();
                    text.expand(&sources, &staged, std::iter::empty(), "body", |_| Ok(())).unwrap();
                    let ranked = text.rank(&[(&text.ranges(&places), read)], &staged, std::iter::empty(), "body").unwrap();
                    let (statistics, digest) = (ranked.statistics.clone(), ranked.ranking_digest(false));
                    (statistics, digest, ranked.into_ordered().iter().map(ranked_key).collect::<Vec<_>>())
                };
                let sought = TextRead::new(analyzer, query, &ValidSelect::At(2), 2).unwrap().ranges(&places).sought();
                let held = whole.each_ref().map(|section| section.selecting(&sought));
                assert_eq!(rank(&held), rank(&whole), "{query} at {places:?}");
                let asked = |entry: &&SignedEntry| {
                    let (place, rest) = split_ordered_component(sliced_entry_key(&entry.key).unwrap()).unwrap();
                    places.contains(&place) && rest.strip_prefix(&[TEXT_TERM]).is_none_or(|rest| {
                        let word = split_ordered_component(rest).unwrap().0;
                        query.split(" OR ").flat_map(|part| part.split(' ')).any(|asked| match asked.strip_suffix('*') {
                            Some(prefix) => word.starts_with(prefix.as_bytes()),
                            None => word == asked.as_bytes(),
                        })
                    })
                };
                for (section, all) in held.iter().zip(&whole) {
                    assert_eq!(section.entries().len(), all.entries().iter().filter(asked).count(), "{query} at {places:?}");
                }
            }
        }
    }

    type Ranked = (Vec<u8>, Vec<u8>, u64);

    fn ranked_key(hit: &Hit<'_>) -> Ranked { (hit.id.clone(), hit.place.clone(), hit.score.0.to_bits()) }

    #[test]
    fn bounded_rank_prefixes_and_continuations_match_an_exact_full_order_without_hidden_documents() {
        const PATTERNS: [&str; 6] =
            ["report", "report filler", "report report filler filler", "audit filler", "report audit", "filler filler"];
        const HIDDEN: &str = "report report report audit audit filler";
        let analyzer = TextAnalyzer::default();
        let target = IndexTarget::new(TableRef::new("public", "docs"), 0, Projection {
            kind: Kind::Text { column: "body".into(), analyzer: analyzer.0 },
            filters: Vec::new(), partitions: Vec::new(), sums: Vec::new(), typed_recipe: None,
        }, &[]);
        let document = |place: &[u8], id: u16, body: &str| {
            let mut iid = [0; 16];
            iid[..2].copy_from_slice(&id.to_be_bytes());
            iid[2] = place[0];
            Image {
                version: VersionId { iid, system_from: 1, version: 1, ordinal: u64::from(id) },
                row: Row {
                    key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: id.to_be_bytes().to_vec() }, units: Default::default(),
                    valid: ValidTime::ALWAYS, expires: None, columns: [("body".into(), Value::Utf8(body.into()))].into(),
                },
            }
        };
        // Equal bodies tie on score across IDs, and each ID repeats at both places so ties also break on place.
        let mut visible = Vec::new();
        let mut hidden = Vec::new();
        for id in 0..120u16 {
            for place in [b"one".as_slice(), b"two".as_slice()] {
                if id % 7 == 0 {
                    hidden.push(document(place, id, HIDDEN));
                } else {
                    visible.push(document(place, id, PATTERNS[usize::from(id) % PATTERNS.len()]));
                }
            }
        }
        let sections = |documents: &[&Image]| {
            let mut entries = Vec::new();
            for document in documents {
                signed(&target, (1, 1), *document, Sign::Plus, &[(0, i64::MAX)], true, &mut entries);
            }
            [Section::new(entries)]
        };
        let with_hidden = sections(&visible.iter().chain(&hidden).collect::<Vec<_>>());
        let without_hidden = sections(&visible.iter().collect::<Vec<_>>());
        let admitted: BTreeSet<_> = visible.iter().map(|document| document.version).collect();
        let places = BTreeSet::from([b"one".to_vec(), b"two".to_vec()]);
        let text = TextRead::new(analyzer, "report OR audit", &ValidSelect::At(2), 2).unwrap();
        let ranges = text.ranges(&places);
        let staged = Staged::default();
        let mask = EraseMask::default();
        let scored = |sections: &[Section], admitted| text.rank(
            &[(&ranges, IndexRead::new(sections, 2, &mask).with_admitted_versions(admitted))],
            &staged, std::iter::empty(), "body",
        ).unwrap();
        let caller = || scored(&with_hidden[..], Some(&admitted));

        // Hidden documents change neither the corpus, the scores, the candidate set nor the cursor digest.
        let hidden_free = scored(&without_hidden[..], None);
        assert_eq!(caller().statistics, hidden_free.statistics);
        let digest = caller().ranking_digest(false);
        assert_eq!(digest, hidden_free.ranking_digest(false));
        let extra = document(b"one", 121, "filler");
        let extra_run = sections(&[&extra]);
        let expanded = [without_hidden[0].clone(), extra_run[0].clone()];
        let rescored = scored(&expanded, None);
        assert_eq!(rescored.statistics.documents, hidden_free.statistics.documents + 1);
        assert_eq!(rescored.hits.len(), hidden_free.hits.len());
        assert_ne!(rescored.ranking_digest(false), digest);
        assert_eq!(scored(&expanded, Some(&admitted)).ranking_digest(false), digest);
        let reference: Vec<_> = hidden_free.into_ordered().iter().map(ranked_key).collect();
        assert_eq!(caller().into_ordered().iter().map(ranked_key).collect::<Vec<_>>(), reference);

        // An independent BM25 over the visible corpus fixes the reference order.
        fn tokens(body: &str) -> Vec<&str> { body.split(' ').collect() }
        let documents = visible.len() as f64;
        let average = visible.iter().map(|document| {
            let Value::Utf8(body) = &document.row.columns["body"] else { unreachable!() };
            tokens(body).len()
        }).sum::<usize>() as f64 / documents;
        let frequency = |term| visible.iter().filter(|document| {
            let Value::Utf8(body) = &document.row.columns["body"] else { unreachable!() };
            tokens(body).contains(&term)
        }).count() as f64;
        let idf = |term| (1.0 + (documents - frequency(term) + 0.5) / (frequency(term) + 0.5)).ln();
        let mut expected: Vec<_> = visible.iter().filter_map(|document| {
            let Value::Utf8(body) = &document.row.columns["body"] else { unreachable!() };
            let words = tokens(body);
            let length = words.len() as f64;
            let score = ["report", "audit"].into_iter().map(|term| {
                let tf = words.iter().filter(|word| **word == term).count() as f64;
                idf(term) * tf * 2.2 / (tf + 1.2 * (0.25 + 0.75 * length / average))
            }).sum::<f64>();
            (words.contains(&"report") || words.contains(&"audit"))
                .then(|| (document.row.key.suffix.clone(), document.row.key.prefix.clone(), score))
        }).collect();
        expected.sort_by(|left, right| right.2.total_cmp(&left.2).then_with(|| (&left.0, &left.1).cmp(&(&right.0, &right.1))));
        assert_eq!(expected.len(), reference.len());
        for ((id, place, score), (ranked_id, ranked_place, bits)) in expected.iter().zip(&reference) {
            assert_eq!((id, place), (ranked_id, ranked_place));
            assert!((score - f64::from_bits(*bits)).abs() < 1e-12);
        }

        let position = |(id, place, bits): &Ranked| RankedPosition {
            table: None, score: F64(f64::from_bits(*bits)), cell: 0, key: rtdb_schema::model::PrimaryKey { prefix: place.clone(), suffix: id.clone() },
            version: rtdb_storage_encoding::coord::Version(9), ordinal: 7, valid_from: 99,
        };
        for resume in 0..=reference.len() {
            let cursor = resume.checked_sub(1).map(|last| position(&reference[last]));
            let rank = || caller().rank(cursor.as_ref());
            let start = resume.saturating_sub(1);

            // One small chunk orders exactly the reference prefix the stability witness retains.
            let mut ranked = rank();
            assert_eq!(ranked.consumed, start);
            let first: Vec<_> = ranked.take_chunk(7, |_| false).iter().map(ranked_key).collect();
            assert_eq!(first, reference[start..(start + 7).min(reference.len())]);
            let consumed = start + first.len();
            assert!(consumed <= ranked.ordered);
            assert_eq!(ranked.hits[..consumed].iter().map(ranked_key).collect::<Vec<_>>(), reference[..consumed]);
            let mut outsiders: Vec<_> = ranked.hits[consumed..].iter().map(ranked_key).collect();
            outsiders.sort_by(|left, right| f64::from_bits(right.2).total_cmp(&f64::from_bits(left.2))
                .then_with(|| (&left.0, &left.1).cmp(&(&right.0, &right.1))));
            assert_eq!(outsiders, reference[consumed..]);

            for size in [1, 7, 128] {
                if size != 128 && ![0, 1, reference.len() / 2, reference.len()].contains(&resume) { continue; }
                let mut ranked = rank();
                let mut paged = Vec::new();
                loop {
                    let chunk = ranked.take_chunk(size, |_| false);
                    if chunk.is_empty() { break; }
                    paged.extend(chunk.iter().map(ranked_key));
                }
                assert_eq!(paged, reference[start..], "resume {resume} in chunks of {size}");
                assert_eq!(ranked.ordered, reference.len());
            }
        }

        // A stale physical first element cannot justify stopping before selection.
        let mut reordered = caller();
        reordered.hits.sort_unstable_by(|a, b| rank_order(b, a));
        let best = &reference[0];
        let boundary = position(best);
        let beyond = |hit: &Hit<'_>| hit.prefix() > rank_prefix(boundary.score, &boundary.key.suffix, &boundary.key.prefix);
        let mut ranked = reordered.rank(Some(&boundary));
        assert_eq!(ranked_key(&ranked.take_chunk(1, beyond)[0]), *best);
        assert!(ranked.take_chunk(1, beyond).is_empty());
        assert_eq!(ranked.consumed, 1);
        assert_eq!(ranked.ordered, ranked.consumed);
        assert_eq!(ranked_key(&ranked.hits[ranked.ordered]), reference[1]);
        assert_eq!(ranked_key(&ranked.take_chunk(1, |_| false)[0]), reference[1]);

        // The digest binds the candidate multiset, not the enumeration order.
        let mut reversed = caller();
        reversed.hits.reverse();
        assert_eq!(reversed.ranking_digest(false), digest);
        assert_ne!(caller().ranking_digest(true), digest);
        let mut dropped = caller();
        dropped.hits.pop();
        assert_ne!(dropped.ranking_digest(false), digest);
        assert_ne!(scored(&with_hidden[..], None).ranking_digest(false), digest);
    }
}
