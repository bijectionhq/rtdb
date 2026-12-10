//! A typed text read over the signed document and posting ranges of a pinned cut.

use std::collections::{BTreeMap, BTreeSet};

use crate::index::{projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId, analyze_document}, section::{IndexRead, Sign, SignedEntry, ValidSlice, WideSummary}, witness::Footprint};
use crate::index::section::SectionKey;
use rtdb_value::{
    index_key::{KeyRange, ordered_bytes, ordered_place, prefix_range, split_ordered_place, successor},
    place::row_key,
};
use rtdb_text::{
    query::Query,
    score::{epoch::CorpusDelta, stability::{TextCandidate, TextStability, TextStatistics}, weights::contribution},
};
use rtdb_value::error::{Anomaly, Result};

pub mod epochs;

use super::{
    derive::{CoveredFilter, sliced_entry_key},
    filter::{Filter, ValidSelect},
    model::{F64, Row, TextAnalyzer, Value},
    query::Staged,
    ranked_sections::RankedSectionSource,
    witness::DerivedFootprint,
};

/// Net an admitted text projection's complete signed commit per logical place.
/// The caller admits valid time, expiry and row authority before supplying
/// either sign of a version's entries.
pub fn signed_corpus_delta<'a>(
    at: u64, time: i64, entries: impl IntoIterator<Item = &'a SignedEntry>,
) -> Result<BTreeMap<Vec<u8>, epochs::PartitionDelta>> {
    let mut places = BTreeMap::<Vec<u8>, epochs::PartitionDelta>::new();
    for entry in entries {
        if entry.at != at || entry.summary.rows != 1 || entry.summary.length < 0 || !entry.summary.sums.is_empty() {
            return Err(corrupt_document());
        }
        let (_, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt_document)?;
        if time < slice.from || time >= slice.to { continue; }
        let key = sliced_entry_key(&entry.key).ok_or_else(corrupt_document)?;
        let (place, rest) = split_ordered_place(key).ok_or_else(corrupt_document)?;
        let sign = match entry.sign { Sign::Plus => 1, Sign::Minus => -1 };
        let delta = places.entry(place).or_default();
        match rest.split_first() {
            Some((&TEXT_DOCUMENT, id)) => {
                let (_, tail) = split_ordered_place(id).ok_or_else(corrupt_document)?;
                if !tail.is_empty() { return Err(corrupt_document()); }
                let expiry = i64::from_be_bytes(*entry.payload.last_chunk::<8>().ok_or_else(corrupt_document)?);
                if expiry != i64::MAX { *delta.expiries.entry(expiry).or_default() += sign; }
                delta.corpus.documents += sign;
                delta.corpus.length += sign * i128::from(entry.summary.length);
            }
            Some((&TEXT_TERM, term_and_id)) => {
                let (term, id) = split_ordered_place(term_and_id).ok_or_else(corrupt_posting)?;
                let (_, tail) = split_ordered_place(id).ok_or_else(corrupt_posting)?;
                if term.is_empty() || !tail.is_empty() { return Err(corrupt_posting()); }
                *delta.corpus.frequencies.entry(term).or_default() += sign;
            }
            _ => return Err(corrupt_document()),
        }
    }
    places.retain(|_, delta| {
        delta.corpus.frequencies.retain(|_, change| *change != 0);
        delta.expiries.retain(|_, change| *change != 0);
        delta.corpus != CorpusDelta::default() || !delta.expiries.is_empty()
    });
    Ok(places)
}

/// One text candidate with its score at the read cut.
pub struct Hit<'r> {
    pub document: Document<'r>,
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub score: F64,
    candidate: TextCandidate,
}

struct StagedDocument<'r> {
    row: &'r Row,
    length: u32,
    terms: Vec<(usize, u32)>,
    matched: bool,
}

/// One corpus for every place's scoring phase, including admitted staged additions exactly once.
pub struct TextCorpus<'r> {
    statistics: TextStatistics,
    idfs: Vec<Option<f64>>,
    added: Vec<StagedDocument<'r>>,
}

pub struct RankedText<'r> {
    pub hits: Vec<Hit<'r>>,
    statistics: TextStatistics,
}

impl RankedText<'_> {
    /// Certify the order through the lookahead, including any candidates skipped by a residual row check.
    pub fn footprint<'a>(
        self, partitions: impl Iterator<Item = (&'a SectionKey, TextRanges<'a>)>, prefix: usize,
        epochs: Option<epochs::TextEpochs>,
    ) -> DerivedFootprint {
        let mut candidates = Vec::new();
        let mut documents = Vec::new();
        let mut terms = vec![Vec::new(); self.statistics.frequencies.len()];
        let mut places = BTreeMap::<_, BTreeSet<_>>::new();
        for (key, ranges) in partitions {
            places.entry(key.clone()).or_default().extend(ranges.places.iter().cloned());
            candidates.extend(ranges.dictionary);
            if ranges.include_documents {
                candidates.extend_from_slice(&ranges.documents);
            }
            documents.extend(ranges.documents);
            for (term, posting) in terms.iter_mut().zip(ranges.postings) {
                term.extend(posting);
            }
        }
        if let Some(epochs) = epochs {
            candidates.extend(terms.into_iter().flatten());
            return DerivedFootprint::new(places, Footprint::keys(candidates)).with_text_epochs(epochs);
        }
        let footprint = if terms.is_empty() && candidates.is_empty() {
            Footprint::keys(Vec::new())
        } else {
            let hits: Vec<_> = self.hits.into_iter().map(|hit| hit.candidate).collect();
            let stability = TextStability::centered(self.statistics, &hits, prefix);
            Footprint::text(documents, terms, candidates, stability)
        };
        DerivedFootprint::new(places, footprint)
    }
}

#[derive(Clone, Copy)]
pub enum Document<'r> {
    /// Point-read this version in its originating partition.
    Stored { version: VersionId, partition: usize },
    Staged(&'r Row),
}

impl Document<'_> {
    fn version_order(self) -> Option<(i64, u64)> {
        match self {
            Self::Stored { version, .. } => Some((version.system_from, version.ordinal)),
            Self::Staged(_) => None,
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
            prefix.truncate(prefix.len() - 2);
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
        &mut self, sources: impl IntoIterator<Item = &'s S>, additions: impl Iterator<Item = &'r Row>,
        column: &str, mut charge: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        if self.dictionary.is_empty() { return Ok(()); }

        let mut terms: BTreeMap<_, _> = self.query.literal_terms().map(|(name, scoring)| (name.to_owned(), scoring)).collect();
        let mut places = 0u64;
        let mut place_bytes = 0u64;
        for source in sources {
            let place = ordered_place(source.place());
            places += 1;
            place_bytes += place.len() as u64;
            let posting_prefix = [place.as_slice(), &[TEXT_TERM]].concat();
            let read = source.sections();
            for dictionary in &self.dictionary {
                let mut range = prefix_range([place.as_slice(), dictionary].concat());
                while let Some(entry) = read.scan_valid(&range, self.window, self.now).next() {
                    let rest = entry.key.strip_prefix(posting_prefix.as_slice()).ok_or_else(corrupt_posting)?;
                    let (token, rest) = split_ordered_place(rest).ok_or_else(corrupt_posting)?;
                    let token = String::from_utf8(token).map_err(|_| corrupt_posting())?;
                    charge((std::mem::size_of::<Term>() + token.len()) as u64)?;
                    self.add_expansion(&mut terms, &token);
                    range.0 = successor(&entry.key[..entry.key.len() - rest.len()]);
                    if range.0 >= range.1 { break; }
                }
            }
        }
        for row in additions.filter(|row| self.valid.admits(&row.valid)) {
            if let Some(Value::Utf8(text)) = row.columns.get(column) {
                let mut admitted = Ok(());
                self.query.analyzer().visit_tokens(text, |token| {
                    if admitted.is_ok() {
                        admitted = charge((std::mem::size_of::<Term>() + token.len()) as u64);
                        if admitted.is_ok() {
                            self.add_expansion(&mut terms, token);
                        }
                    }
                });
                admitted?;
            }
        }
        let terms: Vec<_> = terms.into_iter().map(|(term, scoring)| Term::new(term, scoring)).collect();
        for term in &terms {
            let ends = 2 * term.prefix.len() as u64;
            charge(places.saturating_mul(ends + std::mem::size_of::<KeyRange>() as u64)
                .saturating_add(place_bytes.saturating_mul(2)))?;
        }
        self.terms = terms;
        Ok(())
    }

    fn add_expansion(&self, terms: &mut BTreeMap<String, bool>, token: &str) {
        if let Some(scoring) = self.query.pattern_match(token) {
            if let Some(existing) = terms.get_mut(token) {
                *existing |= scoring;
            } else {
                terms.insert(token.to_owned(), scoring);
            }
        }
    }

    pub fn matches_row(&self, row: &Row, column: &str) -> bool {
        matches!(row.columns.get(column), Some(Value::Utf8(text)) if self.query.matches_text(text))
    }

    pub fn with_filter(mut self, fields: &'a [String], filter: Option<&'a Filter>) -> Self {
        self.covered = CoveredFilter::new(fields, filter);
        self
    }

    pub fn ranges<'p>(&self, places: &'p BTreeSet<Vec<u8>>) -> TextRanges<'p> {
        let prefixes: Vec<_> = places.iter().map(|place| ordered_place(place)).collect();
        let documents = if self.query.is_empty() { Vec::new() } else { ranges(&prefixes, &[TEXT_DOCUMENT]) };
        let postings = self.terms.iter().map(|term| ranges(&prefixes, &term.prefix)).collect();
        let dictionary = self.dictionary.iter().flat_map(|prefix| ranges(&prefixes, prefix)).collect();
        TextRanges { places, documents, postings, dictionary, include_documents: self.include_documents }
    }

    /// The indexed documents whose row visibility can affect the statistics at this cut.
    pub fn document_rows(&self, ranges: &TextRanges<'_>, read: &IndexRead<'_>) -> Result<BTreeSet<Vec<u8>>> {
        ranges.documents.iter().flat_map(|range| read.scan_valid(range, self.window, self.now)).map(|entry| {
            let (place, id) = document_key(entry)?;
            Ok(row_key(&place, &id))
        }).collect()
    }

    fn summary(&self, source: &impl RankedSectionSource, staged: &Staged, suffix: &[u8]) -> WideSummary {
        let prefix = [ordered_place(source.place()).as_slice(), suffix].concat();
        let read = source.sections();
        let all = read.summary_valid(&prefix_range(prefix.clone()), self.window, self.now);
        let removed = staged.keys().filter(|(place, _)| *place == source.place()).fold(WideSummary::default(), |sum, (_, id)| {
            let mut key = prefix.clone();
            ordered_bytes(id, &mut key);
            sum.add(&read.summary_valid(&prefix_range(key), self.window, self.now))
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
        let place = ordered_place(source.place());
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
        let place = ordered_place(source.place());
        let index = source.sections();
        for term in &self.terms {
            if !term.scoring {
                frequencies.push(0);
                continue;
            }
            let (mut df, mode) = scored.next().ok_or_else(corrupt_posting)?;
            if mode.needs_postings() {
                let range = prefix_range([place.as_slice(), term.prefix.as_slice()].concat());
                match mode {
                    epochs::RareTerm::Exact => df += i128::from(index.summary_valid(&range, self.window, self.now).rows),
                    epochs::RareTerm::Except(_) => {
                        for entry in index.scan_valid(&range, self.window, self.now) {
                            let label = labels.get(&entry.version).copied().ok_or_else(corrupt_posting)?;
                            if mode.admits(label) { df += 1; }
                        }
                    }
                    epochs::RareTerm::Published => unreachable!("checked for a posting dependency"),
                }
            }
            frequencies.push(df);
        }
        Ok(TextStatistics { frequencies, ..statistics })
    }

    /// The exact signed corpus for one admitted place, after retractions and before the row filter.
    pub fn statistics(&self, source: &impl RankedSectionSource, staged: &Staged) -> TextStatistics {
        let documents = self.summary(source, staged, &[TEXT_DOCUMENT]);
        let frequencies = self.terms.iter().map(|term| i128::from(self.summary(source, staged, &term.prefix).rows)).collect();
        TextStatistics { documents: i128::from(documents.rows), length: i128::from(documents.length), frequencies }
    }

    /// Combine disjoint selected places, then add all admitted staged additions, including at staged-only places.
    pub fn combine_statistics<'r>(
        &self, parts: impl IntoIterator<Item = TextStatistics>, additions: impl Iterator<Item = &'r Row>, column: &str,
    ) -> TextCorpus<'r> {
        let mut statistics = TextStatistics { documents: 0, length: 0, frequencies: vec![0; self.terms.len()] };
        for part in parts {
            statistics.documents += part.documents;
            statistics.length += part.length;
            for (combined, local) in statistics.frequencies.iter_mut().zip(part.frequencies) { *combined += local; }
        }
        let added = additions.filter(|row| self.valid.admits(&row.valid)).map(|row| {
            let document = match row.columns.get(column) { Some(Value::Utf8(text)) => text.as_str(), _ => "" };
            let (length, document_terms) = analyze_document(self.query.analyzer(), document);
            statistics.documents += 1;
            statistics.length += i128::from(length);
            let terms = self.terms.iter().enumerate().filter_map(|(index, term)| {
                let frequency = *document_terms.get(&term.name)?;
                statistics.frequencies[index] += 1;
                Some((index, frequency))
            }).collect();
            StagedDocument { row, length, terms, matched: self.matches_row(row, column) }
        }).collect();
        let idfs = self.terms.iter().enumerate().map(|(index, term)| {
            if term.scoring { statistics.idf(index) } else { None }
        }).collect();
        TextCorpus { statistics, idfs, added }
    }

    /// Score stored postings from the same pinned place against the combined corpus.
    pub fn score<'r>(
        &self, source: &impl RankedSectionSource, corpus: &TextCorpus<'r>, staged: &Staged, partition: usize,
    ) -> Result<Vec<Hit<'r>>> {
        let average = corpus.statistics.average();
        let prefix = ordered_place(source.place());
        let read = source.sections();
        let mut scores = BTreeMap::<(Vec<u8>, Vec<u8>, VersionId), (f64, TextCandidate)>::new();
        if self.include_documents {
            let range = prefix_range([prefix.as_slice(), &[TEXT_DOCUMENT]].concat());
            for entry in read.scan_valid(&range, self.window, self.now) {
                let (place, id) = document_key(entry)?;
                if staged.edits(&row_key(&place, &id)) { continue; }
                if !self.covered.matches(&id, &entry.payload).ok_or_else(corrupt_document)? { continue; }
                let length = u32::try_from(entry.summary.length).map_err(|_| corrupt_document())?;
                scores.insert((id, place, entry.version), (0.0, TextCandidate { length, frequencies: Vec::new() }));
            }
        }
        for (index, (term, &idf)) in self.terms.iter().zip(&corpus.idfs).enumerate() {
            let range = prefix_range([prefix.as_slice(), term.prefix.as_slice()].concat());
            for entry in read.scan_valid(&range, self.window, self.now) {
                let Posting { place, id, frequency, length, fields } = posting(entry)?;
                if !staged.is_empty() && staged.edits(&row_key(&place, &id)) { continue; }
                if !self.covered.matches(&id, fields).ok_or_else(corrupt_posting)? { continue; }
                let (score, candidate) = scores.entry((id, place, entry.version))
                    .or_insert_with(|| (0.0, TextCandidate { length, frequencies: Vec::new() }));
                if let Some(idf) = idf {
                    *score += contribution(idf, Some(average), frequency, length);
                    candidate.frequencies.push((index, frequency));
                }
            }
        }
        Ok(scores.into_iter().map(|((id, place, version), (score, candidate))| {
            Hit { document: Document::Stored { version, partition }, id, place, score: F64(score), candidate }
        }).collect())
    }

    /// Add scored staged documents once and order all hits for paging and the stability witness.
    pub fn finish<'r>(&self, corpus: TextCorpus<'r>, mut hits: Vec<Hit<'r>>) -> RankedText<'r> {
        let average = corpus.statistics.average();
        hits.extend(corpus.added.into_iter().filter_map(|StagedDocument { row, length, mut terms, matched }| {
            if !matched || !self.covered.matches_row(row) { return None; }
            let mut score = 0.0;
            terms.retain(|&(index, frequency)| {
                let Some(idf) = corpus.idfs[index] else { return false; };
                score += contribution(idf, Some(average), frequency, length);
                true
            });
            Some(Hit {
                document: Document::Staged(row), id: row.id.clone(), place: row.place.clone(), score: F64(score),
                candidate: TextCandidate { length, frequencies: terms },
            })
        }));
        hits.sort_unstable_by(|left, right| {
            right.score.cmp(&left.score).then_with(|| left.id.cmp(&right.id)).then_with(|| left.place.cmp(&right.place))
                .then_with(|| left.document.version_order().cmp(&right.document.version_order()))
        });
        RankedText { hits, statistics: corpus.statistics }
    }

}

#[cfg(test)]
impl TextRead<'_> {
    pub(crate) fn rank<'r>(
        &self, partitions: &[(&TextRanges<'_>, IndexRead<'_>)], staged: &Staged,
        additions: impl Iterator<Item = &'r Row>, column: &str,
    ) -> Result<RankedText<'r>> {
        use super::ranked_sections::RankedSectionsAtPlace;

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
    pub fn section_range(&self) -> Option<KeyRange> {
        let lo = self.documents.first()?.0.clone();
        let hi = self.documents.iter().chain(self.postings.iter().flatten()).chain(&self.dictionary)
            .map(|(_, hi)| hi).max()?.clone();
        Some((lo, hi))
    }
}

fn ranges(prefixes: &[Vec<u8>], suffix: &[u8]) -> Vec<KeyRange> {
    let mut ranges: Vec<_> = prefixes.iter().map(|prefix| prefix_range([prefix.as_slice(), suffix].concat())).collect();
    ranges.sort_unstable();
    ranges
}

fn corrupt_document() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "A text section has an invalid document entry")
}

fn document_key(entry: &SignedEntry) -> Result<(Vec<u8>, Vec<u8>)> {
    let decode = || {
        let (place, rest) = split_ordered_place(sliced_entry_key(&entry.key)?)?;
        let (id, rest) = split_ordered_place(rest.strip_prefix(&[TEXT_DOCUMENT])?)?;
        rest.is_empty().then_some((place, id))
    };
    decode().ok_or_else(corrupt_document)
}

fn corrupt_posting() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_SECTION, "A text section has an invalid posting")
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
        let (place, rest) = split_ordered_place(key)?;
        let (_, rest) = split_ordered_place(rest.strip_prefix(&[TEXT_TERM])?)?;
        let (id, rest) = split_ordered_place(rest)?;
        let (fields, suffix) = entry.payload.split_at_checked(entry.payload.len().checked_sub(16)?)?;
        let tf = u32::from_be_bytes(suffix.get(..4)?.try_into().ok()?);
        let len = u32::from_be_bytes(suffix.get(4..8)?.try_into().ok()?);
        (rest.len() == VersionId::ENCODED).then_some(Posting {
            place, id, frequency: tf, length: len, fields,
        })
    }
    decode(entry).ok_or_else(corrupt_posting)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn corpus_entry(place: &[u8], term: Option<&[u8]>, sign: Sign, length: i64) -> SignedEntry {
        let version = VersionId { iid: [1; 16], system_from: 7, ordinal: 1 };
        let mut key = ordered_place(place);
        key.push(if term.is_some() { TEXT_TERM } else { TEXT_DOCUMENT });
        if let Some(term) = term { ordered_bytes(term, &mut key); }
        ordered_bytes(b"row", &mut key);
        version.encode(&mut key);
        ValidSlice { from: 0, to: i64::MAX }.append(&mut key);
        SignedEntry {
            key, version, at: 7, time: 7, sign, payload: i64::MAX.to_be_bytes().to_vec(),
            summary: crate::index::section::Summary { rows: 1, length, sums: Vec::new() },
        }
    }

    #[test]
    fn corpus_delta_nets_both_signs_by_place_and_counts_documents_per_term() {
        let writes = [
            corpus_entry(b"home", None, Sign::Minus, 8),
            corpus_entry(b"home", Some(b"fox"), Sign::Minus, 5),
            corpus_entry(b"home", None, Sign::Plus, 10),
            corpus_entry(b"home", Some(b"fox"), Sign::Plus, 7),
            corpus_entry(b"home", Some(b"apple"), Sign::Plus, 2),
            corpus_entry(b"away", None, Sign::Plus, 7),
            corpus_entry(b"away", Some(b"fox"), Sign::Plus, 3),
        ];
        let places = signed_corpus_delta(7, 7, &writes).unwrap();
        assert_eq!(places[b"home".as_slice()].corpus, CorpusDelta {
            documents: 0, length: 2, frequencies: BTreeMap::from([(b"apple".to_vec(), 1)]),
        });
        assert_eq!(places[b"away".as_slice()].corpus, CorpusDelta {
            documents: 1, length: 7, frequencies: BTreeMap::from([(b"fox".to_vec(), 1)]),
        });
        assert!(signed_corpus_delta(6, 7, &writes).is_err());
    }
}
