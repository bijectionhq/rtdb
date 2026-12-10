//! A typed text read over the signed document and posting ranges of a pinned cut.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::index::{
    projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId, analyze_document},
    section::{IndexRead, SignedEntry, Summary, ValidSlice},
    witness::Footprint,
};
use rtdb_fold_core::index::section::SectionKey;
use rtdb_value::{
    index_key::{KeyRange, ordered_bytes, ordered_place, prefix_range, split_ordered_place},
    place::row_key,
};
use rtdb_text::score::{stability::{TextCandidate, TextStability, TextStatistics}, weights::contribution};
use rtdb_value::error::{Anomaly, Result};

use super::{
    derive::{CoveredFilter, sliced_entry_key},
    filter::{Filter, ValidSelect},
    model::{F64, Row, TextAnalyzer, Value},
    query::Staged,
    ranked_sections::RankedSectionSource,
    witness::DerivedFootprint,
};

/// One corpus document named by the query's postings, with its score at the read cut.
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
    pub fn footprint<'a>(self, partitions: impl Iterator<Item = (&'a SectionKey, &'a TextRanges<'a>)>, prefix: usize) -> DerivedFootprint {
        let mut documents = Vec::new();
        let mut terms = vec![Vec::new(); self.statistics.frequencies.len()];
        let mut places = BTreeMap::<_, BTreeSet<_>>::new();
        for (key, ranges) in partitions {
            places.entry(key.clone()).or_default().extend(ranges.places.iter().cloned());
            documents.extend_from_slice(&ranges.documents);
            for (term, posting) in terms.iter_mut().zip(&ranges.postings) {
                term.extend_from_slice(posting);
            }
        }
        let footprint = if terms.is_empty() {
            Footprint::keys(Vec::new())
        } else {
            let candidates: Vec<_> = self.hits.into_iter().map(|hit| hit.candidate).collect();
            Footprint::text(documents, terms, TextStability::centered(self.statistics, &candidates, prefix))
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
}

/// A query's terms, valid selector and expiry instant are shared across its pinned partitions.
pub struct TextRead<'a> {
    terms: Vec<Term>,
    analyzer: TextAnalyzer,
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
}

impl<'a> TextRead<'a> {
    pub fn new(analyzer: TextAnalyzer, query: &str, valid: &ValidSelect, now: i64) -> Self {
        let terms: BTreeSet<_> = analyzer.0.tokens(query).into_iter().collect();
        let terms = terms.into_iter().map(|name| {
            let mut prefix = vec![TEXT_TERM];
            ordered_bytes(name.as_bytes(), &mut prefix);
            Term { name, prefix }
        }).collect();
        Self {
            terms, analyzer, valid: *valid, window: valid.section_window(), now,
            covered: CoveredFilter::new(&[], None),
        }
    }

    pub fn with_filter(mut self, fields: &'a [String], filter: Option<&'a Filter>) -> Self {
        self.covered = CoveredFilter::new(fields, filter);
        self
    }

    pub fn ranges<'p>(&self, places: &'p BTreeSet<Vec<u8>>) -> TextRanges<'p> {
        let prefixes: Vec<_> = places.iter().map(|place| ordered_place(place)).collect();
        let documents = ranges(&prefixes, &[TEXT_DOCUMENT]);
        let postings = self.terms.iter().map(|term| ranges(&prefixes, &term.prefix)).collect();
        TextRanges { places, documents, postings }
    }

    /// The indexed documents whose row visibility can affect the statistics at this cut.
    pub fn document_rows(&self, ranges: &TextRanges<'_>, read: &IndexRead<'_>) -> Result<BTreeSet<Vec<u8>>> {
        ranges.documents.iter().flat_map(|range| read.scan_valid(range, self.window, self.now)).map(|entry| {
            let row = || {
                let (place, rest) = split_ordered_place(sliced_entry_key(&entry.key)?)?;
                let (id, rest) = split_ordered_place(rest.strip_prefix(&[TEXT_DOCUMENT])?)?;
                rest.is_empty().then(|| row_key(&place, &id))
            };
            row().ok_or_else(|| Anomaly::from_code(rtdb_fold_core::errors::CORRUPT_SECTION, "A text section has an invalid document entry"))
        }).collect()
    }

    fn summary(&self, source: &impl RankedSectionSource, staged: &Staged, suffix: &[u8]) -> Summary {
        let prefix = [ordered_place(source.place()).as_slice(), suffix].concat();
        let read = source.sections();
        let all = read.summary_valid(&prefix_range(prefix.clone()), self.window, self.now);
        let removed = staged.keys().filter(|(place, _)| *place == source.place()).fold(Summary::default(), |sum, (_, id)| {
            let mut key = prefix.clone();
            ordered_bytes(id, &mut key);
            sum.add(&read.summary_valid(&prefix_range(key), self.window, self.now))
        });
        all.add(&removed.negate())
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
            let (length, document_terms) = analyze_document(self.analyzer.0, document);
            statistics.documents += 1;
            statistics.length += i128::from(length);
            let terms = self.terms.iter().enumerate().filter_map(|(index, term)| {
                let frequency = *document_terms.get(&term.name)?;
                statistics.frequencies[index] += 1;
                Some((index, frequency))
            }).collect();
            StagedDocument { row, length, terms }
        }).collect();
        let idfs = (0..self.terms.len()).map(|term| statistics.idf(term)).collect();
        TextCorpus { statistics, idfs, added }
    }

    /// Score stored postings from the same pinned place against the combined corpus.
    pub fn score<'r>(
        &self, source: &impl RankedSectionSource, corpus: &TextCorpus<'r>, staged: &Staged, partition: usize,
    ) -> Result<Vec<Hit<'r>>> {
        if corpus.statistics.documents == 0 || corpus.statistics.length == 0 { return Ok(Vec::new()); }
        let average = corpus.statistics.average();
        let prefix = ordered_place(source.place());
        let read = source.sections();
        let mut scores = BTreeMap::<(Vec<u8>, Vec<u8>, VersionId), (f64, TextCandidate)>::new();
        for (index, (term, &idf)) in self.terms.iter().zip(&corpus.idfs).enumerate() {
            let Some(idf) = idf else { continue };
            let range = prefix_range([prefix.as_slice(), term.prefix.as_slice()].concat());
            for entry in read.scan_valid(&range, self.window, self.now) {
                let Posting { place, id, frequency, length, fields } = posting(entry)?;
                if !staged.is_empty() && staged.edits(&row_key(&place, &id)) { continue; }
                if !self.covered.matches(&id, fields).ok_or_else(corrupt_posting)? { continue; }
                let (score, candidate) = scores.entry((id, place, entry.version))
                    .or_insert_with(|| (0.0, TextCandidate { length, frequencies: Vec::new() }));
                *score += contribution(idf, Some(average), frequency, length);
                candidate.frequencies.push((index, frequency));
            }
        }
        Ok(scores.into_iter().map(|((id, place, version), (score, candidate))| {
            Hit { document: Document::Stored { version, partition }, id, place, score: F64(score), candidate }
        }).collect())
    }

    /// Add scored staged documents once and order all hits for paging and the stability witness.
    pub fn finish<'r>(&self, corpus: TextCorpus<'r>, mut hits: Vec<Hit<'r>>) -> RankedText<'r> {
        if corpus.statistics.length != 0 {
            let average = corpus.statistics.average();
            hits.extend(corpus.added.into_iter().filter_map(|StagedDocument { row, length, terms }| {
                if !self.covered.matches_row(row) { return None; }
                let score: f64 = terms.iter().copied().filter_map(|(index, frequency)| {
                    corpus.idfs[index].map(|idf| contribution(idf, Some(average), frequency, length))
                }).sum();
                (score > 0.0).then(|| Hit {
                    document: Document::Staged(row), id: row.id.clone(), place: row.place.clone(), score: F64(score),
                    candidate: TextCandidate { length, frequencies: terms },
                })
            }));
        }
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
        let hi = self.postings.iter().filter_map(|ranges| ranges.last().map(|(_, hi)| hi)).max()?.clone();
        Some((lo, hi))
    }
}

fn ranges(prefixes: &[Vec<u8>], suffix: &[u8]) -> Vec<KeyRange> {
    let mut ranges: Vec<_> = prefixes.iter().map(|prefix| prefix_range([prefix.as_slice(), suffix].concat())).collect();
    ranges.sort_unstable();
    ranges
}

fn corrupt_posting() -> Anomaly {
    Anomaly::from_code(rtdb_fold_core::errors::CORRUPT_SECTION, "A text section has an invalid posting")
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
