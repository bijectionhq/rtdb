//! A typed text read over the signed document and posting ranges of a pinned cut.

use crate::summary_witness::SummaryWitness;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::{projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId, analyze_document}, section::{IndexRead, Sign, SignedEntry, ValidSlice, WideSummary}, footprint::Footprint};
use rtdb_index::section::SectionKey;
use rtdb_value::{
    index_key::{KeyRange, ordered_bytes, ordered_place, prefix_range, split_ordered_place, successor},
    place::row_key,
};
use rtdb_text::{
    query::Query,
    score::{stability::{TextCandidate, TextStability, TextStatistics}, weights::contribution},
};
use rtdb_value::error::{Anomaly, Result};

use rtdb_index::text::{corrupt_document, corrupt_posting, epochs};

use super::{index_projection::CoveredFilter, filter::{Filter, ValidSelect}, model::{F64, Row, TextAnalyzer, Value}, query::Staged};
use rtdb_index::{derive::sliced_entry_key, ranked_sections::RankedSectionSource, witness::DerivedFootprint};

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
    ) -> DerivedFootprint<SummaryWitness> {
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
    Stored { version: VersionId, partition: usize, slice: ValidSlice },
    Staged(&'r Row),
}

impl Document<'_> {
    fn slice_order(self) -> (i64, i64, u64, u64) {
        match self {
            Self::Stored { version, slice, .. } => (slice.from, version.system_from, version.version, version.ordinal),
            Self::Staged(row) => (row.valid.from, 0, 0, 0),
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

    /// Gather the keys whose versions must be admitted before the corpus fold.
    pub(crate) fn collect_document_rows(
        &self, source: &impl RankedSectionSource, keys: &mut BTreeSet<Vec<u8>>, mut charge: impl FnMut(u64) -> Result<()>,
    ) -> Result<()> {
        let mut prefix = ordered_place(source.place());
        prefix.push(TEXT_DOCUMENT);
        let range = prefix_range(prefix);
        for entry in source.sections().scan_valid(&range, self.window, self.now) {
            // Fund the key, point-range endpoints and set storage before retaining the lookup.
            charge(entry.key.len().saturating_mul(3).saturating_add(128) as u64)?;
            let (place, id) = document_key(entry)?;
            keys.insert(row_key(&place, &id));
        }
        Ok(())
    }

    fn summary(&self, source: &impl RankedSectionSource, staged: &Staged, suffix: &[u8]) -> WideSummary {
        let prefix = [ordered_place(source.place()).as_slice(), suffix].concat();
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
        let mut scores = BTreeMap::<(Vec<u8>, Vec<u8>, VersionId, ValidSlice), (f64, TextCandidate)>::new();
        if self.include_documents {
            let range = prefix_range([prefix.as_slice(), &[TEXT_DOCUMENT]].concat());
            for entry in read.scan_valid_slices(&range, self.window, self.now) {
                let (place, id) = document_key(entry)?;
                if staged.edits(&row_key(&place, &id)) { continue; }
                if !self.covered.matches(&id, &entry.payload).ok_or_else(corrupt_document)? { continue; }
                let length = u32::try_from(entry.summary.length).map_err(|_| corrupt_document())?;
                let (_, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt_document)?;
                scores.insert((id, place, entry.version, slice), (0.0, TextCandidate { length, frequencies: Vec::new() }));
            }
        }
        for (index, (term, &idf)) in self.terms.iter().zip(&corpus.idfs).enumerate() {
            let range = prefix_range([prefix.as_slice(), term.prefix.as_slice()].concat());
            for entry in read.scan_valid_slices(&range, self.window, self.now) {
                let Posting { place, id, frequency, length, fields } = posting(entry)?;
                if !staged.is_empty() && staged.edits(&row_key(&place, &id)) { continue; }
                if !self.covered.matches(&id, fields).ok_or_else(corrupt_posting)? { continue; }
                let (_, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt_posting)?;
                let (score, candidate) = scores.entry((id, place, entry.version, slice))
                    .or_insert_with(|| (0.0, TextCandidate { length, frequencies: Vec::new() }));
                if let Some(idf) = idf {
                    *score += contribution(idf, Some(average), frequency, length);
                    candidate.frequencies.push((index, frequency));
                }
            }
        }
        Ok(scores.into_iter().map(|((id, place, version, slice), (score, candidate))| {
            Hit { document: Document::Stored { version, partition, slice }, id, place, score: F64(score), candidate }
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
                .then_with(|| left.document.slice_order().cmp(&right.document.slice_order()))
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

fn document_key(entry: &SignedEntry) -> Result<(Vec<u8>, Vec<u8>)> {
    let decode = || {
        let (place, rest) = split_ordered_place(sliced_entry_key(&entry.key)?)?;
        let (id, rest) = split_ordered_place(rest.strip_prefix(&[TEXT_DOCUMENT])?)?;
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
    use rtdb_index::{
        derive::{IndexTarget, signed}, projection::{Kind, Projection}, section::{EraseMask, Section},
    };
    use rtdb_value::id::TableRef;

    use super::*;
    use crate::{index_projection::Image, model::ValidTime};

    #[test]
    fn scoped_bm25_uses_only_admitted_documents_lengths_and_postings() {
        let analyzer = TextAnalyzer::default();
        let target = IndexTarget::new(TableRef::new("public", "docs"), 0, Projection {
            kind: Kind::Text { column: "body".into(), analyzer: analyzer.0 },
            filters: Vec::new(), partitions: Vec::new(), sums: Vec::new(), backfills: None,
        }, &[]);
        let document = |id, body: &str| Image {
            version: VersionId { iid: [id; 16], system_from: 1, version: 1, ordinal: u64::from(id) },
            row: Row {
                id: vec![id], place: b"one".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS,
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
        assert_eq!(before.hits[0].score.0.to_be_bytes(), after.hits[0].score.0.to_be_bytes());
        assert_eq!(all.statistics, TextStatistics { documents: 3, length: 8, frequencies: vec![2] });
        let hit_in_all = all.hits.iter().find(|candidate| candidate.id == hit.row.id).unwrap();
        assert_ne!(hit_in_all.score.0.to_be_bytes(), after.hits[0].score.0.to_be_bytes());
    }
}
