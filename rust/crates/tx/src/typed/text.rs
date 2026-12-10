//! A typed text read over the signed document and posting ranges of a pinned cut.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::index::{
    projection::{TEXT_DOCUMENT, TEXT_TERM, VersionId},
    section::{IndexRead, SignedEntry, Summary, ValidSlice},
};
use rtdb_format::{
    index_key::{KeyRange, ordered_bytes, ordered_place, prefix_range, split_ordered_place},
    place::row_key,
};
use rtdb_value::error::{Anomaly, Result};

use super::{
    derive::{ordered_value, sliced_entry_key},
    filter::{Column, Filter, ValidSelect},
    model::{F64, Row, TextAnalyzer, Value},
    query::Staged,
};

/// One corpus document named by the query's postings, with its score at the read cut.
pub struct Hit<'r> {
    pub document: Document<'r>,
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub score: F64,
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
    filter_fields: &'a [String],
    covered: Vec<&'a Filter>,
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
            filter_fields: &[], covered: Vec::new(),
        }
    }

    pub fn with_filter(mut self, fields: &'a [String], filter: Option<&'a Filter>) -> Self {
        self.filter_fields = fields;
        let terms: &[Filter] = match filter {
            Some(Filter::And(terms)) => terms,
            Some(filter) => std::slice::from_ref(filter),
            None => &[],
        };
        let covered = |column: &Column| match column {
            Column::Id => true,
            Column::Field(name) => fields.contains(name),
            _ => false,
        };
        self.covered = terms.iter().filter(|term| term.references_only(&covered)).collect();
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

    fn summary(&self, read: &IndexRead<'_>, ranges: &[KeyRange]) -> Summary {
        ranges.iter().fold(Summary::default(), |sum, range| sum.add(&read.summary_valid(range, self.window, self.now)))
    }

    fn retracted(&self, read: &IndexRead<'_>, places: &BTreeSet<Vec<u8>>, staged: &Staged, prefix: &[u8]) -> Summary {
        staged.keys().filter(|(place, _)| places.contains(*place)).fold(Summary::default(), |sum, (place, id)| {
            let mut key = ordered_place(place);
            key.extend_from_slice(prefix);
            ordered_bytes(id, &mut key);
            sum.add(&read.summary_valid(&prefix_range(key), self.window, self.now))
        })
    }

    /// Inputs cover disjoint places of one active projection at one pinned cut.
    /// Sum admitted signed statistics across the inputs, apply the overlay once, then score against that corpus.
    /// The caller supplies live, admitted staged additions from the selected places, including staged-only places.
    pub fn rank<'r>(
        &self, partitions: &[(&TextRanges<'_>, IndexRead<'_>)], staged: &Staged,
        additions: impl Iterator<Item = &'r Row>, column: &str,
    ) -> Result<Vec<Hit<'r>>> {
        if self.terms.is_empty() { return Ok(Vec::new()); }
        let mut frequencies = vec![0i128; self.terms.len()];
        let added: Vec<_> = additions.filter(|row| self.valid.admits(&row.valid)).map(|row| {
            let (mut length, mut terms) = (0u32, BTreeMap::<usize, u32>::new());
            if let Some(Value::Utf8(text)) = row.columns.get(column) {
                self.analyzer.0.visit_tokens(text, |term| {
                    length += 1;
                    if let Ok(index) = self.terms.binary_search_by(|wanted| wanted.name.as_str().cmp(term)) {
                        *terms.entry(index).or_default() += 1;
                    }
                });
            }
            for &index in terms.keys() {
                frequencies[index] += 1;
            }
            (row, length, terms)
        }).collect();
        let mut documents = added.len() as i128;
        let mut length = added.iter().map(|(_, length, _)| i128::from(*length)).sum::<i128>();
        for (ranges, read) in partitions {
            let local = self.summary(read, &ranges.documents);
            let removed = self.retracted(read, ranges.places, staged, &[TEXT_DOCUMENT]);
            documents += i128::from(local.rows) - i128::from(removed.rows);
            length += i128::from(local.length) - i128::from(removed.length);
            for (index, (term, posting_ranges)) in self.terms.iter().zip(&ranges.postings).enumerate() {
                let local = self.summary(read, posting_ranges);
                let removed = self.retracted(read, ranges.places, staged, &term.prefix);
                frequencies[index] += i128::from(local.rows) - i128::from(removed.rows);
            }
        }
        if documents == 0 || length == 0 { return Ok(Vec::new()); }
        let average = length as f64 / documents as f64;
        let idfs: Vec<_> = frequencies.into_iter().map(|df| {
            (df > 0).then(|| (1.0 + ((documents - df) as f64 + 0.5) / (df as f64 + 0.5)).ln())
        }).collect();

        let mut scores: BTreeMap<(Vec<u8>, Vec<u8>, VersionId, usize), f64> = BTreeMap::new();
        for (partition, (ranges, read)) in partitions.iter().enumerate() {
            for (ranges, &idf) in ranges.postings.iter().zip(&idfs) {
                let Some(idf) = idf else { continue };
                for range in ranges {
                    for entry in read.scan_valid(range, self.window, self.now) {
                        let Posting { place, id, frequency, length, fields } = posting(entry)?;
                        if !staged.is_empty() && staged.edits(&row_key(&place, &id)) { continue; }
                        if !self.posting_passes(&id, fields)? { continue; }
                        *scores.entry((id, place, entry.version, partition)).or_default() += bm25(idf, average, frequency, length);
                    }
                }
            }
        }
        let mut hits: Vec<_> = scores.into_iter().map(|((id, place, version, partition), score)| {
            Hit { document: Document::Stored { version, partition }, id, place, score: F64(score) }
        }).collect();
        hits.extend(added.into_iter().filter_map(|(row, length, terms)| {
            if !self.covered.iter().all(|term| term.matches(row)) { return None; }
            let score: f64 = terms.into_iter().filter_map(|(index, frequency)| {
                idfs[index].map(|idf| bm25(idf, average, f64::from(frequency), f64::from(length)))
            }).sum();
            (score > 0.0).then(|| Hit { document: Document::Staged(row), id: row.id.clone(), place: row.place.clone(), score: F64(score) })
        }));
        hits.sort_unstable_by(|left, right| {
            right.score.cmp(&left.score).then_with(|| left.id.cmp(&right.id)).then_with(|| left.place.cmp(&right.place))
                .then_with(|| left.document.version_order().cmp(&right.document.version_order()))
        });
        Ok(hits)
    }

    fn posting_passes(&self, id: &[u8], mut payload: &[u8]) -> Result<bool> {
        if self.covered.is_empty() { return Ok(true); }
        let mut values = BTreeMap::new();
        for field in self.filter_fields {
            let (value, rest) = ordered_value(payload).ok_or_else(corrupt_posting)?;
            values.insert(field.as_str(), value);
            payload = rest;
        }
        if !payload.is_empty() { return Err(corrupt_posting()); }
        let read = |column: &Column| match column {
            Column::Id => Value::Id(id.to_vec()),
            Column::Field(name) => values[name.as_str()].clone(),
            _ => unreachable!("a covered text predicate reads only the id and indexed fields"),
        };
        Ok(self.covered.iter().all(|term| term.matches_columns(&read)))
    }
}

impl TextRanges<'_> {
    pub fn section_range(&self) -> Option<KeyRange> {
        let lo = self.documents.first()?.0.clone();
        let hi = self.postings.iter().filter_map(|ranges| ranges.last().map(|(_, hi)| hi)).max()?.clone();
        Some((lo, hi))
    }
}

const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;

fn bm25(idf: f64, average: f64, frequency: f64, length: f64) -> f64 {
    let norm = 1.0 - BM25_B + BM25_B * length / average;
    idf * frequency * (BM25_K1 + 1.0) / (frequency + BM25_K1 * norm)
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
    frequency: f64,
    length: f64,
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
            place, id, frequency: f64::from(tf), length: f64::from(len), fields,
        })
    }
    decode(entry).ok_or_else(corrupt_posting)
}
