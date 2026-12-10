//! A typed text read over the signed document and posting ranges of one captured generation.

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

use super::{derive::sliced_entry_key, filter::ValidSelect, model::{F64, TextAnalyzer}};

/// One version named by the query's postings, with its score at the read cut.
#[derive(Debug, PartialEq, Eq)]
pub struct Hit {
    pub key: Vec<u8>,
    pub version: VersionId,
    pub score: F64,
}

/// The immutable query input shared by the statistics and scoring phases.
pub struct TextRead {
    documents: Vec<KeyRange>,
    postings: Vec<Vec<KeyRange>>,
    window: ValidSlice,
    now: i64,
}

impl TextRead {
    pub fn new(places: &BTreeSet<Vec<u8>>, analyzer: TextAnalyzer, query: &str, valid: &ValidSelect, now: i64) -> Self {
        let prefixes: Vec<_> = places.iter().map(|place| ordered_place(place)).collect();
        let documents = ranges(&prefixes, &[TEXT_DOCUMENT]);
        let terms: BTreeSet<_> = analyzer.0.tokens(query).into_iter().collect();
        let postings = terms.iter().map(|term| {
            let mut suffix = vec![TEXT_TERM];
            ordered_bytes(term.as_bytes(), &mut suffix);
            ranges(&prefixes, &suffix)
        }).collect();
        Self { documents, postings, window: valid.section_window(), now }
    }

    pub fn section_range(&self) -> Option<KeyRange> {
        if self.postings.is_empty() { return None; }
        let lo = self.documents.first()?.0.clone();
        let hi = self.postings.iter().filter_map(|ranges| ranges.last().map(|(_, hi)| hi)).max()?.clone();
        Some((lo, hi))
    }

    /// The indexed documents whose row visibility can affect the statistics at this cut.
    pub fn document_rows(&self, read: &IndexRead<'_>) -> Result<BTreeSet<Vec<u8>>> {
        self.documents.iter().flat_map(|range| read.scan_valid(range, self.window, self.now)).map(|entry| {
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

    /// Scores only versions named by query postings. Statistics come from all the selected places before any
    /// candidate is tested against the query's row filter.
    pub fn rank(&self, read: &IndexRead<'_>) -> Result<Vec<Hit>> {
        let corpus = self.summary(read, &self.documents);
        if corpus.rows == 0 { return Ok(Vec::new()); }
        let average = corpus.length as f64 / corpus.rows as f64;
        let mut scores: BTreeMap<(Vec<u8>, Vec<u8>, VersionId), f64> = BTreeMap::new();
        for ranges in &self.postings {
            let df = self.summary(read, ranges).rows;
            if df == 0 { continue; }
            let idf = (1.0 + ((corpus.rows - df) as f64 + 0.5) / (df as f64 + 0.5)).ln();
            for range in ranges {
                for entry in read.scan_valid(range, self.window, self.now) {
                    let (place, id, frequency, length) = posting(entry)?;
                    let norm = 1.0 - BM25_B + BM25_B * length / average;
                    let score = idf * frequency * (BM25_K1 + 1.0) / (frequency + BM25_K1 * norm);
                    *scores.entry((id, place, entry.version)).or_default() += score;
                }
            }
        }
        let mut scores: Vec<_> = scores.into_iter().collect();
        scores.sort_unstable_by(|(left, a), (right, b)| b.total_cmp(a).then_with(|| left.cmp(right)));
        Ok(scores.into_iter().map(|((id, place, version), score)| Hit { key: row_key(&place, &id), version, score: F64(score) }).collect())
    }
}

const BM25_K1: f64 = 1.2;
const BM25_B: f64 = 0.75;

fn ranges(prefixes: &[Vec<u8>], suffix: &[u8]) -> Vec<KeyRange> {
    let mut ranges: Vec<_> = prefixes.iter().map(|prefix| prefix_range([prefix.as_slice(), suffix].concat())).collect();
    ranges.sort_unstable();
    ranges
}

fn posting(entry: &SignedEntry) -> Result<(Vec<u8>, Vec<u8>, f64, f64)> {
    fn decode(entry: &SignedEntry) -> Option<(Vec<u8>, Vec<u8>, f64, f64)> {
        let (key, _) = ValidSlice::split(&entry.key)?;
        let (place, rest) = split_ordered_place(key)?;
        let (_, rest) = split_ordered_place(rest.strip_prefix(&[TEXT_TERM])?)?;
        let (id, rest) = split_ordered_place(rest)?;
        let tf = u32::from_be_bytes(entry.payload.get(..4)?.try_into().ok()?);
        let len = u32::from_be_bytes(entry.payload.get(4..8)?.try_into().ok()?);
        (rest.len() == VersionId::ENCODED).then_some((place, id, f64::from(tf), f64::from(len)))
    }
    decode(entry).ok_or_else(|| Anomaly::from_code(rtdb_fold_core::errors::CORRUPT_SECTION, "A text section has an invalid posting"))
}
