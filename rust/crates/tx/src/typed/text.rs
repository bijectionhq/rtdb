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
    /// The input partition to point-read for this hit.
    pub partition: usize,
}

/// A query's terms, valid selector and expiry instant are shared across its pinned partitions.
pub struct TextRead {
    terms: BTreeSet<String>,
    window: ValidSlice,
    now: i64,
}

/// The places selected on one partition of the pinned cut.
pub struct TextRanges {
    documents: Vec<KeyRange>,
    postings: BTreeMap<String, Vec<KeyRange>>,
}

impl TextRead {
    pub fn new(analyzer: TextAnalyzer, query: &str, valid: &ValidSelect, now: i64) -> Self {
        Self { terms: analyzer.0.tokens(query).into_iter().collect(), window: valid.section_window(), now }
    }

    pub fn ranges(&self, places: &BTreeSet<Vec<u8>>) -> TextRanges {
        let prefixes: Vec<_> = places.iter().map(|place| ordered_place(place)).collect();
        let documents = ranges(&prefixes, &[TEXT_DOCUMENT]);
        let postings = self.terms.iter().map(|term| {
            let mut suffix = vec![TEXT_TERM];
            ordered_bytes(term.as_bytes(), &mut suffix);
            (term.clone(), ranges(&prefixes, &suffix))
        }).collect();
        TextRanges { documents, postings }
    }

    /// The indexed documents whose row visibility can affect the statistics at this cut.
    pub fn document_rows(&self, ranges: &TextRanges, read: &IndexRead<'_>) -> Result<BTreeSet<Vec<u8>>> {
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

    /// Inputs cover disjoint places of one active projection at one pinned cut. The first phase sums the corpus
    /// across all inputs. The second scores their postings using those same statistics.
    pub fn rank(&self, partitions: &[(&TextRanges, IndexRead<'_>)]) -> Result<Vec<Hit>> {
        if self.terms.is_empty() { return Ok(Vec::new()); }
        let mut documents = 0i128;
        let mut length = 0i128;
        let mut frequencies: BTreeMap<&str, i128> = BTreeMap::new();
        for (ranges, read) in partitions {
            let local = self.summary(read, &ranges.documents);
            documents += i128::from(local.rows);
            length += i128::from(local.length);
            for (term, posting_ranges) in &ranges.postings {
                *frequencies.entry(term).or_default() += i128::from(self.summary(read, posting_ranges).rows);
            }
        }
        if documents == 0 { return Ok(Vec::new()); }
        let average = length as f64 / documents as f64;
        let idfs: BTreeMap<_, _> = frequencies.into_iter().filter(|(_, df)| *df > 0).map(|(term, df)| {
            (term, (1.0 + ((documents - df) as f64 + 0.5) / (df as f64 + 0.5)).ln())
        }).collect();
        let mut scores: BTreeMap<(Vec<u8>, Vec<u8>, VersionId, usize), f64> = BTreeMap::new();
        for (partition, (ranges, read)) in partitions.iter().enumerate() {
            for (term, ranges) in &ranges.postings {
                let Some(&idf) = idfs.get(term.as_str()) else { continue };
                for range in ranges {
                    for entry in read.scan_valid(range, self.window, self.now) {
                        let (place, id, frequency, length) = posting(entry)?;
                        let norm = 1.0 - BM25_B + BM25_B * length / average;
                        let score = idf * frequency * (BM25_K1 + 1.0) / (frequency + BM25_K1 * norm);
                        *scores.entry((id, place, entry.version, partition)).or_default() += score;
                    }
                }
            }
        }
        let mut scores: Vec<_> = scores.into_iter().collect();
        scores.sort_unstable_by(|(left, a), (right, b)| b.total_cmp(a).then_with(|| left.cmp(right)));
        Ok(scores.into_iter().map(|((id, place, version, partition), score)| Hit {
            key: row_key(&place, &id), version, score: F64(score), partition,
        }).collect())
    }
}

impl TextRanges {
    pub fn section_range(&self) -> Option<KeyRange> {
        let lo = self.documents.first()?.0.clone();
        let hi = self.postings.values().filter_map(|ranges| ranges.last().map(|(_, hi)| hi)).max()?.clone();
        Some((lo, hi))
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
