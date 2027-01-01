//! Signed corpus changes and cut-pinned text statistics.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#![forbid(unsafe_code)]

use std::collections::BTreeMap;

use rtdb_domain::scope::RowAccess;
use rtdb_storage_encoding::index_key::{skip_ordered_component, split_ordered_component};
use rtdb_value::error::{Anomaly, Kind, Result, UnsupportedKind};

use rtdb_index::{
    derive::sliced_entry_key,
    projection::{TEXT_DOCUMENT, TEXT_TERM},
    section::{Sign, SignedEntry, ValidSlice},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod corpus_step;
pub mod epochs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod epochs_step;

/// Net an admitted text projection's complete signed commit per logical place.
/// The caller admits valid time, expiry and row authority before supplying
/// either sign of a version's entries.
pub fn signed_corpus_delta<'a>(
    at: u64, time: i64, entries: impl IntoIterator<Item = &'a SignedEntry>,
) -> Result<BTreeMap<Vec<u8>, epochs::PartitionDelta>> {
    let mut places = BTreeMap::<Vec<u8>, epochs::PartitionDelta>::new();
    for entry in entries {
        if !active_entry(entry, at, time)? { continue; }
        count_entry(&mut places, entry)?;
    }
    places.retain(|_, delta| net(delta));
    Ok(places)
}

fn active_entry(entry: &SignedEntry, at: u64, time: i64) -> Result<bool> {
    if !epochs_step::entry_header_valid(entry.at, at, entry.summary.rows, entry.summary.length, entry.summary.sums.is_empty()) {
        return Err(corrupt_document());
    }
    let (_, slice) = ValidSlice::split(&entry.key).ok_or_else(corrupt_document)?;
    Ok(epochs_step::slice_active(time, slice.from, slice.to))
}

fn count_entry(places: &mut BTreeMap<Vec<u8>, epochs::PartitionDelta>, entry: &SignedEntry) -> Result<()> {
    let key = sliced_entry_key(&entry.key).ok_or_else(corrupt_document)?;
    let (place, rest) = split_ordered_component(key).ok_or_else(corrupt_document)?;
    let sign = match entry.sign { Sign::Plus => 1, Sign::Minus => -1 };
    let delta = places.entry(place).or_default();
    count_part(delta, entry, sign, rest)
}

fn count_part(delta: &mut epochs::PartitionDelta, entry: &SignedEntry, sign: i128, rest: &[u8]) -> Result<()> {
    match rest.split_first() {
        Some((&TEXT_DOCUMENT, id)) => count_document(delta, entry, sign, id),
        Some((&TEXT_TERM, term_and_id)) => count_posting(delta, sign, term_and_id),
        _ => Err(corrupt_document()),
    }
}

fn count_document(delta: &mut epochs::PartitionDelta, entry: &SignedEntry, sign: i128, id: &[u8]) -> Result<()> {
    let tail = skip_ordered_component(id).ok_or_else(corrupt_document)?;
    if !tail.is_empty() { return Err(corrupt_document()); }
    let expiry = i64::from_be_bytes(*entry.payload.last_chunk::<8>().ok_or_else(corrupt_document)?);
    if epochs_step::expiry_is_bounded(expiry) { *delta.expiries.entry(expiry).or_default() += sign; }
    delta.corpus.documents += sign;
    delta.corpus.length += corpus_step::signed_length(sign, entry.summary.length);
    Ok(())
}

fn count_posting(delta: &mut epochs::PartitionDelta, sign: i128, term_and_id: &[u8]) -> Result<()> {
    let (term, id) = split_ordered_component(term_and_id).ok_or_else(corrupt_posting)?;
    let tail = skip_ordered_component(id).ok_or_else(corrupt_posting)?;
    if !epochs_step::posting_key_valid(term.is_empty(), tail.is_empty()) { return Err(corrupt_posting()); }
    *delta.corpus.frequencies.entry(term).or_default() += sign;
    Ok(())
}

/// Drops the counts of a place that both signs leave as they were. False if nothing is left of the place.
fn net(delta: &mut epochs::PartitionDelta) -> bool {
    delta.corpus.frequencies.retain(|_, change| corpus_step::is_change(*change));
    delta.expiries.retain(|_, change| corpus_step::is_change(*change));
    epochs_step::corpus_change_nonempty(delta.corpus.documents, delta.corpus.length, delta.corpus.frequencies.is_empty(), delta.expiries.is_empty())
}

pub fn corrupt_document() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A text section has an invalid document entry")
}

pub fn corrupt_posting() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "A text section has an invalid posting")
}

/// A restricted scorer requires complete, funded evidence for its exact corpus.
pub fn text_corpus_admission_error(access: RowAccess, error: Anomaly) -> Anomaly {
    if access != RowAccess::All && (error.code == rtdb_index::errors::SECTION_MISSING
        || error.is_memory_exhausted())
    {
        let kind = Kind::Unsupported(UnsupportedKind::Unsupported);
        return Anomaly::from_code(kind.code(), "Exact ranked text statistics cannot be admitted for this row visibility")
            .with_context("feature", "row-visibility".into());
    }
    error
}

#[cfg(test)]
mod tests {
    use super::*;
    use epochs::CorpusDelta;
    use rtdb_index::projection::VersionId;
    use rtdb_storage_encoding::index_key::{ordered_bytes, ordered_component};

    fn corpus_entry(place: &[u8], term: Option<&[u8]>, sign: Sign, length: i64) -> SignedEntry {
        let version = VersionId { iid: [1; 16], system_from: 7, version: 0, ordinal: 1 };
        let mut key = ordered_component(place);
        key.push(if term.is_some() { TEXT_TERM } else { TEXT_DOCUMENT });
        if let Some(term) = term { ordered_bytes(term, &mut key); }
        ordered_bytes(b"row", &mut key);
        version.encode(&mut key);
        ValidSlice { from: 0, to: i64::MAX }.append(&mut key);
        SignedEntry {
            key, version, at: 7, time: 7, sign, payload: i64::MAX.to_be_bytes().to_vec(),
            summary: rtdb_index::section::Summary { rows: 1, length, sums: Vec::new() },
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

    #[test]
    fn both_corpus_entry_kinds_require_one_complete_escaped_row_id() {
        let entry = corpus_entry(b"home", None, Sign::Plus, 7);
        for kind in [TEXT_DOCUMENT, TEXT_TERM] {
            let mut prefix = vec![kind];
            if kind == TEXT_TERM { ordered_bytes(b"word", &mut prefix); }
            for id in [b"row".as_slice(), b"row\0", b"row\0\x02", b"row\0\xFF", b"row\0\x01extra"] {
                let mut delta = epochs::PartitionDelta::default();
                let key = [prefix.as_slice(), id].concat();
                let error = count_part(&mut delta, &entry, 1, &key).unwrap_err();
                let expected = if kind == TEXT_TERM { corrupt_posting() } else { corrupt_document() };
                assert_eq!(error.code, expected.code);
                assert_eq!(error.message, expected.message);
                assert_eq!(delta, epochs::PartitionDelta::default());
            }
            let mut delta = epochs::PartitionDelta::default();
            ordered_bytes(b"r\0o\0w", &mut prefix);
            count_part(&mut delta, &entry, 1, &prefix).unwrap();
            if kind == TEXT_DOCUMENT {
                assert_eq!((delta.corpus.documents, delta.corpus.length), (1, 7));
            } else {
                assert_eq!(delta.corpus.frequencies, BTreeMap::from([(b"word".to_vec(), 1)]));
            }
        }
    }

    #[test]
    fn unfunded_or_incomplete_scoped_corpus_refuses_row_visibility() {
        let scoped = RowAccess::Hidden;
        for error in [
            Anomaly::from_code(Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted).code(), "a section exceeds the budget"),
            Anomaly::from_code(rtdb_index::errors::SECTION_MISSING, "a section has no coverage"),
        ] {
            let refused = text_corpus_admission_error(scoped, error.clone());
            assert!(refused.is(&Kind::Unsupported(UnsupportedKind::Unsupported)));
            assert_eq!(refused.context.get("feature").and_then(|feature| feature.as_str()), Some("row-visibility"));
            assert_eq!(text_corpus_admission_error(RowAccess::All, error.clone()).code, error.code);
        }
    }
}
