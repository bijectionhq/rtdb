//! Per-owner full-text search index on the shared packed [`rtdb_fold_persisted::cow_tree`] (Format 17).
//!
//! Each owner trie builds one immutable packed single-object `CowTree` storing postings keyed by
//! `(column_index: u16, term: utf8)` with corpus-independent `(max_tf, min_len)` subtree summaries.
//! Receipts carry only the root reference and specification digest — never corpus document or token counts.
//! Behavioural spec: `dev/doc/fts.allium`.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_blob::key::ObjectKey;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::FundedBatch;
use rtdb_fold_persisted::{
    cow_tree::{self, Edit, PackedPageStore, ResidencyPageReader, Summary},
    derived::CancelCheck,
};
use rtdb_format::{
    batch::EventBatch,
    cow_page::{RootRef, Row},
    event::PutText,
};
use rtdb_text::Analyzer;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
    time::{EventOp, TemporalBounds},
};
use sha2::{Digest, Sha256};

use rtdb_text::score::{RankScorer, stored_length};

/// The single persisted search format: per-owner packed `CowTree` with corpus-independent summaries.
pub const FORMAT_VERSION: i32 = 17;


const TRAILER_MAGIC: &[u8; 8] = b"RTDBSRCH";
const RECEIPT_MAGIC: &[u8; 8] = b"RTDBSR17";

/// Corpus-independent subtree impact summary `(max_tf: u32, min_len: u32)` for search `CowTree` nodes.
#[derive(Clone, Copy, Debug, Default)]
pub struct SearchSummary;

impl SearchSummary {
    pub fn decode(bytes: &[u8]) -> Result<(u32, u32)> {
        if bytes.is_empty() {
            return Ok((0, u32::MAX));
        }
        if bytes.len() != 8 {
            return Err(corrupt("Malformed search CowTree summary width"));
        }
        let max_tf = u32::from_be_bytes(bytes[..4].try_into().unwrap());
        let min_len = u32::from_be_bytes(bytes[4..8].try_into().unwrap());
        Ok((max_tf, min_len))
    }

    pub fn encode(max_tf: u32, min_len: u32) -> Vec<u8> {
        let mut out = Vec::with_capacity(8);
        out.extend_from_slice(&max_tf.to_be_bytes());
        out.extend_from_slice(&min_len.to_be_bytes());
        out
    }
}

impl Summary for SearchSummary {
    fn leaf(&self, rows: &[Row]) -> Vec<u8> {
        let (mut max_tf, mut min_len) = (0u32, u32::MAX);
        for row in rows {
            if let Ok(header) = TermLeafHeader::decode(&row.value) {
                (max_tf, min_len) = crate::rank_windows::extend_impact(
                    max_tf,
                    min_len,
                    header.max_tf,
                    header.min_len,
                );
            }
        }
        Self::encode(max_tf, min_len)
    }

    fn branch(&self, children: &[&[u8]]) -> Vec<u8> {
        let (mut max_tf, mut min_len) = (0u32, u32::MAX);
        for child in children {
            if let Ok((tf, len)) = Self::decode(child) {
                (max_tf, min_len) = crate::rank_windows::extend_impact(max_tf, min_len, tf, len);
            }
        }
        Self::encode(max_tf, min_len)
    }
}

/// Header at the start of every `(column_idx, term)` leaf value.
///
/// `doc_freq` is the leaf posting count read solely for intersection ordering and `OverBudget` decline;
/// it is never passed into any scorer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TermLeafHeader {
    pub doc_freq: u32,
    pub max_tf: u32,
    pub min_len: u32,
}

impl TermLeafHeader {
    pub const ENCODED_LEN: usize = 12;

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.doc_freq.to_be_bytes());
        out.extend_from_slice(&self.max_tf.to_be_bytes());
        out.extend_from_slice(&self.min_len.to_be_bytes());
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < Self::ENCODED_LEN {
            return Err(corrupt("Truncated search term leaf header"));
        }
        Ok(Self {
            doc_freq: u32::from_be_bytes(bytes[0..4].try_into().unwrap()),
            max_tf: u32::from_be_bytes(bytes[4..8].try_into().unwrap()),
            min_len: u32::from_be_bytes(bytes[8..12].try_into().unwrap()),
        })
    }
}

/// One indexed event posting for a `(column_idx, term)` pair inside an owner trie.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Posting {
    pub iid: Iid,
    pub system_from: i64,
    pub valid_from: i64,
    pub valid_to: i64,
    pub tf: u32,
    pub stored_len: u32,
    pub positions: Vec<u32>,
}

impl Posting {
    const FIXED_LEN: usize = 16 + 8 + 8 + 8 + 4 + 4 + 4;

    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.iid.0);
        out.extend_from_slice(&self.system_from.to_be_bytes());
        out.extend_from_slice(&self.valid_from.to_be_bytes());
        out.extend_from_slice(&self.valid_to.to_be_bytes());
        out.extend_from_slice(&self.tf.to_be_bytes());
        out.extend_from_slice(&self.stored_len.to_be_bytes());
        out.extend_from_slice(&(self.positions.len() as u32).to_be_bytes());
        for &pos in &self.positions {
            out.extend_from_slice(&pos.to_be_bytes());
        }
    }

    fn decode(input: &mut &[u8]) -> Result<Self> {
        if input.len() < Self::FIXED_LEN {
            return Err(corrupt("Truncated search posting record"));
        }
        let iid = Iid(input[0..16].try_into().unwrap());
        let system_from = i64::from_be_bytes(input[16..24].try_into().unwrap());
        let valid_from = i64::from_be_bytes(input[24..32].try_into().unwrap());
        let valid_to = i64::from_be_bytes(input[32..40].try_into().unwrap());
        let tf = u32::from_be_bytes(input[40..44].try_into().unwrap());
        let stored_len = u32::from_be_bytes(input[44..48].try_into().unwrap());
        let pos_len = u32::from_be_bytes(input[48..52].try_into().unwrap()) as usize;
        *input = &input[Self::FIXED_LEN..];
        let pos_bytes = pos_len
            .checked_mul(4)
            .ok_or_else(|| corrupt("Overflow in search posting positions length"))?;
        if input.len() < pos_bytes {
            return Err(corrupt("Truncated search posting positions"));
        }
        let mut positions = Vec::with_capacity(pos_len);
        for chunk in input[..pos_bytes].chunks_exact(4) {
            positions.push(u32::from_be_bytes(chunk.try_into().unwrap()));
        }
        *input = &input[pos_bytes..];
        Ok(Self {
            iid,
            system_from,
            valid_from,
            valid_to,
            tf,
            stored_len,
            positions,
        })
    }
}

/// Opaque receipt stored on `DerivedRecord` for a Format 17 packed search `CowTree`.
///
/// Carries only the `CowTree` root reference and the declaration specification digest — zero corpus counts.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchReceipt {
    pub root: Option<RootRef>,
    pub spec_digest: [u8; 32],
}

impl SearchReceipt {
    pub fn encode(&self) -> Vec<u8> {
        let root_bytes = self.root.as_ref().map(RootRef::encode);
        let extra = root_bytes.as_ref().map_or(0, Vec::len);
        let mut out = Vec::with_capacity(8 + 4 + 32 + 1 + extra);
        out.extend_from_slice(RECEIPT_MAGIC);
        out.extend_from_slice(&(FORMAT_VERSION as u32).to_be_bytes());
        out.extend_from_slice(&self.spec_digest);
        match root_bytes {
            None => out.push(0),
            Some(bytes) => {
                out.push(1);
                out.extend_from_slice(&bytes);
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let rest = bytes
            .strip_prefix(RECEIPT_MAGIC)
            .ok_or_else(|| corrupt("Invalid Format 17 search receipt magic"))?;
        if rest.len() < 4 + 32 + 1 {
            return Err(corrupt("Truncated Format 17 search receipt"));
        }
        let format = u32::from_be_bytes(rest[0..4].try_into().unwrap());
        if format != FORMAT_VERSION as u32 {
            return Err(corrupt(&format!(
                "Unsupported search receipt format {format}; expected {FORMAT_VERSION}"
            )));
        }
        let spec_digest: [u8; 32] = rest[4..36].try_into().unwrap();
        let root = match rest[36] {
            0 if rest.len() == 37 => None,
            1 => Some(RootRef::decode(&rest[37..])?),
            _ => return Err(corrupt("Malformed Format 17 search receipt root flag")),
        };
        Ok(Self { root, spec_digest })
    }
}

/// Computes the deterministic SHA-256 specification digest for a search declaration's columns and spec bytes.
pub fn spec_digest(columns: &[String], spec_bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(&(columns.len() as u32).to_be_bytes());
    for col in columns {
        hasher.update(&(col.len() as u32).to_be_bytes());
        hasher.update(col.as_bytes());
    }
    hasher.update(&(spec_bytes.len() as u32).to_be_bytes());
    hasher.update(spec_bytes);
    hasher.finalize().into()
}

/// Computes the query-time BM25 upper bound for one term from corpus-independent `(max_tf, min_len)`.
///
/// Always computed at read time from the query scorer's `Statistics::Unit | Supplied`, never stored.
pub fn term_bound(scorer: &RankScorer, term_index: usize, max_tf: u32, min_len: u32) -> f64 {
    scorer.term_bound(term_index, max_tf, min_len)
}

/// Encodes a `(column_idx, term)` `CowTree` key.
pub fn term_key(column_idx: u16, term: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + term.len());
    key.extend_from_slice(&column_idx.to_be_bytes());
    key.extend_from_slice(term.as_bytes());
    key
}

fn term_key_upper(column_idx: u16, term: &str) -> Vec<u8> {
    let mut key = term_key(column_idx, term);
    key.push(0);
    key
}

fn encode_leaf_value(postings: &[Posting]) -> Vec<u8> {
    let (mut max_tf, mut min_len) = (0u32, u32::MAX);
    for posting in postings {
        (max_tf, min_len) =
            crate::rank_windows::extend_impact(max_tf, min_len, posting.tf, posting.stored_len);
    }
    let header = TermLeafHeader {
        doc_freq: u32::try_from(postings.len()).unwrap_or(u32::MAX),
        max_tf,
        min_len,
    };
    let mut out = Vec::with_capacity(
        TermLeafHeader::ENCODED_LEN + postings.len() * (Posting::FIXED_LEN + 8),
    );
    header.encode(&mut out);
    for posting in postings {
        posting.encode(&mut out);
    }
    out
}

fn decode_leaf_value(bytes: &[u8]) -> Result<(TermLeafHeader, Vec<Posting>)> {
    let header = TermLeafHeader::decode(bytes)?;
    let mut rest = &bytes[TermLeafHeader::ENCODED_LEN..];
    if header.doc_freq as usize > rest.len() / Posting::FIXED_LEN {
        return Err(corrupt("Search term posting count exceeds the leaf value"));
    }
    let mut postings = Vec::with_capacity(header.doc_freq as usize);
    for _ in 0..header.doc_freq {
        postings.push(Posting::decode(&mut rest)?);
    }
    if !rest.is_empty() {
        return Err(corrupt("Trailing bytes in search term leaf value"));
    }
    Ok((header, postings))
}

/// Builds a Format 17 packed single-object `CowTree` and its corpus-free [`SearchReceipt`] from one owner's event pages.
pub async fn build_packed_search_tree(
    columns: &[String],
    spec_bytes: &[u8],
    analyzer: Analyzer,
    pages: &[(u32, FundedBatch)],
    memory: &Arc<MemoryBudget>,
    cancellation: &dyn CancelCheck,
) -> Result<(Vec<u8>, SearchReceipt)> {
    let mut inverted: BTreeMap<(u16, String), Vec<Posting>> = BTreeMap::new();
    for (_page_no, owned) in pages {
        if cancellation.is_cancelled() {
            return Err(Anomaly::from_code(crate::errors::CANCELLED, "Search build cancelled"));
        }
        let events = EventBatch::new(owned.as_record_batch().clone())?;
        for row_idx in 0..events.len() {
            if row_idx % 256 == 0 && cancellation.is_cancelled() {
                return Err(Anomaly::from_code(crate::errors::CANCELLED, "Search build cancelled"));
            }
            let event = events.borrow_event(row_idx)?;
            let header = event.header();
            if header.op != EventOp::Put {
                continue;
            }
            for (col_idx, col_name) in columns.iter().enumerate() {
                let PutText::Utf8(text) = event.put_text(col_name)? else {
                    continue;
                };
                let mut total_tokens: usize = 0;
                let mut term_positions: BTreeMap<String, Vec<u32>> = BTreeMap::new();
                analyzer.visit_tokens(text, |token| {
                    let pos = u32::try_from(total_tokens).unwrap_or(u32::MAX);
                    total_tokens = total_tokens.saturating_add(1);
                    term_positions.entry(token.to_owned()).or_default().push(pos);
                });
                if total_tokens == 0 {
                    continue;
                }
                let doc_len = stored_length(total_tokens);
                let col_u16 = u16::try_from(col_idx)
                    .map_err(|_| corrupt("Search column index exceeds u16"))?;
                for (term, positions) in term_positions {
                    let tf = u32::try_from(positions.len()).unwrap_or(u32::MAX);
                    inverted.entry((col_u16, term)).or_default().push(Posting {
                        iid: header.iid,
                        system_from: header.system_from.0,
                        valid_from: header.valid_time.lower().0,
                        valid_to: header.valid_time.upper().0,
                        tf,
                        stored_len: doc_len,
                        positions,
                    });
                }
            }
        }
    }

    let edits: Vec<Edit> = inverted
        .into_iter()
        .map(|((col_idx, term), postings)| {
            Edit::Put(Row {
                key: term_key(col_idx, &term),
                value: encode_leaf_value(&postings),
            })
        })
        .collect();

    let packed = PackedPageStore::default();
    let root = cow_tree::apply(&packed, None, edits, &SearchSummary, memory).await?;
    let mut object_bytes = packed.into_bytes();
    object_bytes.extend_from_slice(TRAILER_MAGIC);
    object_bytes.extend_from_slice(&(FORMAT_VERSION as u32).to_be_bytes());
    let receipt = SearchReceipt {
        root,
        spec_digest: spec_digest(columns, spec_bytes),
    };
    Ok((object_bytes, receipt))
}

/// Decoded postings keep their query allowance until the owner has been evaluated.
pub struct TermPostings {
    pub header: TermLeafHeader,
    pub postings: Vec<Posting>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

/// Reads the postings for `(column_idx, term)` from a Format 17 packed search `CowTree` through node [`BufferPool`].
pub async fn read_term_postings(
    residency: &Arc<BufferPool>,
    object: ObjectKey,
    root: &RootRef,
    column_idx: u16,
    term: &str,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<TermPostings>> {
    let reader = ResidencyPageReader::new(Arc::clone(residency), object);
    let key = term_key(column_idx, term);
    let upper = term_key_upper(column_idx, term);
    let rows = cow_tree::scan(&reader, root, key.clone()..upper, memory).await?;
    let Some(row) = rows.into_iter().find(|r| r.key == key) else {
        return Ok(None);
    };
    let header = TermLeafHeader::decode(&row.value)?;
    let reservation = memory.reserve(row.value.len().saturating_mul(2)
        .saturating_add((header.doc_freq as usize).saturating_mul(size_of::<Posting>())))?;
    let (header, postings) = decode_leaf_value(&row.value)?;
    Ok(Some(TermPostings { header, postings, _reservation: reservation }))
}

/// Reads only the [`TermLeafHeader`] for `(column_idx, term)` (useful for `doc_freq` intersection ordering and `OverBudget` checks).
pub async fn read_term_header(
    residency: &Arc<BufferPool>,
    object: ObjectKey,
    root: &RootRef,
    column_idx: u16,
    term: &str,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<TermLeafHeader>> {
    let reader = ResidencyPageReader::new(Arc::clone(residency), object);
    let key = term_key(column_idx, term);
    let upper = term_key_upper(column_idx, term);
    let rows = cow_tree::scan(&reader, root, key.clone()..upper, memory).await?;
    let Some(row) = rows.into_iter().find(|r| r.key == key) else {
        return Ok(None);
    };
    Ok(Some(TermLeafHeader::decode(&row.value)?))
}

/// Returns true iff `postings_by_term` contain consecutive token positions matching a phrase.
pub fn match_phrase(postings_by_term: &[&Posting]) -> bool {
    let Some((first, rest)) = postings_by_term.split_first() else {
        return false;
    };
    if rest.is_empty() {
        return !first.positions.is_empty();
    }
    first.positions.iter().any(|&start| {
        rest.iter().enumerate().all(|(offset, posting)| {
            start
                .checked_add((offset + 1) as u32)
                .is_some_and(|expected| posting.positions.binary_search(&expected).is_ok())
        })
    })
}

/// Conservative temporal check: an event can be visible only if its own valid and system intervals overlap `bounds`.
pub fn posting_meets_bounds(posting: &Posting, bounds: TemporalBounds) -> bool {
    posting.valid_from < bounds.valid_time.upper().0
        && posting.valid_to > bounds.valid_time.lower().0
        && posting.system_from < bounds.system_time.upper().0
}

fn corrupt(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_FILE, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::{batch::owned_event_batch, event::{StoredEvent, StoredOperation}};
    use rtdb_text::query::Query;
    use rtdb_text::score::{Corpus, Scorer, Statistics};
    use rtdb_value::{
        ordered::StructFields,
        time::Interval,
        timestamp::Timestamp,
        value::Value,
    };

    fn make_batch(docs: &[(u8, &str)]) -> FundedBatch {
        let mut events = Vec::with_capacity(docs.len());
        for (idx, &(iid_byte, body)) in docs.iter().enumerate() {
            let mut fields = StructFields::new();
            fields.insert("_id".to_owned(), Value::I64(idx as i64));
            fields.insert("body".to_owned(), Value::Utf8(body.to_owned()));
            events.push(StoredEvent {
                position: None,
                origin: None,
                commit_position: 0,
                entity_key: None,
                iid: Iid([iid_byte; 16]),
                system_from: Timestamp(10 + idx as i64),
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(fields),
                recency: None,
            });
        }
        let put_schema = StructFields::from([
            ("_id".to_owned(), rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::I64)),
            ("body".to_owned(), rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8)),
        ]);
        owned_event_batch(&events, Some(put_schema), true, &MemoryBudget::new(16 << 20)).unwrap()
    }

    #[tokio::test]
    async fn format_17_packed_cow_tree_round_trips_through_node_residency_with_no_corpus_counts() {
        let memory = MemoryBudget::new(16 << 20);
        let columns = vec!["body".to_owned()];
        let spec_bytes = crate::plugin::SearchSpec {
            analyzer: Analyzer::Simple,
            history: false,
        }
        .encode();
        let batch = make_batch(&[
            (1, "quick brown fox"),
            (2, "brown fox jumps fox"),
            (3, "lazy dog"),
        ]);

        let (bytes, receipt) = build_packed_search_tree(
            &columns,
            &spec_bytes,
            Analyzer::Simple,
            &[(0, batch)],
            &memory,
            &rtdb_fold_persisted::derived::CancelFlag::new(),
        )
        .await
        .unwrap();

        let encoded_receipt = receipt.encode();
        let decoded_receipt = SearchReceipt::decode(&encoded_receipt).unwrap();
        assert_eq!(decoded_receipt, receipt);
        assert_eq!(decoded_receipt.spec_digest, spec_digest(&columns, &spec_bytes));
        let root = decoded_receipt.root.as_ref().expect("non-empty tree");

        let (summary_max_tf, summary_min_len) = SearchSummary::decode(&root.summary).unwrap();
        assert_eq!(summary_max_tf, 2);
        assert_eq!(summary_min_len, stored_length(2));

        let store = rtdb_unit_store::memory::writer();
        let object = ObjectKey::new(
            "~objects/tables/docs/artefacts/l00-rc-b01/search/d1/00000000000000000000000000000001.17",
        )
        .unwrap();
        let name = rtdb_unit_store::unit_name::UnitName::new(object.clone()).unwrap();
        store.put_unit(&name, rtdb_columnar::page_layout::ObjectForm::Opaque, bytes.into()).await.unwrap();
        let residency = Arc::new(BufferPool::new(store, 4 << 20, rtdb_effects::system::monotonic()));

        let TermPostings { header: fox_header, postings: fox_postings, .. } =
            read_term_postings(&residency, object.clone(), root, 0, "fox", &memory)
                .await
                .unwrap()
                .expect("fox postings");
        assert_eq!(fox_header.doc_freq, 2);
        assert_eq!(fox_header.max_tf, 2);
        assert_eq!(fox_header.min_len, stored_length(3));
        assert_eq!(fox_postings.len(), 2);
        assert_eq!(fox_postings[0].iid, Iid([1; 16]));
        assert_eq!(fox_postings[0].positions, vec![2]);
        assert_eq!(fox_postings[1].iid, Iid([2; 16]));
        assert_eq!(fox_postings[1].positions, vec![1, 3]);

        let TermPostings { postings: brown_postings, .. } =
            read_term_postings(&residency, object.clone(), root, 0, "brown", &memory)
                .await
                .unwrap()
                .expect("brown postings");
        assert!(match_phrase(&[&brown_postings[0], &fox_postings[0]]));
        assert!(match_phrase(&[&brown_postings[1], &fox_postings[1]]));
        assert!(!match_phrase(&[&fox_postings[0], &brown_postings[0]]));

        assert!(
            read_term_postings(&residency, object, root, 0, "absent", &memory)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn search_summary_merges_corpus_independently_and_term_bound_computes_at_read_time() {
        let left = SearchSummary::encode(3, 12);
        let right = SearchSummary::encode(7, 5);
        let merged = SearchSummary.branch(&[&left, &right]);
        assert_eq!(SearchSummary::decode(&merged).unwrap(), (7, 5));

        let query = Query::parse("fox").unwrap();
        let unit_scorer = Arc::new(Scorer::new(query.clone(), Statistics::Unit))
            .for_ranking()
            .unwrap();
        assert_eq!(
            term_bound(&unit_scorer, 0, 7, 5),
            unit_scorer.term_bound(0, 7, 5)
        );

        let corpus = Corpus {
            documents: 100,
            tokens: 1_000,
            frequencies: BTreeMap::from([("fox".to_owned(), 10)]),
        };
        let supplied_scorer = Arc::new(Scorer::new(query, Statistics::Corpus(&corpus)))
            .for_ranking()
            .unwrap();
        assert_eq!(
            term_bound(&supplied_scorer, 0, 7, 5),
            supplied_scorer.term_bound(0, 7, 5)
        );
    }

    #[test]
    fn search_receipt_refuses_legacy_formats_and_corrupt_magic() {
        let mut legacy = Vec::new();
        legacy.extend_from_slice(RECEIPT_MAGIC);
        legacy.extend_from_slice(&16u32.to_be_bytes());
        legacy.extend_from_slice(&[0u8; 32]);
        legacy.push(0);
        assert!(SearchReceipt::decode(&legacy).is_err());
        assert!(SearchReceipt::decode(b"bad-receipt").is_err());
    }
}
