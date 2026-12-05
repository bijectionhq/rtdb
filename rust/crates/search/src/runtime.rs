//! A node's shared search state: what scans and the lane reuse across queries, jobs and databases.

use rtdb_unit_store::artefact_io::{ArtefactStager, stage_blocking};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use arrow_array::{Array, BooleanArray, Float64Array, Int64Array, LargeListArray, StringArray, UInt32Array,
    builder::{Float64Builder, Int64Builder, LargeListBuilder, StringBuilder, UInt32Builder}, cast::AsArray, types::UInt32Type};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use async_lock::OnceCell;
use event_listener::Event;
use parking_lot::Mutex;
use rtdb_columnar::OwnedBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_persisted::search::{PreparedSearchDelta, SearchDelta, ServingSearch};
use rtdb_format::data::{PutText, PutTextColumn};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_query::DatabaseSnapshot;
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::instant_text::Instant;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use crate::{SearchAccelerator, SearchArtefacts, SearchDefinition, SearchFile, definitions_in};

/// Entries are evicted least recently used first, once the weight of the rest exceeds the limit.
struct Bounded<K, V> { entries: BTreeMap<K, (V, u64, usize)>, clock: u64, weight: usize, limit: usize }

impl<K: Ord + Clone, V: Clone> Bounded<K, V> {
    fn new(limit: usize) -> Self { Self { entries: BTreeMap::new(), clock: 0, weight: 0, limit } }
    fn get(&mut self, key: &K) -> Option<V> {
        self.clock += 1;
        let clock = self.clock;
        self.entries.get_mut(key).map(|(value, used, _)| { *used = clock; value.clone() })
    }
    fn insert(&mut self, key: K, value: V, weight: usize) {
        self.clock += 1;
        if let Some((_, _, previous)) = self.entries.insert(key, (value, self.clock, weight)) { self.weight -= previous; }
        self.weight += weight;
        while self.weight > self.limit && self.entries.len() > 1 {
            self.evict_oldest();
        }
    }
    fn evict_oldest(&mut self) -> bool { self.evict_oldest_except(None) }

    fn evict_oldest_except(&mut self, excluded: Option<&K>) -> bool {
        let Some(oldest) = self.entries.iter().filter(|(key, _)| excluded != Some(*key))
            .min_by_key(|(_, (_, used, _))| *used).map(|(key, _)| key.clone()) else { return false; };
        self.remove(&oldest);
        true
    }
    fn remove(&mut self, key: &K) { if let Some((_, _, weight)) = self.entries.remove(key) { self.weight -= weight; } }
    fn clear(&mut self) { self.entries.clear(); self.weight = 0; }
}

/// A bounded cache whose entries hold reservations against a residency budget of their own.
struct ResidentCache<K, V> { entries: Mutex<Bounded<K, V>>, residency: Arc<MemoryBudget> }

impl<K: Ord + Clone, V: Clone> ResidentCache<K, V> {
    fn new(bytes: usize) -> Self { Self { entries: Mutex::new(Bounded::new(bytes)), residency: MemoryBudget::new(bytes) } }

    /// Reserves `bytes` of residency, evicting the least recently used entries other than `keep` until it fits.
    fn reserve(&self, bytes: usize, keep: Option<&K>) -> Option<Arc<MemoryReservation>> {
        let mut entries = self.entries.lock();
        loop {
            if let Ok(reservation) = self.residency.reserve(bytes) { return Some(reservation); }
            if !entries.evict_oldest_except(keep) { return None; }
        }
    }
}

const LIVE_POSTING_BYTES: usize = 64 << 20;
const MATCH_SET_BYTES: usize = 64 << 20;
const LIVE_PAGE_ROWS: u32 = 1024;

type DefinitionKey = (String, Vec<(Option<(i64, i64)>, Option<i64>)>);

/// A recorded search file a scan could not read, awaiting the lane's check; its owner is the trie or partition group the file was built over.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Suspect { pub database: String, pub table: rtdb_value::id::TableRef, pub owner: rtdb_columnar::object_keys::ArtefactOwner, pub artefact_id: rtdb_columnar::object_keys::ArtefactId, pub version: i64 }

/// The recorded files, logical runs and term directories scans could not read, which each database's lane waits on and repairs.
#[derive(Default)]
pub struct Repairs {
    files: Mutex<BTreeSet<Suspect>>,
    runs: Mutex<BTreeSet<(String, rtdb_value::id::TableRef, [u8; 32])>>,
    term_directories: Mutex<BTreeSet<(String, rtdb_value::id::TableRef, rtdb_columnar::object_keys::ArtefactId, i64)>>,
    reported: Mutex<BTreeMap<String, Arc<RepairSignal>>>,
}

#[derive(Default)]
struct RepairSignal {
    pending: AtomicBool,
    changed: Event,
}

impl RepairSignal {
    fn report(&self) {
        self.pending.store(true, Ordering::Release);
        self.changed.notify(usize::MAX);
    }

    async fn wait(&self) {
        loop {
            let changed = self.changed.listen();
            if self.pending.swap(false, Ordering::AcqRel) { return; }
            changed.await;
        }
    }
}

impl Repairs {
    /// Hands a recorded file a scan could not read to the database's lane.
    pub fn report(&self, suspect: Suspect) {
        let database = suspect.database.clone();
        if self.files.lock().insert(suspect) { self.notifier(&database).report(); }
    }
    pub fn suspects(&self, database: &str) -> Vec<Suspect> { self.files.lock().iter().filter(|suspect| suspect.database == database).cloned().collect() }
    pub fn is_suspect(&self, suspect: &Suspect) -> bool { self.files.lock().contains(suspect) }
    pub fn clear(&self, suspect: &Suspect) { self.files.lock().remove(suspect); }

    pub(crate) fn report_run(&self, database: &str, table: &rtdb_value::id::TableRef,
        run: &rtdb_format::log::proto::SearchRun, error: &rtdb_value::error::Anomaly) {
        if !FileError::from_anomaly(error.clone()).needs_repair() { return; }
        if let Ok(id) = run.identity() {
            self.mark_run(database, table, id);
        }
    }

    pub(crate) fn mark_run(&self, database: &str, table: &rtdb_value::id::TableRef, id: [u8; 32]) {
        let mut runs = self.runs.lock();
        if runs.len() < 1024 && runs.insert((database.to_owned(), table.clone(), id)) {
            self.notifier(database).report();
        }
    }

    pub(crate) fn runs(&self, database: &str) -> Vec<(rtdb_value::id::TableRef, [u8; 32])> {
        self.runs.lock().iter().filter(|(name, _, _)| name == database).map(|(_, table, id)| (table.clone(), *id)).collect()
    }

    pub(crate) fn clear_run(&self, database: &str, table: &rtdb_value::id::TableRef, id: [u8; 32]) {
        self.runs.lock().remove(&(database.to_owned(), table.clone(), id));
    }

    fn mark_term_directory(&self, database: &str, table: &rtdb_value::id::TableRef, id: &rtdb_columnar::object_keys::ArtefactId, version: i64) {
        let mut directories = self.term_directories.lock();
        if directories.len() < 1024 && directories.insert((database.to_owned(), table.clone(), id.clone(), version)) {
            self.notifier(database).report();
        }
    }

    pub(crate) fn term_directory_suspect(&self, database: &str, table: &rtdb_value::id::TableRef, id: &rtdb_columnar::object_keys::ArtefactId, version: i64) -> bool {
        self.term_directories.lock().contains(&(database.to_owned(), table.clone(), id.clone(), version))
    }

    pub(crate) fn clear_term_directory(&self, database: &str, table: &rtdb_value::id::TableRef, id: &rtdb_columnar::object_keys::ArtefactId, version: i64) {
        self.term_directories.lock().remove(&(database.to_owned(), table.clone(), id.clone(), version));
    }

    fn notifier(&self, database: &str) -> Arc<RepairSignal> { Arc::clone(self.reported.lock().entry(database.to_string()).or_default()) }
    pub async fn reported(&self, database: &str) { self.notifier(database).wait().await }
}

fn visit_live_rows<'a>(segment: &'a rtdb_fold_persisted::live::LiveTable, from: u32, to: u32, column: &str,
    mut visit: impl FnMut(u32, &PutTextColumn<'a>, usize) -> Result<bool>) -> Result<bool> {
    let mut row = from;
    for (batch, start) in segment.batches_from(from) {
        let end = start + (batch.len() - start).min((to - row) as usize);
        let column = batch.view().put_text_column(column);
        for offset in start..end {
            if !visit(row, &column, offset)? { return Ok(false); }
            row += 1;
        }
        if row == to { break; }
    }
    Ok(true)
}

#[derive(Clone, Copy)]
struct LiveText<'a> {
    text: &'a str,
    integer_id: Option<i64>,
}

pub(crate) struct LiveMatchQuery<'a> {
    pub(crate) snapshot: Option<&'a Snapshot>,
    pub(crate) database: &'a str,
    pub(crate) segment: &'a rtdb_fold_persisted::live::LiveTable,
    pub(crate) column: &'a str,
    pub(crate) query: &'a rtdb_text::Query,
    pub(crate) phrases: bool,
}

pub(crate) enum LiveMatch<'a> {
    Posting(&'a LivePostingPage, u32),
    Text(&'a str),
}

impl LiveMatch<'_> {
    pub(crate) fn score(&self, scorer: &rtdb_text::Scorer) -> f64 {
        match *self {
            Self::Posting(page, row) => page.score(row, scorer),
            Self::Text(text) => scorer.bm25_text(text),
        }
    }

    pub(crate) fn integer_id(&self, segment: &rtdb_fold_persisted::live::LiveTable, row: u32) -> Result<Option<i64>> {
        match *self {
            Self::Posting(page, row) => {
                let row = (row - page.first_row) as usize;
                Ok(page.ids.is_valid(row).then(|| page.ids.value(row)))
            }
            Self::Text(_) => {
                let row = segment.row(row)?;
                Ok(crate::lane::integer_sql_id(&row.batch.view().borrow_event(row.row)?))
            }
        }
    }
}

pub(crate) struct LivePostingPage {
    first_row: u32,
    terms: StringArray,
    rows: LargeListArray,
    frequencies: UInt32Array,
    tokens: LargeListArray,
    shared_tokens: bool,
    ids: Int64Array,
    peak_scores: Float64Array,
    peak_ids: Int64Array,
    minimum_id: Option<i64>,
    _reservation: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
}

#[derive(Default)]
struct LiveTermPostings {
    count: usize,
    last_row: Option<usize>,
    next: usize,
}

struct LivePostingInput<'a> {
    segment: &'a rtdb_fold_persisted::live::LiveTable,
    column: &'a str,
    analyzer: rtdb_text::Analyzer,
    from: u32,
    to: u32,
    prepared: Option<(&'a BooleanArray, LargeListArray, std::ops::Range<usize>)>,
}

impl LivePostingPage {
    fn bytes(&self) -> usize {
        self.terms.get_array_memory_size() + self.rows.get_array_memory_size()
            + if self.shared_tokens { self.tokens.nulls().map_or(0, |nulls| nulls.buffer().capacity()) }
              else { self.tokens.get_array_memory_size() }
            + self.peak_scores.get_array_memory_size() + self.peak_ids.get_array_memory_size()
            + self.frequencies.get_array_memory_size() + self.ids.get_array_memory_size() + 256
    }

    fn from_rows(input: LivePostingInput<'_>, available: usize, cancellation: &CancellationToken,
        admit: impl FnOnce(usize) -> Option<Arc<MemoryReservation>>,
    ) -> Result<Option<Self>> {
        let LivePostingInput { segment, column, analyzer, from, to, prepared } = input;
        let mut texts = [None; LIVE_PAGE_ROWS as usize];
        let mut estimated = 16_384 + (to - from) as usize * 128;
        let complete = visit_live_rows(segment, from, to, column, |row, column, offset| {
            if cancellation.is_cancelled() { return Ok(false); }
            if let (event, PutText::Utf8(text)) = column.read(offset)? {
                estimated = estimated.saturating_add(text.len().saturating_mul(96));
                if estimated > available { return Ok(false); }
                texts[(row - from) as usize] = Some(LiveText { text, integer_id: crate::lane::integer_sql_id(&event) });
            }
            Ok(true)
        })?;
        if !complete || estimated > available { return Ok(None); }
        let Some(mut reservation) = admit(estimated) else { return Ok(None); };
        let Some(mut page) = Self::from_text(from, &texts[..(to - from) as usize], analyzer, estimated, cancellation, prepared)?
            else { return Ok(None); };
        let retained = page.bytes();
        if retained > reservation.bytes() { return Ok(None); }
        let retained = Arc::get_mut(&mut reservation).expect("unpublished search page owns its reservation").split_off(retained)?;
        let tokens = rtdb_columnar::retain_array(Arc::new(page.tokens), &retained)?;
        page.tokens = tokens.as_list::<i64>().clone();
        page._reservation = Some(retained);
        Ok(Some(page))
    }

    fn from_text(from: u32, texts: &[Option<LiveText<'_>>], analyzer: rtdb_text::Analyzer,
        available: usize, cancellation: &CancellationToken,
        prepared: Option<(&BooleanArray, LargeListArray, std::ops::Range<usize>)>) -> Result<Option<Self>> {
        let mut builder = prepared.is_none().then(|| LargeListBuilder::new(StringBuilder::new()));
        let mut ids = Vec::with_capacity(texts.len());
        let mut minimum_id: Option<i64> = Some(i64::MAX);
        let mut estimated = 4096 + texts.len() * 32;
        for text in texts {
            if cancellation.is_cancelled() { return Ok(None); }
            if let Some(LiveText { text, integer_id: id }) = *text {
                estimated = estimated.saturating_add(text.len().saturating_mul(48));
                if estimated > available { return Ok(None); }
                minimum_id = minimum_id.zip(id).map(|(left, right)| left.min(right));
                if let Some((present, _, range)) = &prepared {
                    if !present.value(range.start + ids.len()) {
                        return Err(rtdb_value::error::Anomaly::fault("rtdb.search/invalid-delta", "Committed text row has no token sequence"));
                    }
                } else if let Some(builder) = &mut builder {
                    analyzer.append_tokens(text, builder.values());
                    builder.append(true);
                }
                ids.push(Some(id));
            } else {
                if let Some(builder) = &mut builder { builder.append(false); }
                ids.push(None);
            }
        }
        let shared_tokens = prepared.is_some();
        let tokens = if let Some((_, list, _)) = prepared {
            let nulls = ids.iter().any(Option::is_none)
                .then(|| NullBuffer::new(BooleanBuffer::collect_bool(ids.len(), |row| ids[row].is_some())));
            let (field, offsets, values, _) = list.into_parts();
            LargeListArray::new(Arc::new(field.as_ref().clone().with_nullable(true)), offsets, values, nulls)
        } else {
            builder.expect("unprepared page has a token builder").finish()
        };
        let values = tokens.values().as_string::<i32>();
        let token_offsets = tokens.value_offsets();
        let integer_ids = Int64Array::from_iter(ids.iter().map(|id| id.flatten()));
        let mut postings = BTreeMap::<&str, LiveTermPostings>::new();
        for row in 0..tokens.len() {
            if cancellation.is_cancelled() { return Ok(None); }
            if tokens.is_null(row) { continue; }
            for token in token_offsets[row] as usize..token_offsets[row + 1] as usize {
                let term = postings.entry(values.value(token)).or_default();
                if term.last_row != Some(row) {
                    term.count += 1;
                    term.last_row = Some(row);
                }
            }
        }
        if cancellation.is_cancelled() { return Ok(None); }
        let offsets = OffsetBuffer::<i64>::from_lengths(postings.values().map(|term| term.count));
        let len = offsets[postings.len()] as usize;
        if len > available / (2 * size_of::<u32>()) { return Ok(None); }
        let terms = StringArray::from_iter_values(postings.keys().copied());
        let mut rows = vec![0u32; len];
        let mut frequencies = vec![0u32; len];
        for (term, &start) in postings.values_mut().zip(offsets.iter()) {
            term.next = start as usize;
            term.last_row = None;
        }
        for row in 0..tokens.len() {
            if cancellation.is_cancelled() { return Ok(None); }
            if tokens.is_null(row) { continue; }
            for token in token_offsets[row] as usize..token_offsets[row + 1] as usize {
                let term = postings.get_mut(values.value(token)).expect("counted live term");
                if term.last_row != Some(row) {
                    rows[term.next] = from + row as u32;
                    term.next += 1;
                    term.last_row = Some(row);
                }
                frequencies[term.next - 1] += 1;
            }
        }
        drop(postings);

        let mut peak_scores = Float64Builder::with_capacity(terms.len());
        let mut peak_ids = Int64Builder::with_capacity(terms.len());
        for span in offsets.windows(2) {
            if cancellation.is_cancelled() { return Ok(None); }
            let range = span[0] as usize..span[1] as usize;
            let mut peak_score = 0.0;
            let mut peak_id = None;
            for (&row, &frequency) in rows[range.clone()].iter().zip(&frequencies[range]) {
                let score = rtdb_text::unit_term_score(frequency);
                let row = (row - from) as usize;
                let id = integer_ids.is_valid(row).then(|| integer_ids.value(row));
                if score > peak_score {
                    peak_score = score;
                    peak_id = id;
                } else if score == peak_score {
                    peak_id = peak_id.zip(id).map(|(left, right)| left.min(right));
                }
            }
            peak_scores.append_value(peak_score);
            peak_ids.append_option(peak_id);
        }
        let field = Arc::new(Field::new("item", DataType::UInt32, false));
        Ok(Some(Self {
            first_row: from,
            terms,
            rows: LargeListArray::new(field, offsets, Arc::new(UInt32Array::from(rows)), None),
            frequencies: UInt32Array::from(frequencies),
            tokens,
            shared_tokens,
            ids: integer_ids,
            peak_scores: peak_scores.finish(),
            peak_ids: peak_ids.finish(),
            minimum_id,
            _reservation: None,
        }))
    }

    fn term_index(&self, term: &str) -> Option<usize> {
        let mut first = 0;
        let mut end = self.terms.len();
        while first < end {
            let middle = first + (end - first) / 2;
            if self.terms.value(middle) < term { first = middle + 1; } else { end = middle; }
        }
        (first < self.terms.len() && self.terms.value(first) == term).then_some(first)
    }

    fn posting_range(&self, term: &str) -> Option<std::ops::Range<usize>> {
        let index = self.term_index(term)?;
        let offsets = self.rows.value_offsets();
        Some(offsets[index] as usize..offsets[index + 1] as usize)
    }

    fn postings(&self, term: &str) -> Option<&[u32]> {
        let range = self.posting_range(term)?;
        Some(&self.rows.values().as_primitive::<UInt32Type>().values()[range])
    }

    fn score(&self, row: u32, scorer: &rtdb_text::Scorer) -> f64 {
        let offsets = self.tokens.value_offsets();
        let offset = (row - self.first_row) as usize;
        let length = rtdb_text::stored_length((offsets[offset + 1] - offsets[offset]) as usize);
        let rows = self.rows.values().as_primitive::<UInt32Type>().values();
        scorer.query().terms().iter().enumerate().map(|(index, term)| {
            let frequency = self.posting_range(term).and_then(|range| {
                rows[range.clone()].binary_search(&row).ok().map(|offset| self.frequencies.value(range.start + offset))
            }).unwrap_or(0);
            scorer.term_score(index, frequency, length)
        }).fold(-0.0, |total, term| total + term)
    }

    pub(crate) fn bound(&self, matching: &rtdb_text::Query, scoring: &rtdb_text::Query, ordered_ids: bool) -> Option<crate::rank_cutoff::RankKey> {
        if matching.terms().is_empty() || matching.terms().iter().any(|term| self.term_index(term).is_none()) { return None; }
        let score = scoring.terms().iter().filter_map(|term| self.term_index(term))
            .map(|index| self.peak_scores.value(index)).fold(0.0, |left, right| left + right);
        let id = if ordered_ids {
            match scoring.terms() {
                [term] if score > 0.0 => self.term_index(term)
                    .filter(|&index| self.peak_ids.is_valid(index)).map(|index| self.peak_ids.value(index)).or(self.minimum_id),
                _ => self.minimum_id,
            }
        } else { None };
        Some(crate::rank_cutoff::RankKey::integer(score, id))
    }

    pub(crate) fn visit(&self, query: &rtdb_text::Query, phrases: bool,
        mut visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>) -> Result<bool> {
        let Some(mut lists) = query.terms().iter().map(|term| self.postings(term)).collect::<Option<Vec<_>>>() else { return Ok(true); };
        lists.sort_by_key(|rows| rows.len());
        let Some((shortest, rest)) = lists.split_first() else { return Ok(true); };
        for &row in *shortest {
            if !rest.iter().all(|other| other.binary_search(&row).is_ok()) { continue; }
            if phrases && !query.matches_arrow(&self.tokens(row)) { continue; }
            if !visit(row, LiveMatch::Posting(self, row))? { return Ok(false); }
        }
        Ok(true)
    }

    fn tokens(&self, row: u32) -> StringArray {
        let row = (row - self.first_row) as usize;
        let offsets = self.tokens.value_offsets();
        let first = offsets[row] as usize;
        self.tokens.values().as_string::<i32>().slice(first, offsets[row + 1] as usize - first)
    }
}

struct ServingTerms {
    analyzer: rtdb_text::Analyzer,
    batches: BTreeMap<usize, ServingBatch>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

struct ServingBatch {
    _batch: std::sync::Weak<rtdb_fold_persisted::live::IndexBatch>,
    first: u32,
    pages: Arc<[Arc<LivePostingPage>]>,
}

impl ServingTerms {
    fn covered(&self, batch: &rtdb_fold_persisted::live::IndexBatch, row: usize) -> Option<(&LivePostingPage, u32)> {
        let source = self.batches.get(&(std::ptr::from_ref(batch) as usize))?;
        let row = source.first.checked_add(u32::try_from(row).ok()?)?;
        let page = source.pages.get(source.pages.partition_point(|page| {
            page.first_row + page.tokens.len() as u32 <= row
        }))?;
        let offset = row.checked_sub(page.first_row)? as usize;
        page.tokens.is_valid(offset).then_some((page, row))
    }
}

impl rtdb_query_scan::LiveSearchTerms for ServingTerms {
    fn matches(&self, batch: &rtdb_fold_persisted::live::IndexBatch, row: usize, query: &rtdb_text::Query) -> Option<bool> {
        if query.analyzer() != self.analyzer { return None; }
        let (page, row) = self.covered(batch, row)?;
        let matched = !query.terms().is_empty() && query.terms().iter().all(|term| {
            page.postings(term).is_some_and(|rows| rows.binary_search(&row).is_ok())
        }) && (query.phrases().is_empty() || query.matches_arrow(&page.tokens(row)));
        Some(matched)
    }

    fn score(&self, batch: &rtdb_fold_persisted::live::IndexBatch, row: usize, scorer: &rtdb_text::Scorer) -> Option<f64> {
        if scorer.query().analyzer() != self.analyzer { return None; }
        let (page, row) = self.covered(batch, row)?;
        Some(page.score(row, scorer))
    }
}

#[derive(Clone)]
struct ServingColumn {
    segment: std::sync::Weak<rtdb_fold_persisted::live::LiveTable>,
    postings: LivePostings,
}

pub(crate) struct ServingPostings {
    flushed: Option<rtdb_value::position::TransactionKey>,
    columns: BTreeMap<crate::delta::Column, ServingColumn>,
}

impl ServingPostings {
    pub fn prepare(snapshot: &Snapshot, definitions: &[SearchDefinition], budget: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<Self> {
        let columns: BTreeSet<_> = definitions.iter().flat_map(|definition| {
            definition.columns.iter().map(|column| (definition.table.clone(), column.clone(), definition.analyzer))
        }).collect();
        Self::extend(snapshot, columns, None, budget, cancellation)
    }

    fn extend(snapshot: &Snapshot, columns: BTreeSet<crate::delta::Column>,
        commit: Option<(&crate::delta::Delta, &rtdb_fold_persisted::live::StagedWrite)>, budget: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<Self> {
        let flushed = snapshot.live().flushed();
        let previous = snapshot.serving_search::<Self>().filter(|previous| previous.flushed == flushed);
        let mut indexed = if commit.is_some() { Self::preserve(snapshot).columns } else { BTreeMap::new() };
        for key in columns {
            let (table, column, analyzer) = &key;
            let Some(segment) = snapshot.iter_segments(table).next() else { continue; };
            let mut postings = previous.and_then(|previous| previous.columns.get(&key)).map(|entry| entry.postings.clone()).unwrap_or_default();
            let first = match commit {
                Some((_, write)) => segment.row_count().checked_sub(write.tables()[table].row_count() as u32)
                    .filter(|first| *first == postings.rows),
                None => Some(postings.rows),
            };
            let Some(first) = first else { continue; };
            while postings.rows < segment.row_count() {
                if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
                let from = postings.rows;
                let to = from.saturating_add(LIVE_PAGE_ROWS).min(segment.row_count());
                let prepared = commit.map(|(delta, _)| delta.page(&key, (from - first) as usize..(to - first) as usize));
                let input = LivePostingInput { segment, column, analyzer: *analyzer, from, to, prepared };
                let Some(page) = LivePostingPage::from_rows(input, usize::MAX, cancellation,
                    |bytes| budget.reserve(bytes).ok())? else { break; };
                postings.bytes += page._reservation.as_ref().expect("admitted page").bytes();
                postings.pages.push(Arc::new(page));
                postings.rows = to;
            }
            let column = ServingColumn { segment: Arc::downgrade(segment), postings };
            indexed.insert(key, column);
        }
        Ok(Self { flushed, columns: indexed })
    }

    fn preserve(snapshot: &Snapshot) -> Self {
        let flushed = snapshot.live().flushed();
        let columns = snapshot.serving_search::<Self>().filter(|previous| previous.flushed == flushed)
            .into_iter().flat_map(|previous| &previous.columns).filter_map(|(key, entry)| {
                let segment = snapshot.iter_segments(&key.0).next()?;
                Some((key.clone(), ServingColumn { segment: Arc::downgrade(segment), postings: entry.postings.clone() }))
            }).collect();
        Self { flushed, columns }
    }

    fn pages(&self, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, analyzer: rtdb_text::Analyzer) -> Option<(Vec<Arc<LivePostingPage>>, u32)> {
        let entry = self.columns.get(&(segment.table().clone(), column.to_owned(), analyzer))?;
        if !std::ptr::eq(entry.segment.as_ptr(), segment) { return None; }
        Some((entry.postings.pages.clone(), entry.postings.rows))
    }

    pub(crate) fn tokens_for_row(&self, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, analyzer: rtdb_text::Analyzer, row: u32) -> Option<StringArray> {
        let entry = self.columns.get(&(segment.table().clone(), column.to_owned(), analyzer))?;
        if !std::ptr::eq(entry.segment.as_ptr(), segment) || row >= entry.postings.rows { return None; }
        let index = entry.postings.pages.partition_point(|page| page.first_row <= row).checked_sub(1)?;
        let page = &entry.postings.pages[index];
        page.tokens.is_valid((row - page.first_row) as usize).then(|| page.tokens(row))
    }
}

#[derive(Clone, Default)]
struct LivePostings {
    lineage: Option<rtdb_fold_persisted::live::LiveRowProof>,
    rows: u32,
    pages: Vec<Arc<LivePostingPage>>,
    bytes: usize,
}

impl LivePostings {
    fn extend(&mut self, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, analyzer: rtdb_text::Analyzer, cancellation: &CancellationToken,
        mut admit: impl FnMut(usize) -> Option<Arc<MemoryReservation>>,
    ) -> Result<()> {
        let mut from = self.rows;
        while from < segment.row_count() {
            let to = from.saturating_add(LIVE_PAGE_ROWS).min(segment.row_count());
            let remaining = LIVE_POSTING_BYTES.saturating_sub(self.bytes);
            let input = LivePostingInput { segment, column, analyzer, from, to, prepared: None };
            let Some(page) = LivePostingPage::from_rows(input, remaining, cancellation, &mut admit)? else { break; };
            let bytes = page._reservation.as_ref().expect("admitted page").bytes();
            self.pages.push(Arc::new(page));
            self.bytes += bytes;
            from = to;
        }
        self.lineage = Some(segment.row_lineage().proof());
        self.rows = from;
        Ok(())
    }
}

type LiveKey = (String, rtdb_value::id::TableRef, String, rtdb_text::Analyzer, usize);

/// Why a recorded search file could not be used; only a file that is gone or whose bytes are wrong is worth rebuilding.
#[derive(Debug)]
pub enum FileError { Missing, Corrupt(rtdb_value::error::Anomaly), Unavailable(rtdb_value::error::Anomaly) }

impl FileError {
    pub fn needs_repair(&self) -> bool { !matches!(self, Self::Unavailable(_)) }

    pub(crate) fn into_anomaly(self) -> rtdb_value::error::Anomaly {
        match self {
            Self::Missing => rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::NotFound, "rtdb.storage/missing-object", "Search artefact object is missing"),
            Self::Corrupt(error) | Self::Unavailable(error) => error,
        }
    }

    pub(crate) fn from_anomaly(error: rtdb_value::error::Anomaly) -> Self {
        match error.kind {
            Some(rtdb_value::error::AnomalyKind::MissingObject) => Self::Missing,
            Some(rtdb_value::error::AnomalyKind::CorruptObject) => Self::Corrupt(error),
            _ => Self::Unavailable(error),
        }
    }
}

/// A recorded search file that is gone from the object store, reported as the object store reports it.
pub(crate) fn missing_object(key: &str) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::fault("rtdb.storage/missing-object", rtdb_store::error::Error::MissingObject(key.to_owned()).to_string())
        .with_kind(rtdb_value::error::AnomalyKind::MissingObject)
}

pub(crate) fn corrupt_file(message: &str) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::fault("rtdb.search/corrupt-file", message).with_kind(rtdb_value::error::AnomalyKind::CorruptObject)
}

/// An opened file, and the buffer pool it was read through: a pool is one database's storage for as long as it is open.
type OpenedFile = (std::sync::Weak<BufferPool>, Arc<SearchFile>);
type OpenedTreeKey = (usize, ObjectKey, crate::file::TreeLocation);
type OpenedTree = (std::sync::Weak<BufferPool>, Arc<crate::file::TreeFile>);

struct BuiltFiles {
    cache: Bounded<(String, String), OpenedFile>,
    residency: Arc<MemoryBudget>,
}

impl BuiltFiles {
    fn new(bytes: usize) -> Self {
        Self { cache: Bounded::new(bytes), residency: MemoryBudget::new(bytes) }
    }

    fn reserve(&mut self, bytes: usize) -> Option<Arc<MemoryReservation>> {
        let room_for_other_files = self.cache.limit.checked_sub(bytes)?;
        loop {
            if let Ok(reservation) = self.residency.reserve(bytes) { return Some(reservation); }
            let resident_outside_cache = self.residency.used_bytes().saturating_sub(self.cache.weight);
            if resident_outside_cache > room_for_other_files || !self.cache.evict_oldest() {
                return None;
            }
        }
    }
}

/// A trie's search file as a scan reads it: the trie's data file, the identity the file's kept answers go by, the file, and which of its members the trie is.
/// The tries of a partition group share one file, each its own member.
pub struct TrieFile { pub trie: rtdb_columnar::object_keys::TrieKey, pub data: rtdb_store::key::ObjectKey, pub identity: String, pub file: Arc<SearchFile>, pub member: u32 }

pub struct SearchBuild<'a> {
    pub trie: &'a rtdb_columnar::object_keys::TrieKey,
    pub data: &'a ObjectKey,
    pub columns: &'a [String],
    pub analyzer: rtdb_text::Analyzer,
}

pub struct SearchRuntime {
    pub(crate) stager: &'static dyn ArtefactStager,
    write_format: i32,
    search_pages: Arc<crate::file::PageCache>,
    trees: Mutex<Bounded<OpenedTreeKey, OpenedTree>>,
    routing: Mutex<Bounded<crate::accelerate::routing::RoutingKey, Arc<crate::accelerate::routing::TableRouting>>>,
    file_admission: Arc<MemoryBudget>,
    tree_admission: Arc<MemoryBudget>,
    serving_admission: Arc<MemoryBudget>,
    serving_gaps: std::sync::atomic::AtomicU64,
    logical_run_reads: std::sync::atomic::AtomicU64,
    definitions: Mutex<Bounded<DefinitionKey, Arc<Vec<SearchDefinition>>>>,
    live: ResidentCache<LiveKey, Arc<LivePostings>>,
    files: Mutex<Bounded<(String, String), OpenedFile>>,
    built: Arc<Mutex<BuiltFiles>>,
    /// Builds in progress, which a second query for the same file awaits rather than repeats.
    building: Mutex<BTreeMap<(usize, String, String), Arc<OnceCell<Arc<SearchFile>>>>>,
    mapped: Mutex<Bounded<(String, String), OpenedFile>>,
    match_sets: ResidentCache<(String, String, String, rtdb_text::Query), (std::sync::Weak<SearchFile>, Arc<crate::file::MatchSet>)>,
    repairs: Repairs,
}

impl SearchRuntime {
    /// `file_bytes` weights retained recorded files by whole-object or remote metadata size.
    /// Locally built files have half the allowance, and local mappings have 32 times the allowance.
    /// The format 14 page cache has one quarter of the allowance, and the opened tree cache has eight times the allowance for roots and mapped objects.
    pub fn new(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        Self::with_format(file_bytes, crate::file::FORMAT_VERSION, stager)
    }

    pub fn with_tree_files(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> { Self::with_format(file_bytes, crate::file::TREE_FORMAT_VERSION, stager) }
    pub fn with_search_packs(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> { Self::with_format(file_bytes, crate::file::PACKED_FORMAT_VERSION, stager) }
    pub fn with_logical_search(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> { Self::with_format(file_bytes, crate::file::LOGICAL_FORMAT_VERSION, stager) }

    pub(crate) fn for_query(memory: Arc<MemoryBudget>, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        Self::with_admission(0, crate::file::FORMAT_VERSION, memory, stager)
    }

    fn with_format(file_bytes: usize, write_format: i32, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        Self::with_admission(file_bytes, write_format, MemoryBudget::new(file_bytes), stager)
    }

    fn with_admission(file_bytes: usize, write_format: i32, file_admission: Arc<MemoryBudget>, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        let tree_admission = if file_admission.limit_bytes() == 0 { MemoryBudget::new(1 << 20) } else { Arc::clone(&file_admission) };
        Arc::new(Self { stager, write_format, search_pages: Arc::new(crate::file::PageCache::new(file_bytes / 4)),
            trees: Mutex::new(Bounded::new(file_bytes.saturating_mul(8))),
            routing: Mutex::new(Bounded::new(file_bytes / 16)),
            file_admission, tree_admission, serving_admission: MemoryBudget::new(LIVE_POSTING_BYTES.min(file_bytes)), serving_gaps: Default::default(),
            logical_run_reads: Default::default(),
            definitions: Mutex::new(Bounded::new(256)), live: ResidentCache::new(LIVE_POSTING_BYTES),
            files: Mutex::new(Bounded::new(file_bytes)), built: Arc::new(Mutex::new(BuiltFiles::new(file_bytes / 2))),
            mapped: Mutex::new(Bounded::new(file_bytes.saturating_mul(32))), building: Default::default(),
            match_sets: ResidentCache::new(MATCH_SET_BYTES), repairs: Repairs::default() })
    }

    pub(crate) fn write_format(&self) -> i32 { self.write_format }

    pub fn repairs(&self) -> &Repairs { &self.repairs }

    pub fn serving_gaps(&self) -> u64 { self.serving_gaps.load(std::sync::atomic::Ordering::Relaxed) }

    pub(crate) fn record_serving_gap(&self) { self.serving_gaps.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }

    pub fn logical_run_reads(&self) -> u64 { self.logical_run_reads.load(std::sync::atomic::Ordering::Relaxed) }

    pub(crate) fn record_logical_run_read(&self) { self.logical_run_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed); }

    pub(crate) fn table_routing(&self, snapshot: &Snapshot, definition: &SearchDefinition, storage: &BufferPool, include_packs: bool, history: bool)
        -> Result<Arc<crate::accelerate::routing::TableRouting>> {
        use crate::accelerate::routing::TableRouting;

        let key = TableRouting::key(snapshot, definition, if history { 2 } else { u8::from(include_packs) });
        let share = storage.prepaid_metadata_budget().is_none();
        if share && let Some(routing) = self.routing.lock().get(&key).filter(|routing| routing.belongs_to(snapshot)) {
            return Ok(routing);
        }
        let budget = storage.prepaid_metadata_budget();
        let routing = Arc::new(if history { TableRouting::history(snapshot, definition, budget)? }
            else { TableRouting::open(snapshot, definition, include_packs, budget)? });
        if share {
            let mut kept = self.routing.lock();
            if routing.bytes <= kept.limit { kept.insert(key, Arc::clone(&routing), routing.bytes); }
        }
        Ok(routing)
    }

    pub(crate) fn prepare_serving_search(&self, snapshot: &Snapshot, definitions: &[SearchDefinition],
        cancellation: &CancellationToken) -> Result<ServingSearch> {
        Ok(ServingSearch::new(ServingPostings::prepare(snapshot, definitions, &self.serving_admission, cancellation)?))
    }

    pub(crate) fn prepare_delta(&self, definitions: &[SearchDefinition], write: &rtdb_fold_persisted::live::StagedWrite,
        cancellation: &CancellationToken) -> Result<Option<PreparedSearchDelta<OwnedBatch>>> {
        crate::delta::prepare(definitions, write, &self.serving_admission, cancellation)
    }

    pub(crate) fn install_delta(&self, snapshot: &Snapshot, write: &rtdb_fold_persisted::live::StagedWrite, delta: Option<SearchDelta<OwnedBatch>>,
        cancellation: &CancellationToken) -> Result<ServingSearch> {
        let Some(delta) = delta else { return Ok(ServingSearch::new(ServingPostings::preserve(snapshot))); };
        let delta = match delta {
            SearchDelta::Prepared(delta) => crate::delta::Delta::new(delta.batch, write),
            SearchDelta::Replayed(encoded) => crate::delta::Delta::read(encoded, write, &self.serving_admission),
        };
        let result = delta.and_then(|delta| {
            let columns = delta.columns().cloned().collect();
            ServingPostings::extend(snapshot, columns, Some((&delta, write)), &self.serving_admission, cancellation)
        });
        match result {
            Ok(index) => Ok(ServingSearch::new(index)),
            Err(_) if !cancellation.is_cancelled() => {
                self.record_serving_gap();
                Ok(ServingSearch::new(ServingPostings::preserve(snapshot)))
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) fn can_scan_live_gap(&self, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, covered: u32) -> Result<bool> {
        if self.write_format < crate::file::PACKED_FORMAT_VERSION { return Ok(true); }
        if segment.row_count().saturating_sub(covered) > 2048 { return Ok(false); }
        let mut bytes = 0usize;
        visit_live_rows(segment, covered, segment.row_count(), column, |_, column, offset| {
            if let (_, PutText::Utf8(text)) = column.read(offset)? {
                bytes = bytes.saturating_add(text.len());
            }
            Ok(bytes <= 1024 * 1024)
        })
    }

    pub(crate) async fn tree_file(&self, storage: &Arc<BufferPool>, key: &ObjectKey,
        locator: &crate::file::TreeLocator, columns: &[String], identity: &str, version: i64, fresh: bool)
        -> std::result::Result<Arc<crate::file::TreeFile>, FileError> {
        self.open_tree(storage, key, locator, columns, identity, version, fresh).await
    }

    async fn open_tree(&self, storage: &Arc<BufferPool>, key: &ObjectKey, locator: &crate::file::TreeLocator,
        columns: &[String], identity: &str, version: i64, fresh: bool)
        -> std::result::Result<Arc<crate::file::TreeFile>, FileError> {
        let share = !fresh && storage.prepaid_metadata_budget().is_none();
        let cache_key = (Arc::as_ptr(storage) as usize, key.clone(), locator.location());
        if fresh {
            self.search_pages.invalidate(storage, key);
            self.trees.lock().remove(&cache_key);
        } else if share {
            let cached = self.trees.lock().get(&cache_key);
            if let Some((_, tree)) = cached {
                tree.check_identity(columns, identity, version).map_err(FileError::from_anomaly)?;
                return Ok(tree);
            }
        }
        let cache = share.then(|| (Arc::clone(storage), key.clone(), Arc::clone(&self.search_pages)));
        let store = storage.object_store();
        let remote = !fresh && store.supports_scan_ranges(key);
        let memory = storage.prepaid_metadata_budget().unwrap_or(&self.tree_admission);
        let result: rtdb_value::error::Result<_> = async {
            let local = store.local_file(key).await?;
            if let Some(local) = local {
                let bytes = bytes::Bytes::from_owner(crate::Source::mapped(local)?);
                let weight = bytes.len().saturating_add(65_536);
                let file = crate::file::TreeFile::local(bytes.into(), cache, locator, columns, identity, version, Arc::clone(memory)).await?;
                Ok((file, Some(weight)))
            } else if remote {
                let pages = if share { Arc::clone(&self.search_pages) } else { Arc::new(crate::file::PageCache::new(0)) };
                let spec = crate::file::TreeFileSpec { locator, columns, identity, version };
                let file = crate::file::TreeFile::remote(Arc::clone(storage), key.clone(), pages, spec, Arc::clone(memory)).await?;
                Ok((file, Some(65_536)))
            } else {
                let bytes = bytes::Bytes::from_owner(storage.get(key).await?);
                let file = crate::file::TreeFile::local(bytes.into(), None, locator, columns, identity, version, Arc::clone(memory)).await?;
                Ok((file, None))
            }
        }.await;
        let (tree, weight) = result.map_err(FileError::from_anomaly)?;
        let tree = Arc::new(tree);
        if share && let Some(weight) = weight {
            let mut cache = self.trees.lock();
            if weight <= cache.limit { cache.insert(cache_key, (Arc::downgrade(storage), Arc::clone(&tree)), weight); }
        }
        Ok(tree)
    }

    pub(crate) async fn logical_file(&self, storage: &Arc<BufferPool>, slug: &rtdb_columnar::object_keys::TableSlug,
        run: &rtdb_format::log::proto::SearchRun, columns: &[String]) -> Result<Arc<crate::file::TreeFile>> {
        self.open_logical(storage, slug, run, columns, false).await
    }

    pub(crate) async fn open_logical(&self, storage: &Arc<BufferPool>, slug: &rtdb_columnar::object_keys::TableSlug,
        run: &rtdb_format::log::proto::SearchRun, columns: &[String], fresh: bool) -> Result<Arc<crate::file::TreeFile>> {
        let key = ObjectKey::new(run.object_key()?)?;
        let locator = std::str::from_utf8(run.locator()).ok().and_then(crate::file::TreeLocator::decode)
            .filter(|locator| locator.format() == crate::file::LOGICAL_FORMAT_VERSION && locator.length == run.file_size() as u64)
            .ok_or_else(|| corrupt_file("Search run has no matching root locator"))?;
        let identity = crate::lane::run_identity(slug, &run.artefact_id(), run.definition_version(), &run.blocks, run.rebuild(), run.allocation());
        if fresh { storage.invalidate(&key).await?; }
        self.open_tree(storage, &key, &locator, columns, &identity, run.definition_version(), fresh).await.map_err(|error| match error {
            FileError::Missing => missing_object(key.as_str()),
            FileError::Corrupt(error) | FileError::Unavailable(error) => error,
        })
    }

    pub(crate) async fn exact_tree(
        &self, storage: &Arc<BufferPool>, key: &ObjectKey, spec: crate::file::TreeFileSpec<'_>,
        column: usize, queries: &[&rtdb_text::Query], all_runs: bool,
    ) -> std::result::Result<Arc<SearchFile>, FileError> {
        let crate::file::TreeFileSpec { locator, columns, identity, version } = spec;
        let memory = storage.prepaid_metadata_budget().unwrap_or(&self.file_admission);
        let tree = self.tree_file(storage, key, locator, columns, identity, version, false).await?;
        Box::pin(tree.exact(columns, column, queries, all_runs, memory)).await
            .map(Arc::new).map_err(FileError::from_anomaly)
    }

    pub fn accelerator(self: &Arc<Self>) -> Arc<SearchAccelerator> { Arc::new(SearchAccelerator::with_runtime(Arc::clone(self))) }
    pub fn artefacts(self: &Arc<Self>, staging: rtdb_unit_store::search_staging::SearchStaging) -> Arc<SearchArtefacts> {
        Arc::new(SearchArtefacts::new(Arc::clone(self), staging))
    }

    /// The definitions in force in a database's partitions, read once per committed basis.
    /// They are read as of the latest basis's own system time in valid time, as well as in system time, so the bases alone decide them; partitions carrying a transaction's own writes are read afresh, at `now`.
    pub async fn definitions(&self, database: &str, read: &DatabaseSnapshot, memory: &Arc<MemoryBudget>, now: Instant, cancellation: &CancellationToken) -> Result<Arc<Vec<SearchDefinition>>> {
        let partitions = read.partitions();
        let committed = partitions.iter().all(|snapshot| !snapshot.has_overlays());
        let key = committed.then(|| (database.to_string(), partitions.iter().map(|snapshot| (snapshot.tx_basis().map(|basis| (basis.tx_id.0, basis.system_time.0)), snapshot.system_time_cap().map(|cap| cap.0))).collect()));
        if let Some(definitions) = key.as_ref().and_then(|key| self.definitions.lock().get(key)) { return Ok(definitions); }
        let cap = partitions.iter().map(Snapshot::system_time_cap).collect::<Option<Vec<_>>>().and_then(|caps| caps.into_iter().max());
        let at = match (committed, cap) { (true, Some(cap)) => cap.into(), _ => now };
        let definitions = Arc::new(definitions_in(database, read.clone(), Arc::clone(memory), at, cancellation).await?);
        if let Some(key) = key { self.definitions.lock().insert(key, Arc::clone(&definitions), 1); }
        Ok(definitions)
    }

    /// An opened search file, from this node's cache or freshly read; an object key names immutable bytes, so a cached file is never stale.
    /// A kept file is used only while the pool it was read through is the database's pool, so a database detached and attached anew starts afresh.
    pub async fn file(&self, database: &str, storage: &Arc<BufferPool>, key: &rtdb_store::key::ObjectKey, columns: &[String]) -> std::result::Result<Arc<SearchFile>, FileError> {
        self.file_with_locator(database, storage, key, columns, None).await
    }

    pub(crate) async fn file_with_locator(&self, database: &str, storage: &Arc<BufferPool>, key: &rtdb_store::key::ObjectKey,
        columns: &[String], locator: Option<&crate::file::FooterLocator>) -> std::result::Result<Arc<SearchFile>, FileError> {
        self.open_file(database, storage, key, columns, locator, false).await
    }

    pub(crate) async fn file_for_repair(&self, database: &str, storage: &Arc<BufferPool>, key: &rtdb_store::key::ObjectKey,
        columns: &[String], locator: Option<&crate::file::FooterLocator>) -> std::result::Result<Arc<SearchFile>, FileError> {
        self.open_file(database, storage, key, columns, locator, true).await
    }

    async fn open_file(&self, database: &str, storage: &Arc<BufferPool>, key: &rtdb_store::key::ObjectKey,
        columns: &[String], locator: Option<&crate::file::FooterLocator>, repairing: bool) -> std::result::Result<Arc<SearchFile>, FileError> {
        let cache_key = (database.to_string(), key.as_str().to_string());
        let share = !repairing && storage.prepaid_metadata_budget().is_none();
        if share {
            for kept in [&self.mapped, &self.files] {
                if let Some((pool, file)) = kept.lock().get(&cache_key) {
                    if pool.upgrade().is_some_and(|pool| Arc::ptr_eq(&pool, storage)) { return Ok(file); }
                }
            }
        }
        let unavailable = |error: rtdb_store::error::Error| match error { rtdb_store::error::Error::MissingObject(_) => FileError::Missing, error => FileError::Unavailable(error.into()) };
        let ranged = locator.filter(|_| !repairing && storage.object_store().supports_scan_ranges(key));
        let local = storage.object_store().local_file(key).await;
        if let Some(local) = local.map_err(unavailable)? {
            let size = usize::try_from(local.len()).unwrap_or(usize::MAX);
            let source = crate::Source::mapped(local).map_err(FileError::Corrupt)?;
            let file = SearchFile::open_located(source, columns, locator).map_err(FileError::from_anomaly)?;
            let file = Arc::new(file);
            if share {
                self.mapped.lock().insert(cache_key, (Arc::downgrade(storage), Arc::clone(&file)), size);
            }
            return Ok(file);
        }
        if let Some(locator) = ranged {
            let opened = match SearchFile::open_remote(storage, key, locator, columns).await {
                Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) && self.files.lock().weight > 0 => {
                    self.release_file_cache();
                    SearchFile::open_remote(storage, key, locator, columns).await
                }
                result => result,
            };
            let file = Arc::new(opened.map_err(FileError::from_anomaly)?);
            if share {
                self.files.lock().insert(cache_key, (Arc::downgrade(storage), Arc::clone(&file)), file.metadata_bytes());
            }
            return Ok(file);
        }
        let lease = match storage.get(key).await {
            Ok(lease) => lease,
            // Every kept file holds its lease, so a pool they fill refuses the next read; they give way to it.
            Err(rtdb_store::error::Error::MemoryLimit { .. }) if self.files.lock().weight > 0 => {
                self.files.lock().clear();
                storage.get(key).await.map_err(unavailable)?
            }
            Err(error) => return Err(unavailable(error)),
        };
        let size = lease.as_slice().len();
        let file = SearchFile::open_located(lease.into(), columns, locator).map_err(FileError::from_anomaly)?;
        let file = Arc::new(file);
        if share {
            self.files.lock().insert(cache_key, (Arc::downgrade(storage), Arc::clone(&file)), size);
        }
        Ok(file)
    }

    /// MATCH of a query on every document of a trie's file, kept for as long as the file is the one this node holds under its identity.
    pub fn match_set(&self, database: &str, trie: &TrieFile, column: &str, query: &rtdb_text::Query) -> Result<Arc<crate::file::MatchSet>> {
        self.match_set_for_scan(database, trie, column, query, None, &self.file_admission)
    }

    pub(crate) fn match_set_for_scan(&self, database: &str, trie: &TrieFile, column: &str, query: &rtdb_text::Query,
        iids: Option<rtdb_query_scan::IidScope<'_>>, memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<crate::file::MatchSet>> {
        let cache_key = (database.to_string(), trie.identity.clone(), column.to_string(), query.clone());
        if let Some((opened, set)) = self.match_sets.entries.lock().get(&cache_key) {
            if opened.upgrade().is_some_and(|opened| Arc::ptr_eq(&opened, &trie.file)) { return Ok(set); }
        }
        if let Some(iids) = iids.filter(|iids| iids.len() <= 128) {
            return Ok(Arc::new(trie.file.match_selected_iids(column, query, iids, memory)?));
        }
        let bytes = trie.file.match_all_bytes();
        if trie.file.cache_match_sets() && bytes <= MATCH_SET_BYTES {
            if let Some(reservation) = self.match_sets.reserve(bytes, None) {
                let set = Arc::new(trie.file.match_set(column, query, reservation)?);
                self.match_sets.entries.lock().insert(cache_key, (Arc::downgrade(&trie.file), Arc::clone(&set)), bytes);
                return Ok(set);
            }
        }
        Ok(Arc::new(trie.file.match_set(column, query, memory.reserve(bytes)?)?))
    }

    /// A search file built on this node from the data file of a trie the lane has not indexed; a data file is immutable, so a kept one is never stale.
    /// Retained pages use the built-file residency budget when admitted to the cache and `memory` otherwise.
    pub async fn built(&self, database: &str, storage: &Arc<BufferPool>, build: SearchBuild<'_>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<TrieFile> {
        self.built_inner(database, storage, build, memory, cancellation)
            .await
            .map_err(crate::file::BuildError::into_anomaly)
    }

    /// Attempts to build a search file for optional scan acceleration, declining (`Ok(None)`)
    /// when the input rows are not in buildable order or the memory budget refuses the build.
    pub(crate) async fn try_built(&self, database: &str, storage: &Arc<BufferPool>, build: SearchBuild<'_>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<Option<TrieFile>> {
        match self.built_inner(database, storage, build, memory, cancellation).await {
            Ok(file) => Ok(Some(file)),
            Err(crate::file::BuildError::InputOrder(_)) => Ok(None),
            Err(crate::file::BuildError::Anomaly(error)) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => Ok(None),
            Err(crate::file::BuildError::Anomaly(error)) => Err(error),
        }
    }

    async fn built_inner(&self, database: &str, storage: &Arc<BufferPool>, build: SearchBuild<'_>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> std::result::Result<TrieFile, crate::file::BuildError> {
        let SearchBuild { trie, data, columns, analyzer } = build;
        let identity = format!("{data}#{columns:?}#{analyzer}");
        let share = storage.prepaid_metadata_budget().is_none();
        let cache_key = (database.to_string(), identity.clone());
        let build_key = (Arc::as_ptr(storage) as usize, database.to_string(), identity.clone());
        let cell = if share {
            let mut building = self.building.lock();
            if let Some((pool, file)) = self.built.lock().cache.get(&cache_key)
                && pool.upgrade().is_some_and(|pool| Arc::ptr_eq(&pool, storage)) {
                return Ok(TrieFile { trie: trie.clone(), data: data.clone(), identity, file, member: 0 });
            }
            Arc::clone(building.entry(build_key.clone()).or_default())
        } else {
            Arc::new(OnceCell::new())
        };
        let outcome = cell.get_or_try_init(|| async {
            let lease = storage.get(data).await.map_err(rtdb_value::error::Anomaly::from)?;
            let ceiling = crate::file::ceiling_of(trie.recency());
            let indexing = memory.reserve(crate::lane::indexing_allowance(i64::try_from(lease.as_slice().len()).unwrap_or(i64::MAX)))?;
            let (indexed, token) = (columns.to_vec(), cancellation.clone());
            let input_memory = Arc::clone(memory);
            let built = share.then(|| Arc::clone(&self.built));
            let (file, weight) = stage_blocking(self.stager, move || {
                let pages = crate::lane::search_pages_from_buffer(
                    arrow_buffer::Buffer::from(bytes::Bytes::from_owner(lease)), &indexed, analyzer, token, input_memory)?;
                crate::file::build_query_pages(&indexed, pages, ceiling, indexing,
                    |bytes| built.and_then(|built| built.lock().reserve(bytes)))
            }).await.map_err(|error| rtdb_value::error::Anomaly::fault("rtdb.search/build", error.to_string()))??;
            let file = Arc::new(file);
            if let Some(weight) = weight {
                self.built.lock().cache.insert(cache_key.clone(), (Arc::downgrade(storage), Arc::clone(&file)), weight);
            }
            Ok::<_, crate::file::BuildError>(file)
        }).await.map(Arc::clone);
        if share {
            let mut building = self.building.lock();
            // A failed initializer leaves the cell empty for its existing waiters to retry.
            if (outcome.is_ok() || Arc::strong_count(&cell) == 2)
                && building.get(&build_key).is_some_and(|current| Arc::ptr_eq(current, &cell)) {
                building.remove(&build_key);
            }
            drop(cell);
        }
        Ok(TrieFile { trie: trie.clone(), data: data.clone(), identity, file: outcome?, member: 0 })
    }

    pub fn forget_file(&self, database: &str, key: &rtdb_store::key::ObjectKey) {
        let cache_key = (database.to_string(), key.as_str().to_string());
        for kept in [&self.mapped, &self.files] { kept.lock().remove(&cache_key); }
    }

    pub(crate) fn release_file_cache(&self) { self.files.lock().clear(); }

    /// The rows of a live segment whose column holds every term of the query; phrases are left to the caller.
    /// Postings are kept per segment and extended by the rows appended since, so a growing live index is tokenised once.
    pub fn live_rows(&self, database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, query: &rtdb_text::Query) -> Result<UInt32Array> {
        let mut matching = UInt32Builder::new();
        self.visit_live_matches(database, segment, column, query, false, &CancellationToken::new(), |row, _| {
            matching.append_value(row);
            Ok(true)
        })?;
        Ok(matching.finish())
    }

    fn live_key(database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, analyzer: rtdb_text::Analyzer) -> LiveKey {
        (database.to_string(), segment.table().clone(), column.to_string(), analyzer, segment.row_lineage().generation_address())
    }

    pub(crate) fn publish_live(&self, database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, analyzer: rtdb_text::Analyzer,
        cancellation: &CancellationToken) -> Result<()> {
        let key = Self::live_key(database, segment, column, analyzer);
        let lineage = segment.row_lineage();
        let cached = self.live.entries.lock().get(&key);
        let mut next = cached.as_deref().filter(|cached| cached.lineage.as_ref().is_some_and(|prefix| prefix.is_prefix_of(lineage)))
            .cloned().unwrap_or_default();
        if next.rows >= segment.row_count() { return Ok(()); }
        drop(cached);
        next.extend(segment, column, analyzer, cancellation, |bytes| self.live.reserve(bytes, Some(&key)))?;
        if cancellation.is_cancelled() || next.rows == 0 { return Ok(()); }
        let weight = next.bytes.max(1);
        let mut live = self.live.entries.lock();
        if live.get(&key).is_none_or(|current| {
            current.rows < next.rows || current.lineage.as_ref().is_none_or(|cached| !cached.descends_from(lineage))
        }) {
            live.insert(key, Arc::new(next), weight);
        }
        Ok(())
    }

    pub(crate) fn live_pages(&self, database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, analyzer: rtdb_text::Analyzer)
        -> (Vec<Arc<LivePostingPage>>, u32) {
        let lineage = segment.row_lineage();
        let postings = self.live.entries.lock().get(&Self::live_key(database, segment, column, analyzer)).filter(|entry| {
            entry.lineage.as_ref().is_some_and(|cached| cached.admits(lineage))
        });
        let visible = segment.row_count();
        let pages: Vec<_> = postings.iter().flat_map(|entry| &entry.pages)
            .take_while(|page| page.first_row + page.tokens.len() as u32 <= visible).cloned().collect();
        let covered = pages.last().map_or(0, |page| page.first_row + page.tokens.len() as u32);
        (pages, covered)
    }

    pub(crate) fn visit_live_matches(&self, database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str,
        query: &rtdb_text::Query, phrases: bool, cancellation: &CancellationToken, visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let request = LiveMatchQuery { snapshot: None, database, segment, column, query, phrases };
        self.visit_live_matches_at(request, cancellation, visit)
    }

    pub(crate) fn live_pages_at(&self, snapshot: Option<&Snapshot>, database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str,
        analyzer: rtdb_text::Analyzer) -> (Vec<Arc<LivePostingPage>>, u32) {
        snapshot.and_then(Snapshot::serving_search::<ServingPostings>)
            .and_then(|search| search.pages(segment, column, analyzer))
            .unwrap_or_else(|| self.live_pages(database, segment, column, analyzer))
    }

    /// The serving postings of a column under the analyzer of the query they answer.
    pub(crate) fn serving_terms(&self, request: &rtdb_query::ScanRequest<'_>, column: &str, analyzer: rtdb_text::Analyzer)
        -> Option<Arc<dyn rtdb_query_scan::LiveSearchTerms>> {
        if request.memory.is_prepaid() { return None; }
        let serving = request.snapshot.serving_search::<ServingPostings>()?;
        let mut reservation = request.memory.reserve(256).ok()?;
        let mut batches = BTreeMap::new();
        for segment in request.snapshot.iter_segments(&request.scan.table.name.table) {
            let Some((pages, covered)) = serving.pages(segment, column, analyzer) else { continue; };
            if covered == 0 { continue; }
            let lease = Arc::get_mut(&mut reservation).expect("Serving terms own their allocation");
            lease.grow_to(lease.bytes().saturating_add(64 + pages.len().saturating_mul(16))).ok()?;
            let pages: Arc<[_]> = pages.into();
            let mut first = 0;
            for batch in segment.batches() {
                if first >= covered { break; }
                lease.grow_to(lease.bytes().saturating_add(128)).ok()?;
                batches.insert(Arc::as_ptr(batch) as usize, ServingBatch {
                    _batch: Arc::downgrade(batch), first, pages: Arc::clone(&pages),
                });
                first += u32::try_from(batch.len()).ok()?;
            }
        }
        (!batches.is_empty()).then(|| Arc::new(ServingTerms { analyzer, batches, _reservation: reservation }) as Arc<dyn rtdb_query_scan::LiveSearchTerms>)
    }

    pub(crate) fn visit_live_matches_at(&self, request: LiveMatchQuery<'_>, cancellation: &CancellationToken,
        mut visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let LiveMatchQuery { snapshot, database, segment, column, query, phrases } = request;
        let (pages, covered) = self.live_pages_at(snapshot, database, segment, column, query.analyzer());
        if snapshot.is_some() && !self.can_scan_live_gap(segment, column, covered)? { return Ok(false); }
        for page in pages {
            if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
            if !page.visit(query, phrases, &mut visit)? { return Ok(false); }
        }
        Self::visit_live_suffix(segment, column, query, phrases, covered, cancellation, visit)
    }

    pub(crate) fn visit_live_suffix(segment: &rtdb_fold_persisted::live::LiveTable, column: &str, query: &rtdb_text::Query,
        phrases: bool, covered: u32, cancellation: &CancellationToken, mut visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        if cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
        if query.terms().is_empty() { return Ok(true); }
        visit_live_rows(segment, covered, segment.row_count(), column, |row, column, offset| {
            if row % 128 == 0 && cancellation.is_cancelled() { return Err(crate::accelerate::search_cancelled()); }
            let (_, PutText::Utf8(text)) = column.read(offset)? else { return Ok(true); };
            if query.text_terms(text, phrases).2 { visit(row, LiveMatch::Text(text)) } else { Ok(true) }
        })
    }

    pub(crate) fn report_term_directory(&self, database: &str, table: &rtdb_value::id::TableRef, id: &rtdb_columnar::object_keys::ArtefactId, version: i64) {
        self.record_serving_gap();
        self.repairs.mark_term_directory(database, table, id, version);
    }
}

pub struct SearchRunAudit;

#[async_trait::async_trait]
impl rtdb_fold_persisted::io::SearchAudit for SearchRunAudit {
    fn record_reveals_values(&self, record: &rtdb_format::log::proto::ArtefactRecord) -> bool {
        crate::file::record_reveals_values(record)
    }

    async fn visit_run_versions(
        &self, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, slug: &rtdb_columnar::object_keys::TableSlug,
        run: &rtdb_format::log::proto::SearchRun,
        visit: &mut (dyn FnMut(rtdb_value::id::Iid, rtdb_value::timestamp::Timestamp, u64) -> Result<()> + Send),
    ) -> Result<usize> {
        visit_run_versions(storage, memory, slug, run, visit).await
    }
}

/// The IID, system time and event ordinal of every document of the logical search run `run` over the table `slug`
/// names, read from the run's object as it is stored now, under the columns its root records: what an erase's audit
/// reads to confirm that no erased version remains in a reachable run. Returns the number of document pages read.
async fn visit_run_versions(
    storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, slug: &rtdb_columnar::object_keys::TableSlug, run: &rtdb_format::log::proto::SearchRun,
    mut visit: impl FnMut(rtdb_value::id::Iid, rtdb_value::timestamp::Timestamp, u64) -> Result<()> + Send,
) -> Result<usize> {
    let key = ObjectKey::new(run.object_key()?)?;
    let locator = std::str::from_utf8(run.locator()).ok().and_then(crate::file::TreeLocator::decode)
        .filter(|locator| locator.format() == crate::file::LOGICAL_FORMAT_VERSION && locator.length == run.file_size() as u64)
        .ok_or_else(|| corrupt_file("Search run has no matching root locator"))?;
    let identity = crate::lane::run_identity(slug, &run.artefact_id(), run.definition_version(), &run.blocks, run.rebuild(), run.allocation());
    let bytes = bytes::Bytes::from_owner(storage.get(&key).await?);
    let tree = crate::file::TreeFile::under_recorded_columns(bytes.into(), &locator, &identity, run.definition_version(), Arc::clone(memory)).await?;
    let mut pages = 0;
    tree.visit_document_pages(|documents| {
        pages += 1;
        for document in documents {
            let document = document?;
            let (system_from, position, commit_position) = document.position;
            let version = rtdb_value::time::RowVersion { iid: document.iid, system_from, position, commit_position };
            visit(document.iid, system_from, version.ordinal())?;
        }
        Ok(())
    }).await?;
    Ok(pages)
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use super::*;

    #[tokio::test]
    async fn repair_reports_coalesce_and_wake_a_waiting_lane() {
        let repairs = Repairs::default();
        let table = rtdb_value::id::TableRef::new("public", "docs");
        repairs.mark_run("db", &table, [1; 32]);
        repairs.mark_run("db", &table, [2; 32]);

        assert!(futures::poll!(std::pin::pin!(repairs.reported("db"))).is_ready());
        let mut next = std::pin::pin!(repairs.reported("db"));
        assert!(futures::poll!(next.as_mut()).is_pending());
        repairs.mark_run("db", &table, [3; 32]);
        assert!(futures::poll!(next.as_mut()).is_ready());
    }

    #[test]
    fn a_file_error_follows_the_anomaly_kind_not_its_code() {
        let missing = missing_object("tables/public$docs/search/f.arrow");
        assert_eq!(missing.message.as_deref(), Some("Object tables/public$docs/search/f.arrow doesn't exist."));
        assert!(matches!(FileError::from_anomaly(missing), FileError::Missing));
        assert!(matches!(FileError::from_anomaly(rtdb_store::error::Error::MissingObject("k".into()).into()), FileError::Missing));
        assert!(matches!(FileError::from_anomaly(corrupt_file("bad root")), FileError::Corrupt(_)));
        let worded_alike = rtdb_value::error::Anomaly::fault("rtdb.storage/missing-object", "k");
        assert!(matches!(FileError::from_anomaly(worded_alike), FileError::Unavailable(_)));
    }

    #[test]
    fn arrow_build_live_pages_keep_the_delta_slice_and_its_charge() {
        use rtdb_format::data::{StoredEvent, StoredOperation};
        use rtdb_fold_persisted::live::{LiveIndex, StagedWrite, TableWrite};
        use rtdb_fold_persisted::live::IndexBatch;
        use rtdb_value::{id::{EntityId, TableRef}, time::Interval, ordered::StructFields, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value};

        let table = TableRef::new("public", "docs");
        let memory = MemoryBudget::new(8 << 20);
        let delta_memory = MemoryBudget::new(8 << 20);
        let cancellation = CancellationToken::new();
        let row = |id, operation| StoredEvent { position: None, origin: None, entity_key: None, iid: rtdb_testkit::keys::lineage_keys().table(&table).of(&EntityId::Integer(id)),
            system_from: Timestamp(2), commit_position: 0, valid_time: Interval::ALL, operation, recency: None };
        let events = [
            row(1, StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8("ignored prefix".into()))]))),
            row(2, StoredOperation::Delete),
            row(3, StoredOperation::Put(StructFields::from([("body".into(), Value::Utf8("Audit report audit".into()))]))),
        ];
        let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
        let write = StagedWrite::new(TransactionKey { tx_id: TxId(1), system_time: Timestamp(2) }, None,
            BTreeMap::from([(table.clone(), TableWrite::new(StructFields::new(), Some(batch)))])).unwrap();
        let live = LiveIndex::new(None, Default::default()).apply(&write).unwrap();
        let segment = &live.tables()[&table];
        let definition = SearchDefinition { name: "docs".into(), ordinal: 16_390, table: table.clone(), columns: vec!["body".into()], analyzer: rtdb_text::Analyzer::Simple, version: 1, history: true };
        let encoded = crate::delta::prepare(&[definition], &write, &delta_memory, &cancellation).unwrap().unwrap();
        let delta = crate::delta::Delta::new(encoded.batch, &write).unwrap();
        let key = (table, "body".into(), rtdb_text::Analyzer::Simple);
        let input = delta.page(&key, 1..3);
        let child = input.1.values().as_string::<i32>().value_data().as_ptr();
        let input = LivePostingInput { segment, column: "body", analyzer: rtdb_text::Analyzer::Simple, from: 1, to: 3, prepared: Some(input) };
        let page = LivePostingPage::from_rows(input, 1 << 20, &cancellation,
            |bytes| memory.reserve(bytes).ok()).unwrap().unwrap();
        drop(delta);
        drop(encoded.encoded);
        assert_eq!(page.tokens.values().as_string::<i32>().value_data().as_ptr(), child);
        assert!(page.tokens.is_null(0));
        assert!(page.tokens.value_offsets()[0] > 0);
        assert_eq!(page.postings("audit"), Some(&[2][..]));
        assert_eq!(page.frequencies.values(), &[2, 1]);
        assert!(rtdb_text::Query::parse(r#""report audit""#).matches_arrow(&page.tokens(2)));
        assert!(delta_memory.used_bytes() > 0);
        let escaped_tokens = page.tokens(2);
        drop(page);
        assert!(delta_memory.used_bytes() > 0);
        drop(escaped_tokens);
        assert_eq!(delta_memory.used_bytes(), 0);
    }

    #[test]
    fn live_posting_columns_align_frequencies_and_peak_ties() {
        let row = |text, integer_id| Some(LiveText { text, integer_id });
        let page = LivePostingPage::from_text(
            40,
            &[
                row("pear apple pear", Some(9)),
                None,
                row("apple pear pear", Some(3)),
                row("apple", None),
                row("", Some(1)),
            ],
            rtdb_text::Analyzer::Simple,
            1 << 20,
            &CancellationToken::new(),
            None,
        ).unwrap().unwrap();
        assert_eq!(page.terms.iter().collect::<Vec<_>>(), [Some("apple"), Some("pear")]);
        assert_eq!(page.rows.value_offsets(), &[0, 3, 5]);
        assert_eq!(page.postings("apple"), Some(&[40, 42, 43][..]));
        assert_eq!(page.postings("pear"), Some(&[40, 42][..]));
        assert_eq!(page.frequencies.values(), &[1, 1, 1, 2, 2]);
        assert_eq!(page.peak_scores.values(), &[rtdb_text::unit_term_score(1), rtdb_text::unit_term_score(2)]);
        assert_eq!(page.peak_ids.iter().collect::<Vec<_>>(), [None, Some(3)]);
        assert_eq!(page.minimum_id, None);
    }

    #[test]
    fn the_least_recently_used_entries_go_once_the_weight_exceeds_the_limit() {
        let mut cache = Bounded::new(10);
        cache.insert("a", 1, 4);
        cache.insert("b", 2, 4);
        assert_eq!(cache.get(&"a"), Some(1));
        cache.insert("c", 3, 4);
        assert_eq!((cache.get(&"a"), cache.get(&"b"), cache.get(&"c")), (Some(1), None, Some(3)));
        cache.insert("huge", 4, 100);
        assert_eq!(cache.get(&"huge"), Some(4), "an entry heavier than the limit is still kept alone");
        cache.remove(&"huge");
        assert_eq!(cache.weight, 0);
    }

    #[tokio::test]
    async fn a_search_file_on_this_nodes_disk_is_mapped_rather_than_read_into_memory() {
        use rtdb_unit_store::ObjectStore;
        use rtdb_store::key::ObjectKey;
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(rtdb_testkit::filesystem::open(directory.path()).unwrap());
        let pool = Arc::new(BufferPool::new(store.clone(), 1 << 24, &rtdb_testkit::TestHostClock));
        let columns = vec!["body".to_string()];
        let rows = vec![crate::SearchRow { position: None, identity: None, iid: [1; 16], system_from: 0, valid_from: 0, valid_to: i64::MAX, op: rtdb_value::time::EventOp::Put, values: vec![Some(rtdb_text::Analyzer::Simple.tokens("an overdue invoice"))] }];
        let key = ObjectKey::new("tables/docs/artefacts/l01-rc-b00/search/docs~a2f3-v1.bin").unwrap();
        store.put(&key, crate::build_search_file(&columns, &rows, "job").unwrap().into()).await.unwrap();
        let runtime = SearchRuntime::new(1 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let file = runtime.file("xtdb", &pool, &key, &columns).await.unwrap();
        assert_eq!(pool.retained_bytes(), 0, "nothing was read through the buffer pool");
        store.delete(&key).await.unwrap();
        assert_eq!(file.matches("body", &rtdb_text::Query::parse("overdue"), rtdb_value::time::TemporalBounds { valid_time: rtdb_value::time::Interval::ALL, system_time: rtdb_value::time::Interval::ALL }).unwrap().len(), 1, "the mapping outlives the delete");
        assert!(Arc::ptr_eq(&file, &runtime.file("xtdb", &pool, &key, &columns).await.unwrap()), "a mapped file is kept");
        runtime.forget_file("xtdb", &key);
        assert!(matches!(runtime.file("xtdb", &pool, &key, &columns).await, Err(FileError::Missing)));
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn query_built_files_coalesce_and_keep_residency_through_eviction() {
        use rtdb_testkit::memory_store::MemoryStore;
        use rtdb_store::key::ObjectKey;
        use rtdb_unit_store::ObjectStore;
        let store = Arc::new(MemoryStore::default());
        let pool = Arc::new(BufferPool::new(store.clone(), 1 << 24, &rtdb_testkit::TestHostClock));
        let (memory, cancellation) = (rtdb_budget::memory::MemoryBudget::new(1 << 30), CancellationToken::new());
        let data = ObjectKey::new("tables/docs/data/l00-rc-b00.arrow").unwrap();
        let data_file = || {
            let event = rtdb_format::data::StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_value::id::Iid([1; 16]), system_from: rtdb_value::timestamp::Timestamp(1), valid_time: rtdb_value::time::Interval::new(rtdb_value::timestamp::Timestamp(0), rtdb_value::timestamp::Timestamp::MAX).unwrap(),
                operation: rtdb_format::data::StoredOperation::Put(rtdb_value::ordered::StructFields::from([("body".into(), rtdb_value::value::Value::Utf8("an overdue invoice".into()))])), recency: None };
            let batch = rtdb_format::data::build_event_batch(&[event], Some(rtdb_value::ordered::StructFields::from([("body".into(), rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8))])), None).unwrap();
            bytes::Bytes::from(rtdb_format::ipc::write_file(&batch.schema(), &[batch]).unwrap())
        };
        store.put(&data, data_file()).await.unwrap();
        let columns = vec!["body".to_string()];
        let runtime = SearchRuntime::new(1 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let trie: rtdb_columnar::object_keys::TrieKey = "l00-rc-b00".parse().unwrap();
        let build = || SearchBuild { trie: &trie, data: &data, columns: &columns, analyzer: rtdb_text::Analyzer::Simple };
        let (first, second) = tokio::join!(
            runtime.built("xtdb", &pool, build(), &memory, &cancellation),
            runtime.built("xtdb", &pool, build(), &memory, &cancellation),
        );
        let (first, second) = (first.unwrap(), second.unwrap());
        assert!(Arc::ptr_eq(&first.file, &second.file));
        assert!(runtime.building.lock().is_empty(), "a finished build leaves nothing in flight");
        let retained = runtime.built.lock().residency.used_bytes();
        assert!(retained > 0);
        assert_eq!(runtime.built.lock().cache.weight, retained);
        assert_eq!(memory.used_bytes(), 0);
        let matches = runtime.match_set("xtdb", &second, "body", &rtdb_text::Query::parse("invoice")).unwrap();
        assert!(runtime.match_sets.entries.lock().entries.is_empty());
        {
            let mut built = runtime.built.lock();
            let limit = built.residency.limit_bytes();
            assert!(built.reserve(limit).is_none());
            assert!(built.cache.entries.is_empty());
        }
        drop(first);
        assert_eq!(runtime.built.lock().residency.used_bytes(), retained);
        assert_eq!(second.file.holding("body", "invoice").unwrap().len(), 1);
        drop(second);
        assert_eq!(runtime.built.lock().residency.used_bytes(), retained);
        assert_eq!(matches.value(0, 0).unwrap(), Some(true));
        drop(matches);
        assert_eq!(runtime.built.lock().residency.used_bytes(), 0);

        let small = SearchRuntime::new(2, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let refused = MemoryBudget::new(1);
        assert!(matches!(small.built("xtdb", &pool, build(), &refused, &cancellation).await,
            Err(error) if error.code == "rtdb/memory-budget-exceeded"));
        assert_eq!(refused.used_bytes(), 0);
        assert!(small.building.lock().is_empty());
        let private = small.built("xtdb", &pool, build(), &memory, &cancellation).await.unwrap();
        assert!(small.built.lock().cache.entries.is_empty());
        assert_eq!(small.built.lock().residency.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), retained);
        drop(private);
        assert_eq!(memory.used_bytes(), 0);

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        let other = ObjectKey::new("tables/docs/data/l00-rc-b01.arrow").unwrap();
        store.put(&other, data_file()).await.unwrap();
        let other_trie = "l00-rc-b01".parse().unwrap();
        let build_other = || SearchBuild { trie: &other_trie, data: &other, columns: &columns, analyzer: rtdb_text::Analyzer::Simple };
        let _ = runtime.built("xtdb", &pool, build_other(), &memory, &cancelled).await;
        assert!(runtime.built("xtdb", &pool, build_other(), &memory, &cancellation).await.is_ok(), "a cancelled build leaves the next caller free to build");
    }

    #[tokio::test]
    async fn kept_files_give_way_to_a_buffer_pool_they_have_filled() {
        use rtdb_testkit::memory_store::MemoryStore;
        use rtdb_store::key::ObjectKey;
        use rtdb_unit_store::ObjectStore;
        let store = Arc::new(MemoryStore::default());
        let columns = vec!["body".to_string()];
        let rows: Vec<_> = (0..3000).map(|index| crate::SearchRow { position: None, identity: None, iid: [(index / 12) as u8; 16], system_from: -(index as i64), valid_from: 0, valid_to: i64::MAX, op: rtdb_value::time::EventOp::Put,
            values: vec![Some(rtdb_text::Analyzer::Simple.tokens(&format!("word{index} another{} overdue", index * 7)))] }).collect();
        let bytes = crate::build_search_file(&columns, &rows, "job").unwrap();
        let pool = Arc::new(BufferPool::new(store.clone(), bytes.len() * 2 + bytes.len() / 2, &rtdb_testkit::TestHostClock));
        let runtime = SearchRuntime::new(1 << 30, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let keys: Vec<_> = (0..4).map(|index| ObjectKey::new(format!("tables/docs/artefacts/l02-rc-p{index}-b00/search/docs~a2f3-v1.bin")).unwrap()).collect();
        for key in &keys { store.put(key, bytes.clone().into()).await.unwrap(); }
        for key in &keys { assert!(runtime.file("xtdb", &pool, key, &columns).await.is_ok(), "{key}"); }
    }

    #[tokio::test]
    async fn an_opened_search_file_is_read_once_and_reopened_only_after_it_is_forgotten() {
        use rtdb_testkit::memory_store::MemoryStore;
        use rtdb_store::key::ObjectKey;
        use rtdb_unit_store::ObjectStore;
        let store = Arc::new(MemoryStore::default());
        let pool = Arc::new(BufferPool::new(store.clone(), 1 << 24, &rtdb_testkit::TestHostClock));
        let columns = vec!["body".to_string()];
        let key = ObjectKey::new("tables/docs/artefacts/l01-rc-b00/search/docs~a1f1-v1.bin").unwrap();
        store.put(&key, crate::build_search_file(&columns, &[], "job").unwrap().into()).await.unwrap();
        let runtime = SearchRuntime::new(1 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let first = runtime.file("xtdb", &pool, &key, &columns).await.unwrap();
        store.delete(&key).await.unwrap();
        pool.invalidate(&key).await.unwrap();
        assert!(Arc::ptr_eq(&first, &runtime.file("xtdb", &pool, &key, &columns).await.unwrap()), "a cached file needs no read");
        assert!(runtime.file("other", &pool, &key, &columns).await.is_err(), "databases do not share entries");
        runtime.forget_file("xtdb", &key);
        assert!(matches!(runtime.file("xtdb", &pool, &key, &columns).await, Err(FileError::Missing)));
        let reattached = Arc::new(BufferPool::new(store.clone(), 1 << 24, &rtdb_testkit::TestHostClock));
        store.put(&key, b"garbage".to_vec().into()).await.unwrap();
        assert!(matches!(runtime.file("xtdb", &reattached, &key, &columns).await, Err(FileError::Corrupt(_))), "a pool the entry was not read through starts afresh");
    }
}

#[cfg(test)]
mod live_coverage_tests {
    use super::*;
    use rtdb_format::data::{StoredEvent, StoredOperation};
    use rtdb_fold_persisted::live::{LiveTable, TableWrite};
    use rtdb_fold_persisted::live::IndexBatch;
    use rtdb_value::{id::{EntityId, TableRef}, time::Interval, ordered::StructFields, timestamp::Timestamp, value::Value};

    #[test]
    fn fts_arrow_live_postings_and_uncovered_suffix_match_and_rank_across_appended_chunks() {
        use rtdb_query_scan::LiveSearchTerms;
        let memory = MemoryBudget::new(8 << 20);
        let runtime = SearchRuntime::new(4 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let token = CancellationToken::new();
        let root = LiveTable::new(TableRef::new("public", "docs"), Default::default());
        let append = |table: &LiveTable, id: i64, body: &str| {
            let identity = EntityId::Integer(id);
            let event = StoredEvent { position: None, origin: None, entity_key: None, iid: rtdb_testkit::keys::lineage_keys().table(&TableRef::new("public", "docs")).of(&identity), system_from: Timestamp(id),
                commit_position: 0, valid_time: Interval::ALL, recency: None,
                operation: StoredOperation::Put(StructFields::from([
                    ("_id".into(), Value::I64(id)), ("body".into(), Value::Utf8(body.into())),
                ])) };
            let batch = IndexBatch::from_events(&[event], &StructFields::new(), &memory).unwrap();
            table.append(&TableWrite::new(StructFields::new(), Some(batch)), Timestamp(id)).unwrap()
        };
        let prefix = append(&root, 1, "report report paid");
        let extended = append(&prefix, 2, "report open paid");
        let divergent = append(&prefix, 2, "novel");
        assert_eq!(extended.batches().count(), 2);
        assert!(Arc::ptr_eq(prefix.batches().next().unwrap(), extended.batches().next().unwrap()));

        runtime.publish_live("db", &prefix, "body", rtdb_text::Analyzer::Simple, &token).unwrap();
        let (initial, covered) = runtime.live_pages("db", &extended, "body", rtdb_text::Analyzer::Simple);
        assert_eq!(covered, 1);
        let batch = extended.batches().next().unwrap();
        let terms = ServingTerms {
            analyzer: rtdb_text::Analyzer::Simple,
            batches: BTreeMap::from([(Arc::as_ptr(batch) as usize, ServingBatch {
                _batch: Arc::downgrade(batch), first: 0, pages: initial.clone().into(),
            })]),
            _reservation: memory.reserve(256).unwrap(),
        };
        let phrase = rtdb_text::Query::parse(r#""report paid""#);
        let scorer = rtdb_text::Scorer::new(phrase.clone(), None);
        assert_eq!(terms.matches(batch, 0, &phrase), Some(true));
        assert_eq!(terms.matches(extended.batches().nth(1).unwrap(), 0, &phrase), None);
        assert_eq!(terms.matches(divergent.batches().nth(1).unwrap(), 0, &phrase), None);
        assert_eq!(terms.score(batch, 0, &scorer).unwrap().to_bits(), scorer.bm25_text("report report paid").to_bits());
        drop(terms);
        let matching = rtdb_text::Query::parse("report");
        assert_eq!(runtime.live_rows("db", &extended, "body", &matching).unwrap().values(), &[0, 1]);

        let scorer = rtdb_text::Scorer::from_frequencies(rtdb_text::Query::parse("paid absent report"), 8, 42, &[1, 2, 3]);
        let check = |matching: &rtdb_text::Query, phrases| {
            let mut scored = Vec::new();
            runtime.visit_live_matches("db", &extended, "body", matching, phrases, &token, |row, hit| {
                let text = ["report report paid", "report open paid"][row as usize];
                assert_eq!(hit.score(&scorer).to_bits(), scorer.bm25_arrow(&rtdb_text::Analyzer::Simple.analyze(text)).to_bits());
                assert_eq!(hit.integer_id(&extended, row).unwrap(), Some(i64::from(row) + 1));
                scored.push(row);
                Ok(true)
            }).unwrap();
            scored
        };
        let phrase = rtdb_text::Query::parse(r#""report paid""#);
        assert_eq!(check(&phrase, true), [0]);
        assert_eq!(check(&phrase, false), [0, 1]);

        runtime.publish_live("db", &extended, "body", rtdb_text::Analyzer::Simple, &token).unwrap();
        let (complete, covered) = runtime.live_pages("db", &extended, "body", rtdb_text::Analyzer::Simple);
        assert_eq!(check(&phrase, true), [0]);
        assert_eq!(check(&phrase, false), [0, 1]);
        assert_eq!(covered, 2);
        assert!(Arc::ptr_eq(&complete[0], &initial[0]));
        assert_eq!(runtime.live_pages("db", &prefix, "body", rtdb_text::Analyzer::Simple).1, 1);
        assert_eq!(runtime.live_pages("db", &divergent, "body", rtdb_text::Analyzer::Simple).1, 0);
        assert_eq!(runtime.live_rows("db", &divergent, "body", &matching).unwrap().values(), &[0]);
        token.cancel();
        let query = rtdb_text::Query::parse("absent");
        let interrupted = runtime.visit_live_matches("db", &divergent, "body", &query, true, &token,
            |_, _| panic!("a nonmatching row cannot be visited")).unwrap_err();
        assert_eq!(interrupted.code, "rtdb.search/cancelled");

        drop((root, prefix, extended, divergent));
        assert_eq!(memory.used_bytes(), 0);
    }
}
