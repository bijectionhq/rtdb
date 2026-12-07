//! A node's shared search state: what scans and the lane reuse across queries, jobs and databases.

use rtdb_unit_store::artefact_io::{ArtefactStager, stage_blocking};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, atomic::{AtomicBool, Ordering}};

use arrow_array::{Array, Float64Array, Int64Array, LargeListArray, StringArray, UInt32Array,
    cast::AsArray, types::{Float64Type, Int64Type, UInt32Type}};
use arrow_schema::{DataType, Field};
use event_listener::Event;
use parking_lot::Mutex;
use rtdb_budget::credit::{Credit, FundedVec, try_funded_vec_with_capacity, try_push, try_resize};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{
    FundedColumn, FundedColumnBuilder, FundedFloat64Builder, FundedInt64Builder,
    FundedLargeListBuilder, FundedStringBuilder, FundedUInt32Builder,
};
use rtdb_format::event::PutText;
use rtdb_format::batch::PutTextColumn;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_query::DatabaseSnapshot;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::cache::{BufferPool, Cached, LiveSlot};
use rtdb_value::instant_text::Instant;
use rtdb_value::error::{AnomalyKind, Result};
use tokio_util::sync::CancellationToken;

use crate::{SearchAccelerator, SearchArtefacts, SearchDefinition, SearchFile, definitions_in};

const LIVE_POSTING_BYTES: usize = 64 << 20;
const LIVE_PAGE_ROWS: u32 = 1024;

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
    pub(crate) storage: Option<&'a BufferPool>,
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
                let ids = page.ids();
                Ok(ids.is_valid(row).then(|| ids.value(row)))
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
    terms_col: FundedColumn,
    rows_col: FundedColumn,
    frequencies_col: FundedColumn,
    tokens_col: FundedColumn,
    ids_col: FundedColumn,
    peak_scores_col: FundedColumn,
    peak_ids_col: FundedColumn,
    minimum_id: Option<i64>,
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
}

impl LivePostingPage {
    fn terms(&self) -> &StringArray { self.terms_col.array().as_string::<i32>() }
    fn rows(&self) -> &LargeListArray { self.rows_col.array().as_list::<i64>() }
    fn frequencies(&self) -> &UInt32Array { self.frequencies_col.array().as_primitive::<UInt32Type>() }
    fn tokens_list(&self) -> &LargeListArray { self.tokens_col.array().as_list::<i64>() }
    fn ids(&self) -> &Int64Array { self.ids_col.array().as_primitive::<Int64Type>() }
    fn peak_scores(&self) -> &Float64Array { self.peak_scores_col.array().as_primitive::<Float64Type>() }
    fn peak_ids(&self) -> &Int64Array { self.peak_ids_col.array().as_primitive::<Int64Type>() }

    fn retained_bytes(&self) -> usize {
        rtdb_columnar::retained_bytes_of(
            self.terms_col.owners().iter()
                .chain(self.rows_col.owners())
                .chain(self.frequencies_col.owners())
                .chain(self.tokens_col.owners())
                .chain(self.ids_col.owners())
                .chain(self.peak_scores_col.owners())
                .chain(self.peak_ids_col.owners()),
        )
    }

    fn from_rows(
        input: LivePostingInput<'_>,
        available: usize,
        cancellation: &CancellationToken,
        residency: &Arc<MemoryBudget>,
        mut evict: impl FnMut() -> bool,
    ) -> Result<Option<Self>> {
        let LivePostingInput { segment, column, analyzer, from, to } = input;
        let mut texts = [None; LIVE_PAGE_ROWS as usize];
        let complete = visit_live_rows(segment, from, to, column, |row, column, offset| {
            if cancellation.is_cancelled() { return Ok(false); }
            if let (event, PutText::Utf8(text)) = column.read(offset)? {
                texts[(row - from) as usize] = Some(LiveText { text, integer_id: crate::lane::integer_sql_id(&event) });
            }
            Ok(true)
        })?;
        if !complete { return Ok(None); }
        loop {
            let page_budget = residency.scope_with_limit(available);
            match Self::from_text(from, &texts[..(to - from) as usize], analyzer, &page_budget, cancellation) {
                Ok(page) => return Ok(page),
                Err(error) if error.kind == Some(AnomalyKind::ResourceExhausted) => {
                    let free = residency.limit_bytes().saturating_sub(residency.used_bytes());
                    if free >= available || !evict() { return Ok(None); }
                }
                Err(error) => return Err(error),
            }
        }
    }

    fn from_text(
        from: u32,
        texts: &[Option<LiveText<'_>>],
        analyzer: rtdb_text::Analyzer,
        budget: &Arc<MemoryBudget>,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        let credit = Credit::with_chunk(budget, 0);
        let scratch = Credit::with_chunk(budget, 0);
        let token_item_field = Arc::new(Field::new("item", DataType::Utf8, true));
        let mut token_builder = FundedLargeListBuilder::new(
            &credit,
            token_item_field,
            FundedStringBuilder::new(&credit),
        );
        let mut id_builder = FundedInt64Builder::with_capacity(&credit, texts.len())?;
        let mut minimum_id: Option<i64> = Some(i64::MAX);
        for text in texts {
            if cancellation.is_cancelled() { return Ok(None); }
            if let Some(LiveText { text, integer_id: id }) = *text {
                minimum_id = minimum_id.zip(id).map(|(left, right)| left.min(right));
                let mut token_error = None;
                analyzer.visit_tokens(text, |word| {
                    if token_error.is_none()
                        && let Err(error) = token_builder.values().append_value(word)
                    {
                        token_error = Some(error);
                    }
                });
                if let Some(error) = token_error { return Err(error); }
                token_builder.append(true)?;
                id_builder.append_option(id)?;
            } else {
                token_builder.append(false)?;
                id_builder.append_null()?;
            }
        }
        let tokens_col = token_builder.finish()?;
        let ids_col = id_builder.finish()?;
        let tokens = tokens_col.array().as_list::<i64>();
        let values = tokens.values().as_string::<i32>();
        let token_offsets = tokens.value_offsets();
        let integer_ids = ids_col.array().as_primitive::<Int64Type>();
        const POSTING_ENTRY_BYTES: usize = size_of::<(&str, LiveTermPostings)>() + 64;
        let mut postings = BTreeMap::<&str, LiveTermPostings>::new();
        for row in 0..tokens.len() {
            if cancellation.is_cancelled() { return Ok(None); }
            if tokens.is_null(row) { continue; }
            for token in token_offsets[row] as usize..token_offsets[row + 1] as usize {
                let term_text = values.value(token);
                if !postings.contains_key(term_text) {
                    scratch.charge(POSTING_ENTRY_BYTES)?;
                }
                let term = postings.entry(term_text).or_default();
                if term.last_row != Some(row) {
                    term.count += 1;
                    term.last_row = Some(row);
                }
            }
        }
        if cancellation.is_cancelled() { return Ok(None); }
        let mut offsets: FundedVec<i64> = try_funded_vec_with_capacity(postings.len().saturating_add(1), scratch.allocator())?;
        try_push(&mut offsets, 0i64)?;
        let mut total_postings = 0usize;
        for term in postings.values() {
            total_postings = total_postings.saturating_add(term.count);
            try_push(&mut offsets, total_postings as i64)?;
        }
        let mut rows: FundedVec<u32> = try_funded_vec_with_capacity(total_postings, scratch.allocator())?;
        try_resize(&mut rows, total_postings, 0u32)?;
        let mut frequencies: FundedVec<u32> = try_funded_vec_with_capacity(total_postings, scratch.allocator())?;
        try_resize(&mut frequencies, total_postings, 0u32)?;
        let mut terms_builder = FundedStringBuilder::with_capacity(&credit, postings.len(), 0)?;
        for ((&term_text, term), &start) in postings.iter_mut().zip(offsets.iter()) {
            terms_builder.append_value(term_text)?;
            term.next = start as usize;
            term.last_row = None;
        }
        let terms_col = terms_builder.finish()?;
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

        let term_count = terms_col.len();
        let mut peak_scores = FundedFloat64Builder::with_capacity(&credit, term_count)?;
        let mut peak_ids = FundedInt64Builder::with_capacity(&credit, term_count)?;
        let mut rows_builder = FundedLargeListBuilder::new(
            &credit,
            Arc::new(Field::new("item", DataType::UInt32, false)),
            FundedUInt32Builder::with_capacity(&credit, total_postings)?,
        );
        for span in offsets.windows(2) {
            if cancellation.is_cancelled() { return Ok(None); }
            let range = span[0] as usize..span[1] as usize;
            let mut peak_score = 0.0;
            let mut peak_id = None;
            for (&row, &frequency) in rows[range.clone()].iter().zip(&frequencies[range.clone()]) {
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
            rows_builder.values().append_slice(&rows[range])?;
            rows_builder.append(true)?;
            peak_scores.append_value(peak_score)?;
            peak_ids.append_option(peak_id)?;
        }
        let rows_col = rows_builder.finish()?;
        drop(rows);
        let mut freq_builder = FundedUInt32Builder::with_capacity(&credit, total_postings)?;
        freq_builder.append_slice(&frequencies)?;
        let frequencies_col = freq_builder.finish()?;
        drop(frequencies);
        drop(offsets);
        drop(scratch);
        Ok(Some(Self {
            first_row: from,
            terms_col,
            rows_col,
            frequencies_col,
            tokens_col,
            ids_col,
            peak_scores_col: peak_scores.finish()?,
            peak_ids_col: peak_ids.finish()?,
            minimum_id,
        }))
    }

    fn term_index(&self, term: &str) -> Option<usize> {
        let terms = self.terms();
        let mut first = 0;
        let mut end = terms.len();
        while first < end {
            let middle = first + (end - first) / 2;
            if terms.value(middle) < term { first = middle + 1; } else { end = middle; }
        }
        (first < terms.len() && terms.value(first) == term).then_some(first)
    }

    fn posting_range(&self, term: &str) -> Option<std::ops::Range<usize>> {
        let index = self.term_index(term)?;
        let offsets = self.rows().value_offsets();
        Some(offsets[index] as usize..offsets[index + 1] as usize)
    }

    fn postings(&self, term: &str) -> Option<&[u32]> {
        let range = self.posting_range(term)?;
        Some(&self.rows().values().as_primitive::<UInt32Type>().values()[range])
    }

    fn score(&self, row: u32, scorer: &rtdb_text::Scorer) -> f64 {
        let offsets = self.tokens_list().value_offsets();
        let offset = (row - self.first_row) as usize;
        let length = rtdb_text::stored_length((offsets[offset + 1] - offsets[offset]) as usize);
        let rows = self.rows().values().as_primitive::<UInt32Type>().values();
        let frequencies = self.frequencies();
        scorer.query().terms().iter().enumerate().map(|(index, term)| {
            let frequency = self.posting_range(term).and_then(|range| {
                rows[range.clone()].binary_search(&row).ok().map(|offset| frequencies.value(range.start + offset))
            }).unwrap_or(0);
            scorer.term_score(index, frequency, length)
        }).fold(-0.0, |total, term| total + term)
    }

    pub(crate) fn bound(&self, matching: &rtdb_text::Query, scoring: &rtdb_text::Query, ordered_ids: bool) -> Option<crate::rank_cutoff::RankKey> {
        if matching.terms().is_empty() || matching.terms().iter().any(|term| self.term_index(term).is_none()) { return None; }
        let peak_scores = self.peak_scores();
        let peak_ids = self.peak_ids();
        let score = scoring.terms().iter().filter_map(|term| self.term_index(term))
            .map(|index| peak_scores.value(index)).fold(0.0, |left, right| left + right);
        let id = if ordered_ids {
            match scoring.terms() {
                [term] if score > 0.0 => self.term_index(term)
                    .filter(|&index| peak_ids.is_valid(index)).map(|index| peak_ids.value(index)).or(self.minimum_id),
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
        let tokens = self.tokens_list();
        let offsets = tokens.value_offsets();
        let first = offsets[row] as usize;
        tokens.values().as_string::<i32>().slice(first, offsets[row + 1] as usize - first)
    }
}

#[derive(Clone, Default)]
struct LivePostings {
    lineage: Option<rtdb_fold_persisted::live::LiveRowProof>,
    rows: u32,
    pages: Vec<Arc<LivePostingPage>>,
    bytes: usize,
}

impl Cached for LivePostings {}

impl LivePostings {
    fn extend(
        &mut self,
        segment: &rtdb_fold_persisted::live::LiveTable,
        column: &str,
        analyzer: rtdb_text::Analyzer,
        cancellation: &CancellationToken,
        residency: &Arc<MemoryBudget>,
        mut evict: impl FnMut() -> bool,
    ) -> Result<()> {
        let mut from = self.rows;
        while from < segment.row_count() {
            let to = from.saturating_add(LIVE_PAGE_ROWS).min(segment.row_count());
            let remaining = LIVE_POSTING_BYTES.saturating_sub(self.bytes);
            let input = LivePostingInput { segment, column, analyzer, from, to };
            let Some(page) = LivePostingPage::from_rows(input, remaining, cancellation, residency, &mut evict)? else { break; };
            let bytes = page.retained_bytes();
            self.pages.push(Arc::new(page));
            self.bytes += bytes;
            from = to;
        }
        self.lineage = Some(segment.row_lineage().proof());
        self.rows = from;
        Ok(())
    }
}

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
    rtdb_value::error::Anomaly::fault("rtdb.storage/missing-object", rtdb_blob::error::Error::MissingObject(key.to_owned()).to_string())
        .with_kind(rtdb_value::error::AnomalyKind::MissingObject)
}

pub(crate) fn corrupt_file(message: &str) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::fault("rtdb.search/corrupt-file", message).with_kind(rtdb_value::error::AnomalyKind::CorruptObject)
}

/// A trie's search file as a scan reads it: the trie's data file, the identity the file's kept answers go by, the file, and which of its members the trie is.
/// The tries of a partition group share one file, each its own member.
pub struct TrieFile { pub trie: rtdb_columnar::object_keys::TrieKey, pub data: rtdb_blob::key::ObjectKey, pub identity: String, pub file: Arc<SearchFile>, pub member: u32 }

pub struct SearchBuild<'a> {
    pub trie: &'a rtdb_columnar::object_keys::TrieKey,
    pub data: &'a ObjectKey,
    pub columns: &'a [String],
    pub analyzer: rtdb_text::Analyzer,
}

/// Stateless search runtime handle: decoded pages and lazy live postings reside in the node's unified
/// [`BufferPool`] (`Residency`) under one memory share and eviction order (Pass K §2, §3 Q3, K-10, K-26).
pub struct SearchRuntime {
    pub(crate) stager: &'static dyn ArtefactStager,
    write_format: i32,
    file_admission: Arc<MemoryBudget>,
    tree_admission: Arc<MemoryBudget>,
    serving_gaps: std::sync::atomic::AtomicU64,
    logical_run_reads: std::sync::atomic::AtomicU64,
    repairs: Repairs,
}

impl SearchRuntime {
    pub fn new(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        Self::with_format(file_bytes, crate::file::FORMAT_VERSION, stager)
    }

    pub fn with_tree_files(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> { Self::with_format(file_bytes, crate::file::TREE_FORMAT_VERSION, stager) }
    pub fn with_search_packs(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> { Self::with_format(file_bytes, crate::file::PACKED_FORMAT_VERSION, stager) }
    pub fn with_logical_search(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> { Self::with_format(file_bytes, crate::file::LOGICAL_FORMAT_VERSION, stager) }

    pub(crate) fn for_query(memory: Arc<MemoryBudget>, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        Self::with_admission(crate::file::FORMAT_VERSION, memory, stager)
    }

    fn with_format(file_bytes: usize, write_format: i32, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        Self::with_admission(write_format, MemoryBudget::new(file_bytes), stager)
    }

    fn with_admission(write_format: i32, file_admission: Arc<MemoryBudget>, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        let tree_admission = if file_admission.limit_bytes() == 0 { MemoryBudget::new(1 << 20) } else { Arc::clone(&file_admission) };
        Arc::new(Self {
            stager,
            write_format,
            file_admission,
            tree_admission,
            serving_gaps: Default::default(),
            logical_run_reads: Default::default(),
            repairs: Repairs::default(),
        })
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

        let budget = storage.prepaid_metadata_budget();
        let routing = Arc::new(if history { TableRouting::history(snapshot, definition, budget)? }
            else { TableRouting::open(snapshot, definition, include_packs, budget)? });
        Ok(routing)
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
        if fresh {
            let _ = storage.invalidate(key).await;
        }
        let owner = share.then(|| (Arc::clone(storage), key.clone()));
        let store = storage.object_store();
        let remote = !fresh && store.supports_scan_ranges(key);
        let memory = storage.prepaid_metadata_budget().unwrap_or(&self.tree_admission);
        let result: rtdb_value::error::Result<_> = async {
            let local = store.local_file(key).await?;
            if let Some(local) = local {
                let bytes = bytes::Bytes::from_owner(crate::Source::mapped(local)?);
                crate::file::TreeFile::local(bytes.into(), owner, locator, columns, identity, version, Arc::clone(memory)).await
            } else if remote {
                let spec = crate::file::TreeFileSpec { locator, columns, identity, version };
                crate::file::TreeFile::remote(Arc::clone(storage), key.clone(), spec, Arc::clone(memory)).await
            } else {
                let bytes = bytes::Bytes::from_owner(storage.get(key).await?);
                crate::file::TreeFile::local(bytes.into(), None, locator, columns, identity, version, Arc::clone(memory)).await
            }
        }.await;
        result.map(Arc::new).map_err(FileError::from_anomaly)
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
    pub fn artefacts(self: &Arc<Self>) -> Arc<SearchArtefacts> {
        Arc::new(SearchArtefacts::new(Arc::clone(self)))
    }

    /// Reads the search declarations directly from `read`'s captured table catalog (no cache or clock).
    pub async fn definitions(&self, database: &str, read: &DatabaseSnapshot, memory: &Arc<MemoryBudget>, now: Instant, cancellation: &CancellationToken) -> Result<Arc<Vec<SearchDefinition>>> {
        Ok(Arc::new(definitions_in(database, read.clone(), Arc::clone(memory), now, cancellation).await?))
    }

    /// Opens a search file through the node's unified [`BufferPool`] (`Residency`).
    pub async fn file(&self, database: &str, storage: &Arc<BufferPool>, key: &rtdb_blob::key::ObjectKey, columns: &[String]) -> std::result::Result<Arc<SearchFile>, FileError> {
        self.file_with_locator(database, storage, key, columns, None).await
    }

    pub(crate) async fn file_with_locator(&self, database: &str, storage: &Arc<BufferPool>, key: &rtdb_blob::key::ObjectKey,
        columns: &[String], locator: Option<&crate::file::FooterLocator>) -> std::result::Result<Arc<SearchFile>, FileError> {
        self.open_file(database, storage, key, columns, locator, false).await
    }

    pub(crate) async fn file_for_repair(&self, database: &str, storage: &Arc<BufferPool>, key: &rtdb_blob::key::ObjectKey,
        columns: &[String], locator: Option<&crate::file::FooterLocator>) -> std::result::Result<Arc<SearchFile>, FileError> {
        self.open_file(database, storage, key, columns, locator, true).await
    }

    async fn open_file(&self, _database: &str, storage: &Arc<BufferPool>, key: &rtdb_blob::key::ObjectKey,
        columns: &[String], locator: Option<&crate::file::FooterLocator>, repairing: bool) -> std::result::Result<Arc<SearchFile>, FileError> {
        let unavailable = |error: rtdb_blob::error::Error| match error { rtdb_blob::error::Error::MissingObject(_) => FileError::Missing, error => FileError::Unavailable(error.into()) };
        if repairing {
            let _ = storage.invalidate(key).await;
        }
        let ranged = locator.filter(|_| !repairing && storage.object_store().supports_scan_ranges(key));
        let local = storage.object_store().local_file(key).await;
        if let Some(local) = local.map_err(unavailable)? {
            let source = crate::Source::mapped(local).map_err(FileError::Corrupt)?;
            let file = SearchFile::open_located(source, columns, locator).map_err(FileError::from_anomaly)?;
            return Ok(Arc::new(file));
        }
        if let Some(locator) = ranged {
            let opened = SearchFile::open_remote(storage, key, locator, columns).await;
            return Ok(Arc::new(opened.map_err(FileError::from_anomaly)?));
        }
        let lease = storage.get(key).await.map_err(unavailable)?;
        let file = SearchFile::open_located(lease.into(), columns, locator).map_err(FileError::from_anomaly)?;
        Ok(Arc::new(file))
    }

    /// Computes MATCH of a query over a trie's search file under the caller's memory budget.
    pub fn match_set(&self, database: &str, trie: &TrieFile, column: &str, query: &rtdb_text::Query) -> Result<Arc<crate::file::MatchSet>> {
        self.match_set_for_scan(database, trie, column, query, None, &self.file_admission)
    }

    pub(crate) fn match_set_for_scan(&self, _database: &str, trie: &TrieFile, column: &str, query: &rtdb_text::Query,
        iids: Option<rtdb_query_scan::IidScope<'_>>, memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<crate::file::MatchSet>> {
        if let Some(iids) = iids.filter(|iids| iids.len() <= 128) {
            return Ok(Arc::new(trie.file.match_selected_iids(column, query, iids, memory)?));
        }
        let bytes = trie.file.match_all_bytes();
        Ok(Arc::new(trie.file.match_set(column, query, memory.reserve(bytes)?)?))
    }

    /// Builds a query-local search file from the data file of an unindexed trie under `memory`.
    pub async fn built(&self, database: &str, storage: &Arc<BufferPool>, build: SearchBuild<'_>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<TrieFile> {
        self.built_inner(database, storage, build, memory, cancellation)
            .await
            .map_err(crate::file::BuildError::into_anomaly)
    }

    pub(crate) async fn try_built(&self, database: &str, storage: &Arc<BufferPool>, build: SearchBuild<'_>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<Option<TrieFile>> {
        match self.built_inner(database, storage, build, memory, cancellation).await {
            Ok(file) => Ok(Some(file)),
            Err(crate::file::BuildError::InputOrder(_)) => Ok(None),
            Err(crate::file::BuildError::Anomaly(error)) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => Ok(None),
            Err(crate::file::BuildError::Anomaly(error)) => Err(error),
        }
    }

    async fn built_inner(&self, _database: &str, storage: &Arc<BufferPool>, build: SearchBuild<'_>,
        memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> std::result::Result<TrieFile, crate::file::BuildError> {
        let SearchBuild { trie, data, columns, analyzer } = build;
        let identity = format!("{data}#{columns:?}#{analyzer}");
        let lease = storage.get(data).await.map_err(rtdb_value::error::Anomaly::from)?;
        let ceiling = crate::file::ceiling_of(trie.recency());
        let indexing = memory.reserve(crate::lane::indexing_allowance(i64::try_from(lease.as_slice().len()).unwrap_or(i64::MAX)))?;
        let (indexed, token) = (columns.to_vec(), cancellation.clone());
        let input_memory = Arc::clone(memory);
        let (file, _) = stage_blocking(self.stager, move || {
            let pages = crate::lane::search_pages_from_buffer(
                arrow_buffer::Buffer::from(bytes::Bytes::from_owner(lease)), &indexed, analyzer, token, input_memory)?;
            crate::file::build_query_pages(&indexed, pages, ceiling, indexing, |_| None)
        }).await.map_err(|error| rtdb_value::error::Anomaly::fault("rtdb.search/build", error.to_string()))??;
        Ok(TrieFile { trie: trie.clone(), data: data.clone(), identity, file: Arc::new(file), member: 0 })
    }

    /// The rows of a live segment whose column holds every term of the query; phrases are left to the caller.
    pub fn live_rows(&self, database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, query: &rtdb_text::Query) -> Result<UInt32Array> {
        let mut matching = Vec::new();
        self.visit_live_matches(database, segment, column, query, false, &CancellationToken::new(), |row, _| {
            matching.push(row);
            Ok(true)
        })?;
        Ok(UInt32Array::from(matching))
    }

    fn live_slot(database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str, analyzer: rtdb_text::Analyzer) -> LiveSlot {
        LiveSlot {
            database: database.to_owned(),
            table: segment.table().schema_and_table(),
            live_generation: u64::from(segment.row_count()),
            kind: format!("search:{column}:{analyzer}:{}", segment.row_lineage().generation_address()),
            declaration_generation: 0,
        }
    }

    pub(crate) fn open_live_pages(
        &self,
        storage: Option<&BufferPool>,
        database: &str,
        segment: &rtdb_fold_persisted::live::LiveTable,
        column: &str,
        analyzer: rtdb_text::Analyzer,
        cancellation: &CancellationToken,
    ) -> Result<(Vec<Arc<LivePostingPage>>, u32)> {
        let Some(storage) = storage else {
            return Ok((Vec::new(), 0));
        };
        let slot = Self::live_slot(database, segment, column, analyzer);
        let lineage = segment.row_lineage();
        if let Some(hit) = storage.live::<LivePostings>(&slot)
            && hit.lineage.as_ref().is_some_and(|cached| cached.admits(lineage))
        {
            let visible = segment.row_count();
            let pages: Vec<_> = hit.pages.iter()
                .take_while(|page| page.first_row + page.tokens_list().len() as u32 <= visible).cloned().collect();
            let covered = pages.last().map_or(0, |page| page.first_row + page.tokens_list().len() as u32);
            return Ok((pages, covered));
        }
        // Advance incrementally from the nearest resident predecessor in node Residency (K-09, K-10).
        let predecessor = storage.nearest_live_predecessor::<LivePostings>(
            &slot.database,
            &slot.table,
            &slot.kind,
            slot.declaration_generation,
            slot.live_generation.saturating_add(1),
        );
        let mut next = predecessor
            .map(|(_, entry)| entry)
            .filter(|cached| cached.lineage.as_ref().is_some_and(|prefix| prefix.is_prefix_of(lineage)))
            .map(|cached| (*cached).clone())
            .unwrap_or_default();
        if next.rows < segment.row_count() {
            next.extend(segment, column, analyzer, cancellation, &self.file_admission, || false)?;
        }
        if cancellation.is_cancelled() {
            return Err(crate::accelerate::search_cancelled());
        }
        let visible = segment.row_count();
        let pages: Vec<_> = next.pages.iter()
            .take_while(|page| page.first_row + page.tokens_list().len() as u32 <= visible).cloned().collect();
        let covered = pages.last().map_or(0, |page| page.first_row + page.tokens_list().len() as u32);
        if next.rows > 0 {
            let _ = storage.insert_live(slot, Arc::new(next));
        }
        Ok((pages, covered))
    }

    pub(crate) fn visit_live_matches(&self, database: &str, segment: &rtdb_fold_persisted::live::LiveTable, column: &str,
        query: &rtdb_text::Query, phrases: bool, cancellation: &CancellationToken, visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let request = LiveMatchQuery { snapshot: None, storage: None, database, segment, column, query, phrases };
        self.visit_live_matches_at(request, cancellation, visit)
    }

    pub(crate) fn visit_live_matches_at(&self, request: LiveMatchQuery<'_>, cancellation: &CancellationToken,
        mut visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let LiveMatchQuery { snapshot, storage, database, segment, column, query, phrases } = request;
        let (pages, covered) = if snapshot.is_some() {
            self.open_live_pages(storage, database, segment, column, query.analyzer(), cancellation)?
        } else {
            (Vec::new(), 0)
        };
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
        assert!(matches!(FileError::from_anomaly(rtdb_blob::error::Error::MissingObject("k".into()).into()), FileError::Missing));
        assert!(matches!(FileError::from_anomaly(corrupt_file("bad root")), FileError::Corrupt(_)));
        let worded_alike = rtdb_value::error::Anomaly::fault("rtdb.storage/missing-object", "k");
        assert!(matches!(FileError::from_anomaly(worded_alike), FileError::Unavailable(_)));
    }

    #[test]
    fn live_posting_columns_align_frequencies_and_peak_ties() {
        let budget = MemoryBudget::new(1 << 20);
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
            &budget,
            &CancellationToken::new(),
        ).unwrap().unwrap();
        assert_eq!(page.terms().iter().collect::<Vec<_>>(), [Some("apple"), Some("pear")]);
        assert_eq!(page.rows().value_offsets(), &[0, 3, 5]);
        assert_eq!(page.postings("apple"), Some(&[40, 42, 43][..]));
        assert_eq!(page.postings("pear"), Some(&[40, 42][..]));
        assert_eq!(page.frequencies().values(), &[1, 1, 1, 2, 2]);
        assert_eq!(page.peak_scores().values(), &[rtdb_text::unit_term_score(1), rtdb_text::unit_term_score(2)]);
        assert_eq!(page.peak_ids().iter().collect::<Vec<_>>(), [None, Some(3)]);
        assert_eq!(page.minimum_id, None);
        assert_eq!(budget.used_bytes(), page.retained_bytes());
        assert!(page.retained_bytes() > 0);
        drop(page);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn live_posting_page_refuses_when_budget_cannot_fund_tokens() {
        let budget = MemoryBudget::new(8);
        let row = |text, integer_id| Some(LiveText { text, integer_id });
        let error = LivePostingPage::from_text(
            0,
            &[row("apple pear banana orange", Some(1))],
            rtdb_text::Analyzer::Simple,
            &budget,
            &CancellationToken::new(),
        ).unwrap_err();
        assert_eq!(error.kind, Some(AnomalyKind::ResourceExhausted));
        assert_eq!(budget.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_search_file_on_this_nodes_disk_is_mapped_rather_than_read_into_memory() {
        use rtdb_unit_store::ObjectStore;
        use rtdb_blob::key::ObjectKey;
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(rtdb_testkit::filesystem::open(directory.path()).unwrap());
        let pool = Arc::new(BufferPool::new(store.clone(), 1 << 24, rtdb_testkit::monotonic()));
        let columns = vec!["body".to_string()];
        let rows = vec![crate::SearchRow { position: None, identity: None, iid: [1; 16], system_from: 0, valid_from: 0, valid_to: i64::MAX, op: rtdb_value::time::EventOp::Put, values: vec![Some(rtdb_text::Analyzer::Simple.tokens("an overdue invoice"))] }];
        let key = ObjectKey::new("tables/docs/artefacts/l01-rc-b00/search/docs~a2f3-v1.bin").unwrap();
        store.put(&key, crate::build_search_file(&columns, &rows, "job").unwrap().into()).await.unwrap();
        let runtime = SearchRuntime::new(1 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let file = runtime.file("xtdb", &pool, &key, &columns).await.unwrap();
        assert_eq!(pool.retained_bytes(), 0, "nothing was read through the buffer pool");
        store.delete(&key).await.unwrap();
        assert_eq!(file.matches("body", &rtdb_text::Query::parse("overdue"), rtdb_value::time::TemporalBounds { valid_time: rtdb_value::time::Interval::ALL, system_time: rtdb_value::time::Interval::ALL }).unwrap().len(), 1, "the mapping outlives the delete");
        assert!(matches!(runtime.file("xtdb", &pool, &key, &columns).await, Err(FileError::Missing)));
        store.close_and_wait().await;
    }

    #[tokio::test]
    async fn search_files_use_node_residency_without_private_search_caches() {
        use rtdb_testkit::memory_store::MemoryStore;
        use rtdb_blob::key::ObjectKey;
        use rtdb_unit_store::ObjectStore;
        let store = Arc::new(MemoryStore::default());
        let columns = vec!["body".to_string()];
        let rows: Vec<_> = (0..100).map(|index| crate::SearchRow { position: None, identity: None, iid: [(index / 12) as u8; 16], system_from: -(index as i64), valid_from: 0, valid_to: i64::MAX, op: rtdb_value::time::EventOp::Put,
            values: vec![Some(rtdb_text::Analyzer::Simple.tokens(&format!("word{index} overdue")))] }).collect();
        let bytes = crate::build_search_file(&columns, &rows, "job").unwrap();
        let pool = Arc::new(BufferPool::new(store.clone(), bytes.len() * 2 + bytes.len() / 2, rtdb_testkit::monotonic()));
        let runtime = SearchRuntime::new(1 << 20, &rtdb_unit_store::artefact_io::LocalArtefactStager);
        let keys: Vec<_> = (0..4).map(|index| ObjectKey::new(format!("tables/docs/artefacts/l02-rc-p{index}-b00/search/docs~a2f3-v1.bin")).unwrap()).collect();
        for key in &keys { store.put(key, bytes.clone().into()).await.unwrap(); }
        for key in &keys { assert!(runtime.file("xtdb", &pool, key, &columns).await.is_ok(), "{key}"); }
    }
}

#[cfg(test)]
mod live_coverage_tests {
    use super::*;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_fold_persisted::live::{LiveTable, TableWrite};
    use rtdb_fold_persisted::live::IndexBatch;
    use rtdb_value::{id::{EntityId, TableRef}, time::Interval, ordered::StructFields, timestamp::Timestamp, value::Value};

    #[test]
    fn fts_arrow_live_postings_advance_incrementally_in_node_residency() {
        let memory = MemoryBudget::new(8 << 20);
        let store = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
        let residency = BufferPool::new(store, 8 << 20, rtdb_testkit::monotonic());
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

        let (initial, opened) = runtime.open_live_pages(Some(&residency), "db", &prefix, "body", rtdb_text::Analyzer::Simple, &token).unwrap();
        assert_eq!(opened, 1);
        let (complete, covered) = runtime.open_live_pages(Some(&residency), "db", &extended, "body", rtdb_text::Analyzer::Simple, &token).unwrap();
        assert_eq!(covered, 2);
        assert!(Arc::ptr_eq(&complete[0], &initial[0]), "incremental advance reuses resident predecessor page");
        let matching = rtdb_text::Query::parse("report");
        assert_eq!(runtime.live_rows("db", &extended, "body", &matching).unwrap().values(), &[0, 1]);
        assert_eq!(runtime.live_rows("db", &divergent, "body", &matching).unwrap().values(), &[0]);

        drop((root, prefix, extended, divergent, initial, complete, residency));
        assert_eq!(memory.used_bytes(), 0);
    }
}
