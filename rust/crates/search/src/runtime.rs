//! Stateless search runtime handle: decoded pages and lazy live postings reside in the node's unified
//! [`BufferPool`] (`Residency`) under one memory share and eviction order (Pass K §2, §3 Q3, K-10, K-26).

use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{
    Array, Int64Array, LargeListArray, StringArray, UInt32Array,
    cast::AsArray,
    types::UInt32Type,
};
use arrow_schema::{DataType, Field};
use rtdb_budget::{
    credit::{Credit, FundedVec, try_funded_vec_with_capacity, try_push, try_resize},
    memory::MemoryBudget,
};
use rtdb_columnar::{
    FundedColumn, FundedColumnBuilder, FundedInt64Builder, FundedLargeListBuilder,
    FundedStringBuilder, FundedUInt32Builder,
};
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_format::{batch::PutTextColumn, event::PutText};
use rtdb_query::DatabaseSnapshot;
use rtdb_unit_store::{
    artefact_io::ArtefactStager,
    cache::{BufferPool, Cached, LiveSlot},
};
use rtdb_value::{
    error::Result,
    instant_text::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{SearchAccelerator, SearchDefinition, definitions_in};

const LIVE_POSTING_BYTES: usize = 64 << 20;
const LIVE_PAGE_ROWS: u32 = 1024;

fn visit_live_rows<'a>(
    segment: &'a rtdb_fold_persisted::live::LiveTable,
    from: u32,
    to: u32,
    column: &str,
    mut visit: impl FnMut(u32, &PutTextColumn<'a>, usize) -> Result<bool>,
) -> Result<bool> {
    let mut row = from;
    for (batch, start) in segment.batches_from(from) {
        let end = start + (batch.len() - start).min((to - row) as usize);
        let column = batch.view().put_text_column(column);
        for offset in start..end {
            if !visit(row, &column, offset)? {
                return Ok(false);
            }
            row += 1;
        }
        if row == to {
            break;
        }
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
    #[allow(dead_code)]
    pub(crate) fn score(&self, scorer: &crate::scorer::Scorer) -> f64 {
        match *self {
            Self::Posting(page, row) => page.score(row, scorer),
            Self::Text(text) => scorer.bm25_text(text),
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
    fn terms(&self) -> &StringArray {
        self.terms_col.array().as_string::<i32>()
    }
    fn rows(&self) -> &LargeListArray {
        self.rows_col.array().as_list::<i64>()
    }
    fn frequencies(&self) -> &UInt32Array {
        self.frequencies_col.array().as_primitive::<UInt32Type>()
    }
    fn tokens_list(&self) -> &LargeListArray {
        self.tokens_col.array().as_list::<i64>()
    }
    #[allow(dead_code)]
    fn ids(&self) -> &Int64Array {
        self.ids_col.array().as_primitive::<arrow_array::types::Int64Type>()
    }

    fn retained_bytes(&self) -> usize {
        rtdb_columnar::retained_bytes_of(
            self.terms_col
                .owners()
                .iter()
                .chain(self.rows_col.owners())
                .chain(self.frequencies_col.owners())
                .chain(self.tokens_col.owners())
                .chain(self.ids_col.owners()),
        )
    }

    fn from_rows(
        input: LivePostingInput<'_>,
        available: usize,
        cancellation: &CancellationToken,
        residency: &Arc<MemoryBudget>,
        mut evict: impl FnMut() -> bool,
    ) -> Result<Option<Self>> {
        let LivePostingInput {
            segment,
            column,
            analyzer,
            from,
            to,
        } = input;
        let mut texts = [None; LIVE_PAGE_ROWS as usize];
        let complete = visit_live_rows(segment, from, to, column, |row, column, offset| {
            if cancellation.is_cancelled() {
                return Ok(false);
            }
            if let (event, PutText::Utf8(text)) = column.read(offset)? {
                texts[(row - from) as usize] = Some(LiveText {
                    text,
                    integer_id: integer_sql_id(&event),
                });
            }
            Ok(true)
        })?;
        if !complete {
            return Ok(None);
        }
        loop {
            let page_budget = residency.scope_with_limit(available);
            match Self::from_text(
                from,
                &texts[..(to - from) as usize],
                analyzer,
                &page_budget,
                cancellation,
            ) {
                Ok(page) => return Ok(page),
                Err(error) if error.kind == rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted) => {
                    let free = residency.limit_bytes().saturating_sub(residency.used_bytes());
                    if free >= available || !evict() {
                        return Ok(None);
                    }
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
        for text in texts {
            if cancellation.is_cancelled() {
                return Ok(None);
            }
            if let Some(LiveText {
                text,
                integer_id: id,
            }) = *text
            {
                let mut token_error = None;
                analyzer.visit_tokens(text, |word| {
                    if token_error.is_none()
                        && let Err(error) = token_builder.values().append_value(word)
                    {
                        token_error = Some(error);
                    }
                });
                if let Some(error) = token_error {
                    return Err(error);
                }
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
        const POSTING_ENTRY_BYTES: usize = size_of::<(&str, LiveTermPostings)>() + 64;
        let mut postings = BTreeMap::<&str, LiveTermPostings>::new();
        for row in 0..tokens.len() {
            if cancellation.is_cancelled() {
                return Ok(None);
            }
            if tokens.is_null(row) {
                continue;
            }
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
        if cancellation.is_cancelled() {
            return Ok(None);
        }
        let mut offsets: FundedVec<i64> =
            try_funded_vec_with_capacity(postings.len().saturating_add(1), scratch.allocator())?;
        try_push(&mut offsets, 0i64)?;
        let mut total_postings = 0usize;
        for term in postings.values() {
            total_postings = total_postings.saturating_add(term.count);
            try_push(&mut offsets, total_postings as i64)?;
        }
        let mut rows: FundedVec<u32> =
            try_funded_vec_with_capacity(total_postings, scratch.allocator())?;
        try_resize(&mut rows, total_postings, 0u32)?;
        let mut frequencies: FundedVec<u32> =
            try_funded_vec_with_capacity(total_postings, scratch.allocator())?;
        try_resize(&mut frequencies, total_postings, 0u32)?;
        let mut terms_builder = FundedStringBuilder::with_capacity(&credit, postings.len(), 0)?;
        for ((&term_text, term), &start) in postings.iter_mut().zip(offsets.iter()) {
            terms_builder.append_value(term_text)?;
            term.next = start as usize;
            term.last_row = None;
        }
        let terms_col = terms_builder.finish()?;
        for row in 0..tokens.len() {
            if cancellation.is_cancelled() {
                return Ok(None);
            }
            if tokens.is_null(row) {
                continue;
            }
            for token in token_offsets[row] as usize..token_offsets[row + 1] as usize {
                let term = postings
                    .get_mut(values.value(token))
                    .expect("counted live term");
                if term.last_row != Some(row) {
                    rows[term.next] = from + row as u32;
                    term.next += 1;
                    term.last_row = Some(row);
                }
                frequencies[term.next - 1] += 1;
            }
        }
        drop(postings);

        let mut rows_builder = FundedLargeListBuilder::new(
            &credit,
            Arc::new(Field::new("item", DataType::UInt32, false)),
            FundedUInt32Builder::with_capacity(&credit, total_postings)?,
        );
        for span in offsets.windows(2) {
            if cancellation.is_cancelled() {
                return Ok(None);
            }
            let range = span[0] as usize..span[1] as usize;
            rows_builder.values().append_slice(&rows[range])?;
            rows_builder.append(true)?;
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
        }))
    }

    fn term_index(&self, term: &str) -> Option<usize> {
        let terms = self.terms();
        let mut first = 0;
        let mut end = terms.len();
        while first < end {
            let middle = first + (end - first) / 2;
            if terms.value(middle) < term {
                first = middle + 1;
            } else {
                end = middle;
            }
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

    fn score(&self, row: u32, scorer: &crate::scorer::Scorer) -> f64 {
        let offsets = self.tokens_list().value_offsets();
        let offset = (row - self.first_row) as usize;
        let length = crate::bm25::stored_length((offsets[offset + 1] - offsets[offset]) as usize);
        let rows = self.rows().values().as_primitive::<UInt32Type>().values();
        let frequencies = self.frequencies();
        scorer
            .query()
            .terms()
            .iter()
            .enumerate()
            .map(|(index, term)| {
                let frequency = self
                    .posting_range(term)
                    .and_then(|range| {
                        rows[range.clone()]
                            .binary_search(&row)
                            .ok()
                            .map(|offset| frequencies.value(range.start + offset))
                    })
                    .unwrap_or(0);
                scorer.term_score(index, frequency, length)
            })
            .fold(-0.0, |total, term| total + term)
    }

    pub(crate) fn visit(
        &self,
        query: &rtdb_text::Query,
        phrases: bool,
        mut visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let Some(mut lists) = query
            .terms()
            .iter()
            .map(|term| self.postings(term))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(true);
        };
        lists.sort_by_key(|rows| rows.len());
        let Some((shortest, rest)) = lists.split_first() else {
            return Ok(true);
        };
        for &row in *shortest {
            if !rest.iter().all(|other| other.binary_search(&row).is_ok()) {
                continue;
            }
            if phrases && !query.matches_arrow(&self.tokens(row)) {
                continue;
            }
            if !visit(row, LiveMatch::Posting(self, row))? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn tokens(&self, row: u32) -> StringArray {
        let row = (row - self.first_row) as usize;
        let tokens = self.tokens_list();
        let offsets = tokens.value_offsets();
        let first = offsets[row] as usize;
        tokens
            .values()
            .as_string::<i32>()
            .slice(first, offsets[row + 1] as usize - first)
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
            let to = from
                .saturating_add(LIVE_PAGE_ROWS)
                .min(segment.row_count());
            let remaining = LIVE_POSTING_BYTES.saturating_sub(self.bytes);
            let input = LivePostingInput {
                segment,
                column,
                analyzer,
                from,
                to,
            };
            let Some(page) = LivePostingPage::from_rows(
                input,
                remaining,
                cancellation,
                residency,
                &mut evict,
            )?
            else {
                break;
            };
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

/// Stateless search runtime handle: decoded pages and lazy live postings reside in the node's unified
/// [`BufferPool`] (`Residency`) under one memory share and eviction order (Pass K §2, §3 Q3, K-10, K-26).
pub struct SearchRuntime {
    pub(crate) stager: &'static dyn ArtefactStager,
    file_admission: Arc<MemoryBudget>,
}

impl SearchRuntime {
    pub fn new(file_bytes: usize, stager: &'static dyn ArtefactStager) -> Arc<Self> {
        Arc::new(Self {
            stager,
            file_admission: MemoryBudget::new(file_bytes),
        })
    }

    pub fn accelerator(self: &Arc<Self>) -> Arc<SearchAccelerator> {
        Arc::new(SearchAccelerator::with_runtime(Arc::clone(self)))
    }

    /// Reads the search declarations directly from `read`'s captured table catalog (no cache or clock).
    pub async fn definitions(
        &self,
        database: &str,
        read: &DatabaseSnapshot,
        memory: &Arc<MemoryBudget>,
        now: Instant,
        cancellation: &CancellationToken,
    ) -> Result<Arc<Vec<SearchDefinition>>> {
        Ok(Arc::new(
            definitions_in(database, read.clone(), Arc::clone(memory), now, cancellation).await?,
        ))
    }

    /// The rows of a live segment whose column holds every term of the query; phrases are left to the caller.
    pub fn live_rows(
        &self,
        database: &str,
        segment: &rtdb_fold_persisted::live::LiveTable,
        column: &str,
        query: &rtdb_text::Query,
    ) -> Result<UInt32Array> {
        let mut matching = Vec::new();
        self.visit_live_matches(
            database,
            segment,
            column,
            query,
            false,
            &CancellationToken::new(),
            |row, _| {
                matching.push(row);
                Ok(true)
            },
        )?;
        Ok(UInt32Array::from(matching))
    }

    fn live_slot(
        database: &str,
        segment: &rtdb_fold_persisted::live::LiveTable,
        column: &str,
        analyzer: rtdb_text::Analyzer,
    ) -> LiveSlot {
        LiveSlot {
            database: database.to_owned(),
            table: segment.table().schema_and_table(),
            live_generation: u64::from(segment.row_count()),
            kind: format!(
                "search:{column}:{analyzer}:{}",
                segment.row_lineage().generation_address()
            ),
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
            && hit
                .lineage
                .as_ref()
                .is_some_and(|cached| cached.admits(lineage))
        {
            let visible = segment.row_count();
            let pages: Vec<_> = hit
                .pages
                .iter()
                .take_while(|page| page.first_row + page.tokens_list().len() as u32 <= visible)
                .cloned()
                .collect();
            let covered = pages
                .last()
                .map_or(0, |page| page.first_row + page.tokens_list().len() as u32);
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
            .filter(|cached| {
                cached
                    .lineage
                    .as_ref()
                    .is_some_and(|prefix| prefix.is_prefix_of(lineage))
            })
            .map(|cached| (*cached).clone())
            .unwrap_or_default();
        if next.rows < segment.row_count() {
            next.extend(
                segment,
                column,
                analyzer,
                cancellation,
                &self.file_admission,
                || false,
            )?;
        }
        if cancellation.is_cancelled() {
            return Err(crate::accelerate::search_cancelled());
        }
        let visible = segment.row_count();
        let pages: Vec<_> = next
            .pages
            .iter()
            .take_while(|page| page.first_row + page.tokens_list().len() as u32 <= visible)
            .cloned()
            .collect();
        let covered = pages
            .last()
            .map_or(0, |page| page.first_row + page.tokens_list().len() as u32);
        if next.rows > 0 {
            let _ = storage.insert_live(slot, Arc::new(next));
        }
        Ok((pages, covered))
    }

    pub(crate) fn visit_live_matches(
        &self,
        database: &str,
        segment: &rtdb_fold_persisted::live::LiveTable,
        column: &str,
        query: &rtdb_text::Query,
        phrases: bool,
        cancellation: &CancellationToken,
        visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let request = LiveMatchQuery {
            snapshot: None,
            storage: None,
            database,
            segment,
            column,
            query,
            phrases,
        };
        self.visit_live_matches_at(request, cancellation, visit)
    }

    pub(crate) fn visit_live_matches_at(
        &self,
        request: LiveMatchQuery<'_>,
        cancellation: &CancellationToken,
        mut visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        let LiveMatchQuery {
            snapshot,
            storage,
            database,
            segment,
            column,
            query,
            phrases,
        } = request;
        let (pages, covered) = if snapshot.is_some() {
            self.open_live_pages(
                storage,
                database,
                segment,
                column,
                query.analyzer(),
                cancellation,
            )?
        } else {
            (Vec::new(), 0)
        };
        for page in pages {
            if cancellation.is_cancelled() {
                return Err(crate::accelerate::search_cancelled());
            }
            if !page.visit(query, phrases, &mut visit)? {
                return Ok(false);
            }
        }
        Self::visit_live_suffix(segment, column, query, phrases, covered, cancellation, visit)
    }

    pub(crate) fn visit_live_suffix(
        segment: &rtdb_fold_persisted::live::LiveTable,
        column: &str,
        query: &rtdb_text::Query,
        phrases: bool,
        covered: u32,
        cancellation: &CancellationToken,
        mut visit: impl FnMut(u32, LiveMatch<'_>) -> Result<bool>,
    ) -> Result<bool> {
        if cancellation.is_cancelled() {
            return Err(crate::accelerate::search_cancelled());
        }
        if query.terms().is_empty() {
            return Ok(true);
        }
        visit_live_rows(segment, covered, segment.row_count(), column, |row, column, offset| {
            if row % 128 == 0 && cancellation.is_cancelled() {
                return Err(crate::accelerate::search_cancelled());
            }
            let (_, PutText::Utf8(text)) = column.read(offset)? else {
                return Ok(true);
            };
            if query.text_terms(text, phrases).2 {
                visit(row, LiveMatch::Text(text))
            } else {
                Ok(true)
            }
        })
    }
}

fn integer_sql_id(event: &rtdb_format::event::EventRef<'_>) -> Option<i64> {
    match event.put_identity().ok().flatten() {
        Some(rtdb_columnar::EntityIdRef::Integer(id)) => Some(id),
        _ => None,
    }
}
