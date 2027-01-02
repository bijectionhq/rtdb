use rtdb_value::error::public;
use futures::{future::{Either, join_all, select}, lock::Mutex};
use tokio_util::sync::CancellationToken;
use std::{borrow::Cow, collections::{BTreeMap, BTreeSet, VecDeque}, num::NonZeroUsize, ops::ControlFlow, sync::{Arc, OnceLock}};

use arrow_array::Array;
use arrow_schema::{DataType, Field as ArrowField};
use async_trait::async_trait;
use futures::StreamExt;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::{CatalogTrie, erasure_units_of};
use rtdb_fold_persisted::live::{CompactCellRef, IndexBatch, LivePutCounts, LiveTable, LocatedRows, PagePuts};
use rtdb_fold_core::temporal::{HistoryResolver, ResolvedRow, basis::Basis, repr::{PointCell as AsOfResolver, covers_history}};
use rtdb_format::metadata::{LeafStatistics, iid_path::{MAX_IID_DEPTH, path_range}};
use rtdb_format::SelectionWalk;
use rtdb_format::trie::{PageSummary, PruningOptions, TemporalSummary, select_pages_from_iter, select_pages_with_scratch};
use rtdb_fold_persisted::{erasure::{masked_batch_event_op, masked_event_op, unit_mask_columns}, persisted::{PageRoute, ScanProjection, page_reaches}, snapshot::Snapshot};
use rtdb_catalog::ForkCap;
use rtdb_unit_store::cache::{BufferPool, CacheLease};
use rtdb_plan::{Expr, Field, Scan, Schema};
use rtdb_columnar::{BatchCursor, BatchWork, Column, ColumnBatch, PredicateSelection};
use rtdb_storage_encoding::algebra::cut;
use rtdb_storage_encoding::byte_sum::ByteSum;
use {
    rtdb_storage_encoding::{time::{EventHeader, EventOp}, id::{Iid, StatsSeed}},
    rtdb_value::{time::TemporalBounds, error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_storage_encoding::{value::Value, zone::ZoneId},
    rtdb_domain::scope::StatementScope,
};
use rtdb_format_keys::table_keys::TrieKey;

use crate::partition_step::{self, LeafMatchVerdict, prefetch_remaining};
use rtdb_plan::{CandidateIids, IidScope};
use crate::{compact::CompactField, invalid, point_resolver, row_heads::{self, Head}, JoinFilterHeaders, JoinFilterObservation,
    OpenedRange, PageRange, PageTest, RangeFile, RangePageRead, RangeReadBatch, RowVisibility,
    SCAN_LOOK_AHEAD_TASKS, ScanCounts, ScanObservation, ScanSource, ScanTask, ScanTaskPlan, check_page_order,
    file_iid_range, gather, gather_with_funded_columns, history_column,
    observation::visit_arrow_buffers, projection::no_batch, summarize_headers};

mod put_runs;

const SCAN_BATCH_PAGES: usize = 4;

pub trait PartitionNarrowing: Clone + Send + Sync {
    fn path_matches(&self, schema: &[Field], lower: Iid, upper: Iid, canonical: bool) -> bool;
    fn page_matches(&self, schema: &[Field], columns: &LeafStatistics<'_>, seed: StatsSeed, memory: &Arc<MemoryBudget>) -> Result<bool>;
    fn sorted_iid_probe(&self, schema: &[Field], canonical: bool, lower: Iid) -> Option<SelectionWalk<'_>>;
}

/// A single total comparison on a UTF-8 field, after temporal resolution.
pub enum TextPredicate {
    Equal(String),
    Prefix(String),
}

fn is_utf8_column(expr: &Expr) -> bool {
    use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
    let Expr::Column { data_type, .. } = expr else { return false };
    let scalar = match data_type { LogicalType::Maybe(inner) => inner.as_ref(), ty => ty };
    *scalar == LogicalType::Scalar(ScalarType::Utf8)
}

fn bind_eq_text(left: &Expr, right: &Expr) -> Option<TextPredicate> {
    let (column, literal) = if is_utf8_column(left) { (left, right) } else { (right, left) };
    let Expr::Literal(Value::Utf8(text)) = literal else { return None };
    is_utf8_column(column).then(|| TextPredicate::Equal(text.clone()))
}

fn bind_like_text(expr: &Expr, pattern: &Expr) -> Option<TextPredicate> {
    if !is_utf8_column(expr) { return None; }
    let Expr::Literal(Value::Utf8(text)) = pattern else { return None };
    let prefix = text.strip_suffix('%')?;
    (!prefix.contains(['%', '_'])).then(|| TextPredicate::Prefix(prefix.to_owned()))
}

fn all_rows_are_puts(rows: &[ResolvedRow<(u32, u32)>], handle: u32, operations: &arrow_array::UnionArray, put: i8) -> bool {
    rows.iter().all(|row| {
        let at = row.source.1 as usize;
        at < operations.len() && partition_step::text_row_admitted(row.source.0, handle, at, operations.len(), operations.type_id(at), put)
    })
}

fn put_union_type_id(operations: &arrow_array::UnionArray) -> Option<i8> {
    let DataType::Union(fields, _) = operations.data_type() else { return None };
    fields.iter().find(|(_, field)| field.name() == "put").map(|(id, _)| id)
}

fn build_text_selection(
    rows: &[ResolvedRow<(u32, u32)>],
    operations: &arrow_array::UnionArray,
    column: &rtdb_format::fsst::FsstStringColumn,
    literal: &[u8],
    prefix: bool,
    memory: &Arc<MemoryBudget>,
) -> Option<PredicateSelection> {
    PredicateSelection::build(rows.len(), memory, |bits| {
        for row in rows {
            let at = row.source.1 as usize;
            let keep = column.matches(operations.value_offset(at), literal, prefix)
                .ok_or_else(|| invalid(crate::errors::EVENT_SCHEMA, "Invalid compressed put cell"))?;
            bits.append(keep);
        }
        Ok(())
    }).ok()
}

impl TextPredicate {
    pub fn bind(expr: &Expr) -> Option<Self> {
        match expr {
            Expr::Binary { op: rtdb_plan::BinaryOp::Eq, left, right } => bind_eq_text(left, right),
            Expr::Like { expr, pattern, escape: None, case_insensitive: false, negated: false } =>
                bind_like_text(expr, pattern),
            _ => None,
        }
    }

    fn select(&self, name: &str, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>],
        memory: &Arc<MemoryBudget>) -> Option<PredicateSelection> {
        let handle = rows.first()?.source.0;
        let batch = batches.get(handle as usize)?;
        if let Some(field) = CompactField::bind(batch, name) {
            if rows.iter().any(|row| row.source.0 != handle) { return None; }
            return self.select_compact(field, rows, memory);
        }
        let operations = partition_step::text_operations(batch.view().operations())?;
        let put = put_union_type_id(operations)?;
        if !all_rows_are_puts(rows, handle, operations, put) { return None; }
        let (literal, prefix) = match self {
            Self::Equal(text) => (text.as_bytes(), false),
            Self::Prefix(text) => (text.as_bytes(), true),
        };
        let column = batch.compressed_text(name)?;
        build_text_selection(rows, operations, &column, literal, prefix, memory)
    }

    fn select_compact(
        &self, field: CompactField<'_>, rows: &[ResolvedRow<(u32, u32)>], memory: &Arc<MemoryBudget>,
    ) -> Option<PredicateSelection> {
        PredicateSelection::build(rows.len(), memory, |bits| {
            for row in rows {
                bits.append(match field.cell(row.source.1 as usize)? {
                    CompactCellRef::Null => false,
                    CompactCellRef::Utf8(text) => match self {
                        Self::Equal(literal) => text == literal.as_str(),
                        Self::Prefix(prefix) => text.starts_with(prefix.as_str()),
                    },
                    _ => return Err(invalid(crate::errors::EVENT_SCHEMA, "Compact text predicate requires a UTF-8 field")),
                });
            }
            Ok(())
        }).ok()
    }
}

pub trait PartitionFilter: Send + Sync {
    fn text_predicate(&self) -> Option<&TextPredicate>;
    fn schema(&self) -> &Schema;
}

#[async_trait]
pub trait ScanEvaluator: BatchWork + Clone + Send + 'static {
    type Narrowing: PartitionNarrowing;
    type Filter: PartitionFilter;

    fn cancellation(&self) -> Option<[&CancellationToken; 2]>;

    /// The session zone, in which `select_filter` places dates and local timestamps.
    fn zone(&self) -> ZoneId;
    async fn evaluate_constant(&self, expression: &Expr) -> Result<Value>;
    async fn select_filter(&self, filter: &Self::Filter, input: &ColumnBatch) -> Result<PredicateSelection>;
}

/// Page tests need a literal only for the lifetime of the scan description.
async fn page_operand<'a>(execution: &impl ScanEvaluator, expression: &'a Expr) -> Result<Cow<'a, Value>> {
    if let Expr::Literal(value) = expression {
        execution.check_cancelled()?;
        return Ok(Cow::Borrowed(value));
    }
    execution.evaluate_constant(expression).await.map(Cow::Owned)
}

#[derive(Clone, Copy)]
pub struct ScanPolicy {
    pub basis: Option<Basis>,
    pub range_event_positions: bool,
    pub bypass_temporal_pruning: bool,
}

const SCAN_WORKERS: usize = 4;

async fn finish_scan_workers<F, T>(workers: impl IntoIterator<Item = F>, cancellation: Option<[&CancellationToken; 2]>) -> Option<Vec<T>>
where F: std::future::Future<Output = T>,
{
    let workers = join_all(workers);
    let Some([query, owner]) = cancellation else { return Some(workers.await); };
    let cancelled = async {
        let query = query.cancelled();
        let owner = owner.cancelled();
        futures::pin_mut!(query, owner);
        select(query, owner).await;
    };
    futures::pin_mut!(cancelled, workers);
    match select(cancelled, workers).await {
        Either::Left(_) => None,
        Either::Right((finished, _)) => Some(finished),
    }
}

struct ScanReadAhead {
    next_index: usize,
    batch: RangeReadBatch,
}

struct FundedProjection {
    scan: ScanProjection,
    _reservation: Arc<MemoryReservation>,
}

/// Every file and parallel worker of a partition reads the same put fields.
#[derive(Default)]
struct FileDescriptors {
    entries: Vec<Mutex<Box<dyn RangeFile>>>,
    projection: OnceLock<FundedProjection>,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl FileDescriptors {
    #[allow(clippy::indexing_slicing, reason = "Each file page takes its number from the push of its file, and none is ever removed.")]
    fn file(&self, index: usize) -> &Mutex<Box<dyn RangeFile>> { &self.entries[index] }

    fn admit(&mut self, count: usize, descriptor_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self._reservation.is_some() { return Ok(()); }
        let mutex_bytes = size_of::<Mutex<Box<dyn RangeFile>>>() - size_of::<Box<dyn RangeFile>>();
        let bytes = partition_step::file_descriptors_bytes(count, descriptor_bytes, mutex_bytes)
            .ok_or_else(|| invalid(crate::errors::SCAN_FILE_SIZE, "Scan file descriptor capacity exceeds addressable memory"))?;
        let reservation = memory.reserve(bytes)?;
        self.entries.try_reserve_exact(count).map_err(|error| invalid(crate::errors::SCAN_FILE_SIZE, error.to_string()))?;
        self._reservation = Some(reservation);
        Ok(())
    }
}

/// A file page carries its trie's fork cap, if the file is a fork ancestor's: the scan skips its events above it.
pub enum PageSource {
    Live { table: Arc<LiveTable>, rows: Arc<LocatedRows> },
    File { file: usize, page: usize, rows: Option<i64>, trie: Arc<TrieKey>, cap: Option<ForkCap> },
}

/// What a page's events are read under: its file's fork cap, none for a live page.
#[derive(Clone, Copy, Default)]
struct PageHide { cap: Option<ForkCap> }

impl PageHide {
    fn for_page(page: &Page) -> Self {
        match page.source {
            PageSource::File { cap, .. } => Self { cap },
            PageSource::Live { .. } => Self::default(),
        }
    }

    /// Ancestral erases survive the fork cut.
    fn clip_header(&self, header: EventHeader) -> Option<EventHeader> {
        match self.cap {
            Some(cap) => cap.clip_header(header),
            None => Some(header),
        }
    }
}
pub struct Page { pub lower: Iid, pub upper: Iid, pub priority: usize, pub source: PageSource, summary: PageSummary, content_matches: bool }

#[derive(Default)]
struct PageDescriptors {
    entries: Vec<Page>,
    capacity: usize,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl PageDescriptors {
    #[allow(clippy::indexing_slicing, reason = "The task plan, the page summaries and `loaded` number these pages, and none is removed once they are planned.")]
    fn page(&self, index: usize) -> &Page { &self.entries[index] }

    fn push(&mut self, page: Page, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.entries.len() == self.capacity {
            let size_error = || invalid(crate::errors::SCAN_PAGE_SIZE, "Scan page descriptor capacity exceeds addressable memory");
            let (capacity, bytes) = partition_step::doubled_capacity_bytes(self.capacity, std::mem::size_of::<Page>()).ok_or_else(size_error)?;
            let reservation = memory.reserve(bytes)?;
            self.entries.try_reserve_exact(capacity - self.entries.len()).map_err(|error| invalid(crate::errors::SCAN_PAGE_SIZE, error.to_string()))?;
            self.capacity = capacity;
            self._reservation = Some(reservation);
        }
        self.entries.push(page);
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub struct MetadataVisit { node: usize, path: [u8; MAX_IID_DEPTH], depth: usize, recency: Timestamp }

#[derive(Default)]
struct MetadataStack {
    entries: Vec<MetadataVisit>,
    capacity: usize,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl MetadataStack {
    fn push(&mut self, visit: MetadataVisit, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.entries.len() == self.capacity {
            let size_error = || invalid(crate::errors::SCAN_METADATA_SIZE, "Scan metadata traversal capacity exceeds addressable memory");
            let (capacity, bytes) = partition_step::doubled_capacity_bytes(self.capacity, std::mem::size_of::<MetadataVisit>()).ok_or_else(size_error)?;
            let reservation = memory.reserve(bytes)?;
            self.entries.try_reserve_exact(capacity - self.entries.len()).map_err(|error| invalid(crate::errors::SCAN_METADATA_SIZE, error.to_string()))?;
            self.capacity = capacity;
            self._reservation = Some(reservation);
        }
        self.entries.push(visit);
        Ok(())
    }
}

fn summary_bytes(count: usize) -> Result<usize> {
    rtdb_storage_encoding::byte_sum::ByteSum::of(count).times(std::mem::size_of::<PageSummary>()).plus(256)
        .bytes_or(|| invalid(crate::errors::SCAN_SUMMARY_SIZE, "Scan summary capacity exceeds addressable memory"))
}

/// A loaded page's rows.
/// `Absent` is a file page whose key is lost and which the read law explains: it holds no row.
#[derive(Clone)]
enum ActiveRows { Live { table: Arc<LiveTable>, rows: Arc<LocatedRows> }, File(Arc<IndexBatch>), Absent }
struct LoadedPage { rows: ActiveRows, _reservation: Arc<MemoryReservation> }
impl ActiveRows {
    fn len(&self) -> usize {
        match self {
            Self::Live { rows, .. } => rows.headers().len(),
            Self::File(batch) => batch.len(),
            Self::Absent => 0,
        }
    }
    fn header_reader(&self) -> Result<rtdb_fold_persisted::live::BatchHeaders<'_>> {
        match self {
            Self::Live { rows, .. } => Ok(rtdb_fold_persisted::live::BatchHeaders::Slice(rows.headers())),
            Self::File(batch) => batch.header_reader(),
            Self::Absent => Ok(rtdb_fold_persisted::live::BatchHeaders::Slice(&[])),
        }
    }
    fn first_header(&self) -> Option<EventHeader> {
        match self {
            Self::Live { rows, .. } => rows.headers().first().copied(),
            Self::File(batch) => batch.first_header(),
            Self::Absent => None,
        }
    }
    fn last_header(&self) -> Option<EventHeader> {
        match self {
            Self::Live { rows, .. } => rows.headers().last().copied(),
            Self::File(batch) => batch.last_header(),
            Self::Absent => None,
        }
    }
    fn puts(&self) -> Option<PagePuts<'_>> {
        match self {
            Self::Live { rows, .. } => rows.puts(),
            Self::File(batch) => batch.page_puts(),
            Self::Absent => None,
        }
    }

    fn location(&self, index: usize) -> Result<(u32, u32)> {
        match self {
            Self::Live { rows, .. } => rows.locations().get(index).copied().ok_or_else(row_past_page),
            Self::File(_) => partition_step::file_location(index)
                .ok_or_else(|| invalid(crate::errors::PAGE_SIZE, "A page row exceeds u32 addressing")),
            Self::Absent => Err(absent_row()),
        }
    }

    /// The batch holding row `index`, the slot that names it within this page, and the row's position in it.
    fn batch(&self, index: usize) -> Result<(usize, &Arc<IndexBatch>, u32)> {
        match self {
            Self::Live { table, .. } => { let at = self.location(index)?; let (batch, row) = table.batch_at(at)?; Ok((at.0 as usize, batch, row)) }
            Self::File(batch) => Ok((0, batch, self.location(index)?.1)),
            Self::Absent => Err(absent_row()),
        }
    }
    fn header(&self, index: usize) -> Result<EventHeader> {
        if index == 0 && let Some(first) = self.first_header() { return Ok(first); }
        match self { Self::Live { rows, .. } => rows.headers().get(index).copied().ok_or_else(row_past_page), Self::File(batch) => batch.header(index), Self::Absent => Err(absent_row()) }
    }

    /// The first row from `start` on that is not `before`.
    fn seek(&self, start: usize, before: impl Fn(EventHeader) -> bool) -> Result<usize> {
        let reader = self.header_reader()?;
        cut::try_partition_places(start, reader.len(), |row| reader.get(row).map(&before))
    }

    /// The first row from `start` on whose IID is not `before`.
    fn seek_iid(&self, start: usize, before: impl Fn(Iid) -> bool) -> Result<usize> {
        if start == 0 && let Some(first) = self.first_header() && !before(first.iid) { return Ok(0); }
        let reader = self.header_reader()?;
        cut::try_partition_places(start, reader.len(), |row| reader.iid(row).map(&before))
    }
}
fn absent_row() -> Anomaly { invalid(crate::errors::ABSENT_PAGE, "A page the read law reads as absent holds no row") }

fn row_past_page() -> Anomaly { invalid(crate::errors::PAGE_SIZE, "A scan names a row past the end of its page") }

fn loaded_rows(loaded: &BTreeMap<usize, LoadedPage>, index: usize) -> Result<&ActiveRows> {
    loaded.get(&index).map(|page| &page.rows).ok_or_else(|| invalid(crate::errors::ABSENT_PAGE, "A scan task reads a page it has not loaded"))
}

/// A page that stands at the row of `header`. `place` is the priority of its source, the row in the page and the page's place
/// among those of the task.
fn standing(header: EventHeader, place: (usize, usize, usize)) -> Head { Head { rank: header.rank(place), header } }

enum ResolvedScanTask {
    Projected(ColumnBatch),
    Predicate { rows: ActiveRows, window: partition_step::PutWindow, input: ColumnBatch, _reservation: Arc<MemoryReservation> },
    Stored { groups: std::vec::IntoIter<put_runs::StoredGroup>, _reservation: Arc<MemoryReservation> },
    Groups(ResolvedGroups),
}

struct ResolvedGroups {
    groups: Vec<Vec<ResolvedRow<(u32, u32)>>>,
    batches: Vec<Arc<IndexBatch>>,
    _reservation: Arc<MemoryReservation>,
    group_reservations: Vec<Arc<MemoryReservation>>,
}

struct FilteredScan<'a, W: ScanEvaluator> {
    filter: &'a W::Filter,
    evaluator: &'a W,
}

impl<W: ScanEvaluator> FilteredScan<'_, W> {
    async fn evaluate_group_filter(
        &self, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>],
    ) -> Result<(PredicateSelection, Option<ColumnBatch>)> {
        let filter = self.filter;
        let memory = self.evaluator.memory();
        let compressed = match (filter.text_predicate(), filter.schema().fields()) {
            (Some(test), [field]) => test.select(&field.name, rows, batches, memory),
            _ => None,
        };
        if let Some(selection) = compressed { return Ok((selection, None)); }
        let input = gather(rows, batches, filter.schema().fields(), memory, |_| Ok(None))?;
        let selection = self.evaluator.select_filter(filter, &input).await?;
        Ok((selection, Some(input)))
    }

    fn apply_selection<'r>(
        selection: PredicateSelection, input: Option<ColumnBatch>, rows: &'r mut [ResolvedRow<(u32, u32)>],
        limit: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<(&'r [ResolvedRow<(u32, u32)>], Option<ColumnBatch>)> {
        selection.validate_len(rows.len())?;
        if selection.is_empty() { return Ok((&[], None)); }
        let count = selection.count().min(limit);
        if count == rows.len() { return Ok((rows, input)); }
        if let Some(span) = selection.contiguous_prefix(limit) {
            drop(selection);
            let page = match input {
                Some(input) if input.filter_slice_fits(span.clone(), memory) => Some(input.slice(span.start, span.len(), memory)?),
                _ => None,
            };
            return Ok((rows.get(span).ok_or_else(row_past_page)?, page));
        }
        drop(input);
        // Set bits are increasing, so writing a survivor cannot overwrite a future input.
        for (out, at) in selection.mask().values().set_indices().take(count).enumerate() {
            if out == at { continue; }
            let row = rows.get(at).ok_or_else(row_past_page)?.clone();
            *rows.get_mut(out).ok_or_else(row_past_page)? = row;
        }
        Ok((rows.get(..count).ok_or_else(row_past_page)?, None))
    }

    async fn next_batch<'r>(
        &self, rows: &'r mut [ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>], limit: usize,
    ) -> Result<(&'r [ResolvedRow<(u32, u32)>], Option<ColumnBatch>)> {
        let (selection, input) = self.evaluate_group_filter(rows, batches).await?;
        self.evaluator.check_cancelled()?;
        Self::apply_selection(selection, input, rows, limit, self.evaluator.memory())
    }
}

/// What one partition's scan reads, fixed when it opens.
#[derive(Clone)]
pub struct PartitionRead<W: ScanEvaluator> {
    pub snapshot: Snapshot,
    pub storage: Arc<BufferPool>,
    pub scan: Scan,
    pub evaluator: W,
    pub source: Arc<dyn ScanSource>,
    pub policy: ScanPolicy,
    pub bounds: TemporalBounds,
    pub pushdowns: Option<W::Narrowing>,
    pub canonical_entity_iids: bool,
    /// The explicit read scope placed from auth admission.
    pub visibility: StatementScope,
    /// The inclusive IID range the scan is confined to, by its fragment's prefix and its `_id` range predicates; every IID, otherwise.
    pub confined: Option<(Iid, Iid)>,
    /// The rows of old erases that the scan reads from the ledger, once for all its partitions, where a page has no key.
    pub asked: Arc<rtdb_fold_persisted::read::AskedLedger>,
}

pub struct PartitionScan<W: ScanEvaluator> {
    read: Arc<PartitionRead<W>>,
    visibility: RowVisibility,
    initialized: bool,
    files: Arc<FileDescriptors>,
    pages: Arc<PageDescriptors>,
    tasks: Option<ScanTaskPlan>,
    read_ahead: Option<ScanReadAhead>,
    prefetched: VecDeque<Result<ResolvedScanTask>>,
    retry: VecDeque<ScanTask>,
    loaded: BTreeMap<usize, LoadedPage>,
    pending: Option<(ResolvedGroups, usize)>,
    counts: Option<(Arc<LivePutCounts>, usize)>,
    count_only: bool,
    filter: Option<Arc<W::Filter>>,
    prefix: Option<NonZeroUsize>,
    observation: Arc<dyn ScanObservation>,
    join_filter: Option<Arc<dyn JoinFilterObservation>>,
    read_any_rows: bool,
    candidate_iids: Option<CandidateIids>,
}

impl<W: ScanEvaluator> PartitionScan<W> {
    pub fn new(read: PartitionRead<W>, observation: Arc<dyn ScanObservation>) -> Self {
        Self::projected(read, observation, None, None)
    }

    /// Bind one whole-IID restriction before planning pages or buffering any output.
    pub fn projected(
        mut read: PartitionRead<W>, observation: Arc<dyn ScanObservation>,
        candidates: Option<CandidateIids>, join_filter: Option<Arc<dyn JoinFilterObservation>>,
    ) -> Self {
        let candidate_iids = match (&mut read.scan.access, candidates) {
            (rtdb_plan::ScanAccess::Points { iids, .. }, Some(offered)) => {
                iids.retain(|iid| offered.contains(*iid));
                None
            }
            (rtdb_plan::ScanAccess::Full { .. }, offered) => offered,
            (rtdb_plan::ScanAccess::Points { .. }, None) => None,
        };
        let visibility = RowVisibility::for_scan(&read.snapshot, &read.scan, read.bounds, &read.visibility);
        Self { read: Arc::new(read), visibility, candidate_iids, initialized: false, files: Arc::default(), pages: Arc::default(), tasks: None, read_ahead: None,
            prefetched: VecDeque::new(), retry: VecDeque::new(), loaded: BTreeMap::new(),
            pending: None, counts: None, count_only: false, filter: None, prefix: None, observation, join_filter, read_any_rows: false }
    }

    pub fn set_filter(&mut self, filter: Arc<W::Filter>) {
        self.filter = Some(filter);
    }

    /// The union owns the count across partitions and refreshes it before each pull.
    pub(crate) fn set_prefix(&mut self, rows: NonZeroUsize) {
        self.prefix = Some(rows);
    }

    pub(crate) fn request_count(&mut self) { self.count_only = true; }

    fn output_limit(&self) -> usize {
        partition_step::scan_limit(self.prefix.map(NonZeroUsize::get), false)
    }

    fn unfiltered_limit(&self) -> usize {
        partition_step::scan_limit(self.prefix.map(NonZeroUsize::get), self.filter.is_some())
    }

    pub fn pages(&self) -> &[Page] { &self.pages.entries }
    pub fn loaded_pages(&self) -> usize { self.loaded.len() }
    pub fn initialized(&self) -> bool { self.initialized }
    pub fn file_count(&self) -> usize { self.files.entries.len() }
    pub fn file_descriptor_bytes(&self) -> Option<usize> { self.files._reservation.as_ref().map(|lease| lease.bytes()) }
    pub fn page_descriptor_bytes(&self) -> Option<usize> { self.pages._reservation.as_ref().map(|lease| lease.bytes()) }
    pub fn has_task_plan(&self) -> bool { self.tasks.is_some() }
    pub fn take_task_plan(&mut self) -> Option<ScanTaskPlan> { self.tasks.take() }
    pub fn buffered_pages(&self) -> usize {
        self.pending.as_ref().map_or(0, |(task, at)| task.groups.iter().skip(*at).filter(|rows| partition_step::buffered_group(rows.len())).count())
    }

}

#[async_trait]
impl<W: ScanEvaluator> BatchCursor for PartitionScan<W> {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> { PartitionScan::next_batch(self).await }
}

impl<W: ScanEvaluator> PartitionScan<W> {
    pub fn can_filter_before_gather(&self) -> bool {
        partition_step::filter_before_gather(self.read.scan.access.is_plain(), self.read.policy.range_event_positions)
    }

    pub fn bounds(&self) -> TemporalBounds { self.read.bounds }

    fn iid_scope(&self) -> Option<IidScope<'_>> {
        self.candidate_iids.as_ref().map(IidScope::Sorted)
            .or_else(|| self.read.scan.access.points().map(IidScope::Set))
    }

    fn pruning(&self) -> PruningOptions {
        let iid = self.iid_scope().filter(|scope| scope.len() == 1).and_then(|scope| scope.iter().next());
        PruningOptions { bounds: self.read.bounds, projects_temporal_columns: self.read.scan.columns.iter().any(|field| matches!(field.name.as_str(), "_valid_from" | "_valid_to" | "_system_from" | "_system_to")),
            clamp_valid_time: self.read.scan.clamp_valid_time,
            bypass_temporal_pruning: self.read.policy.bypass_temporal_pruning,
            iid }
    }
    fn path_matches(&self, lower: Iid, upper: Iid) -> bool {
        // An invalid source bound cannot certify absence. Leave it for source validation.
        if lower > upper { return true; }
        let PageRange { lower, upper } = PageRange { lower, upper }.confined(self.read.confined);
        if lower > upper { return false; }
        match self.iid_scope() {
            Some(scope) => scope.intersects(lower, upper),
            None => self.read.pushdowns.as_ref().is_none_or(|filters| filters.path_matches(&self.read.scan.columns, lower, upper, self.read.canonical_entity_iids)),
        }
    }
    /// A later bucket cannot affect the rows of an earlier one in a single live trie.
    /// Any competing source or additional selection leaves the full visit in place.
    fn single_live_point(&self, table: &rtdb_storage_encoding::id::TableRef) -> bool {
        let read = &self.read;
        self.filter.is_none() && self.iid_scope().is_none() && read.confined.is_none() && read.pushdowns.is_none()
            && read.scan.access.is_plain() && read.scan.predicates.is_empty()
            && read.bounds.valid_time.is_point() && read.bounds.system_time.is_point()
            && self.visibility.admits_every_winner()
            && !read.snapshot.trie_catalog().has_current_tries(table) && read.snapshot.cold_archive(table).is_none()
            && read.snapshot.iter_segments(table).nth(1).is_none()
    }

    fn live_counts(&self) -> Result<Option<Arc<LivePutCounts>>> {
        let read = &self.read;
        let table = &read.scan.table.name.table;
        if self.prefix.is_some() || !read.scan.columns.is_empty() || !read.scan.nullness.is_empty()
            || read.policy.range_event_positions || self.observation.observes_projection() || self.empty_scan()
            || !self.single_live_point(table)
        { return Ok(None); }
        let Some(segment) = read.snapshot.iter_segments(table).next() else { return Ok(None); };
        let Some(counts) = segment.put_counts(|at| read.evaluator.check_cancelled_at(at))? else { return Ok(None); };
        Ok(self.visible_put_span(&counts.newest, counts.through, Some(counts.overlap), false)?.map(|_| counts))
    }

    fn collect_live_pages(&self, table: &rtdb_storage_encoding::id::TableRef, pages: &mut PageDescriptors) -> Result<usize> {
        let mut remaining = self.prefix.filter(|_| self.single_live_point(table)).map(NonZeroUsize::get);
        let mut live_segment_count = 0;
        for segment in self.read.snapshot.iter_segments(table) {
            let priority = live_segment_count;
            live_segment_count += 1;
            for leaf in segment.trie().iter_leaves() {
                let before = pages.entries.len();
                self.visit_live_leaf(segment, leaf, priority, pages)?;
                let Some(needed) = &mut remaining else { continue; };
                let Some(page) = pages.entries.get(before) else { continue; };
                let PageSource::Live { rows, .. } = &page.source else { continue; };
                if let Some(puts) = rows.puts()
                    && page.summary.selected_alone(self.pruning(), page.content_matches)
                    && self.visible_put_span(puts.newest, puts.through, puts.overlap, false)?.is_some()
                {
                    *needed = needed.saturating_sub(puts.iid_count);
                    if *needed == 0 { break; }
                }
            }
        }
        Ok(live_segment_count)
    }

    fn live_rows(&self, segment: &LiveTable, leaf: &rtdb_format::trie::Leaf) -> Result<Option<Arc<LocatedRows>>> {
        let Some(iids) = self.read.scan.access.points()
            .filter(|iids| partition_step::use_located_iids(iids.len(), leaf.len()))
        else { return segment.located_rows(leaf).map(Some); };
        // The merge drops rows of other IIDs, so the page never needs them located; a page left with no rows
        // contributes nothing, and an empty summary would stop the file pages' pruning.
        let rows = segment.located_rows_of(leaf, iids, self.read.evaluator.memory())?;
        Ok((!rows.locations().is_empty()).then_some(rows))
    }

    fn visit_live_leaf(
        &self, segment: &Arc<LiveTable>, leaf: &rtdb_format::trie::Leaf,
        priority: usize, pages: &mut PageDescriptors,
    ) -> Result<()> {
        if leaf.is_empty() { return Ok(()); }
        let (lower, upper) = path_range(leaf.path())?;
        if !self.path_matches(lower, upper) { return Ok(()); }
        let Some(rows) = self.live_rows(segment, leaf)? else { return Ok(()); };
        let temporal = match rows.puts() {
            Some(puts) if puts.overlap.is_none() => summarize_headers([*puts.oldest, *puts.newest]),
            _ => summarize_headers(rows.headers().iter().copied()),
        };
        pages.push(Page {
            lower, upper, priority, source: PageSource::Live { table: Arc::clone(segment), rows }, content_matches: true,
            summary: PageSummary { page_index: 0, temporal, recency: Some(Timestamp::MAX), iid_range: Some((lower, upper)), iid_filter: None },
        }, self.read.evaluator.memory())
    }

    fn build_candidate_summaries(&self, tries: &[&CatalogTrie], live_pages: &[Page]) -> Result<(Vec<PageSummary>, Option<Arc<MemoryReservation>>)> {
        let memory = self.read.evaluator.memory();
        let mut summary_reservation = if tries.is_empty() { None } else { Some(memory.reserve(summary_bytes(tries.len())?)?) };
        let mut combined = Vec::new();
        combined.try_reserve_exact(tries.len()).map_err(|error| invalid(crate::errors::SCAN_SUMMARY_SIZE, error.to_string()))?;
        for (index, trie) in tries.iter().enumerate() {
            let temporal = trie_temporal(trie);
            // Without a recency, the selection prunes nothing by time.
            combined.push(PageSummary {
                page_index: u32::try_from(index).map_err(|error| invalid(crate::errors::FILE_COUNT, error.to_string()))?,
                temporal, recency: trie.bounding_recency(), iid_range: Some(file_iid_range(trie)?), iid_filter: None,
            });
        }
        self.append_live_summaries(tries.len(), live_pages, &mut combined, &mut summary_reservation)?;
        Ok((combined, summary_reservation))
    }

    fn append_live_summaries(
        &self, trie_count: usize, live_pages: &[Page], combined: &mut Vec<PageSummary>,
        summary_reservation: &mut Option<Arc<MemoryReservation>>,
    ) -> Result<()> {
        let memory = self.read.evaluator.memory();
        if !live_pages.is_empty() {
            let count = trie_count.checked_add(live_pages.len()).ok_or_else(|| invalid(crate::errors::PAGE_COUNT, "Candidate count overflow"))?;
            *summary_reservation = Some(memory.reserve(summary_bytes(count)?)?);
            combined.try_reserve_exact(live_pages.len()).map_err(|error| invalid(crate::errors::SCAN_SUMMARY_SIZE, error.to_string()))?;
        }
        for (index, page) in live_pages.iter().enumerate() {
            let mut summary = page.summary.clone();
            summary.page_index = u32::try_from(trie_count.checked_add(index).ok_or_else(|| invalid(crate::errors::PAGE_COUNT, "Candidate count overflow"))?)
                .map_err(|error| invalid(crate::errors::PAGE_COUNT, error.to_string()))?;
            combined.push(summary);
        }
        Ok(())
    }

    fn select_trie_indices(&self, combined: &[PageSummary], trie_len: usize) -> Result<(Vec<usize>, Option<Arc<MemoryReservation>>)> {
        let memory = self.read.evaluator.memory();
        let count = combined.len();
        let _selector_reservation = if count == 0 { None } else {
            let bytes = partition_step::selector_scratch_bytes(count, std::mem::size_of::<&PageSummary>())
                .ok_or_else(|| invalid(crate::errors::SCAN_SELECTOR_SIZE, "Scan selector capacity exceeds addressable memory"))?;
            Some(memory.reserve(bytes)?)
        };
        let references = || -> Result<_> {
            let mut entries = Vec::new();
            entries.try_reserve_exact(count).map_err(|error| invalid(crate::errors::SCAN_SELECTOR_SIZE, error.to_string()))?;
            Ok(entries)
        };
        let (mut eligible, mut emitted, mut dependent) = (references()?, references()?, references()?);
        select_pages_with_scratch(combined, self.pruning(), |_| true, &mut eligible, &mut emitted, &mut dependent);
        emitted.retain(|summary| partition_step::emit_trie(
            summary.iid_range.is_none_or(|(lower, upper)| self.path_matches(lower, upper)), summary.page_index as usize, trie_len,
        ));
        self.selected_indices(&emitted)
    }

    fn selected_indices(&self, emitted: &[&PageSummary]) -> Result<(Vec<usize>, Option<Arc<MemoryReservation>>)> {
        let memory = self.read.evaluator.memory();
        let kept = emitted.len();
        let selected_reservation = if kept == 0 { None } else {
            let bytes = kept.checked_mul(std::mem::size_of::<usize>()).and_then(|bytes| bytes.checked_add(256))
                .ok_or_else(|| invalid(crate::errors::SCAN_SELECTED_FILE_SIZE, "Selected scan index capacity exceeds addressable memory"))?;
            Some(memory.reserve(bytes)?)
        };
        let mut selected = Vec::new();
        selected.try_reserve_exact(kept).map_err(|error| invalid(crate::errors::SCAN_SELECTED_FILE_SIZE, error.to_string()))?;
        selected.extend(emitted.iter().map(|summary| summary.page_index as usize));
        Ok((selected, selected_reservation))
    }

    #[allow(clippy::too_many_arguments)]
    fn visit_metadata_leaf(
        &self,
        data_page_index: usize,
        columns: &rtdb_format::metadata::LeafStatistics<'_>,
        page_directory: Option<&rtdb_format::page_directory::PageDirectory>,
        compiled_zone_map: Option<&rtdb_format::zone_map::CompiledZoneMapQuery>,
        predicate_test: &PageTest,
        visibility_test: &PageTest,
    ) -> Result<bool> {
        let Some((dir, zm)) = page_directory.and_then(|dir| dir.zone_map(data_page_index).map(|zm| (dir, zm))) else {
            return self.leaf_matches(columns, predicate_test, Some(visibility_test), true);
        };
        let covered = compiled_zone_map.is_some_and(|query| query.covers_labels(zm));
        let matches = Self::zone_matches(dir, zm, data_page_index, compiled_zone_map, predicate_test);
        self.leaf_matches(columns, predicate_test, (!covered).then_some(visibility_test), matches)
    }

    fn zone_matches(
        dir: &rtdb_format::page_directory::PageDirectory, zm: &rtdb_format::zone_map::PageZoneMap, index: usize,
        compiled: Option<&rtdb_format::zone_map::CompiledZoneMapQuery>, predicate: &PageTest,
    ) -> bool {
        compiled.is_none_or(|query| dir.evaluate_compiled_zone_map_query(index, query).may_match())
            && dir.zone_map_salt().is_none_or(|salt| predicate.matches_zone_map(zm, salt))
    }

    #[allow(clippy::too_many_arguments)]
    fn push_metadata_leaf(
        &self,
        lower: Iid,
        upper: Iid,
        priority: usize,
        file: usize,
        data_page_index: usize,
        columns: &rtdb_format::metadata::LeafColumns,
        trie_key: &Arc<TrieKey>,
        fork_cap: Option<ForkCap>,
        recency: Option<Timestamp>,
        page_directory: Option<&rtdb_format::page_directory::PageDirectory>,
        compiled_zone_map: Option<&rtdb_format::zone_map::CompiledZoneMapQuery>,
        predicate_test: &PageTest,
        visibility_test: &PageTest,
        pages: &mut PageDescriptors,
    ) -> Result<()> {
        let columns = &columns.statistics()?;
        let content_matches = self.visit_metadata_leaf(data_page_index, columns, page_directory, compiled_zone_map, predicate_test, visibility_test)?;
        pages.push(Page {
            lower, upper, priority, content_matches,
            source: PageSource::File { file, page: data_page_index, rows: columns.rows(), trie: Arc::clone(trie_key), cap: fork_cap },
            summary: PageSummary { page_index: 0, temporal: TemporalSummary::of_leaf(&columns.times()), recency, iid_range: Some((lower, upper)), iid_filter: None },
        }, self.read.evaluator.memory())
    }

    #[allow(clippy::too_many_arguments)]
    fn step_metadata_visit(
        &self,
        visit: MetadataVisit,
        node: PageRoute<'_>,
        lower: Iid,
        upper: Iid,
        priority: usize,
        file: usize,
        trie: &CatalogTrie,
        trie_key: &Arc<TrieKey>,
        page_directory: Option<&rtdb_format::page_directory::PageDirectory>,
        compiled_zone_map: Option<&rtdb_format::zone_map::CompiledZoneMapQuery>,
        predicate_test: &PageTest,
        visibility_test: &PageTest,
        pending: &mut MetadataStack,
        pages: &mut PageDescriptors,
    ) -> Result<()> {
        let memory = self.read.evaluator.memory();
        match node {
            PageRoute::Nil => Ok(()),
            PageRoute::IidBranch(children) => push_iid_children(children, visit, pending, memory),
            PageRoute::RecencyBranch(children) => push_recency_children(children, visit, pending, memory),
            PageRoute::Counted { page, rows } => {
                let rows = i64::try_from(rows).map_err(|error| invalid(crate::errors::PAGE_COUNT, error.to_string()))?;
                pages.push(Page {
                    lower, upper, priority, content_matches: true,
                    source: PageSource::File { file, page, rows: Some(rows), trie: Arc::clone(trie_key), cap: trie.fork_cap },
                    summary: PageSummary {
                        page_index: 0,
                        temporal: trie_temporal(trie),
                        recency: trie.bounding_recency(),
                        iid_range: Some((lower, upper)),
                        iid_filter: None,
                    },
                }, memory)
            }
            PageRoute::Leaf { page, columns } => self.push_metadata_leaf(
                lower, upper, priority, file, page, columns, trie_key, trie.fork_cap,
                trie.bounding_recency().map(|_| visit.recency), page_directory, compiled_zone_map,
                predicate_test, visibility_test, pages,
            ),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn collect_trie_pages(
        &self,
        trie: &CatalogTrie,
        metadata: &crate::RangeMetadata,
        file: usize,
        priority: usize,
        zone_map_query: &rtdb_format::zone_map::ZoneMapQuery,
        predicate_test: &PageTest,
        visibility_test: &PageTest,
        pages: &mut PageDescriptors,
    ) -> Result<()> {
        let page_directory = metadata.page_directory();
        let compiled_zone_map = page_directory.and_then(|dir| dir.compile_zone_map_query(zone_map_query));
        let root = metadata.root_index().ok_or_else(|| invalid(crate::errors::IID_PATH, "A trie has no root"))?;
        let trie_key = Arc::new(trie.key.clone());
        let mut pending = MetadataStack::default();
        pending.push(MetadataVisit { node: root, path: [0; MAX_IID_DEPTH], depth: 0, recency: Timestamp(partition_step::temporal_endpoint(trie.bounding_recency().map(|time| time.0), false)) }, self.read.evaluator.memory())?;
        while let Some(visit) = pending.entries.pop() {
            self.read.evaluator.check_cancelled()?;
            let path = visit.path.get(..visit.depth).ok_or_else(|| invalid(crate::errors::IID_PATH, "Trie path exceeds 64 base-four buckets"))?;
            let (lower, upper) = path_range(path)?;
            if !self.path_matches(lower, upper) { continue; }
            let node = metadata.node(visit.node).ok_or_else(|| invalid(crate::errors::IID_PATH, "A trie branch names no node"))?;
            self.step_metadata_visit(visit, node, lower, upper, priority, file, trie, &trie_key, page_directory, compiled_zone_map.as_ref(), predicate_test, visibility_test, &mut pending, pages)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_selected_tries(
        &mut self,
        selected: &[usize],
        tries: &[&CatalogTrie],
        slug: Option<&rtdb_format_keys::table_keys::TableSlug>,
        live_segment_count: usize,
        zone_map_query: &rtdb_format::zone_map::ZoneMapQuery,
        predicate_test: &PageTest,
        visibility_test: &PageTest,
        pages: &mut PageDescriptors,
    ) -> Result<FileDescriptors> {
        let mut files = FileDescriptors::default();
        let unrestricted = zone_map_query.is_unrestricted()
            && matches!(predicate_test, PageTest::Always) && matches!(visibility_test, PageTest::Always)
            && self.read.pushdowns.is_none() && self.visibility.admits_every_winner()
            && self.iid_scope().is_none();
        for &index in selected {
            let trie = tries.get(index).ok_or_else(|| invalid(crate::errors::FILE_COUNT, "A selected file names no trie"))?;
            let (lower, upper) = path_range(trie.key.part())?;
            if !self.path_matches(lower, upper) { continue; }
            let slug = slug.ok_or_else(|| invalid(crate::errors::MISSING_TABLE_SLUG, "Persisted trie has no recorded table registry entry"))?;
            let memory = self.read.evaluator.memory();
            let bounds = self.read.bounds;
            let demand = if unrestricted && trie.run_index.is_some() && trie.bounding_recency() == Some(Timestamp::MAX)
                && trie.metadata.as_ref().and_then(|m| m.temporal_metadata.as_ref()).is_some_and(|times| {
                    partition_step::all_pages_overlap(times.max_valid_from, times.min_valid_to, times.max_system_from,
                        bounds.valid_time.lower().0, bounds.valid_time.upper().0, bounds.system_time.upper().0)
                })
            { crate::RangeDemand::Topology } else { crate::RangeDemand::Statistics };
            let OpenedRange { metadata, file: reader } = self.read.source.open_range(slug, trie, demand, memory,
                &mut |descriptor_bytes| files.admit(selected.len(), descriptor_bytes, memory)).await?;
            let file = files.entries.len();
            files.entries.push(Mutex::new(reader));
            self.collect_trie_pages(trie, &metadata, file, live_segment_count + index, zone_map_query, predicate_test, visibility_test, pages)?;
        }
        Ok(files)
    }

    pub async fn initialize(&mut self) -> Result<()> {
        self.read.evaluator.check_cancelled()?;
        if self.empty_scan() {
            self.initialized = true;
            return Ok(());
        }
        let read = Arc::clone(&self.read);
        let execution = &read.evaluator;
        let seed = read.snapshot.stats_seed();
        let predicate_test = PageTest::for_scan(&read.scan, seed, execution.zone(), |expr| page_operand(execution, expr)).await?;
        let visibility_test = PageTest::for_visibility(&self.visibility, seed);
        let zone_map_query = self.scan_zone_map_query();
        let table = &read.scan.table.name.table;
        let mut pages = PageDescriptors::default();
        let live_segment_count = self.collect_live_pages(table, &mut pages)?;
        // A trie without rows has no temporal bounds to record, and a candidate without bounds stops the selection below
        // from pruning any other: compaction writes such a current trie whenever every row it merges has a finite recency.
        let candidate = |trie: &CatalogTrie| partition_step::trie_has_rows(trie.metadata.as_ref().and_then(|m| m.row_count).map(|c| c.max(0) as u64));
        let hot_tries: Vec<&CatalogTrie> = read.snapshot.trie_entries(table)?.into_iter().filter(|trie| candidate(trie)).collect();
        let cold_tries = load_scan_cold_tries(
            &read.snapshot, &read.storage, read.evaluator.memory(), table, self.pruning(), &hot_tries, &pages.entries,
        ).await?;
        let (tries, _candidate_res) = collect_sorted_tries(hot_tries, &cold_tries, candidate, read.evaluator.memory())?;
        let (selected, selected_reservation) = self.select_candidates(&tries, &pages.entries)?;
        let slug = read.snapshot.table_entry(table).map(|entry| entry.slug.clone());
        let files = self.open_selected_tries(&selected, &tries, slug.as_ref(), live_segment_count, &zone_map_query, &predicate_test, &visibility_test, &mut pages).await?;
        drop(selected_reservation);
        self.install_pages(files, pages)
    }

    fn empty_scan(&self) -> bool {
        partition_step::initialize_short_circuits(
            self.iid_scope().is_some_and(IidScope::is_empty),
            self.read.bounds.valid_time.is_empty(),
            self.read.bounds.system_time.is_empty(),
        )
    }

    fn select_candidates(
        &self, tries: &[&CatalogTrie], live_pages: &[Page],
    ) -> Result<(Vec<usize>, Option<Arc<MemoryReservation>>)> {
        if tries.is_empty() { return Ok((Vec::new(), None)); }
        let (combined, summary_reservation) = self.build_candidate_summaries(tries, live_pages)?;
        let (selected, selected_reservation) = self.select_trie_indices(&combined, tries.len())?;
        drop(combined);
        drop(summary_reservation);
        self.observation.record_scan(ScanCounts {
            files_pruned: partition_step::scan_files_pruned(tries.len(), selected.len()),
            files_used: selected.len() as u64,
            ..ScanCounts::default()
        });
        Ok((selected, selected_reservation))
    }

    fn install_pages(&mut self, files: FileDescriptors, mut pages: PageDescriptors) -> Result<()> {
        for (index, page) in pages.entries.iter_mut().enumerate() {
            page.summary.page_index = u32::try_from(index).map_err(|error| invalid(crate::errors::PAGE_COUNT, error.to_string()))?;
        }
        self.tasks = Some(ScanTaskPlan::new(pages.entries.iter().map(|page| PageRange { lower: page.lower, upper: page.upper }), self.read.evaluator.memory())?);
        self.files = Arc::new(files);
        self.pages = Arc::new(pages);
        self.initialized = true;
        Ok(())
    }

    fn scan_zone_map_query(&self) -> rtdb_format::zone_map::ZoneMapQuery {
        use rtdb_format::zone_map::ZoneMapQuery;
        let table = &self.read.scan.table.name.table;
        let mut query = ZoneMapQuery::unrestricted();
        let erasures = self.read.snapshot.lineage_erasures();
        if self.visibility.hides_redacted_assertions()
            && *table != rtdb_fold_core::temporal::time_map::receipts_table()
            && erasures.has_closed_units()
        {
            query = query.with_closed_units(erasures.closed_units().collect());
        }
        query
    }

    fn pushdown_leaf_matches(&self, columns: &rtdb_format::metadata::LeafStatistics<'_>) -> Result<bool> {
        let Some(filters) = self.read.pushdowns.as_ref() else { return Ok(true) };
        filters.page_matches(&self.read.scan.columns, columns, self.read.snapshot.stats_seed(), self.read.evaluator.memory())
    }

    fn visibility_leaf_matches(visibility: Option<&PageTest>, columns: &rtdb_format::metadata::LeafStatistics<'_>) -> Result<bool> {
        match visibility {
            Some(test) => test.matches(columns),
            None => Ok(true),
        }
    }

    /// A redacted candidate needs temporal resolution even when no put can satisfy the predicates,
    /// unless the reader's query scope projects redactions to deletes.
    fn leaf_matches(
        &self,
        columns: &rtdb_format::metadata::LeafStatistics<'_>,
        page_test: &PageTest,
        visibility: Option<&PageTest>,
        zone_map_matches: bool,
    ) -> Result<bool> {
        match partition_step::leaf_match_precheck(
            self.visibility.hides_redacted_assertions(),
            columns.has_redacted_assertions(),
            zone_map_matches,
        ) {
            LeafMatchVerdict::NeedsResolution => return Ok(true),
            LeafMatchVerdict::PrunedByZoneMap => return Ok(false),
            LeafMatchVerdict::CheckPredicates => {}
        }
        self.test_leaf(columns, page_test, visibility)
    }

    fn test_leaf(
        &self, columns: &rtdb_format::metadata::LeafStatistics<'_>, page_test: &PageTest, visibility: Option<&PageTest>,
    ) -> Result<bool> {
        Ok(self.pushdown_leaf_matches(columns)? && page_test.matches(columns)?
            && Self::visibility_leaf_matches(visibility, columns)?)
    }
    async fn scan_batch(&mut self, selected: &[usize]) -> Result<Option<RangeReadBatch>> {
        let [first, _, ..] = selected else { return Ok(None) };
        if self.loaded.contains_key(first) {
            return Ok(None);
        }
        let PageSource::File { file, .. } = self.pages.page(*first).source else { return Ok(None) };
        let mut data = self.files.file(file).lock().await;
        let mut candidates = [0; SCAN_BATCH_PAGES];
        let mut count = 0;
        for (candidate_page, &index) in candidates.iter_mut().zip(selected) {
            let PageSource::File { file: candidate, page, .. } = self.pages.page(index).source else { break };
            if candidate != file || self.loaded.contains_key(&index) {
                break;
            }
            *candidate_page = page;
            count += 1;
        }
        let (candidates, _) = candidates.split_at(count);
        data.read_grouped(candidates, self.decode_columns()?, self.read.evaluator.memory()).await
    }

    fn lookahead_entry_page(
        entry: &Page, loaded: &BTreeMap<usize, LoadedPage>, next: usize, file: usize, pruning: PruningOptions,
    ) -> Option<(usize, Option<i64>)> {
        let PageSource::File { file: next_file, page, rows, .. } = entry.source else { return None };
        let keep = next_file == file && !loaded.contains_key(&next)
            && entry.summary.selected_alone(pruning, entry.content_matches);
        keep.then_some((page, rows))
    }

    fn lookahead_page_for(
        pages: &PageDescriptors,
        loaded: &BTreeMap<usize, LoadedPage>,
        tasks: &mut Option<ScanTaskPlan>,
        index: usize,
        file: usize,
        offset: usize,
        pruning: PruningOptions,
    ) -> Option<(usize, Option<i64>)> {
        let task = tasks.as_mut()?.look_ahead(offset)?;
        let [next] = task.pages.as_slice() else { return None };
        if Some(*next) != index.checked_add(offset + 1) { return None; }
        Self::lookahead_entry_page(pages.page(*next), loaded, *next, file, pruning)
    }

    fn scan_ahead(&mut self, index: usize, pruning: PruningOptions) -> Result<Option<RangeReadBatch>> {
        if !partition_step::scan_ahead_allowed(
            self.read_any_rows, self.read.confined.is_some(), self.iid_scope().is_some(), self.read.pushdowns.is_some(),
        ) {
            return Ok(None);
        }
        self.read_ahead_from(index, pruning)
    }

    fn read_ahead_from(&mut self, index: usize, pruning: PruningOptions) -> Result<Option<RangeReadBatch>> {
        let PageSource::File { file, page, rows, .. } = self.pages.page(index).source else { return Ok(None); };
        let mut needed = prefetch_remaining(self.prefix.map(NonZeroUsize::get), rows);
        if needed == Some(0) || !partition_step::initial_lookahead(self.loaded.contains_key(&index), self.tasks.is_some()) {
            return Ok(None);
        }
        let Some(projection) = self.files.projection.get() else { return Ok(None); };
        let Some(data) = self.files.file(file).try_lock() else { return Ok(None); };
        let memory = self.read.evaluator.memory();
        let (pages, loaded, tasks) = (&self.pages, &self.loaded, &mut self.tasks);
        let following = (0..SCAN_LOOK_AHEAD_TASKS).map_while(|offset| {
            if needed == Some(0) { return None; }
            let (page, rows) = Self::lookahead_page_for(pages, loaded, tasks, index, file, offset, pruning)?;
            needed = prefetch_remaining(needed, rows);
            Some(page)
        });
        let mut candidates = std::iter::once(page).chain(following);
        data.read_ahead(&mut candidates, SCAN_LOOK_AHEAD_TASKS + 1, &projection.scan, memory)
    }

    /// Loads page `index`; a file page whose key is lost reads as absent where the read law explains it.
    pub async fn load(&mut self, index: usize, wire: Option<CacheLease>) -> Result<()> {
        match self.load_page(index, wire).await {
            Err(error) if error.has_detail(public::KEY_LOST) => {
                self.explain_lost_page(index, error).await
            }
            loaded => loaded,
        }
    }

    async fn explain_lost_page(&mut self, index: usize, error: Anomaly) -> Result<()> {
        let page = self.pages.page(index);
        let missing = missing_page_of(page).ok_or_else(|| error.clone())?;
        rtdb_fold_persisted::read::explain_missing_page_remasked(
            &self.read.snapshot, &self.read.scan.table.name.table, &missing, &self.read.asked, self.read.evaluator.memory(),
        ).await
            .map_err(|refused| match error.context.get(rtdb_fold_persisted::errors::LOST_FILE) {
                // A ledger that could not be read says nothing against the file.
                Some(file) if refused.has_detail(public::KEY_LOST) => refused.with_context(rtdb_fold_persisted::errors::LOST_FILE, file.clone()),
                _ => refused,
            })?;
        let reservation = self.read.evaluator.memory().reserve(std::mem::size_of::<LoadedPage>() + 256)?;
        self.loaded.insert(index, LoadedPage { rows: ActiveRows::Absent, _reservation: reservation });
        Ok(())
    }

    fn decode_columns(&self) -> Result<&ScanProjection> {
        if let Some(projection) = self.files.projection.get() { return Ok(&projection.scan); }
        let scan = &self.read.scan;
        let masks = unit_mask_columns(self.read.snapshot.lineage_erasures(), &scan.table.name.table);
        let names = || self.visibility.put_column_names(scan, masks);
        let (count, bytes) = names().fold((0usize, ByteSum::of(0)), |(count, bytes), name| {
            (count + 1, bytes.plus(size_of::<String>()).plus(name.len()))
        });
        let bytes = bytes.bytes_or(|| invalid(crate::errors::SCAN_FILE_SIZE, "Scan projection exceeds addressable memory"))?;
        let reservation = self.read.evaluator.memory().reserve(bytes)?;
        let mut columns = Vec::new();
        columns.try_reserve_exact(count).map_err(|error| invalid(crate::errors::SCAN_FILE_SIZE, error.to_string()))?;
        columns.extend(names().map(str::to_owned));
        let projection = self.files.projection.get_or_init(|| FundedProjection {
            scan: ScanProjection::new(columns), _reservation: reservation,
        });
        Ok(&projection.scan)
    }

    async fn decode_file_page(
        &mut self, file: usize, page_index: usize, published: Option<i64>, wire: Option<CacheLease>,
    ) -> Result<ActiveRows> {
        let context = &self.read.evaluator;
        let columns = self.decode_columns()?;
        let batch = self.files.file(file).lock().await.decode(RangePageRead {
            page: page_index, projection: columns, wire, memory: context.memory(),
        }).await?;
        if partition_step::published_rows_mismatch(published, batch.arrow().num_rows()) {
            return Err(self.files.file(file).lock().await.damaged("Data page differs from its published row count"));
        }
        if self.observation.observes_projection() {
            let mut delta = ScanCounts::default();
            delta.record_decoded(batch.arrow());
            self.observation.record_scan(delta);
        }
        Ok(ActiveRows::File(batch))
    }

    fn validate_loaded(rows: &ActiveRows, lower: Iid, upper: Iid) -> Result<()> {
        if let ActiveRows::File(batch) = rows {
            if batch.view().has_entity_keys() {
                return Err(invalid(crate::errors::OWNED_ENTITY_KEY, "Data page has the wrong physical entity-key layout"));
            }
            // A live page is a slice of this process's own trie, ordered as it was built; a file page is checked when first decoded.
            check_page_order(batch, lower, upper)?;
        }
        Ok(())
    }

    async fn load_page(&mut self, index: usize, wire: Option<CacheLease>) -> Result<()> {
        self.read.evaluator.check_cancelled()?;
        if self.loaded.contains_key(&index) { return Ok(()); }
        let reservation = self.read.evaluator.memory().reserve(std::mem::size_of::<LoadedPage>() + 256)?;
        let (lower, upper) = {
            let page = self.pages.page(index);
            (page.lower, page.upper)
        };
        let rows = match &self.pages.page(index).source {
            PageSource::Live { table, rows } => ActiveRows::Live { table: Arc::clone(table), rows: Arc::clone(rows) },
            PageSource::File { file, page: page_index, rows: published, .. } => {
                let (file, page_index, published) = (*file, *page_index, *published);
                self.decode_file_page(file, page_index, published, wire).await?
            }
        };
        Self::validate_loaded(&rows, lower, upper)?;
        self.loaded.insert(index, LoadedPage { rows, _reservation: reservation });
        Ok(())
    }
    pub async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        loop {
            self.read.evaluator.check_cancelled()?;
            let (mut task, mut at) = match self.pending.take() {
                Some(pending) => pending,
                None => match Box::pin(self.next_resolved_task()).await? {
                    None => return Ok(None),
                    Some(ResolvedScanTask::Groups(task)) => (task, 0),
                    Some(ResolvedScanTask::Stored { mut groups, _reservation }) => {
                        let Some(group) = groups.next() else { continue; };
                        if groups.len() != 0 {
                            self.prefetched.push_front(Ok(ResolvedScanTask::Stored { groups, _reservation }));
                        }
                        let Some(output) = Box::pin(self.gather_stored_group(group)).await? else { continue; };
                        self.read.evaluator.check_cancelled()?;
                        return Ok(Some(output));
                    }
                    Some(ResolvedScanTask::Predicate { rows, window, input, _reservation }) => {
                        let Some(output) = Box::pin(self.filter_puts(&rows, window, input)).await? else { continue; };
                        self.read.evaluator.check_cancelled()?;
                        return Ok(Some(output));
                    }
                    Some(ResolvedScanTask::Projected(output)) => {
                        self.read.evaluator.check_cancelled()?;
                        let limit = self.output_limit();
                        if self.count_only && output.columns.is_empty() {
                            let mut total = output.len;
                            let reservation = Arc::clone(output.reservation());
                            while total < limit {
                                match Box::pin(self.next_resolved_task()).await? {
                                    None => break,
                                    Some(ResolvedScanTask::Projected(next_out)) if next_out.columns.is_empty() => {
                                        self.read.evaluator.check_cancelled()?;
                                        total = total.saturating_add(next_out.len);
                                    }
                                    Some(other) => {
                                        self.prefetched.push_front(Ok(other));
                                        break;
                                    }
                                }
                            }
                            return Ok(Some(ColumnBatch::sharing(Vec::new(), total.min(limit), reservation)));
                        }
                        // Earlier workers may have satisfied part of this task's prefix.
                        if output.len > limit {
                            return output.slice(0, limit, self.read.evaluator.memory()).map(Some);
                        }
                        return Ok(Some(output));
                    }
                },
            };
            // Resolve competing versions together, then gather only the next requested group.
            while let Some(group) = task.groups.get_mut(at) {
                at += 1;
                if group.is_empty() { continue; }
                let mut rows = std::mem::take(group);
                let output = if let Some(filter) = self.filter.as_deref() {
                    let selection = FilteredScan { filter, evaluator: &self.read.evaluator };
                    let (kept, input) = selection.next_batch(&mut rows, &task.batches, self.output_limit()).await?;
                    if kept.is_empty() { continue; }
                    self.gather_group(kept, &task.batches, true, input.as_ref().map(|page| (filter.schema(), page)))?
                } else {
                    rows.truncate(self.output_limit());
                    self.gather_group(&rows, &task.batches, false, None)?
                };
                self.read.evaluator.check_cancelled()?;
                if at < task.groups.len() { self.pending = Some((task, at)); }
                return Ok(Some(output));
            }
        }
    }

    fn newest_covering_candidate(&self, selected: &[usize], system_lower: Timestamp) -> Option<usize> {
        let page_time = |index: usize| self.pages.page(index).summary.temporal;
        let (index, newest) = selected.iter().copied().filter_map(|index| {
            let times = page_time(index).map(|summary| (summary.min_system_from.0, summary.max_system_from.0));
            partition_step::candidate_time(times, system_lower.0).map(|end| (index, Timestamp(end)))
        }).max_by_key(|(_, newest)| *newest)?;
        selected.iter().any(|&index| page_time(index).is_some_and(|summary| summary.max_system_from < newest)).then_some(index)
    }

    fn clip_page_anchor(&self, index: usize, anchor: EventHeader) -> Option<EventHeader> {
        match self.pages.page(index).source {
            PageSource::File { cap, .. } => PageHide { cap }.clip_header(anchor),
            PageSource::Live { .. } => Some(anchor),
        }
    }

    fn seek_anchor_header(&self, index: usize, iid: Iid, system_lower: Timestamp) -> Result<Option<EventHeader>> {
        let rows = loaded_rows(&self.loaded, index)?;
        let row = rows.seek(0, |header| header.iid < iid || (header.iid == iid && header.system_from > system_lower))?;
        if row == rows.len() { return Ok(None); }
        Ok(Some(rows.header(row)?))
    }

    fn retain_reachable_pages(&self, selected: &mut Vec<usize>, anchor: EventHeader) {
        // A newer page may still shadow the anchor. Every page at its timestamp may affect an equal-time tie.
        selected.retain(|&index| {
            page_reaches(Some(anchor), self.pages.page(index).summary.temporal.map(|summary| summary.max_system_from))
        });
    }

    async fn prune_covered_iid_pages(&mut self, selected: &mut Vec<usize>, iid: Iid) -> Result<()> {
        if selected.len() < 2 { return Ok(()); }
        let system_lower = self.read.bounds.system_time.lower();
        let Some(index) = self.newest_covering_candidate(selected, system_lower) else { return Ok(()); };
        self.load(index, None).await?;
        let anchor = self.seek_anchor_header(index, iid, system_lower)?.and_then(|raw| self.clip_page_anchor(index, raw));
        if let Some(anchor) = anchor {
            self.prune_at_anchor(selected, iid, anchor);
        }
        Ok(())
    }

    fn prune_at_anchor(&self, selected: &mut Vec<usize>, iid: Iid, anchor: EventHeader) {
        if partition_step::anchor_covers(
            anchor.iid == iid, self.read.snapshot.admits_event_position(&anchor), covers_history(anchor, self.read.bounds),
        ) {
            self.retain_reachable_pages(selected, anchor);
        }
    }

    fn ingest_parallel_workers(
        &mut self,
        resolved: Vec<(Result<ResolvedScanTask>, bool, BTreeMap<usize, LoadedPage>)>,
        last: Option<Iid>,
    ) {
        for (result, read_rows, loaded) in resolved {
            self.read_any_rows |= read_rows;
            self.loaded.extend(loaded.into_iter().filter(|(index, _)| last.is_some_and(|last| self.pages.page(*index).upper > last)));
            self.prefetched.push_back(result);
        }
    }

    async fn run_parallel_tasks(&mut self, tasks: VecDeque<ScanTask>, reservation: Arc<MemoryReservation>) -> Result<()> {
        let workers = tasks.iter().map(|task| {
            let mut worker = self.task_worker();
            async move { (worker.resolve_task(task).await, worker.read_any_rows, worker.loaded) }
        }).collect::<Vec<_>>();
        let resolved = finish_scan_workers(workers, self.read.evaluator.cancellation()).await;
        drop(reservation);
        let outcome = resolved.map(|outputs| {
            self.read.evaluator.check_cancelled()?;
            let failed = outputs.iter().any(|(result, _, _)| result.as_ref().is_err_and(Anomaly::is_memory_exhausted));
            Ok::<_, Anomaly>((outputs, failed))
        }).transpose()?;
        let Some(resolved) = partition_step::completed_workers(outcome) else {
            self.retry = tasks;
            return Ok(());
        };
        let last = tasks.back().map(|task| task.range.upper);
        self.ingest_parallel_workers(resolved, last);
        Ok(())
    }

    fn pop_prefetched_task(&mut self) -> Option<Result<ResolvedScanTask>> {
        let result = self.prefetched.pop_front()?;
        if result.is_err() { self.prefetched.clear(); }
        Some(result)
    }

    fn pop_deferred_task(&mut self) -> Option<ScanTask> { self.retry.pop_front() }

    fn next_planned_task(&mut self) -> Result<Option<ScanTask>> {
        let task = self.tasks.as_mut().map(ScanTaskPlan::next).transpose()?.flatten();
        if task.is_none() { self.read_ahead = None; self.loaded.clear(); }
        Ok(task)
    }

    async fn dispatch_planned_task(&mut self, task: ScanTask) -> Result<Option<ResolvedScanTask>> {
        let Some((mut tasks, reservation)) = self.independent_tasks(&task)? else {
            return Box::pin(self.resolve_task(&task)).await.map(Some);
        };
        tasks.push_front(task);
        Box::pin(self.run_parallel_tasks(tasks, reservation)).await?;
        Ok(None)
    }

    async fn queued_task(&mut self) -> Option<Result<ResolvedScanTask>> {
        use partition_step::TaskSource;
        match partition_step::task_source(!self.prefetched.is_empty(), !self.retry.is_empty()) {
            TaskSource::Buffered => self.pop_prefetched_task(),
            TaskSource::Deferred => {
                let task = self.pop_deferred_task()?;
                Some(self.resolve_task(&task).await)
            }
            TaskSource::Planned => None,
        }
    }

    async fn dispatch_next(&mut self) -> Result<Option<ResolvedScanTask>> {
        loop {
            self.read.evaluator.check_cancelled()?;
            if let Some(queued) = self.queued_task().await { return queued.map(Some); }
            let Some(task) = self.next_planned_task()? else { return Ok(None); };
            if let Some(done) = self.dispatch_matching(task).await? { return Ok(Some(done)); }
        }
    }

    async fn dispatch_matching(&mut self, task: ScanTask) -> Result<Option<ResolvedScanTask>> {
        if !self.path_matches(task.range.lower, task.range.upper) { return Ok(None); }
        self.dispatch_planned_task(task).await
    }

    async fn next_resolved_task(&mut self) -> Result<Option<ResolvedScanTask>> {
        if self.visibility.is_hidden() { return Ok(None); }
        if !self.initialized {
            if let Some(counts) = self.live_counts()? {
                self.counts = Some((counts, 0));
                self.initialized = true;
            } else {
                self.initialize().await?;
            }
        }
        if let Some((counts, at)) = &mut self.counts {
            let (pages, physical, winners) = if self.count_only {
                if *at != 0 { return Ok(None); }
                counts.total()
            } else {
                let Some((physical, winners)) = counts.leaf(*at) else { return Ok(None); };
                (1, physical, winners)
            };
            let charge = self.read.evaluator.memory().reserve(256)?;
            *at += 1;
            self.read_any_rows = true;
            self.observation.record_scan(ScanCounts { pages_used: pages as u64, rows_read: physical as u64, ..ScanCounts::default() });
            let count = winners.min(self.output_limit());
            return Ok(Some(ResolvedScanTask::Projected(ColumnBatch::sharing(Vec::new(), count, charge))));
        }
        self.dispatch_next().await
    }

    fn parallel_reservation(&self) -> Option<Arc<MemoryReservation>> {
        let memory = self.read.evaluator.memory();
        if !partition_step::parallel_scan_allowed(
            self.read_ahead.is_some(), !self.loaded.is_empty(), self.read.confined.is_some(),
            self.iid_scope().is_some(), memory.limit_bytes(), memory.used_bytes(),
        ) {
            return None;
        }
        memory.try_reserve(SCAN_WORKERS * (size_of::<Self>() + 4096))
    }

    fn single_file_task(pages: &PageDescriptors, task: &ScanTask) -> Option<(usize, Option<i64>)> {
        let [index] = task.pages.as_slice() else { return None };
        match pages.page(*index).source {
            PageSource::File { file, rows, .. } => Some((file, rows)),
            PageSource::Live { .. } => None,
        }
    }

    fn skip_filtered_lookahead(read: &PartitionRead<W>, plan: &mut ScanTaskPlan) -> Result<()> {
        while plan.look_ahead(0).is_some_and(|task| {
            read.pushdowns.as_ref().is_some_and(|filters| !filters.path_matches(
                &read.scan.columns, task.range.lower, task.range.upper, read.canonical_entity_iids,
            ))
        }) {
            read.evaluator.check_cancelled()?;
            plan.next()?;
        }
        Ok(())
    }

    fn next_independent_file(&mut self, files: &[usize]) -> Result<Option<(usize, Option<i64>, ScanTask)>> {
        let Some(plan) = self.tasks.as_mut() else { return Ok(None) };
        // Apply the same range admission before assigning a lookahead task to a worker.
        Self::skip_filtered_lookahead(&self.read, plan)?;
        let file = plan.look_ahead(0).and_then(|task| Self::single_file_task(&self.pages, task));
        let Some((file, rows)) = file else { return Ok(None) };
        if files.contains(&file) { return Ok(None); }
        Ok(plan.next()?.map(|task| (file, rows, task)))
    }

    fn independent_tasks(&mut self, first: &ScanTask) -> Result<Option<(VecDeque<ScanTask>, Arc<MemoryReservation>)>> {
        let Some((first_file, rows)) = Self::single_file_task(&self.pages, first) else { return Ok(None); };
        let mut needed = prefetch_remaining(self.prefix.map(NonZeroUsize::get), rows);
        if needed == Some(0) { return Ok(None); }
        let Some(reservation) = self.parallel_reservation() else { return Ok(None); };
        let mut tasks = VecDeque::new();
        let mut files = [first_file; SCAN_WORKERS];
        while needed != Some(0) {
            let (seen, free) = files.split_at_mut(tasks.len() + 1);
            let Some(slot) = free.first_mut() else { break; };
            let Some((file, rows, task)) = self.next_independent_file(seen)? else { break; };
            needed = prefetch_remaining(needed, rows);
            *slot = file;
            tasks.push_back(task);
        }
        Ok((!tasks.is_empty()).then_some((tasks, reservation)))
    }

    fn task_worker(&self) -> Self {
        Self {
            read: Arc::clone(&self.read), visibility: self.visibility.clone(), initialized: true,
            files: Arc::clone(&self.files), pages: Arc::clone(&self.pages), tasks: None, read_ahead: None,
            prefetched: VecDeque::new(), retry: VecDeque::new(), loaded: BTreeMap::new(),
            // A filtered task leaves evaluation and the remaining prefix to the parent.
            pending: None, counts: None, count_only: self.count_only, filter: self.filter.clone(), prefix: self.prefix, observation: Arc::clone(&self.observation),
            join_filter: self.join_filter.clone(), read_any_rows: false, candidate_iids: None,
        }
    }

    async fn select_task_pages<'a>(&mut self, task: &'a ScanTask, pruning: PruningOptions) -> Result<Cow<'a, [usize]>> {
        let pages = &self.pages;
        if let [index] = task.pages.as_slice() {
            let page = pages.page(*index);
            let keep = page.summary.selected_alone(pruning, page.content_matches);
            self.observation.record_scan(ScanCounts {
                pages_pruned: u64::from(!keep), pages_used: u64::from(keep), ..ScanCounts::default()
            });
            return Ok(Cow::Borrowed(if keep { task.pages.as_slice() } else { &[] }));
        }
        let summaries = task.pages.iter().map(|&index| &pages.page(index).summary);
        let mut selected: Vec<_> = select_pages_from_iter(summaries, pruning, |summary| pages.page(summary.page_index as usize).content_matches)
            .into_iter().map(|summary| summary.page_index as usize).collect();
        if let Some(iid) = pruning.iid.filter(|_| !pruning.bypass_temporal_pruning) {
            self.prune_covered_iid_pages(&mut selected, iid).await?;
        }
        self.observation.record_scan(ScanCounts {
            pages_pruned: (task.pages.len() - selected.len()) as u64,
            pages_used: selected.len() as u64,
            ..ScanCounts::default()
        });
        selected.sort_by_key(|index| (matches!(self.pages.page(*index).source, PageSource::Live { .. }), self.pages.page(*index).priority, *index));
        Ok(Cow::Owned(selected))
    }

    async fn next_batch_wire(batch: &mut Option<RangeReadBatch>) -> Result<Option<CacheLease>> {
        let Some(current) = batch.as_mut() else { return Ok(None) };
        let result = current.pages.next().await
            .ok_or_else(|| invalid(crate::errors::SCAN_RANGES, "The scan returned fewer ranges than requested"))?;
        match result {
            Ok(wire) => {
                current.remaining = partition_step::batch_remaining(current.remaining)
                    .ok_or_else(|| invalid(crate::errors::SCAN_RANGES, "The scan returned more ranges than requested"))?;
                if current.remaining == 0 { *batch = None; }
                Ok(Some(wire))
            }
            Err(error) => Self::retry_wire(batch, error),
        }
    }

    fn retry_wire(batch: &mut Option<RangeReadBatch>, error: rtdb_unit_contract::error::Error) -> Result<Option<CacheLease>> {
        use rtdb_unit_contract::error::Error;
        // The page is read again alone, where a lost key is explained by the erases and damage is told.
        if matches!(error, Error::MemoryLimit { .. } | Error::KeyPunctured { .. } | Error::CorruptUnit { .. }) {
            *batch = None;
            return Ok(None);
        }
        Err(error.into())
    }

    fn take_initial_batch(&mut self, selected: &[usize], pruning: PruningOptions) -> Result<Option<RangeReadBatch>> {
        let ahead = self.read_ahead.take();
        match selected {
            [index] => match ahead {
                Some(ahead) if ahead.next_index == *index => Ok(Some(ahead.batch)),
                _ => self.scan_ahead(*index, pruning),
            },
            _ => Ok(None),
        }
    }

    fn note_loaded_rows(&mut self, count: usize) {
        if count > 0 {
            self.read_any_rows = true;
            self.observation.record_scan(ScanCounts { rows_read: count as u64, ..ScanCounts::default() });
        }
    }

    async fn load_task_pages(&mut self, selected: &[usize], pruning: PruningOptions) -> Result<()> {
        let mut batch = self.take_initial_batch(selected, pruning)?;
        for (group, index) in selected.iter().copied().enumerate() {
            if batch.is_none() { batch = self.scan_batch(selected.get(group..).ok_or_else(row_past_page)?).await?; }
            let wire = Self::next_batch_wire(&mut batch).await?;
            self.load(index, wire).await?;
            let row_count = loaded_rows(&self.loaded, index)?.len();
            self.note_loaded_rows(row_count);
        }
        if let (Some(batch), [index]) = (batch, selected) {
            self.read_ahead = Some(ScanReadAhead { next_index: index + 1, batch });
        }
        Ok(())
    }

    fn empty_groups(&self, count: usize, reservation: Arc<MemoryReservation>) -> Result<ResolvedGroups> {
        let mut group_reservations = Vec::with_capacity(count);
        for _ in 0..count { group_reservations.push(self.read.evaluator.memory().reserve(256)?); }
        Ok(ResolvedGroups {
            groups: vec![Vec::new(); count], batches: Vec::new(), _reservation: reservation, group_reservations,
        })
    }

    fn initial_head(rows: &ActiveRows, lower: Iid, upper: Iid, priority: usize, group: usize) -> Result<Option<Head>> {
        let low = rows.seek_iid(0, |iid| iid < lower)?;
        if low >= rows.len() { return Ok(None); }
        let header = rows.header(low)?;
        Ok((header.iid <= upper).then(|| standing(header, (priority, low, group))))
    }

    fn make_join_iid_probe(&self, scope: Option<IidScope<'_>>, range_lower: Iid) -> Option<SelectionWalk<'_>> {
        scope.is_none().then(|| {
            self.read.pushdowns.as_ref().and_then(|filters| {
                filters.sorted_iid_probe(&self.read.scan.columns, self.read.canonical_entity_iids, range_lower)
            })
        }).flatten()
    }

    fn resolve_batch_source<'a>(
        &self, rows: &'a ActiveRows, ordinal: usize, page: &mut Vec<u32>, batches: &mut Vec<Arc<IndexBatch>>,
    ) -> Result<(&'a Arc<IndexBatch>, u32, (u32, u32))> {
        let (slot, batch, row) = rows.batch(ordinal)?;
        if page.len() <= slot { page.resize(slot + 1, u32::MAX); }
        let entry = page.get_mut(slot).ok_or_else(|| invalid(crate::errors::SCAN_ROW_SIZE, "A task batch slot is out of bounds"))?;
        if *entry == u32::MAX {
            batches.push(Arc::clone(batch));
            *entry = u32::try_from(batches.len() - 1).map_err(|_| invalid(crate::errors::SCAN_ROW_SIZE, "A task reads more batches than u32 names"))?;
        }
        Ok((batch, row, (*entry, row)))
    }

    fn push_resolved_row(
        &self,
        source: (u32, u32),
        valid_time: rtdb_value::time::Interval,
        system_time: rtdb_value::time::Interval,
        group: &mut Vec<ResolvedRow<(u32, u32)>>,
        group_reservations: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<()> {
        if group.len() == group.capacity() {
            let (capacity, bytes) = partition_step::resolved_group_next_cap(group.capacity(), std::mem::size_of::<ResolvedRow<(u32, u32)>>())
                .ok_or_else(|| invalid(crate::errors::SCAN_ROW_SIZE, "Scan rows exceed addressable memory"))?;
            group_reservations.push(self.read.evaluator.memory().reserve(bytes)?);
            group.reserve_exact(capacity - group.len());
        }
        group.push(ResolvedRow { source, valid_time, system_time });
        Ok(())
    }

    fn advance_head<'a>(
        heads: &mut Vec<Head>, active: &[&'a ActiveRows], readers: &[rtdb_fold_persisted::live::BatchHeaders<'_>],
        place: usize, ordinal: usize, priority: usize, upper: Iid,
    ) -> Result<&'a ActiveRows> {
        let rows = *active.get(place).ok_or_else(row_past_page)?;
        let reader = readers.get(place).ok_or_else(row_past_page)?;
        row_heads::take(heads, next_standing_head(reader, ordinal, priority, place, upper)?);
        Ok(rows)
    }

    fn visible_head(
        &self, rows: &ActiveRows, ordinal: usize, raw: EventHeader, cap: &PageHide, iid_admitted: bool,
    ) -> Result<Option<EventHeader>> {
        if !iid_admitted || !self.read.snapshot.admits_event_position(&raw) { return Ok(None); }
        let Some(mut header) = cap.clip_header(raw) else { return Ok(None); };
        let table = &self.read.scan.table.name.table;
        let erasures = self.read.snapshot.lineage_erasures();
        if header.op == EventOp::Put && !unit_mask_columns(erasures, table).is_empty() {
            let (_, batch, row) = rows.batch(ordinal)?;
            let Some(op) = masked_batch_event_op(
                erasures, table, batch, row as usize, header, self.read.evaluator.memory(),
            )? else { return Ok(None); };
            header.op = self.visibility.project_operation(op);
            Ok(Some(header))
        } else {
            let operation = masked_event_op(erasures, table, header, || {
                let (_, batch, row) = rows.batch(ordinal)?;
                let event = batch.view().borrow_event(row as usize)?;
                erasure_units_of(table, &event, self.read.evaluator.memory())
            })?;
            Ok(operation.map(|op| {
                header.op = self.visibility.project_operation(op);
                header
            }))
        }
    }

    fn resolve_heads_loop(
        &self,
        active: &[&ActiveRows],
        caps: &[PageHide],
        range_lower: Iid,
        range_upper: Iid,
        mut heads: Cow<'_, [Head]>,
        reservation: Arc<MemoryReservation>,
    ) -> Result<ResolvedScanTask> {
        let scope = self.iid_scope();
        let mut join_iids = self.make_join_iid_probe(scope, range_lower);
        let unrestricted = scope.is_none() && join_iids.is_none();
        if unrestricted && let [head] = heads.as_ref() {
            if let Some(run) = self.put_run(active, caps, head, range_upper)? {
                return self.resolve_put_run(run, active.len(), reservation);
            }
            if let Some(output) = self.past_puts(active, caps, head, range_upper)? {
                return Ok(ResolvedScanTask::Projected(output));
            }
        }
        let mut as_of = point_resolver(self.read.bounds, self.read.scan.clamp_valid_time, self.read.policy.basis)?;
        if unrestricted && let [left, right] = heads.as_ref()
            && (as_of.is_some() || self.shared_valid_span(active, left, right))
        {
            let a = self.put_run(active, caps, left, range_upper)?;
            let b = self.put_run(active, caps, right, range_upper)?;
            match (a, b) {
                (Some(a), Some(b)) if !self.read.bounds.system_time.is_point() => {
                    return Ok(ResolvedScanTask::stored_histories(a, b, reservation));
                }
                (Some(a), Some(b)) => {
                    return self.resolve_put_pair(a, b, active.len(), reservation);
                }
                (Some(run), None) if self.future_puts(active, caps, right) => {
                    return self.resolve_put_run(run, active.len(), reservation);
                }
                (None, Some(run)) if self.future_puts(active, caps, left) => {
                    return self.resolve_put_run(run, active.len(), reservation);
                }
                _ => {}
            }
        }
        let mut task = self.empty_groups(active.len(), reservation)?;
        if unrestricted && as_of.is_some() && heads.len() > 2
            && let Some(merge) = self.put_merge(active, caps, &heads, range_upper)?
        {
            return self.resolve_put_merge(merge, task);
        }
        let ResolvedGroups { groups, group_reservations, batches, .. } = &mut task;
        if scope.is_none()
            && let ([rows], [cap], [head], [group], Some(point)) =
                (active, caps, heads.as_ref(), groups.as_mut_slice(), as_of.as_mut())
        {
            let start = head.rank.4;
            *batches = self.resolve_point_page(rows, cap, start, range_upper, point, join_iids, group, group_reservations)?;
            return Ok(ResolvedScanTask::Groups(task));
        }
        let mut resolver = self.history_resolver()?;
        let readers: Vec<_> = active.iter().map(|rows| rows.header_reader()).collect::<Result<_>>()?;
        let heads = heads.to_mut();
        let mut handles = vec![Vec::new(); active.len()];
        let join_filter_headers = self.join_filter_for(join_iids.is_some());
        let (mut visited, mut rejected_iids) = (0usize, 0u64);
        row_heads::arrange(heads);
        while let Some(&head) = heads.first() {
            self.read.evaluator.check_cancelled_at(visited)?;
            visited += 1;
            let (id, _, _, priority, ordinal, place) = head.rank;
            let rows = Self::advance_head(heads, active, &readers, place, ordinal, priority, range_upper)?;
            let after = |pending: Head| {
                let reader = readers.get(pending.rank.5).ok_or_else(row_past_page)?;
                after_iid_with_reader(reader, pending, range_upper)
            };
            let admitted = admit_head_iid(scope, &mut join_iids, head.header.iid, join_filter_headers.is_some(), &mut rejected_iids);
            let cap = caps.get(place).ok_or_else(row_past_page)?;
            let Some(header) = self.visible_head(rows, ordinal, head.header, cap, admitted)? else { continue; };
            let (handle, group) = handles.get_mut(place).zip(groups.get_mut(place)).ok_or_else(row_past_page)?;
            self.dispatch_masked_head(
                header, rows, ordinal, handle, batches,
                &mut resolver, &mut as_of, heads, id, after, group, group_reservations,
            )?;
        }
        record_join_filter_headers(join_filter_headers, visited, rejected_iids);
        Ok(ResolvedScanTask::Groups(task))
    }

    /// One page is already in resolution order. Walk its headers directly, leaving an IID at the
    /// same stop as the merge, even when the winning version is invisible to this statement.
    #[allow(clippy::too_many_arguments)]
    fn resolve_point_page(
        &self, rows: &ActiveRows, cap: &PageHide, mut at: usize, upper: Iid, point: &mut AsOfResolver,
        mut join_iids: Option<SelectionWalk<'_>>,
        group: &mut Vec<ResolvedRow<(u32, u32)>>, reservations: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Vec<Arc<IndexBatch>>> {
        let (mut batches, mut handles) = (Vec::new(), Vec::new());
        let headers = rows.header_reader()?;
        let len = headers.len();
        let observation = self.join_filter_for(join_iids.is_some());
        let (mut steps, mut admitted, mut rejected) = (0, 0, 0);
        let limit = self.unfiltered_limit();
        while at < len {
            let iid = headers.iid(at)?;
            if iid > upper || group.len() >= limit { break; }
            self.read.evaluator.check_cancelled_at(steps)?;
            steps += 1;
            if let Some(probe) = &mut join_iids && !probe.holds(&iid) {
                let next = match probe.next_candidate() {
                    Some(target) if target <= upper => cut::try_partition_places(at + 1, len, |row| headers.iid(row).map(|id| id < target))?,
                    _ if observation.is_none() => break,
                    _ => cut::try_partition_places(at + 1, len, |row| headers.iid(row).map(|id| id <= upper))?,
                };
                rejected += next - at;
                at = next;
                continue;
            }
            let raw = headers.get(at)?;
            admitted += 1;
            let ordinal = at;
            at += 1;
            let Some(header) = self.visible_head(rows, ordinal, raw, cap, true)? else { continue; };
            let ControlFlow::Break(fragment) = point.resolve(header)? else { continue; };
            let next = (at < len).then(|| headers.iid_u128(at)).transpose()?;
            if let Some(id) = partition_step::skip_versions(u128::from_be_bytes(raw.iid.0), next) {
                at = row_heads::later_row(at, len, id, |pos| headers.iid_u128(pos))?.unwrap_or(len);
            }
            let Some(fragment) = fragment else { continue; };
            let (batch, row, source) = self.resolve_batch_source(rows, ordinal, &mut handles, &mut batches)?;
            if self.visibility.admits_located_winner(&raw, batch, row as usize)? {
                self.push_resolved_row(source, fragment.valid_time, fragment.system_time, group, reservations)?;
            }
        }
        record_join_filter_headers(observation, admitted + rejected, rejected as u64);
        Ok(batches)
    }

    /// If the newest system time passes the cut and horizon, every earlier put passes too.
    /// Different valid intervals must all contain the requested point. Use a fresh resolver
    /// so a miss leaves ordinary resolution in version order.
    fn visible_put_span(
        &self, newest: &EventHeader, through: u64, overlap: Option<rtdb_value::time::Interval>, every_row: bool,
    ) -> Result<Option<TemporalBounds>> {
        let table = &self.read.scan.table.name.table;
        let unmasked = self.visibility.admits_every_winner()
            .then(|| self.read.snapshot.admits_unmasked_puts_through(table, through));
        if !partition_step::probe_puts(unmasked) {
            return Ok(None);
        }
        if let Some(mut probe) = point_resolver(self.read.bounds, self.read.scan.clamp_valid_time, self.read.policy.basis)? {
            if overlap.is_some_and(|valid| !valid.contains(self.read.bounds.valid_time.lower())) { return Ok(None); }
            return Ok(match probe.resolve(*newest)? {
                ControlFlow::Break(fragment) => fragment,
                ControlFlow::Continue(()) => None,
            });
        }
        // A partial history requires the resolver unless the first put covers the request.
        if overlap.is_some() || (!every_row && !covers_history(*newest, self.read.bounds)) { return Ok(None); }
        let mut fragment = None;
        self.history_resolver()?.resolve_fragments(newest, |valid_time, system_time| {
            fragment = Some(TemporalBounds { valid_time, system_time });
            Ok(())
        })?;
        Ok(fragment)
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_masked_head(
        &self,
        header: EventHeader,
        rows: &ActiveRows,
        ordinal: usize,
        handles: &mut Vec<u32>,
        batches: &mut Vec<Arc<IndexBatch>>,
        resolver: &mut HistoryResolver,
        as_of: &mut Option<AsOfResolver>,
        heads: &mut Vec<Head>,
        id: u128,
        after: impl Fn(Head) -> Result<Option<Head>>,
        group: &mut Vec<ResolvedRow<(u32, u32)>>,
        group_reservations: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<()> {
        let ControlFlow::Break(point) = Self::resolve_point_header(as_of, header, heads, id, &after)? else { return Ok(()); };
        let (batch, row, source) = self.resolve_batch_source(rows, ordinal, handles, batches)?;
        self.emit_head_fragments(header, point, batch, row, source, resolver, heads, id, after, group, group_reservations)
    }

    fn join_filter_for(&self, probing: bool) -> Option<&Arc<dyn JoinFilterObservation>> {
        probing.then_some(self.join_filter.as_ref()).flatten()
    }

    fn resolve_point_header(
        as_of: &mut Option<AsOfResolver>,
        header: EventHeader,
        heads: &mut Vec<Head>,
        id: u128,
        after: impl Fn(Head) -> Result<Option<Head>>,
    ) -> Result<ControlFlow<Option<TemporalBounds>, ()>> {
        let Some(resolver) = as_of.as_mut() else { return Ok(ControlFlow::Break(None)) };
        match resolver.resolve(header)? {
            ControlFlow::Continue(()) => Ok(ControlFlow::Continue(())),
            ControlFlow::Break(fragment) => {
                row_heads::leave_row(heads, id, after)?;
                Ok(match fragment {
                    Some(fragment) => ControlFlow::Break(Some(fragment)),
                    None => ControlFlow::Continue(()),
                })
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn drive_head_emission(
        &self,
        header: EventHeader,
        point: Option<TemporalBounds>,
        resolver: &mut HistoryResolver,
        heads: &mut Vec<Head>,
        id: u128,
        after: impl Fn(Head) -> Result<Option<Head>>,
        mut emit: impl FnMut(rtdb_value::time::Interval, rtdb_value::time::Interval) -> Result<()>,
    ) -> Result<()> {
        let admitted = self.read.policy.basis;
        if let Some(fragment) = point {
            emit(fragment.valid_time, fragment.system_time)?;
        } else {
            resolver.resolve_fragments(&header, emit)?;
            let admission = admitted.map(|basis| basis.admit(header.system_from, header.op == EventOp::Erase, false)
                == rtdb_fold_core::temporal::basis::Admission::Apply);
            if partition_step::history_complete(covers_history(header, self.read.bounds), admission) {
                row_heads::leave_row(heads, id, after)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_head_fragments(
        &self,
        header: EventHeader,
        point: Option<TemporalBounds>,
        batch: &Arc<IndexBatch>,
        row: u32,
        source: (u32, u32),
        resolver: &mut HistoryResolver,
        heads: &mut Vec<Head>,
        id: u128,
        after: impl Fn(Head) -> Result<Option<Head>>,
        group: &mut Vec<ResolvedRow<(u32, u32)>>,
        group_reservations: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<()> {
        let visibility = &self.visibility;
        let mut winner_visible: Option<bool> = None;
        let emit = {
            |valid_time, system_time| {
                let visible = match winner_visible {
                    Some(visible) => visible,
                    None => {
                        let visible = visibility.admits_winner(batch.as_ref(), row as usize)?;
                        winner_visible = Some(visible);
                        visible
                    }
                };
                if !visible {
                    return Ok(());
                }
                self.push_resolved_row(source, valid_time, system_time, group, group_reservations)
            }
        };
        self.drive_head_emission(header, point, resolver, heads, id, after, emit)
    }

    fn history_resolver(&self) -> Result<HistoryResolver> {
        let memory = Arc::clone(self.read.evaluator.memory());
        let bounds = self.read.bounds;
        let clamp = self.read.scan.clamp_valid_time;
        match self.read.policy.basis {
            Some(basis) => HistoryResolver::new_with_basis(bounds, clamp, memory, basis),
            None => Ok(HistoryResolver::new_in(bounds, clamp, memory)),
        }
    }

    async fn resolve_task(&mut self, task: &ScanTask) -> Result<ResolvedScanTask> {
        let per_page = std::mem::size_of::<PageSummary>() + std::mem::size_of::<Head>() + std::mem::size_of::<rtdb_columnar::ColumnBatch>() + 256;
        let bound = partition_step::resolve_task_scratch_bytes(task.pages.len(), per_page)
            .ok_or_else(|| invalid(crate::errors::SCAN_TASK_SIZE, "Scan task scratch exceeds addressable memory"))?;
        let reservation = self.read.evaluator.memory().reserve(bound)?;
        let pruning = self.pruning();
        let selected = self.select_task_pages(task, pruning).await?;
        self.load_task_pages(&selected, pruning).await?;
        let resolved = self.resolve_loaded_pages(&selected, task.range.confined(self.read.confined), reservation)?;
        // A page is kept for the tasks still to come that read it: those above this one.
        self.loaded.retain(|index, _| self.pages.page(*index).upper > task.range.upper);
        Ok(resolved)
    }

    fn resolve_loaded_pages(
        &self, selected: &[usize], PageRange { lower, upper }: PageRange, reservation: Arc<MemoryReservation>,
    ) -> Result<ResolvedScanTask> {
        // A single head already stands in resolution order. Only the general merge needs a mutable heap.
        if let [index] = selected {
            let rows = loaded_rows(&self.loaded, *index)?;
            let page = self.pages.page(*index);
            let head = Self::initial_head(rows, lower, upper, page.priority, 0)?;
            return self.resolve_heads_loop(
                &[rows], &[PageHide::for_page(page)], lower, upper, Cow::Borrowed(head.as_slice()), reservation,
            );
        }
        let mut heads = Vec::with_capacity(selected.len());
        let mut active = Vec::with_capacity(selected.len());
        let mut caps = Vec::with_capacity(selected.len());
        for (group, &index) in selected.iter().enumerate() {
            let rows = loaded_rows(&self.loaded, index)?;
            let page = self.pages.page(index);
            heads.extend(Self::initial_head(rows, lower, upper, page.priority, group)?);
            active.push(rows);
            caps.push(PageHide::for_page(page));
        }
        self.resolve_heads_loop(&active, &caps, lower, upper, Cow::Owned(heads), reservation)
    }

    fn gather_nullness_column(
        field: &Field, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>], memory: &Arc<MemoryBudget>,
    ) -> Result<(Column, Option<Arc<MemoryReservation>>)> {
        let charge = memory.reserve(rows.len().saturating_add(512))?;
        let mut values = arrow_array::builder::BooleanBuilder::with_capacity(rows.len());
        for row in rows {
            let batch = batches.get(row.source.0 as usize).ok_or_else(no_batch)?;
            let position = row.source.1 as usize;
            let present = match CompactField::bind(batch, &field.name) {
                Some(input) => !matches!(input.cell(position)?, CompactCellRef::Null),
                None => batch.view().put_cell_is_present(position, &field.name)?,
            };
            if present { values.append_value(true); } else { values.append_null(); }
        }
        Ok((Column::Arrow {
            array: Arc::new(values.finish()),
            field: Arc::new(ArrowField::new(&field.name, DataType::Boolean, true)),
            logical: Some(field.data_type.clone()),
        }, Some(charge)))
    }

    fn record_projection_observation(&self, output: &ColumnBatch, batches: &[Arc<IndexBatch>], filtered: bool) {
        let mut output_buffers = BTreeMap::<(usize, usize), u64>::new();
        let mut retains_positions = false;
        for column in &output.columns {
            match column {
                Column::Arrow { array, .. } => visit_arrow_buffers(&array.to_data(), &mut |buffer| {
                    let key = (buffer.data_ptr().as_ptr() as usize, buffer.capacity());
                    let bytes = output_buffers.entry(key).or_default();
                    *bytes = bytes.saturating_add(buffer.len() as u64);
                }),
                Column::Selected(_) => retains_positions = true,
            }
        }
        subtract_batch_buffers(&mut output_buffers, batches);
        let bytes = output_buffers.into_values().fold(0u64, u64::saturating_add);
        let selected_rows = partition_step::selected_positions(filtered, retains_positions, output.len as u64);
        self.observation.record_scan(ScanCounts { gathered_bytes: bytes, selected_rows, ..ScanCounts::default() });
    }

    fn gather_group(&self, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>],
        filtered: bool, predicate_page: Option<(&Schema, &ColumnBatch)>,
    ) -> Result<ColumnBatch> {
        let evidence = self.read.policy.range_event_positions;
        let memory = self.read.evaluator.memory();
        let output = gather_with_funded_columns(rows, batches, &self.read.scan.columns, memory, |position| {
            let field = self.read.scan.columns.get(position)
                .ok_or_else(|| invalid(rtdb_columnar::errors::COLUMN_GATHER, "A gather asks for a column that its scan does not read"))?;
            if self.read.scan.nullness.contains(&field.id) {
                return Self::gather_nullness_column(field, rows, batches, memory).map(Some);
            }
            if let Some((column, charge)) = history_column(&field.name, rows, batches, evidence, memory)? {
                return Ok(Some((column, Some(charge))));
            }
            reuse_predicate_column(field, predicate_page, memory)
        })?;
        if self.observation.observes_projection() {
            self.record_projection_observation(&output, batches, filtered);
        }
        Ok(output)
    }
}

fn push_iid_children(
    children: &[Option<usize>], visit: MetadataVisit, pending: &mut MetadataStack, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    for (bucket, child) in children.iter().enumerate().rev() {
        if let Some(node) = child {
            let mut next = MetadataVisit { node: *node, depth: visit.depth + 1, ..visit };
            if let Some(slot) = next.path.get_mut(visit.depth) { *slot = bucket as u8; }
            pending.push(next, memory)?;
        }
    }
    Ok(())
}

fn push_recency_children(
    children: &[(Timestamp, usize)], visit: MetadataVisit, pending: &mut MetadataStack, memory: &Arc<MemoryBudget>,
) -> Result<()> {
    for (upper, node) in children.iter().rev() {
        pending.push(MetadataVisit { node: *node, recency: visit.recency.min(*upper), ..visit }, memory)?;
    }
    Ok(())
}

fn collect_sorted_tries<'a>(
    hot_tries: Vec<&'a CatalogTrie>, cold_tries: &'a [CatalogTrie],
    candidate: impl Fn(&CatalogTrie) -> bool, memory: &Arc<MemoryBudget>,
) -> Result<(Vec<&'a CatalogTrie>, Option<Arc<MemoryReservation>>)> {
    let trie_count = hot_tries.len() + cold_tries.iter().filter(|trie| candidate(trie)).count();
    let candidate_reservation = if trie_count == 0 { None } else {
        let bytes = trie_count.checked_mul(std::mem::size_of::<&CatalogTrie>()).and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| invalid(crate::errors::SCAN_CANDIDATE_SIZE, "Scan trie candidate capacity exceeds addressable memory"))?;
        Some(memory.reserve(bytes)?)
    };
    let mut tries = Vec::new();
    tries.try_reserve_exact(trie_count).map_err(|error| invalid(crate::errors::SCAN_CANDIDATE_SIZE, error.to_string()))?;
    tries.extend(hot_tries);
    tries.extend(cold_tries.iter().filter(|trie| candidate(trie)));
    tries.sort_unstable_by(|left, right| right.key.through().cmp(&left.key.through()).then_with(|| left.key.cmp(&right.key)));
    Ok((tries, candidate_reservation))
}

fn missing_page_of(page: &Page) -> Option<rtdb_fold_core::erasure::MissingPage> {
    let PageSource::File { .. } = page.source else { return None };
    let temporal = page.summary.temporal?;
    Some(rtdb_fold_core::erasure::MissingPage {
        iids: page.summary.iid_range.unwrap_or((page.lower, page.upper)),
        system_from: (temporal.min_system_from, temporal.max_system_from),
        valid: (temporal.min_valid_from, temporal.max_valid_to),
    })
}

fn next_standing_head(
    reader: &rtdb_fold_persisted::live::BatchHeaders<'_>, ordinal: usize, priority: usize, place: usize, range_upper: Iid,
) -> Result<Option<Head>> {
    if ordinal + 1 >= reader.len() { return Ok(None); }
    let header = reader.get(ordinal + 1)?;
    Ok((header.iid <= range_upper).then(|| standing(header, (priority, ordinal + 1, place))))
}

fn after_iid_with_reader(
    reader: &rtdb_fold_persisted::live::BatchHeaders<'_>, head: Head, upper: Iid,
) -> Result<Option<Head>> {
    let (id, _, _, source, row, place) = head.rank;
    let Some(next) = row_heads::later_row(row, reader.len(), id, |at| reader.iid_u128(at))? else { return Ok(None); };
    let header = reader.get(next)?;
    Ok((header.iid <= upper).then(|| standing(header, (source, next, place))))
}

fn admit_head_iid(
    scope: Option<IidScope<'_>>, join_iids: &mut Option<SelectionWalk<'_>>,
    iid: Iid, track_rejected: bool, rejected_iids: &mut u64,
) -> bool {
    if let Some(scope) = scope { return scope.contains(&iid); }
    if let Some(probe) = join_iids.as_mut() && !probe.holds(&iid) {
        if track_rejected { *rejected_iids = rejected_iids.saturating_add(1); }
        return false;
    }
    true
}

fn reuse_predicate_column(
    field: &Field, predicate_page: Option<(&Schema, &ColumnBatch)>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Option<Arc<MemoryReservation>>)>> {
    let matching = predicate_page.and_then(|(schema, input)| {
        let index = schema.position(field.id)?;
        if schema.fields().get(index) != Some(field) { return None; }
        Some((input, index, input.columns.get(index)?))
    });
    let Some((input, index, column)) = matching else { return Ok(None); };
    let (column, charge) = column.duplicate_for_projection(input.column_reservation(index), memory)?;
    Ok(Some((column, Some(charge))))
}

fn subtract_batch_buffers(output_buffers: &mut BTreeMap<(usize, usize), u64>, batches: &[Arc<IndexBatch>]) {
    for batch in batches {
        if output_buffers.is_empty() { break; }
        let Some(view) = batch.resident_view() else { continue };
        for column in view.arrow().columns() {
            visit_arrow_buffers(&column.to_data(), &mut |buffer| {
                output_buffers.remove(&(buffer.data_ptr().as_ptr() as usize, buffer.capacity()));
            });
        }
    }
}

fn refine_cold_floor(temporal: Option<TemporalSummary>, trie_recency: Option<Timestamp>, bounds: TemporalBounds, floor: Timestamp) -> Timestamp {
    let (has_summary, may_show, min_vf, min_sf) = match (temporal, trie_recency) {
        (Some(t), Some(r)) => (true, t.may_show(r, bounds), t.min_valid_from.0, t.min_system_from.0),
        _ => (false, false, 0, 0),
    };
    Timestamp(partition_step::cold_floor_refine(has_summary, may_show, floor.0, min_vf, min_sf))
}

fn initial_dependent_floor(hot_tries: &[&CatalogTrie], live_pages: &[Page], bounds: TemporalBounds, mut floor: Timestamp) -> Timestamp {
    for trie in hot_tries { floor = refine_cold_floor(trie_temporal(trie), trie.bounding_recency(), bounds, floor); }
    for page in live_pages { floor = refine_cold_floor(page.summary.temporal, page.summary.recency, bounds, floor); }
    floor
}

async fn extend_dependent_cold_tries(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &rtdb_storage_encoding::id::TableRef, pruning: PruningOptions, floor: Timestamp, cold_tries: &mut Vec<CatalogTrie>,
) -> Result<()> {
    let bounds = pruning.bounds;
    let next_floor = cold_tries.iter().fold(floor, |prior, trie| {
        refine_cold_floor(trie_temporal(trie), trie.bounding_recency(), bounds, prior)
    });
    if next_floor >= floor { return Ok(()); }
    let wider = rtdb_fold_persisted::persisted::ColdReadWindow { from: next_floor, to: bounds.system_time.upper() };
    let extra = rtdb_fold_persisted::persisted::load_cold_tries(snapshot, storage, memory, table, wider, pruning.iid, None).await?;
    let existing: BTreeSet<TrieKey> = cold_tries.iter().map(|trie| trie.key.clone()).collect();
    for trie in extra {
        if !existing.contains(&trie.key) { cold_tries.push(trie); }
    }
    Ok(())
}

fn record_join_filter_headers(headers: Option<&Arc<dyn JoinFilterObservation>>, visited: usize, rejected: u64) {
    if let Some(headers) = headers {
        headers.record_headers(JoinFilterHeaders { checked: visited as u64, rejected });
    }
}

fn cold_window_for(
    bypass: bool, dependent: bool, hot_tries: &[&CatalogTrie], live_pages: &[Page], bounds: TemporalBounds,
) -> rtdb_fold_persisted::persisted::ColdReadWindow {
    if bypass {
        return rtdb_fold_persisted::persisted::ColdReadWindow {
            from: Timestamp(partition_step::cold_read_window_start(true, false, false, 0, 0)),
            to: Timestamp(partition_step::cold_read_window_end(true, 0)),
        };
    }
    let min_recency = Timestamp(partition_step::cold_read_window_start(
        false, false, false, bounds.valid_time.lower().0, bounds.system_time.lower().0,
    ));
    let from = if dependent { initial_dependent_floor(hot_tries, live_pages, bounds, min_recency) } else { min_recency };
    rtdb_fold_persisted::persisted::ColdReadWindow {
        from,
        to: Timestamp(partition_step::cold_read_window_end(false, bounds.system_time.upper().0)),
    }
}

async fn load_scan_cold_tries(
    snapshot: &Snapshot,
    storage: &Arc<BufferPool>,
    memory: &Arc<MemoryBudget>,
    table: &rtdb_storage_encoding::id::TableRef,
    pruning: PruningOptions,
    hot_tries: &[&CatalogTrie],
    live_pages: &[Page],
) -> Result<Vec<CatalogTrie>> {
    let Some(archive) = snapshot.cold_archive(table) else { return Ok(Vec::new()); };
    if archive.is_empty() { return Ok(Vec::new()); }
    let dependent = partition_step::dependent_window(pruning.bypass_temporal_pruning, pruning.projects_temporal_columns, pruning.clamp_valid_time);
    let window = cold_window_for(pruning.bypass_temporal_pruning, dependent, hot_tries, live_pages, pruning.bounds);
    let mut cold_tries = rtdb_fold_persisted::persisted::load_cold_tries(
        snapshot, storage, memory, table, window, pruning.iid, None,
    ).await?;
    if partition_step::cold_second_pass_needed(dependent, !cold_tries.is_empty(), window.from.0) {
        extend_dependent_cold_tries(snapshot, storage, memory, table, pruning, window.from, &mut cold_tries).await?;
    }
    Ok(cold_tries)
}

fn trie_temporal(trie: &CatalogTrie) -> Option<TemporalSummary> {
    trie.metadata.as_ref().and_then(|metadata| metadata.temporal_metadata.as_ref()).map(|metadata| TemporalSummary {
        min_valid_from: Timestamp(partition_step::temporal_endpoint(metadata.min_valid_from, true)),
        max_valid_to: Timestamp(partition_step::temporal_endpoint(metadata.max_valid_to, false)),
        min_system_from: Timestamp(partition_step::temporal_endpoint(metadata.min_system_from, true)),
        max_system_from: Timestamp(partition_step::temporal_endpoint(metadata.max_system_from, false)),
    })
}

/// Whether `table`'s offloaded [`rtdb_catalog::ColdArchiveRoot`] overlaps a scan with `bounds` and temporal projection
/// options, pruned strictly in memory without touching `BufferPool`.
pub fn cold_archive_overlaps_scan(
    snapshot: &Snapshot,
    table: &rtdb_storage_encoding::id::TableRef,
    bounds: TemporalBounds,
    projects_temporal_columns: bool,
    clamp_valid_time: bool,
    bypass_temporal_pruning: bool,
) -> bool {
    let Some(archive) = snapshot.cold_archive(table) else { return false; };
    if archive.is_empty() { return false; }
    let window = rtdb_fold_persisted::persisted::ColdReadWindow {
        from: Timestamp(partition_step::cold_read_window_start(
            bypass_temporal_pruning, projects_temporal_columns, clamp_valid_time,
            bounds.valid_time.lower().0, bounds.system_time.lower().0,
        )),
        to: Timestamp(partition_step::cold_read_window_end(bypass_temporal_pruning, bounds.system_time.upper().0)),
    };
    !rtdb_fold_persisted::persisted::select_cold_manifests(
        archive,
        window,
        |summary| snapshot.inherited_cold_cap(table, summary.max_through.0),
        None,
    )
    .is_empty()
}

#[cfg(test)]
mod worker_tests {
    use super::*;
    use std::{future::poll_fn, task::Poll};
    use futures::channel::oneshot;

    #[test]
    fn inherited_page_clips_before_point_resolution_and_history_pruning() {
        use rtdb_value::time::Interval;
        let page = PageHide {
            cap: Some(ForkCap { at: 9, position: 7, system_time: Timestamp(100), valid_time: Some(Timestamp(500)) }),
        };
        let put = EventHeader {
            iid: Iid([1; 16]), position: None, commit_position: 0, system_from: Timestamp(90),
            valid_time: Interval::from_micros(100, 900).unwrap(), op: EventOp::Put,
        };
        let point = |micros| TemporalBounds {
            valid_time: Interval::at(Timestamp(micros)).unwrap(),
            system_time: Interval::at(Timestamp(100)).unwrap(),
        };
        let inherited = page.clip_header(put).unwrap();
        let mut later = AsOfResolver::new(point(501), false).unwrap();
        assert_eq!(later.resolve(inherited).unwrap(), ControlFlow::Continue(()));
        assert!(!covers_history(inherited, point(501)));
        let mut edge = AsOfResolver::new(point(500), false).unwrap();
        let ControlFlow::Break(Some(row)) = edge.resolve(inherited).unwrap() else { panic!() };
        assert_eq!(row.valid_time, Interval::from_micros(100, 501).unwrap());
        let delete = page.clip_header(EventHeader { op: EventOp::Delete, ..put }).unwrap();
        assert!(!covers_history(delete, point(501)));
        let erase = EventHeader { op: EventOp::Erase, ..put };
        assert_eq!(page.clip_header(erase), Some(erase));
        assert_eq!(PageHide::default().clip_header(put), Some(put));
    }

    #[tokio::test]
    async fn concurrent_scan_workers_return_iid_partitions_in_plan_order() {
        let (second_reached, first_resume) = oneshot::channel();
        let first = async { first_resume.await.unwrap(); 0 };
        let second = async { second_reached.send(()).unwrap(); 1 };
        let workers: [futures::future::BoxFuture<'_, usize>; 2] = [Box::pin(first), Box::pin(second)];
        let finished = finish_scan_workers(workers, None).await.unwrap();
        assert_eq!(finished, [0, 1]);
    }

    #[tokio::test]
    async fn either_scan_token_cancels_pending_workers_and_releases_their_charges() {
        for owner in [false, true] {
            let memory = MemoryBudget::new(1024);
            let tokens = [CancellationToken::new(), CancellationToken::new()];
            let charge = memory.reserve(512).unwrap();
            let cancel = &tokens[usize::from(owner)];
            let worker = poll_fn(move |_| {
                assert_eq!(charge.bytes(), 512);
                cancel.cancel();
                Poll::<()>::Pending
            });
            assert!(finish_scan_workers([worker], Some([&tokens[0], &tokens[1]])).await.is_none());
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}

#[cfg(test)]
mod pruning_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_fold_persisted::live::LiveIndex;
    use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}, metadata::{LeafColumns, MetadataBuilder, MetadataFile, MetadataNode, OpenedPointDirectory}, page_directory::PageDirectory};
    use rtdb_format_keys::table_keys::TableSlug;
    use rtdb_ipc::write_file;
    use rtdb_plan::{BinaryOp, ColumnId, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
    use {
        rtdb_storage_encoding::{coord::Version, object::PhysicalObjectName, key_id::KeyId},
        rtdb_storage_encoding::{id::TableRef, logical::{ListKind, LogicalType, ScalarType}, ordered::StructFields},
        rtdb_value::time::Interval,
        rtdb_domain::scope::{ScopeFilter},
    };

    use crate::{
        JoinFilterBuild, PointRead, PointRowRead, PointVisitor, RangeMetadata,
        page_metadata::{TENANT, COL_UNITS},
    };

    #[derive(Clone)]
    struct TestNarrow;
    impl PartitionNarrowing for TestNarrow {
        fn path_matches(&self, _: &[Field], _: Iid, _: Iid, _: bool) -> bool { true }
        fn page_matches(&self, _: &[Field], _: &LeafStatistics<'_>, _: StatsSeed, _: &Arc<MemoryBudget>) -> Result<bool> { Ok(true) }
        fn sorted_iid_probe(&self, _: &[Field], _: bool, _: Iid) -> Option<SelectionWalk<'_>> { None }
    }
    enum TestFilter { All(Schema), Mask(Schema, [bool; 5]) }
    impl PartitionFilter for TestFilter {
        fn schema(&self) -> &Schema {
            match self { Self::All(schema) | Self::Mask(schema, _) => schema }
        }
        fn text_predicate(&self) -> Option<&TextPredicate> { None }
    }

    #[derive(Clone)]
    struct TestEval(Arc<MemoryBudget>);
    impl BatchWork for TestEval {
        fn memory(&self) -> &Arc<MemoryBudget> { &self.0 }
        fn check_cancelled(&self) -> Result<()> { Ok(()) }
    }
    #[async_trait]
    impl ScanEvaluator for TestEval {
        type Narrowing = TestNarrow;
        type Filter = TestFilter;
        fn zone(&self) -> ZoneId { ZoneId::utc() }
        async fn evaluate_constant(&self, expr: &Expr) -> Result<Value> {
            Ok(match expr { Expr::Literal(v) => v.clone(), _ => Value::Null })
        }
        async fn select_filter(&self, filter: &Self::Filter, input: &ColumnBatch) -> Result<PredicateSelection> {
            match filter {
                TestFilter::All(_) => PredicateSelection::from_bits(std::iter::repeat_n(true, input.len), &self.0),
                TestFilter::Mask(_, bits) => PredicateSelection::from_bits(bits.iter().copied(), &self.0),
            }
        }
        fn cancellation(&self) -> Option<[&tokio_util::sync::CancellationToken; 2]> { None }
    }

    #[tokio::test]
    async fn page_operands_borrow_literals_and_keep_execution_values_in_the_current_binding() {
        let work = TestEval(MemoryBudget::new(1 << 20));
        let literal = Expr::Literal(Value::Utf8("v".repeat(8192)));
        let Expr::Literal(value) = &literal else { unreachable!() };
        assert!(matches!(page_operand(&work, &literal).await.unwrap(), Cow::Borrowed(v) if std::ptr::eq(v, value)));
        let parameter = Expr::Parameter { index: 0, data_type: value.logical_type() };
        assert!(matches!(page_operand(&work, &parameter).await.unwrap(), Cow::Owned(Value::Null)));
    }

    struct RecordingObservation(parking_lot::Mutex<ScanCounts>);
    impl RecordingObservation {
        fn new() -> Arc<Self> { Arc::new(Self(parking_lot::Mutex::new(ScanCounts::default()))) }
        fn counts(&self) -> ScanCounts { *self.0.lock() }
    }
    impl ScanObservation for RecordingObservation {
        fn record_scan(&self, delta: ScanCounts) { self.0.lock().add(delta); }
        fn record_join_filter_build(&self, _: JoinFilterBuild) -> Option<Arc<dyn JoinFilterObservation>> { None }
    }

    struct PageFixture {
        metadata: Arc<MetadataFile>,
        point: Option<Arc<rtdb_format::run_index::PointDirectory>>,
        batches: Vec<Arc<IndexBatch>>,
    }

    struct CountingSource {
        files: BTreeMap<TrieKey, PageFixture>,
        decodes: Arc<AtomicUsize>,
    }

    struct CountingRangeFile {
        key: ObjectKey,
        batches: Vec<Arc<IndexBatch>>,
        decodes: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl ScanSource for CountingSource {
        async fn point_events(&self, _: PointRead<'_>, _: &mut PointVisitor<'_>) -> Result<Option<usize>> {
            unreachable!("range scan only")
        }
        async fn point_rows(&self, _: PointRowRead<'_>, _: &mut Vec<((TrieKey, u32), Arc<IndexBatch>)>) -> Result<()> {
            unreachable!("range scan only")
        }
        async fn open_range(
            &self, _: &TableSlug, trie: &CatalogTrie, _: crate::RangeDemand, memory: &Arc<MemoryBudget>,
            admit: &mut (dyn FnMut(usize) -> Result<()> + Send),
        ) -> Result<OpenedRange> {
            admit(size_of::<CountingRangeFile>())?;
            let fixture = &self.files[&trie.key];
            let point = fixture.point.as_ref().map(|dir| OpenedPointDirectory {
                directory: Arc::clone(dir),
                reservation: memory.reserve(256).unwrap(),
            });
            let metadata = RangeMetadata::new(Arc::clone(&fixture.metadata), point, memory.reserve(512)?);
            let file = CountingRangeFile {
                key: ObjectKey::new(format!("test/{}", trie.key)).unwrap(),
                batches: fixture.batches.clone(),
                decodes: Arc::clone(&self.decodes),
            };
            Ok(OpenedRange { metadata, file: Box::new(file) })
        }
    }

    #[async_trait]
    impl RangeFile for CountingRangeFile {
        fn damaged(&self, message: &str) -> rtdb_value::error::Anomaly {
            rtdb_fold_persisted::errors::CORRUPT_DATA_FILE.because(message).with_context("key", self.key.to_string().into())
        }
        /// The key of each page that is read in a group is lost.
        async fn read_grouped(&mut self, _: &[usize], _: &ScanProjection, _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> {
            let lost = Err(rtdb_unit_contract::error::Error::KeyPunctured { key: self.key.to_string() });
            Ok(Some(RangeReadBatch { remaining: 1, pages: futures::StreamExt::boxed(futures::stream::iter([lost])) }))
        }
        fn read_ahead(&self, _: &mut dyn Iterator<Item = usize>, _: usize, _: &ScanProjection, _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> { Ok(None) }
        async fn decode(&mut self, read: RangePageRead<'_>) -> Result<Arc<IndexBatch>> {
            self.decodes.fetch_add(1, Ordering::SeqCst);
            Ok(Arc::clone(&self.batches[read.page]))
        }
    }

    fn make_iid(bucket: u8, tag: u8) -> Iid {
        let mut bytes = [0u8; 16];
        bytes[0] = (bucket & 3) << 6;
        bytes[15] = tag;
        Iid(bytes)
    }

    fn put_event(iid: Iid, system_from: i64, valid: (i64, i64), place: &[u8], val: i64, units: &[&[u8]]) -> StoredEvent {
        let mut cells = StructFields::from([
            (TENANT.into(), Value::Binary(place.to_vec())),
            ("val".into(), Value::I64(val)),
        ]);
        if !units.is_empty() {
            cells.insert(
                COL_UNITS.into(),
                Value::list(units.iter().map(|u| Value::Binary(u.to_vec())).collect()),
            );
        }
        StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid, system_from: Timestamp(system_from),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(),
            operation: StoredOperation::Put(cells),
            recency: None,
        }
    }

    #[test]
    fn visibility_lattice_prunes_bloom_collisions_and_matches_place_lists() {
        use rtdb_format::zone_map::{IndexedZoneMaps, PageZoneMapBuilder, ZoneMapQuery};
        use rtdb_storage_encoding::zone_label::label_bit;
        let salt = [3; 32];
        let tags: Vec<_> = (0u16..260).map(|i| i.to_be_bytes().to_vec()).collect();
        for width in [128, 129] {
            let pages: Vec<_> = tags[..width].chunks(3).collect();
            let index = IndexedZoneMaps::from_indexed(salt, pages.iter().map(|page| {
                let mut builder = PageZoneMapBuilder::new(&salt);
                for place in *page {
                    builder.observe_event(&put_event(make_iid(0, 1), 1, (0, 10), place, 1, &[]), None);
                }
                builder.finish_indexed()
            }).collect()).unwrap();
            let mut collision = false;
            for allowed in tags.chunks(2) {
                let query = index.compile(&ZoneMapQuery::unrestricted().with_places(allowed.to_vec()));
                for (page, places) in pages.iter().enumerate() {
                    let expected = places.iter().any(|place| allowed.contains(place));
                    assert_eq!(index.evaluate(page, &query).may_match(), expected);
                    collision |= !expected && allowed.iter().any(|tag| {
                        index.maps().pages[page].label_bloom_or_bitset & label_bit(&salt, tag) != 0
                    });
                }
            }
            assert!(collision);
        }
    }

    fn delete_event(iid: Iid, system_from: i64, valid: (i64, i64)) -> StoredEvent {
        StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid, system_from: Timestamp(system_from),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(),
            operation: StoredOperation::DELETE,
            recency: None,
        }
    }

    fn redacted_event(iid: Iid, system_from: i64, valid: (i64, i64)) -> StoredEvent {
        StoredEvent {
            position: None,
            origin: Some(rtdb_storage_encoding::time::EventOrigin([1u8; 32])),
            commit_position: 0, entity_key: None,
            iid, system_from: Timestamp(system_from),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(),
            operation: StoredOperation::Redacted,
            recency: None,
        }
    }

    fn schema_fields(with_units: bool) -> StructFields<LogicalType> {
        let mut fields = StructFields::from([
            (TENANT.into(), LogicalType::Scalar(ScalarType::Binary)),
            ("val".into(), LogicalType::Scalar(ScalarType::I64)),
        ]);
        if with_units {
            fields.insert(
                COL_UNITS.into(),
                LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) },
            );
        }
        fields
    }

    #[test]
    fn intersecting_put_intervals_require_one_common_point_and_retain_the_winners_own_dates() {
        use rtdb_fold_persisted::live::TableWrite;
        use rtdb_format::trie::TrieConfig;

        let memory = MemoryBudget::new(1 << 22);
        let mut scan = scan_with_groups(&memory, &[]);
        let page = |end| {
            let mut table = LiveTable::new(TableRef::new("public", "groups"), TrieConfig::default());
            for (time, events) in [
                (1, vec![
                    put_event(make_iid(0, 1), 1, (0, 11), b"a", 2, &[]),
                    put_event(make_iid(0, 3), 1, (2, 15), b"a", 4, &[]),
                ]),
                (2, vec![put_event(make_iid(0, 2), 2, (1, end), b"a", 3, &[])]),
                (3, vec![put_event(make_iid(0, 1), 3, (4, 12), b"a", 1, &[])]),
            ] {
                let batch = IndexBatch::copy_events_with_put_schema(&events, &schema_fields(false), &memory).unwrap();
                table = table.append(&TableWrite::new(schema_fields(false), Some(batch)), Timestamp(time)).unwrap();
            }
            let rows = table.located_rows(table.trie().leaves()[0]).unwrap();
            ActiveRows::Live { table: Arc::new(table), rows }
        };
        let interval = |a, b| Interval::from_micros(a, b).unwrap();
        assert!(page(4).puts().is_none());
        let rows = page(8);
        assert_eq!(rows.puts().unwrap().overlap, Some(interval(4, 8)));
        let cap = [PageHide::default()];
        let head = standing(rows.header(0).unwrap(), (0, 0, 0));
        let active = [&rows];
        let upper = make_iid(0, 2);
        let open = |scan: &PartitionScan<TestEval>| scan.put_run(&active, &cap, &head, upper).unwrap();
        let held = memory.used_bytes();
        for clamp in [false, true] {
            let read = Arc::get_mut(&mut scan.read).unwrap();
            read.bounds = TemporalBounds { valid_time: interval(4, 5), system_time: interval(3, 4) };
            read.scan.clamp_valid_time = clamp;
            let ResolvedScanTask::Groups(task) = scan.resolve_put_run(open(&scan).unwrap(), 1, memory.reserve(1024).unwrap()).unwrap()
                else { panic!("a partial page retains its winning rows") };
            let winners = task.groups[0].iter().map(|row| (row.system_time.lower().0, row.valid_time)).collect::<Vec<_>>();
            assert_eq!(winners, if clamp {
                vec![(3, interval(4, 5)), (2, interval(4, 5))]
            } else {
                vec![(3, interval(4, 12)), (2, interval(1, 8))]
            });
        }
        // A point outside the intersection, a history window and an earlier system cut use ordinary resolution.
        for (valid, system) in [(interval(3, 4), 3), (interval(8, 9), 3), (interval(5, 7), 3), (interval(5, 6), 2)] {
            Arc::get_mut(&mut scan.read).unwrap().bounds = TemporalBounds { valid_time: valid, system_time: interval(system, system + 1) };
            assert!(open(&scan).is_none());
        }
        assert_eq!(memory.used_bytes(), held);
    }

    #[tokio::test]
    async fn overlapping_put_pages_resolve_one_visible_winner_in_source_order() {
        use rtdb_fold_persisted::live::TableWrite;
        use rtdb_format::trie::TrieConfig;

        let memory = MemoryBudget::new(1 << 22);
        let mut scan = scan_with_groups(&memory, &[]);
        let bounds = |system| TemporalBounds {
            valid_time: Interval::from_micros(5, 6).unwrap(),
            system_time: Interval::from_micros(system, system + 1).unwrap(),
        };
        let page = |time, keys: &[u8]| {
            let events = keys.iter().map(|&id| put_event(make_iid(0, id), time, (0, 10), b"a", i64::from(id), &[]))
                .collect::<Vec<_>>();
            let batch = IndexBatch::copy_events_with_put_schema(&events, &schema_fields(false), &memory).unwrap();
            let table = LiveTable::new(TableRef::new("public", "groups"), TrieConfig::default())
                .append(&TableWrite::new(schema_fields(false), Some(batch)), Timestamp(time)).unwrap();
            let rows = table.located_rows(table.trie().leaves()[0]).unwrap();
            ActiveRows::Live { table: Arc::new(table), rows }
        };
        let pages = [page(1, &[0, 1, 2, 4]), page(2, &[1, 3, 5]), page(3, &[2, 3, 6]), page(3, &[1, 2, 5])];
        let active = pages.iter().collect::<Vec<_>>();
        let (lo, hi) = (make_iid(0, 1), make_iid(0, 5));
        let original = active.iter().enumerate().map(|(index, rows)| {
            PartitionScan::<TestEval>::initial_head(rows, lo, hi, index, index).unwrap().unwrap()
        }).collect::<Vec<_>>();
        let mut caps = [PageHide::default(); 4];
        let resolve = |scan: &PartitionScan<TestEval>, caps: &[PageHide]| {
            scan.resolve_heads_loop(&active, caps, lo, hi, Cow::Borrowed(&original), memory.reserve(4096).unwrap()).unwrap()
        };
        let winners = |result| {
            let ResolvedScanTask::Groups(task) = result else { panic!("expected rows") };
            task.groups.iter().map(|group| group.iter().map(|row| {
                let (batch, at) = row.source;
                let header = task.batches[batch as usize].header(at as usize).unwrap();
                (header.iid.0[15], header.system_from.0)
            }).collect::<Vec<_>>()).collect::<Vec<_>>()
        };
        let pair = |scan: &PartitionScan<TestEval>, caps: &[PageHide]| {
            scan.resolve_heads_loop(&active[..2], &caps[..2], lo, hi, Cow::Borrowed(&original[..2]), memory.reserve(4096).unwrap()).unwrap()
        };
        Arc::get_mut(&mut scan.read).unwrap().bounds = bounds(1);
        assert!(scan.future_puts(&active, &caps, &original[1]));
        let ResolvedScanTask::Projected(batch) = pair(&scan, &caps) else { panic!("expected projected rows") };
        assert_eq!(batch.len, 3);
        for (at, id) in [1, 2, 4].into_iter().enumerate() {
            assert_eq!(batch.columns[0].value(at).unwrap(), Value::I64(id));
        }
        caps[1].cap = Some(ForkCap { at: 4, position: 4, system_time: Timestamp(4), valid_time: None });
        assert!(!scan.future_puts(&active, &caps, &original[1]));
        caps[1].cap = None;
        Arc::get_mut(&mut scan.read).unwrap().bounds = TemporalBounds { valid_time: Interval::ALL, ..bounds(2) };
        assert!(scan.shared_valid_span(&active, &original[0], &original[1]));
        assert!(!scan.shared_valid_span(&active, &original[2], &original[3]));
        let overlapping = pair(&scan, &caps);
        assert!(matches!(overlapping, ResolvedScanTask::Stored { .. }));
        scan.prefetched.clear();
        scan.prefetched.push_back(Ok(overlapping));
        for expected in [vec![2, 4], vec![1, 3, 5]] {
            let batch = scan.next_batch().await.unwrap().unwrap();
            assert_eq!(batch.len, expected.len());
            for (at, id) in expected.into_iter().enumerate() {
                assert_eq!(batch.columns[0].value(at).unwrap(), Value::I64(id));
            }
        }
        assert!(scan.prefetched.is_empty());
        Arc::get_mut(&mut scan.read).unwrap().bounds = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL };
        let history = pair(&scan, &caps);
        assert!(matches!(history, ResolvedScanTask::Stored { .. }));
        scan.prefetched.clear();
        scan.prefetched.push_back(Ok(history));
        for expected in [[1, 2, 4], [1, 3, 5]] {
            let batch = scan.next_batch().await.unwrap().unwrap();
            assert_eq!(batch.len, expected.len());
            for (at, id) in expected.into_iter().enumerate() {
                assert_eq!(batch.columns[0].value(at).unwrap(), Value::I64(id));
            }
        }
        assert!(scan.prefetched.is_empty());
        Arc::get_mut(&mut scan.read).unwrap().scan.columns[0].name = "_system_to".into();
        assert!(!scan.shared_valid_span(&active, &original[0], &original[1]));
        Arc::get_mut(&mut scan.read).unwrap().scan.columns[0].name = "val".into();
        Arc::get_mut(&mut scan.read).unwrap().bounds.system_time = Interval::from_micros(2, 4).unwrap();
        assert!(!scan.shared_valid_span(&active, &original[0], &original[1]));
        Arc::get_mut(&mut scan.read).unwrap().bounds = bounds(3);
        let baseline = memory.used_bytes();
        assert!(scan.put_merge(&active, &caps, &original, hi).unwrap().is_some());
        // IID 2 has two equally recent puts. The earlier page wins.
        assert_eq!(winners(resolve(&scan, &caps)), [vec![(4, 1)], vec![], vec![(2, 3), (3, 3)], vec![(1, 3), (5, 3)]]);
        caps[3].cap = Some(ForkCap { at: 4, position: 4, system_time: Timestamp(4), valid_time: Some(Timestamp(2)) });
        assert!(scan.put_merge(&active, &caps, &original, hi).unwrap().is_none());
        assert_eq!(winners(resolve(&scan, &caps)), [vec![(4, 1)], vec![(1, 2), (5, 2)], vec![(2, 3), (3, 3)], vec![]]);
        caps[3] = PageHide::default();
        Arc::get_mut(&mut scan.read).unwrap().bounds = bounds(2);
        assert!(scan.put_merge(&active, &caps, &original, hi).unwrap().is_none());
        assert_eq!(winners(resolve(&scan, &caps)), [vec![(2, 1), (4, 1)], vec![(1, 2), (3, 2), (5, 2)], vec![], vec![]]);
        Arc::get_mut(&mut scan.read).unwrap().bounds = bounds(3);
        Arc::get_mut(&mut scan.read).unwrap().scan.columns.clear();
        let ResolvedScanTask::Projected(block) = resolve(&scan, &caps) else { panic!("expected a count") };
        assert_eq!(block.len, 5);
        drop(block);
        let single = scan.resolve_heads_loop(
            &active[..1], &caps[..1], lo, hi, Cow::Borrowed(&original[..1]), memory.reserve(4096).unwrap(),
        ).unwrap();
        let ResolvedScanTask::Projected(block) = single else { panic!("expected a clipped count") };
        assert_eq!(block.len, 3);
        drop(block);
        assert_eq!(memory.used_bytes(), baseline);
        let _full = memory.reserve((1 << 22) - baseline).unwrap();
        assert!(scan.put_merge(&active, &caps, &original, hi).unwrap().is_none());
    }

    fn scan_with_groups(memory: &Arc<MemoryBudget>, groups: &[&[u32]]) -> PartitionScan<TestEval> {
        let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(LiveIndex::new(None, Default::default())),
            rtdb_keys::memory::lineage_keys());
        let field = Field { id: ColumnId(0), name: "val".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        let table = QualifiedTable { database: "db".into(), table: TableRef::new("public", "groups") };
        let read = PartitionRead {
            snapshot,
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            scan: Scan {
                table: TableBinding::new(table, None, StructFields::new()), columns: vec![field], nullness: BTreeSet::new(),
                includes_expired: false, access: ScanAccess::Full { claim: None }, valid_time: TemporalFilter::Default,
                system_time: TemporalFilter::Default, clamp_valid_time: false, predicates: Vec::new(),
            },
            evaluator: TestEval(Arc::clone(memory)),
            source: Arc::new(CountingSource { files: BTreeMap::new(), decodes: Arc::default() }),
            policy: ScanPolicy { basis: None, range_event_positions: false, bypass_temporal_pruning: false },
            bounds: TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL },
            pushdowns: None, canonical_entity_iids: false, visibility: StatementScope::Query(ScopeFilter::Database),
            confined: None, asked: Arc::default(),
        };
        let mut scan = PartitionScan::new(read, crate::discarding_scan_observation());
        scan.initialized = true;
        let events = [1, 2, 3].map(|i| put_event(make_iid(0, i), 1, (0, 10), b"a", i64::from(i), &[]));
        let batch = IndexBatch::copy_events_with_put_schema(&events, &schema_fields(false), memory).unwrap();
        scan.prefetched.push_back(Ok(ResolvedScanTask::Groups(ResolvedGroups {
            groups: groups.iter().map(|rows| rows.iter().map(|&row| ResolvedRow {
                source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL,
            }).collect()).collect(),
            batches: vec![batch], _reservation: memory.reserve(4096).unwrap(),
            group_reservations: vec![memory.reserve(256).unwrap()],
        })));
        scan
    }

    #[test]
    fn masks_follow_physical_rows_and_preserve_attachment_validation() {
        use rtdb_fold_core::erasure::EraseMark;
        use rtdb_fold_persisted::live::TableWrite;
        use rtdb_storage_encoding::{position::TxId, time::EventPosition};

        let memory = MemoryBudget::new(1 << 22);
        let mut scan = scan_with_groups(&memory, &[]);
        let read = Arc::get_mut(&mut scan.read).unwrap();
        let name = read.scan.table.name.table.clone();
        let mut erasures = LineageErasures::default();
        erasures.close_units([KeyId::of(b"closed").0], Timestamp(20));
        erasures.erase_through(&name, make_iid(0, 3), EraseMark { time: Timestamp(2), version: 2, ordinal: 0 });
        read.snapshot = read.snapshot.clone().with_lineage_erasures(Arc::new(erasures));
        let put = |id: u8, units: &[&[u8]]| {
            let mut event = put_event(make_iid(0, id), 1, (0, 10), b"a", i64::from(id), units);
            event.position = Some(EventPosition { transaction: TxId(1), ordinal: u64::from(id) });
            event
        };
        let page = |events: &[StoredEvent], fields| {
            let batch = IndexBatch::copy_events(events, &fields, &memory).unwrap();
            let table = LiveTable::new(name.clone(), Default::default())
                .append(&TableWrite::new(fields, Some(Arc::clone(&batch))), Timestamp(1)).unwrap();
            let rows = table.located_rows(table.trie().leaves()[0]).unwrap();
            assert!(batch.is_compact() && batch.resident_view().is_none());
            (ActiveRows::Live { table: Arc::new(table), rows }, batch)
        };
        let mut events = [put(2, &[b"open", b"closed"]), put(1, &[b"open"]), put(3, &[b"closed"])];
        let (rows, batch) = page(&events, schema_fields(true));
        events.sort_by_key(|event| event.iid);
        let file = ActiveRows::File(IndexBatch::copy_events_with_put_schema(&events, &schema_fields(true), &memory).unwrap());
        let cap = PageHide::default();
        let pressure = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();
        for active in [&rows, &file] {
            for (i, expected) in [Some(EventOp::Put), Some(EventOp::Redacted), None].into_iter().enumerate() {
                let raw = active.header(i).unwrap();
                let visible = scan.visible_head(active, i, raw, &cap, true).unwrap();
                assert_eq!(visible, expected.map(|op| EventHeader { op, ..raw }));
            }
        }
        assert!(batch.resident_view().is_none());
        drop(pressure);
        let (rows, batch) = page(&[put(1, &[])], schema_fields(false));
        let raw = rows.header(0).unwrap();
        assert_eq!(scan.visible_head(&rows, 0, raw, &cap, true).unwrap(), Some(raw));
        assert!(batch.resident_view().is_none());

        let malformed = [1, 3].map(|id| {
            let mut event = put(id, &[]);
            let StoredOperation::Put(cells) = &mut event.operation else { unreachable!() };
            cells.insert(COL_UNITS.into(), Value::Binary(b"closed".to_vec()));
            event
        });
        let mut fields = schema_fields(false);
        fields.insert(COL_UNITS.into(), LogicalType::Scalar(ScalarType::Binary));
        let (rows, batch) = page(&malformed, fields);
        let raw = rows.header(0).unwrap();
        assert_eq!(scan.visible_head(&rows, 0, raw, &cap, false).unwrap(), None);
        assert_eq!(scan.visible_head(&rows, 1, rows.header(1).unwrap(), &cap, true).unwrap(), None);
        assert!(batch.resident_view().is_none());
        assert_eq!(scan.visible_head(&rows, 0, raw, &cap, true).unwrap_err().code, rtdb_catalog::errors::INVALID_ROW);
    }

    #[test]
    fn prefetch_counts_known_page_rows_and_leaves_an_unbounded_scan_unrestricted() {
        assert_eq!(prefetch_remaining(None, None), None);
        assert_eq!(prefetch_remaining(None, Some(99)), None);
        assert_eq!(prefetch_remaining(Some(2), None), Some(0));
        assert_eq!(prefetch_remaining(Some(2), Some(-1)), Some(0));
        let rest = prefetch_remaining(Some(9), Some(6));
        assert_eq!(rest, Some(3));
        assert_eq!(prefetch_remaining(rest, Some(0)), rest);
        assert_eq!(prefetch_remaining(rest, Some(3)), Some(0));
        assert_eq!(prefetch_remaining(rest, Some(4)), Some(0));
    }

    #[test]
    fn workers_defer_filtered_pages_to_the_parent() {
        let memory = MemoryBudget::new(1 << 22);
        let mut scan = scan_with_groups(&memory, &[&[0]]);
        let filter = Arc::new(TestFilter::All(Schema::new(scan.read.scan.columns.clone()).unwrap()));
        scan.set_filter(Arc::clone(&filter));
        let worker = scan.task_worker();
        assert!(Arc::ptr_eq(worker.filter.as_ref().unwrap(), &filter));
    }

    #[tokio::test]
    async fn clipped_live_and_persisted_puts_apply_masks_relative_to_the_first_admitted_row() {
        use rtdb_fold_persisted::{live::TableWrite, persisted::PageReader};
        use rtdb_format::ipc::pages::ARROW_FILE;
        use rtdb_unit_contract::unit_name::UnitName;

        let storage = MemoryBudget::new(32 << 20);
        let events = (0..7).map(|id| put_event(make_iid(0, id), 1, (0, 10), b"a", i64::from(id), &[])).collect::<Vec<_>>();
        let source = IndexBatch::copy_events_with_put_schema(&events, &schema_fields(false), &storage).unwrap();
        let table = LiveTable::new(TableRef::new("public", "groups"), Default::default())
            .append(&TableWrite::new(schema_fields(false), Some(source)), Timestamp(1)).unwrap();
        let rows = table.located_rows(table.trie().leaves()[0]).unwrap();
        let live = ActiveRows::Live { table: Arc::new(table), rows };

        let pool = Arc::new(BufferPool::new(rtdb_unit_store::memory::writer(), 8 << 20, rtdb_effects::system::monotonic()));
        let arrow = build_event_batch(&events, Some(schema_fields(false)), None).unwrap();
        let bytes = write_file(arrow.schema_ref(), std::slice::from_ref(&arrow), &storage).unwrap();
        let key = ObjectKey::new("~objects/00000000000040008000000000000031/01").unwrap();
        pool.object_store().put_unit(&UnitName::new(key.clone()).unwrap(), &ARROW_FILE, bytes.into()).await.unwrap();
        let projection = ScanProjection::new(vec![TENANT.into(), "val".into()]);
        let batch = PageReader::new(&pool, key).decode_scan_page(0, &storage, None, &projection).await.unwrap();
        assert!(batch.consecutive_operations());
        let file = ActiveRows::File(batch);
        let memory = MemoryBudget::new(1 << 20);
        for active in [&live, &file] {
            let (lo, hi) = (make_iid(0, 1), make_iid(0, 5));
            let head = PartitionScan::<TestEval>::initial_head(active, lo, hi, 0, 0).unwrap().unwrap();
            for (mask, expected) in [
                (None, [1, 2]),
                (Some([false, true, true, false, true]), [2, 3]),
                (Some([true, false, false, true, true]), [1, 4]),
            ] {
                let mut scan = scan_with_groups(&memory, &[]);
                scan.prefetched.clear();
                if let Some(bits) = mask {
                    let mut field = scan.read.scan.columns[0].clone();
                    field.name = TENANT.into();
                    field.data_type = LogicalType::Scalar(ScalarType::Binary);
                    scan.set_filter(Arc::new(TestFilter::Mask(Schema::new(vec![field]).unwrap(), bits)));
                }
                scan.set_prefix(NonZeroUsize::new(4).unwrap());
                let task = scan.resolve_heads_loop(
                    &[active], &[PageHide::default()], lo, hi, Cow::Borrowed(&[head]), memory.reserve(4096).unwrap(),
                ).unwrap();
                if mask.is_some() {
                    assert!(matches!(&task, ResolvedScanTask::Predicate { window: partition_step::PutWindow::Rows(1), input, .. }
                        if input.len == 5));
                } else {
                    assert!(matches!(&task, ResolvedScanTask::Projected(output) if output.len == 4));
                }
                scan.set_prefix(NonZeroUsize::new(2).unwrap());
                scan.prefetched.push_back(Ok(task));
                let output = scan.next_batch().await.unwrap().unwrap();
                assert_eq!(output.len, 2);
                for (i, id) in expected.into_iter().enumerate() {
                    assert_eq!(output.columns[0].value(i).unwrap(), Value::I64(id));
                }
                if let ActiveRows::File(batch) = active && expected[1] == expected[0] + 1 {
                    let document = batch.view().put_document().unwrap().unwrap();
                    let source = document.column_by_name("val").unwrap().as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
                    let Column::Arrow { array, .. } = &output.columns[0] else { panic!("expected an Arrow slice") };
                    let values = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values();
                    assert_eq!(values.as_ptr(), source.values()[expected[0] as usize..].as_ptr());
                }
            }
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn a_past_cut_and_a_prefetched_predicate_take_different_versions_of_the_same_page() {
        use rtdb_fold_persisted::live::TableWrite;
        let memory = MemoryBudget::new(1 << 22);
        let mut scan = scan_with_groups(&memory, &[]);
        scan.prefetched.clear();
        Arc::get_mut(&mut scan.read).unwrap().bounds = TemporalBounds {
            valid_time: Interval::from_micros(5, 6).unwrap(),
            system_time: Interval::from_micros(2, 3).unwrap(),
        };
        scan.set_filter(Arc::new(TestFilter::All(Schema::new(scan.read.scan.columns.clone()).unwrap())));
        let old = [put_event(make_iid(0, 1), 1, (0, 10), b"a", -1, &[])];
        let old = IndexBatch::copy_events_with_put_schema(&old, &schema_fields(false), &memory).unwrap();
        let events = [3, 1, 2].map(|id| put_event(make_iid(0, id), 2, (0, 10), b"a", i64::from(id), &[]));
        let batch = IndexBatch::copy_events_with_put_schema(&events, &schema_fields(false), &memory).unwrap();
        let table = LiveTable::new(TableRef::new("public", "groups"), Default::default())
            .append(&TableWrite::new(schema_fields(false), Some(old)), Timestamp(1)).unwrap()
            .append(&TableWrite::new(schema_fields(false), Some(batch)), Timestamp(2)).unwrap();
        let rows = table.located_rows(table.trie().leaves()[0]).unwrap();
        let rows = ActiveRows::Live { table: Arc::new(table), rows };
        let head = PartitionScan::<TestEval>::initial_head(&rows, Iid::MIN, Iid::MAX, 0, 0).unwrap().unwrap();
        let mut past = scan_with_groups(&memory, &[]);
        Arc::get_mut(&mut past.read).unwrap().bounds = TemporalBounds {
            valid_time: Interval::from_micros(5, 6).unwrap(),
            system_time: Interval::from_micros(1, 2).unwrap(),
        };
        let old = past.past_puts(&[&rows], &[PageHide::default()], &head, Iid::MAX).unwrap().unwrap();
        assert_eq!(old.len, 1);
        assert_eq!(old.columns[0].value(0).unwrap(), Value::I64(-1));
        Arc::get_mut(&mut past.read).unwrap().scan.columns.clear();
        let count = past.past_puts(&[&rows], &[PageHide::default()], &head, Iid::MAX).unwrap().unwrap();
        assert_eq!(count.len, 1);
        assert!(count.columns.is_empty());
        assert!(past.past_puts(&[&rows], &[PageHide::default()], &head, make_iid(0, 2)).unwrap().is_none());
        let ready = scan.task_worker().resolve_heads_loop(
            &[&rows], &[PageHide::default()], Iid::MIN, Iid::MAX, Cow::Borrowed(&[head]), memory.reserve(4096).unwrap(),
        ).unwrap();
        assert!(matches!(ready, ResolvedScanTask::Predicate { .. }));
        scan.prefetched.push_back(Ok(ready));
        scan.set_prefix(NonZeroUsize::new(2).unwrap());
        let output = scan.next_batch().await.unwrap().unwrap();
        assert_eq!(output.len, 2);
        assert_eq!(output.columns[0].value(0).unwrap(), Value::I64(1));
        assert_eq!(output.columns[0].value(1).unwrap(), Value::I64(2));
    }

    #[test]
    fn read_ahead_obeys_single_page_pruning_and_keeps_the_published_prefix_bound() {
        let trie = Arc::new(TrieKey::l0(Version(1)).unwrap());
        let temporal = TemporalSummary {
            min_valid_from: Timestamp(1), max_valid_to: Timestamp(5),
            min_system_from: Timestamp(1), max_system_from: Timestamp(1),
        };
        let mut page = Page {
            lower: Iid::MIN, upper: Iid::MAX, priority: 0, content_matches: false,
            source: PageSource::File { file: 4, page: 7, rows: Some(23), trie, cap: None },
            summary: PageSummary {
                page_index: 0, temporal: Some(temporal), recency: Some(Timestamp::MAX),
                iid_range: Some((Iid::MIN, Iid::MIN)), iid_filter: None,
            },
        };
        let mut pruning = PruningOptions {
            bounds: TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL },
            projects_temporal_columns: true, clamp_valid_time: false, bypass_temporal_pruning: false, iid: None,
        };
        let ahead = |page: &Page, options| {
            PartitionScan::<TestEval>::lookahead_entry_page(page, &BTreeMap::new(), 0, 4, options)
        };
        assert_eq!(ahead(&page, pruning), None);
        page.content_matches = true;
        assert_eq!(ahead(&page, pruning), Some((7, Some(23))));
        page.content_matches = false;
        page.summary.recency = None;
        assert_eq!(ahead(&page, pruning), Some((7, Some(23))));
        pruning.iid = Some(Iid::MAX);
        assert_eq!(ahead(&page, pruning), None);
    }

    #[test]
    fn workers_share_one_funded_projection_after_a_retry() {
        let memory = MemoryBudget::new(1 << 22);
        let mut scan = scan_with_groups(&memory, &[]);
        let fields = &mut Arc::get_mut(&mut scan.read).unwrap().scan.columns;
        for (index, name) in ["_iid", "_valid_to", "_system_from", "_id"].into_iter().enumerate() {
            fields.push(Field { id: ColumnId(index as u32 + 1), name: name.into(), ..fields[0].clone() });
        }
        let worker = scan.task_worker();
        let before = memory.used_bytes();
        let pressure = memory.reserve(memory.limit_bytes() - before).unwrap();
        assert!(worker.decode_columns().unwrap_err().is_memory_exhausted());
        drop(pressure);
        let projection = scan.decode_columns().unwrap();
        let columns = projection.columns();
        assert_eq!(columns, ["val", "_id"]);
        assert_eq!(scan.visibility.put_columns(&scan.read.scan), columns);
        assert_eq!(scan.visibility.put_column_names(&scan.read.scan, &["val", COL_UNITS]).collect::<Vec<_>>(), ["val", "_id", COL_UNITS]);
        let held = memory.used_bytes();
        assert!(held > before);
        assert!(std::ptr::eq(projection, worker.decode_columns().unwrap()));
        assert_eq!(memory.used_bytes(), held);
        drop(scan);
        assert_eq!(worker.decode_columns().unwrap().columns(), ["val", "_id"]);
        drop(worker);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn a_prefix_spans_local_partitions_and_releases_unread_groups() {
        use crate::{ScanPart, ScanParts};
        let memory = MemoryBudget::new(1 << 22);
        for filtered in [false, true] {
            let parts = VecDeque::from([
                ScanPart::Local(scan_with_groups(&memory, &[&[], &[1]])),
                ScanPart::Local(scan_with_groups(&memory, &[&[2, 0, 1], &[3]])),
            ]);
            let mut scan = ScanParts::new(parts, None, crate::discarding_scan_observation(), Arc::clone(&memory));
            if filtered {
                let columns = scan.front().unwrap().partition().unwrap().read.scan.columns.clone();
                assert!(scan.try_filter(|_| Ok(Some(TestFilter::All(Schema::new(columns)?)))).unwrap());
            }
            scan.request_prefix(NonZeroUsize::new(3).unwrap());
            let first = scan.next_batch().await.unwrap().unwrap();
            assert_eq!(first.len, 1);
            assert_eq!(first.columns[0].value(0).unwrap(), Value::I64(2));
            let last = scan.next_batch().await.unwrap().unwrap();
            assert_eq!(last.len, 2);
            match &last.columns[0] {
                Column::Arrow { array, .. } => assert_eq!(array.len(), last.len),
                Column::Selected(column) => assert_eq!(column.cells.len(), last.len),
            }
            assert_eq!(last.columns[0].value(0).unwrap(), Value::I64(3));
            assert_eq!(last.columns[0].value(1).unwrap(), Value::I64(1));
            assert!(scan.is_empty());
            assert!(scan.next_batch().await.unwrap().is_none());
            drop((first, last));
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn a_prefix_counts_survivors_in_mask_order() {
        let memory = MemoryBudget::new(1 << 20);
        for mask in [[false, true, true, true, false], [false, true, true, false, true], [false, true, false, true, true]] {
            let mut rows = [0, 1, 2, 3, 4].map(|row| ResolvedRow {
                source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL,
            });
            let expected = if mask[2] { [1, 2] } else { [1, 3] };
            let first_run = rows[1..].as_ptr();
            let selection = PredicateSelection::from_bits(mask.into_iter(), &memory).unwrap();
            let (kept, _) = FilteredScan::<TestEval>::apply_selection(selection, None, &mut rows, 2, &memory).unwrap();
            assert_eq!(kept.iter().map(|row| row.source.1).collect::<Vec<_>>(), expected);
            assert_eq!(kept.as_ptr() == first_run, mask[2]);
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn a_pull_gathers_only_its_group_and_keeps_unread_handles_funded() {
        let memory = MemoryBudget::new(1 << 22);
        for filtered in [false, true] {
            let mut scan = scan_with_groups(&memory, &[&[], &[1, 1], &[], &[2, 0]]);
            if filtered {
                let schema = Schema::new(scan.read.scan.columns.clone()).unwrap();
                scan.set_filter(Arc::new(TestFilter::All(schema)));
            }
            let first = scan.next_batch().await.unwrap().unwrap();
            assert_eq!(scan.buffered_pages(), 1);
            assert_eq!(first.len, 2);
            assert_eq!(first.columns[0].value(1).unwrap(), Value::I64(2));
            let (task, _) = scan.pending.as_ref().unwrap();
            let charge = Arc::downgrade(&task.group_reservations[0]);
            let second = scan.next_batch().await.unwrap().unwrap();
            assert!(charge.upgrade().is_none());
            assert_eq!(second.columns[0].value(0).unwrap(), Value::I64(3));
            assert_eq!(second.columns[0].value(1).unwrap(), Value::I64(1));
            assert!(scan.next_batch().await.unwrap().is_none());
            drop((first, second, scan));
            assert_eq!(memory.used_bytes(), 0);
        }
        let mut scan = scan_with_groups(&memory, &[&[0], &[3]]);
        assert_eq!(scan.next_batch().await.unwrap().unwrap().len, 1);
        assert!(scan.next_batch().await.is_err());
        drop(scan);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_filter_lends_dense_handles_and_predicate_buffers_and_compacts_sparse_occurrences_in_order() {
        use arrow_array::Int64Array;
        let memory = MemoryBudget::new(1 << 20);
        let mut rows = [4, 1, 1, 3, 0].map(|row| ResolvedRow {
            source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL,
        });
        let original = rows.clone();
        let first = std::ptr::from_ref(&rows[1]);
        let values = Arc::new(Int64Array::from(vec![4, 1, 1, 3, 0]));
        let column = Column::Arrow { array: values.clone(), field: Arc::new(ArrowField::new("v", DataType::Int64, false)),
            logical: Some(LogicalType::Scalar(ScalarType::I64)) };
        let input = ColumnBatch::settled(vec![column], rows.len(), memory.reserve(4096).unwrap()).unwrap();
        let mask = PredicateSelection::from_bits([false, true, true, true, false].into_iter(), &memory).unwrap();
        let (kept, page) = FilteredScan::<TestEval>::apply_selection(mask, Some(input), &mut rows, usize::MAX, &memory).unwrap();
        assert_eq!(kept.as_ptr(), first);
        assert_eq!(kept, &original[1..4]);
        let page = page.unwrap();
        let Column::Arrow { array, .. } = &page.columns[0] else { panic!("Expected a predicate slice") };
        let output = array.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(output.values().as_ptr(), values.values()[1..].as_ptr());
        assert_eq!(rows, original);
        drop(page);
        let mask = PredicateSelection::from_bits([false, true, true, false, true].into_iter(), &memory).unwrap();
        let (kept, page) = FilteredScan::<TestEval>::apply_selection(mask, None, &mut rows, usize::MAX, &memory).unwrap();
        assert!(page.is_none());
        assert_eq!(kept.iter().map(|row| row.source.1).collect::<Vec<_>>(), [1, 1, 0]);
        let malformed = PredicateSelection::from_bits([true].into_iter(), &memory).unwrap();
        assert!(FilteredScan::<TestEval>::apply_selection(malformed, None, &mut rows, 1, &memory).is_err());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn only_literal_text_prefixes_bind_for_like() {
        let like = |pattern: &str, escape, case_insensitive, negated| Expr::Like {
            expr: Box::new(Expr::Column { id: ColumnId(1), data_type: LogicalType::Scalar(ScalarType::Utf8) }),
            pattern: Box::new(Expr::Literal(Value::Utf8(pattern.into()))),
            escape, case_insensitive, negated,
        };
        assert!(matches!(TextPredicate::bind(&like("café%", None, false, false)),
            Some(TextPredicate::Prefix(prefix)) if prefix == "café"));
        for expr in [
            like("a_b%", None, false, false), like("a%b%", None, false, false),
            like("abc", None, false, false), like("abc%", Some('!'), false, false),
            like("abc%", None, true, false), like("abc%", None, false, true),
        ] {
            assert!(TextPredicate::bind(&expr).is_none());
        }
    }

    #[test]
    fn compact_text_and_presence_probes_do_not_expand_the_document() {
        let memory = MemoryBudget::new(1 << 22);
        let batches = [crate::compact::fixture(&memory)];
        let mut rows = [2, 0, 1, 0].map(|row| ResolvedRow { source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL });
        for (predicate, bits) in [
            (TextPredicate::Prefix("ca".into()), [true, true, false, true]),
            (TextPredicate::Equal("café".into()), [false, true, false, true]),
        ] {
            let selected = predicate.select("text", &rows, &batches, &memory).unwrap();
            for (at, bit) in bits.into_iter().enumerate() { assert_eq!(selected.contains(at), bit); }
            assert!(predicate.select("missing", &rows, &batches, &memory).unwrap().is_empty());
            assert!(predicate.select("amount", &rows, &batches, &memory).is_none());
        }
        for (name, bits) in [("items", [true, true, false, true]), ("absent", [false; 4])] {
            let field = Field { id: ColumnId(1), name: name.into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::Bool).maybe() };
            let (column, _charge) = PartitionScan::<TestEval>::gather_nullness_column(&field, &rows, &batches, &memory).unwrap();
            for (at, bit) in bits.into_iter().enumerate() {
                assert_eq!(column.value(at).unwrap(), if bit { Value::Bool(true) } else { Value::Null });
            }
        }
        let predicate = TextPredicate::Prefix("ca".into());
        rows[1].source = (1, 0);
        assert!(predicate.select("text", &rows, &batches, &memory).is_none());
        rows[1].source = (0, 3);
        assert!(predicate.select("text", &rows, &batches, &memory).is_none());
        let mut buffers = BTreeMap::from([((0, 0), 16)]);
        subtract_batch_buffers(&mut buffers, &batches);
        assert_eq!(buffers.len(), 1);
        assert!(batches[0].resident_view().is_none());
    }

    #[test]
    fn compressed_predicates_follow_resolved_offsets_and_reuse_the_batch() {
        let memory = MemoryBudget::new(8 << 20);
        let mut fields = schema_fields(false);
        fields.insert("text".into(), LogicalType::Scalar(ScalarType::Utf8));
        let events: Vec<_> = (0..128u8).map(|i| {
            let mut event = put_event(Iid([i; 16]), 1, (0, 10), b"a", 1, &[]);
            let StoredOperation::Put(cells) = &mut event.operation else { unreachable!() };
            let text = if i % 2 == 0 { "alphabet" } else { "beta" };
            cells.insert("text".into(), Value::Utf8(text.into()));
            event
        }).collect();
        let batch = IndexBatch::new(build_event_batch(&events, Some(fields), None).unwrap(), &memory).unwrap();
        let batches = [batch];
        let rows = [127, 2, 0, 127].map(|i| ResolvedRow {
            source: (0, i), valid_time: Interval::from_micros(0, 10).unwrap(),
            system_time: Interval::from_micros(1, 10).unwrap(),
        });
        for (predicate, bits) in [
            (TextPredicate::Prefix("alph".into()), [false, true, true, false]),
            (TextPredicate::Equal("beta".into()), [true, false, false, true]),
        ] {
            let selected = predicate.select("text", &rows, &batches, &memory).unwrap();
            for (i, keep) in bits.into_iter().enumerate() { assert_eq!(selected.contains(i), keep); }
        }
    }

    #[test]
    fn resolved_text_tail_skips_a_delete_and_discards_incomplete_masks() {
        let memory = MemoryBudget::new(8 << 20);
        let mut fields = schema_fields(false);
        fields.insert("text".into(), LogicalType::Scalar(ScalarType::Utf8));
        let mut events: Vec<_> = (0..128u8).map(|i| {
            let mut event = put_event(Iid([i; 16]), 1, (0, 10), b"a", 1, &[]);
            let StoredOperation::Put(cells) = &mut event.operation else { unreachable!() };
            cells.insert("text".into(), Value::Utf8(if i == 1 { "" } else { "café☀" }.into()));
            event
        }).collect();
        events.insert(0, delete_event(Iid([0; 16]), 2, (0, 10)));
        let batch = IndexBatch::new(build_event_batch(&events, Some(fields), None).unwrap(), &memory).unwrap();
        let batches = [batch];
        let resolve = |cut| {
            let bounds = TemporalBounds {
                valid_time: Interval::at(Timestamp(5)).unwrap(),
                system_time: Interval::at(Timestamp(cut)).unwrap(),
            };
            let mut resolver = HistoryResolver::new_in(bounds, false, Arc::clone(&memory));
            let mut visible = Vec::new();
            for (position, header) in batches[0].headers().iter().enumerate() {
                visible.extend(resolver.resolve(header, (0u32, position as u32)).unwrap());
            }
            visible
        };
        let before = resolve(1);
        let after = resolve(2);
        assert_eq!(before[0].source, (0, 1));
        assert_eq!(after[0].source, (0, 2));
        let mut rows: Vec<_> = (0..65).map(|i| after[if i % 2 == 0 { 126 } else { 0 }].clone()).collect();
        let prefix = TextPredicate::Prefix("café".into());
        assert_eq!(prefix.select("text", &before, &batches, &memory).unwrap().count(), 127);
        assert_eq!(prefix.select("text", &after, &batches, &memory).unwrap().count(), 126);
        for (predicate, even) in [(&prefix, true), (&TextPredicate::Equal(String::new()), false)] {
            let mask = predicate.select("text", &rows, &batches, &memory).unwrap();
            mask.validate_len(65).unwrap();
            assert_eq!(mask.count(), if even { 33 } else { 32 });
            for i in 0..65 { assert_eq!(mask.contains(i), (i % 2 == 0) == even); }
        }
        rows.push(after[0].clone());
        rows.last_mut().unwrap().source = (0, 0);
        assert!(prefix.select("text", &rows, &batches, &memory).is_none());
        rows.last_mut().unwrap().source = (0, 129);
        assert!(prefix.select("text", &rows, &batches, &memory).is_none());
        assert!(gather(&rows, &batches, &[], &memory, |_| Ok(None)).is_err());
        rows.last_mut().unwrap().source = (1, 2);
        assert!(prefix.select("text", &rows, &batches, &memory).is_none());
    }

    fn published_trie(key: &TrieKey, seq: u64, stats: rtdb_format::trie::proto::TrieMetadata) -> CatalogTrie {
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let object = |sequence| Some(publication::PhysicalObject {
            name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
            length: Some(128),
            ..Default::default()
        });
        let descriptor = publication::File {
            data: object(seq),
            metadata: object(seq + 1),
            trie_key: Some(key.to_string()),
            ..Default::default()
        };
        let mut trie = CatalogTrie::published(&descriptor).unwrap();
        trie.metadata = Some(stats);
        trie
    }

    fn build_single_page_fixture(
        key: TrieKey,
        seq: u64,
        bucket: Option<u8>,
        events: &[StoredEvent],
        with_units: bool,
        calculate_blooms: bool,
        zone_map_label_col: Option<Option<&str>>,
        strip_place_summary: bool,
        seed: StatsSeed,
        memory: &Arc<MemoryBudget>,
    ) -> (CatalogTrie, PageFixture) {
        let mut sorted = events.to_vec();
        sorted.sort_by(|a, b| a.iid.cmp(&b.iid).then_with(|| b.system_from.cmp(&a.system_from)));
        let has_puts = sorted.iter().any(|e| matches!(e.operation, StoredOperation::Put(_)));
        let fields = has_puts.then(|| schema_fields(with_units));
        let batch = build_event_batch(&sorted, fields, None).unwrap();
        let mut builder = MetadataBuilder::new(false, calculate_blooms, seed);
        let leaf = builder.write_leaf(&batch).unwrap();
        if let Some(b) = bucket {
            let mut children = [None; 4];
            children[b as usize] = Some(leaf);
            builder.write_iid_branch(children).unwrap();
        }
        let (mut meta_file, stats) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();

        let point = if let Some(label_col) = zone_map_label_col {
            let data_bytes = write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let dir = PageDirectory::capture_bytes_with_zone_maps(&data_bytes, &[0x42; 32], label_col, memory).unwrap();
            let (run_bytes, _) = meta_file.write_run_index(&dir, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let opened = MetadataFile::read_reserved(std::io::Cursor::new(run_bytes), None, memory).unwrap();
            meta_file = opened.file;
            opened.point.map(|p| p.directory)
        } else {
            None
        };

        if strip_place_summary {
            let nodes: Vec<MetadataNode> = meta_file.nodes().iter().map(|node| match node {
                MetadataNode::Leaf { data_page_index, columns } => {
                    let stripped: Vec<Value> = columns.values().unwrap().iter().map(|col| {
                        if col.field("col-name") == Some(&Value::Utf8(TENANT.into())) {
                            Value::Struct(StructFields::from([
                                ("col-name".into(), Value::Utf8(TENANT.into())),
                                ("root-col?".into(), Value::Bool(true)),
                            ]))
                        } else {
                            col.clone()
                        }
                    }).collect();
                    MetadataNode::Leaf { data_page_index: *data_page_index, columns: LeafColumns::new(stripped) }
                }
                other => other.clone(),
            }).collect();
            meta_file = MetadataFile::from_nodes(nodes, false).unwrap();
        }

        let trie = published_trie(&key, seq, stats);
        let index_batch = IndexBatch::new(batch, memory).unwrap();
        (trie, PageFixture { metadata: Arc::new(meta_file), point, batches: vec![index_batch] })
    }

    async fn run_scan(
        table: &TableRef,
        tries: Vec<CatalogTrie>,
        fixtures: BTreeMap<TrieKey, PageFixture>,
        label_column: Option<&str>,
        erasures: LineageErasures,
        visibility: StatementScope,
        bounds: TemporalBounds,
        predicates: Vec<Expr>,
        project_valid_to: bool,
        bypass_pruning: bool,
    ) -> (Result<Vec<(i64, Option<i64>)>>, usize, ScanCounts) {
        let memory = MemoryBudget::new(8 << 20);
        let trie_catalog = TrieCatalog::default().with_live_tries(table.clone(), tries).unwrap();
        let table_catalog = TableCatalog::default().with_entries_for([table.clone()]).unwrap();
        let mut snapshot = Snapshot::new(
            Arc::new(trie_catalog),
            Arc::new(table_catalog),
            Arc::new(LiveIndex::new(None, Default::default())),
            rtdb_keys::memory::lineage_keys(),
        ).with_lineage_erasures(Arc::new(erasures));
        if let Some(col) = label_column {
            snapshot = snapshot.with_label_columns(Arc::new(BTreeMap::from([(table.clone(), col.to_owned())])));
        }

        let mut columns = vec![
            Field {
                id: ColumnId(0), name: "val".into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::I64),
            },
            Field {
                id: ColumnId(1), name: TENANT.into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::Binary),
            },
            Field {
                id: ColumnId(2), name: COL_UNITS.into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) },
            },
        ];
        if project_valid_to {
            columns.push(Field {
                id: ColumnId(3), name: "_valid_to".into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::Timestamp {
                    unit: rtdb_storage_encoding::logical::TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                }),
            });
        }
        let scan = Scan {
            table: TableBinding::new(
                QualifiedTable { database: "db".into(), table: table.clone() },
                None,
                StructFields::new(),
            ),
            columns,
            nullness: BTreeSet::new(),
            includes_expired: false,
            access: ScanAccess::Full { claim: None },
            valid_time: TemporalFilter::Default,
            system_time: TemporalFilter::Default,
            clamp_valid_time: false,
            predicates,
        };

        let decodes = Arc::new(AtomicUsize::new(0));
        let source = Arc::new(CountingSource { files: fixtures, decodes: Arc::clone(&decodes) });
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let read = PartitionRead {
            snapshot,
            storage,
            scan,
            evaluator: TestEval(Arc::clone(&memory)),
            source,
            policy: ScanPolicy {
                basis: None,
                range_event_positions: false,
                bypass_temporal_pruning: bypass_pruning,
            },
            bounds,
            pushdowns: None,
            canonical_entity_iids: false,
            visibility,
            confined: None,
            asked: Arc::default(),
        };
        let obs = RecordingObservation::new();
        let mut partition_scan = PartitionScan::new(read, obs.clone());
        let mut rows = Vec::new();
        let outcome = loop {
            match partition_scan.next_batch().await {
                Ok(Some(batch)) => {
                    for r in 0..batch.len {
                        let Value::I64(v) = batch.columns[0].value(r).unwrap() else { panic!("expected i64") };
                        let valid_to = if project_valid_to {
                            match batch.columns[3].value(r).unwrap() {
                                Value::Timestamp { value, .. } => Some(value),
                                Value::Null => None,
                                other => panic!("unexpected _valid_to: {other:?}"),
                            }
                        } else {
                            None
                        };
                        rows.push((v, valid_to));
                    }
                }
                Ok(None) => break Ok(rows),
                Err(err) => break Err(err),
            }
        };
        let outcome = outcome.map(|mut r| { r.sort(); r });
        (outcome, decodes.load(Ordering::SeqCst), obs.counts())
    }






}
