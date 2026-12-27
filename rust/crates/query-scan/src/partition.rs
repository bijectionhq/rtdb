use futures::{future::{Either, join_all, select}, lock::Mutex};
use tokio_util::sync::CancellationToken;
use std::{collections::{BTreeMap, BTreeSet, VecDeque}, ops::ControlFlow, sync::Arc};

use arrow_array::Array;
use arrow_schema::{DataType, Field as ArrowField};
use async_trait::async_trait;
use futures::StreamExt;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::{CatalogTrie, erasure_units_of};
use rtdb_fold_persisted::live::{IndexBatch, LiveTable, LocatedRows};
use rtdb_fold_core::temporal::{HistoryResolver, ResolvedRow, basis::Basis, repr::{PointCell as AsOfResolver, covers_history}};
use rtdb_format::metadata::{LeafStatistics, MetadataNode, iid_path::{MAX_IID_DEPTH, path_range}};
use rtdb_format::trie::{PageSummary, PruningOptions, TemporalSummary, select_pages_from_iter, select_pages_with_scratch};
use rtdb_fold_persisted::{erasure::{masked_event_op, unit_mask_columns}, persisted::page_reaches, snapshot::Snapshot};
use rtdb_catalog::ForkCap;
use rtdb_unit_store::cache::{BufferPool, CacheLease};
use rtdb_plan::{Expr, Field, Scan, Schema};
use rtdb_columnar::{BatchCursor, BatchWork, Column, ColumnBatch, PredicateSelection};
use rtdb_value::algebra::cut;
use rtdb_value::{time::{EventHeader, EventOp, TemporalBounds}, error::{Anomaly, Result}, id::{Iid, StatsSeed}, scope::StatementScope, timestamp::Timestamp, value::Value, zone::ZoneId};
use rtdb_format::table_keys::TrieKey;

use crate::partition_step::{self, LeafMatchVerdict};
use crate::{invalid, row_heads::{self, Head}, CandidateIids, IidScope, JoinFilterHeaders, JoinFilterObservation,
    OpenedRange, PageRange, PageTest, RangeFile, RangePageRead, RangeReadBatch, RowVisibility,
    SCAN_LOOK_AHEAD_TASKS, ScanCounts, ScanObservation, ScanSource, ScanTask, ScanTaskPlan, check_page_order,
    file_iid_range, gather, gather_with_funded_columns, history_column, may_satisfy_not_null,
    observation::visit_arrow_buffers, projection::no_batch, summarize_headers};

const SCAN_BATCH_PAGES: usize = 4;

pub trait IidProbe {
    fn matches(&mut self, iid: Iid) -> bool;
}

pub trait PartitionNarrowing: Clone + Send + Sync {
    fn path_matches(&self, schema: &[Field], lower: Iid, upper: Iid, canonical: bool) -> bool;
    fn page_matches(&self, schema: &[Field], columns: &LeafStatistics<'_>, seed: StatsSeed, memory: &Arc<MemoryBudget>) -> Result<bool>;
    fn sorted_iid_probe(&self, schema: &[Field], canonical: bool, lower: Iid) -> Option<impl IidProbe>;
}

/// A single total comparison on a UTF-8 field, after temporal resolution.
pub enum TextPredicate {
    Equal(String),
    Prefix(String),
}

fn is_utf8_column(expr: &Expr) -> bool {
    use rtdb_value::logical::{LogicalType, ScalarType};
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
        let operations = batch.view().operations().ok()?;
        let put = put_union_type_id(operations)?;
        if !all_rows_are_puts(rows, handle, operations, put) { return None; }
        let (literal, prefix) = match self {
            Self::Equal(text) => (text.as_bytes(), false),
            Self::Prefix(text) => (text.as_bytes(), true),
        };
        let column = batch.compressed_text(name)?;
        build_text_selection(rows, operations, &column, literal, prefix, memory)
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

#[derive(Clone, Copy)]
pub struct ScanPolicy {
    pub basis: Option<Basis>,
    pub range_event_positions: bool,
    pub bypass_temporal_pruning: bool,
}

pub fn point_resolver(
    bounds: TemporalBounds,
    clamp_valid_time: bool,
    basis: Option<Basis>,
) -> Result<Option<AsOfResolver>> {
    match basis {
        Some(basis) => AsOfResolver::new_with_basis(bounds, clamp_valid_time, basis),
        None => Ok(AsOfResolver::new(bounds, clamp_valid_time)),
    }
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

/// The events of `keys`, or of every entity, in one primary trie, read from the data pages whose metadata path covers them.
/// `None` once more than `max_rows` rows would be inspected.
#[derive(Default)]
struct FileDescriptors {
    entries: Vec<Mutex<Box<dyn RangeFile>>>,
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
    rtdb_value::byte_sum::ByteSum::of(count).times(std::mem::size_of::<PageSummary>()).plus(256)
        .bytes_or(|| invalid(crate::errors::SCAN_SUMMARY_SIZE, "Scan summary capacity exceeds addressable memory"))
}

/// A loaded page's rows.
/// `Absent` is a file page whose key is lost and which the read law explains: it holds no row.
enum ActiveRows { Live { table: Arc<LiveTable>, rows: Arc<LocatedRows> }, File(Arc<IndexBatch>), Absent }
struct LoadedPage { rows: ActiveRows, _reservation: Arc<MemoryReservation> }
impl ActiveRows {
    fn len(&self) -> usize { match self { Self::Live { rows, .. } => rows.located.len(), Self::File(batch) => batch.len(), Self::Absent => 0 } }
    fn is_empty(&self) -> bool { self.len() == 0 }
    /// The batch holding row `index`, the slot that names it within this page, and the row's position in it.
    fn batch(&self, index: usize) -> Result<(usize, &Arc<IndexBatch>, u32)> {
        match self {
            Self::Live { table, rows } => { let at = rows.located.get(index).copied().ok_or_else(row_past_page)?; let (batch, row) = table.batch_at(at)?; Ok((at.0 as usize, batch, row)) }
            Self::File(batch) => Ok((0, batch, u32::try_from(index).map_err(|_| invalid(crate::errors::PAGE_SIZE, "A page row exceeds u32 addressing"))?)),
            Self::Absent => Err(absent_row()),
        }
    }
    fn header(&self, index: usize) -> Result<EventHeader> {
        match self { Self::Live { rows, .. } => rows.headers.get(index).copied().ok_or_else(row_past_page), Self::File(batch) => batch.header(index), Self::Absent => Err(absent_row()) }
    }
    /// The first row of a later id at or below `upper`, where the page stands at `head`.
    fn after_iid(&self, head: Head, upper: Iid) -> Result<Option<Head>> {
        let (id, _, _, source, row, place) = head.rank;
        let id_at = |row| self.header(row).map(|header| u128::from_be_bytes(header.iid.0));
        let Some(next) = row_heads::later_row(row, self.len(), id, id_at)? else { return Ok(None); };
        let header = self.header(next)?;
        Ok((header.iid <= upper).then(|| standing(header, (source, next, place))))
    }

    /// The first row from `start` on that is not `before`.
    fn seek(&self, start: usize, before: impl Fn(EventHeader) -> bool) -> Result<usize> {
        cut::try_partition_places(start, self.len(), |row| self.header(row).map(&before))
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

pub struct ResolvedScanTask {
    pub selected: Vec<usize>,
    pub groups: Vec<Vec<ResolvedRow<(u32, u32)>>>,
    pub batches: Vec<Arc<IndexBatch>>,
    reservation: Arc<MemoryReservation>,
    _group_reservations: Vec<Arc<MemoryReservation>>,
}

struct FilteredScan<F> {
    filter: Arc<F>,
    pending: Option<(ResolvedScanTask, usize)>,
}

impl<F: PartitionFilter> FilteredScan<F> {
    fn new(filter: Arc<F>) -> Self {
        Self { filter, pending: None }
    }

    async fn evaluate_group_filter<W: ScanEvaluator<Filter = F>>(
        &self, scan: &mut PartitionScan<W>, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>],
    ) -> Result<(PredicateSelection, Option<ColumnBatch>)> {
        let filter = &self.filter;
        let memory = scan.read.evaluator.memory();
        let compressed = match (filter.text_predicate(), filter.schema().fields()) {
            (Some(test), [field]) => test.select(&field.name, rows, batches, memory),
            _ => None,
        };
        if let Some(selection) = compressed { return Ok((selection, None)); }
        let input = gather(rows, batches, filter.schema().fields(), memory, |_| Ok(None))?;
        let selection = scan.read.evaluator.select_filter(filter, &input).await?;
        selection.validate_len(rows.len())?;
        Ok((selection, Some(input)))
    }

    fn apply_selection(
        selection: PredicateSelection, input: Option<ColumnBatch>, rows: &mut Vec<ResolvedRow<(u32, u32)>>,
    ) -> Option<ColumnBatch> {
        if selection.is_all() { return input; }
        drop(input);
        let mut row = 0;
        rows.retain(|_| {
            let keep = selection.contains(row);
            row += 1;
            keep
        });
        None
    }

    async fn next_batch<W: ScanEvaluator<Filter = F>>(&mut self, scan: &mut PartitionScan<W>) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        loop {
            scan.read.evaluator.check_cancelled()?;
            let (mut task, mut group) = match self.pending.take() {
                Some(pending) => pending,
                None => {
                    let Some(task) = scan.next_resolved_task().await? else { return Ok(None); };
                    (task, 0)
                }
            };
            while let Some(rows) = task.groups.get_mut(group) {
                let mut rows = std::mem::take(rows);
                group += 1;
                if rows.is_empty() { continue; }
                let (selection, input) = self.evaluate_group_filter(scan, &rows, &task.batches).await?;
                scan.read.evaluator.check_cancelled()?;
                if selection.is_empty() { continue; }
                let predicate_page = Self::apply_selection(selection, input, &mut rows);
                let output = scan.gather_group(&rows, &task.batches, true,
                    predicate_page.as_ref().map(|input| (self.filter.schema(), input))).await?;
                scan.read.evaluator.check_cancelled()?;
                self.pending = Some((task, group));
                return Ok(Some(output));
            }
        }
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
    output: VecDeque<rtdb_columnar::ColumnBatch>,
    output_reservation: Option<Arc<MemoryReservation>>,
    filter: Option<FilteredScan<W::Filter>>,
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
            output: VecDeque::new(), output_reservation: None, filter: None, observation, join_filter, read_any_rows: false }
    }

    pub fn set_filter(&mut self, filter: Arc<W::Filter>) {
        self.filter = Some(FilteredScan::new(filter));
    }

    pub fn pages(&self) -> &[Page] { &self.pages.entries }
    pub fn loaded_pages(&self) -> usize { self.loaded.len() }
    pub fn initialized(&self) -> bool { self.initialized }
    pub fn file_count(&self) -> usize { self.files.entries.len() }
    pub fn file_descriptor_bytes(&self) -> Option<usize> { self.files._reservation.as_ref().map(|lease| lease.bytes()) }
    pub fn page_descriptor_bytes(&self) -> Option<usize> { self.pages._reservation.as_ref().map(|lease| lease.bytes()) }
    pub fn has_task_plan(&self) -> bool { self.tasks.is_some() }
    pub fn take_task_plan(&mut self) -> Option<ScanTaskPlan> { self.tasks.take() }
    pub fn buffered_pages(&self) -> usize { self.output.len() }

}

#[async_trait]
impl<W: ScanEvaluator> BatchCursor for PartitionScan<W> {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> { PartitionScan::next_batch(self).await }
}

impl<W: ScanEvaluator> PartitionScan<W> {
    pub fn can_filter_before_gather(&self) -> bool {
        self.read.scan.access.is_plain()
            && !self.read.policy.range_event_positions
    }

    pub fn bounds(&self) -> TemporalBounds { self.read.bounds }

    fn iid_scope(&self) -> Option<IidScope<'_>> {
        self.candidate_iids.as_ref().map(IidScope::Arrow)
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
    fn collect_live_pages(&self, table: &rtdb_value::id::TableRef, pages: &mut PageDescriptors) -> Result<usize> {
        let mut live_segment_count = 0;
        for segment in self.read.snapshot.iter_segments(table) {
            let priority = live_segment_count;
            live_segment_count += 1;
            segment.trie().try_visit_leaves(|leaf| self.visit_live_leaf(segment, leaf, priority, pages))?;
        }
        Ok(live_segment_count)
    }

    fn visit_live_leaf(
        &self, segment: &Arc<LiveTable>, leaf: &rtdb_format::trie::Leaf,
        priority: usize, pages: &mut PageDescriptors,
    ) -> Result<()> {
        if leaf.is_empty() { return Ok(()); }
        let (lower, upper) = path_range(leaf.path())?;
        if !self.path_matches(lower, upper) { return Ok(()); }
        let rows = if let Some(iids) = self.read.scan.access.points()
            .filter(|iids| partition_step::use_located_iids(iids.len(), leaf.len()))
        {
            // The merge drops rows of other IIDs, so the page never needs them located; a page left with no rows
            // contributes nothing, and an empty summary would stop the file pages' pruning.
            let rows = segment.located_rows_of(leaf, iids, self.read.evaluator.memory())?;
            if rows.located.is_empty() { return Ok(()); }
            rows
        } else {
            segment.located_rows(leaf)?
        };
        let temporal = summarize_headers(rows.headers.iter().copied());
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
        if !live_pages.is_empty() {
            let count = tries.len().checked_add(live_pages.len()).ok_or_else(|| invalid(crate::errors::PAGE_COUNT, "Candidate count overflow"))?;
            summary_reservation = Some(memory.reserve(summary_bytes(count)?)?);
            combined.try_reserve_exact(live_pages.len()).map_err(|error| invalid(crate::errors::SCAN_SUMMARY_SIZE, error.to_string()))?;
        }
        for (index, page) in live_pages.iter().enumerate() {
            let mut summary = page.summary.clone();
            summary.page_index = u32::try_from(tries.len().checked_add(index).ok_or_else(|| invalid(crate::errors::PAGE_COUNT, "Candidate count overflow"))?)
                .map_err(|error| invalid(crate::errors::PAGE_COUNT, error.to_string()))?;
            combined.push(summary);
        }
        Ok((combined, summary_reservation))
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
        emitted.retain(|summary| summary.iid_range.is_none_or(|(lower, upper)| self.path_matches(lower, upper))
            && (summary.page_index as usize) < trie_len);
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
        let mut visibility = Some(visibility_test);
        let zone_map_matches = match page_directory.and_then(|dir| dir.zone_map(data_page_index).map(|zm| (dir, zm))) {
            Some((dir, zm)) => {
                if compiled_zone_map.is_some_and(|query| query.covers_labels(zm)) { visibility = None; }
                compiled_zone_map.is_none_or(|query| dir.evaluate_compiled_zone_map_query(data_page_index, query).may_match())
                    && dir.zone_map_salt().is_none_or(|salt| predicate_test.matches_zone_map(zm, salt))
            }
            None => true,
        };
        self.leaf_matches(columns, predicate_test, visibility, zone_map_matches)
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
        node: &MetadataNode,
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
            MetadataNode::Nil => Ok(()),
            MetadataNode::IidBranch(children) => push_iid_children(children, visit, pending, memory),
            MetadataNode::RecencyBranch(children) => push_recency_children(children, visit, pending, memory),
            MetadataNode::Leaf { data_page_index, columns } => self.push_metadata_leaf(
                lower, upper, priority, file, *data_page_index, columns, trie_key, trie.fork_cap,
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
        let metadata_file = &metadata.file;
        let trie_key = Arc::new(trie.key.clone());
        let mut pending = MetadataStack::default();
        pending.push(MetadataVisit { node: metadata_file.root_index(), path: [0; MAX_IID_DEPTH], depth: 0, recency: trie.bounding_recency().unwrap_or(Timestamp::MAX) }, self.read.evaluator.memory())?;
        while let Some(visit) = pending.entries.pop() {
            self.read.evaluator.check_cancelled()?;
            let path = visit.path.get(..visit.depth).ok_or_else(|| invalid(crate::errors::IID_PATH, "Trie path exceeds 64 base-four buckets"))?;
            let (lower, upper) = path_range(path)?;
            if !self.path_matches(lower, upper) { continue; }
            let node = metadata_file.nodes().get(visit.node).ok_or_else(|| invalid(crate::errors::IID_PATH, "A trie branch names no node"))?;
            self.step_metadata_visit(visit, node, lower, upper, priority, file, trie, &trie_key, page_directory, compiled_zone_map.as_ref(), predicate_test, visibility_test, &mut pending, pages)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_selected_tries(
        &mut self,
        selected: &[usize],
        tries: &[&CatalogTrie],
        slug: Option<&rtdb_format::table_keys::TableSlug>,
        live_segment_count: usize,
        zone_map_query: &rtdb_format::zone_map::ZoneMapQuery,
        predicate_test: &PageTest,
        visibility_test: &PageTest,
        pages: &mut PageDescriptors,
    ) -> Result<FileDescriptors> {
        let mut files = FileDescriptors::default();
        for &index in selected {
            let trie = tries.get(index).ok_or_else(|| invalid(crate::errors::FILE_COUNT, "A selected file names no trie"))?;
            let (lower, upper) = path_range(trie.key.part())?;
            if !self.path_matches(lower, upper) { continue; }
            let slug = slug.ok_or_else(|| invalid(crate::errors::MISSING_TABLE_SLUG, "Persisted trie has no recorded table registry entry"))?;
            let memory = self.read.evaluator.memory();
            let OpenedRange { metadata, file: reader } = self.read.source.open_range(slug, trie, memory,
                &mut |descriptor_bytes| files.admit(selected.len(), descriptor_bytes, memory)).await?;
            let file = files.entries.len();
            files.entries.push(Mutex::new(reader));
            self.collect_trie_pages(trie, &metadata, file, live_segment_count + index, zone_map_query, predicate_test, visibility_test, pages)?;
        }
        Ok(files)
    }

    pub async fn initialize(&mut self) -> Result<()> {
        self.read.evaluator.check_cancelled()?;
        if partition_step::initialize_short_circuits(
            self.iid_scope().is_some_and(IidScope::is_empty),
            self.read.bounds.valid_time.is_empty(),
            self.read.bounds.system_time.is_empty(),
        ) {
            self.initialized = true;
            return Ok(());
        }
        let read = Arc::clone(&self.read);
        let execution = &read.evaluator;
        let seed = read.snapshot.stats_seed();
        let predicate_test = PageTest::for_scan(&read.scan, seed, execution.zone(), |expression| async move {
            execution.evaluate_constant(expression).await
        }).await?;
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
        let (combined, summary_reservation) = self.build_candidate_summaries(&tries, &pages.entries)?;
        let (selected, selected_reservation) = self.select_trie_indices(&combined, tries.len())?;
        drop(combined);
        drop(summary_reservation);
        self.observation.record_scan(ScanCounts {
            files_pruned: partition_step::scan_files_pruned(tries.len(), selected.len()),
            files_used: selected.len() as u64,
            ..ScanCounts::default()
        });
        let slug = read.snapshot.table_entry(table).map(|entry| entry.slug.clone());
        let files = self.open_selected_tries(&selected, &tries, slug.as_ref(), live_segment_count, &zone_map_query, &predicate_test, &visibility_test, &mut pages).await?;
        drop(selected_reservation);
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
        if let Some((column, allowed)) = self.visibility.filter_labels() {
            let labels = allowed.iter().filter(|label| !label.is_empty()).cloned();
            if table.is_retention_hold() {
                query = query.with_column_scopes(labels);
            } else if column == crate::page_metadata::COL_PLACE {
                query = query.with_places(labels);
            }
        }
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
        Ok(self.pushdown_leaf_matches(columns)? && may_satisfy_not_null(&self.read.scan, columns)
            && page_test.matches(columns)? && Self::visibility_leaf_matches(visibility, columns)?)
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
        data.read_grouped(candidates, self.read.evaluator.memory()).await
    }

    fn lookahead_entry_page(
        entry: &Page, loaded: &BTreeMap<usize, LoadedPage>, next: usize, file: usize, pruning: PruningOptions,
    ) -> Option<usize> {
        let PageSource::File { file: next_file, page, .. } = entry.source else { return None };
        let keep = next_file == file && !loaded.contains_key(&next)
            && !select_pages_from_iter(std::iter::once(&entry.summary), pruning, |_| entry.content_matches).is_empty();
        keep.then_some(page)
    }

    fn lookahead_page_for(
        pages: &PageDescriptors,
        loaded: &BTreeMap<usize, LoadedPage>,
        tasks: &mut Option<ScanTaskPlan>,
        index: usize,
        file: usize,
        page: usize,
        offset: usize,
        pruning: PruningOptions,
    ) -> Option<usize> {
        if offset == 0 { return (!loaded.contains_key(&index) && tasks.is_some()).then_some(page); }
        let task = tasks.as_mut()?.look_ahead(offset - 1)?;
        let [next] = task.pages.as_slice() else { return None };
        if *next != index + offset { return None; }
        Self::lookahead_entry_page(pages.page(*next), loaded, *next, file, pruning)
    }

    fn scan_ahead(&mut self, index: usize, pruning: PruningOptions) -> Result<Option<RangeReadBatch>> {
        if !partition_step::scan_ahead_allowed(
            self.read_any_rows, self.read.confined.is_some(), self.iid_scope().is_some(), self.read.pushdowns.is_some(),
        ) {
            return Ok(None);
        }
        let PageSource::File { file, page, .. } = self.pages.page(index).source else { return Ok(None); };
        let Some(data) = self.files.file(file).try_lock() else { return Ok(None); };
        let memory = self.read.evaluator.memory();
        let (pages, loaded, tasks) = (&self.pages, &self.loaded, &mut self.tasks);
        let mut candidates = (0..=SCAN_LOOK_AHEAD_TASKS)
            .map_while(|offset| Self::lookahead_page_for(pages, loaded, tasks, index, file, page, offset, pruning));
        data.read_ahead(&mut candidates, SCAN_LOOK_AHEAD_TASKS + 1, memory)
    }

    /// Loads page `index`; a file page whose key is lost reads as absent where the read law explains it.
    pub async fn load(&mut self, index: usize, wire: Option<CacheLease>) -> Result<()> {
        match self.load_page(index, wire).await {
            Err(error) if error.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost)) => {
                let page = self.pages.page(index);
                let missing = missing_page_of(page).ok_or_else(|| error.clone())?;
                rtdb_fold_persisted::read::explain_missing_page_remasked(
                    &self.read.snapshot, &self.read.scan.table.name.table, &missing, &self.read.asked, self.read.evaluator.memory(),
                ).await
                    .map_err(|refused| match error.context.get(rtdb_fold_persisted::errors::LOST_FILE) {
                        // A ledger that could not be read says nothing against the file.
                        Some(file) if refused.is(&rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::KeyLost)) => refused.with_context(rtdb_fold_persisted::errors::LOST_FILE, file.clone()),
                        _ => refused,
                    })?;
                let reservation = self.read.evaluator.memory().reserve(std::mem::size_of::<LoadedPage>() + 256)?;
                self.loaded.insert(index, LoadedPage { rows: ActiveRows::Absent, _reservation: reservation });
                Ok(())
            }
            loaded => loaded,
        }
    }

    async fn decode_file_page(
        &mut self, file: usize, page_index: usize, published: Option<i64>, wire: Option<CacheLease>,
    ) -> Result<ActiveRows> {
        let context = &self.read.evaluator;
        let scan = &self.read.scan;
        let mask_cols = unit_mask_columns(self.read.snapshot.lineage_erasures(), &scan.table.name.table);
        let mut columns = self.visibility.put_columns(scan);
        for &column in mask_cols {
            if !columns.iter().any(|name| name.as_str() == column) {
                columns.push(column.to_owned());
            }
        }
        let batch = self.files.file(file).lock().await.decode(RangePageRead {
            page: page_index, columns, wire, memory: context.memory(),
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
        if let ActiveRows::File(batch) = &rows {
            if batch.view().has_entity_keys() {
                return Err(invalid(crate::errors::OWNED_ENTITY_KEY, "Data page has the wrong physical entity-key layout"));
            }
            // A live page is a slice of this process's own trie, ordered as it was built; a file page is checked when first decoded.
            check_page_order(batch, lower, upper)?;
        }
        self.loaded.insert(index, LoadedPage { rows, _reservation: reservation });
        Ok(())
    }
    pub async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        if let Some(mut filter) = self.filter.take() {
            let result = filter.next_batch(self).await;
            self.filter = Some(filter);
            return result;
        }
        loop {
            self.read.evaluator.check_cancelled()?;
            if let Some(page) = self.output.pop_front() { return Ok(Some(page)); }
            self.output_reservation = None;
            let Some(task) = self.next_resolved_task().await? else { return Ok(None); };
            self.buffer_task(task).await?;
        }
    }

    fn newest_covering_candidate(&self, selected: &[usize], system_lower: Timestamp) -> Option<usize> {
        let page_time = |index: usize| self.pages.page(index).summary.temporal;
        let (index, newest) = selected.iter().copied().filter_map(|index| {
            page_time(index).filter(|summary| summary.min_system_from <= system_lower)
                .map(|summary| (index, summary.max_system_from))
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
        let Some(raw) = self.seek_anchor_header(index, iid, system_lower)? else { return Ok(()); };
        let anchor = self.clip_page_anchor(index, raw);
        let Some(anchor) = anchor else { return Ok(()); };
        if anchor.iid == iid && self.read.snapshot.admits_event_position(&anchor) && covers_history(anchor, self.read.bounds) {
            self.retain_reachable_pages(selected, anchor);
        }
        Ok(())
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
        let Some(resolved) = finish_scan_workers(workers, self.read.evaluator.cancellation()).await else {
            // The next turn raises the cancellation.
            self.retry = tasks;
            return Ok(());
        };
        drop(reservation);
        self.read.evaluator.check_cancelled()?;
        if resolved.iter().any(|(result, _, _)| result.as_ref().is_err_and(Anomaly::is_memory_exhausted)) {
            self.retry = tasks;
            return Ok(());
        }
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
        let Some(reservation) = self.parallel_reservation() else { return self.resolve_task(&task).await.map(Some); };
        let mut tasks = self.independent_tasks(task)?;
        if let [task] = tasks.make_contiguous() { return self.resolve_task(task).await.map(Some); }
        self.run_parallel_tasks(tasks, reservation).await?;
        Ok(None)
    }

    pub async fn next_resolved_task(&mut self) -> Result<Option<ResolvedScanTask>> {
        if self.visibility.is_hidden() { return Ok(None); }
        if !self.initialized { self.initialize().await?; }
        loop {
            self.read.evaluator.check_cancelled()?;
            if let Some(result) = self.pop_prefetched_task() { return result.map(Some); }
            if let Some(task) = self.pop_deferred_task() { return self.resolve_task(&task).await.map(Some); }
            let Some(task) = self.next_planned_task()? else { return Ok(None); };
            if !self.path_matches(task.range.lower, task.range.upper) { continue; }
            if let Some(done) = self.dispatch_planned_task(task).await? { return Ok(Some(done)); }
        }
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

    fn single_file_task(&self, task: &ScanTask) -> Option<usize> {
        let [index] = task.pages.as_slice() else { return None };
        match self.pages.page(*index).source {
            PageSource::File { file, .. } => Some(file),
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

    fn next_independent_file(&mut self, files: &[usize]) -> Result<Option<(usize, ScanTask)>> {
        let Some(plan) = self.tasks.as_mut() else { return Ok(None) };
        // Apply the same range admission before assigning a lookahead task to a worker.
        Self::skip_filtered_lookahead(&self.read, plan)?;
        let Some(task) = plan.look_ahead(0) else { return Ok(None) };
        let [index] = task.pages.as_slice() else { return Ok(None) };
        let file = match self.pages.page(*index).source {
            PageSource::File { file, .. } => file,
            PageSource::Live { .. } => return Ok(None),
        };
        if files.contains(&file) { return Ok(None); }
        let Some(task) = plan.next()? else { return Ok(None) };
        Ok(Some((file, task)))
    }

    fn independent_tasks(&mut self, first: ScanTask) -> Result<VecDeque<ScanTask>> {
        let first_file = self.single_file_task(&first);
        let mut tasks = VecDeque::from([first]);
        let Some(first_file) = first_file else { return Ok(tasks); };
        let mut files = Vec::with_capacity(SCAN_WORKERS);
        files.push(first_file);
        while files.len() < SCAN_WORKERS {
            let Some((file, task)) = self.next_independent_file(&files)? else { break; };
            files.push(file);
            tasks.push_back(task);
        }
        Ok(tasks)
    }

    fn task_worker(&self) -> Self {
        Self {
            read: Arc::clone(&self.read), visibility: self.visibility.clone(), initialized: true,
            files: Arc::clone(&self.files), pages: Arc::clone(&self.pages), tasks: None, read_ahead: None,
            prefetched: VecDeque::new(), retry: VecDeque::new(), loaded: BTreeMap::new(), output: VecDeque::new(),
            output_reservation: None, filter: None, observation: Arc::clone(&self.observation),
            join_filter: self.join_filter.clone(), read_any_rows: false, candidate_iids: None,
        }
    }

    async fn select_task_pages(&mut self, task: &ScanTask, pruning: PruningOptions) -> Result<Vec<usize>> {
        let pages = &self.pages;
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
        Ok(selected)
    }

    async fn next_batch_wire(batch: &mut Option<RangeReadBatch>) -> Result<Option<CacheLease>> {
        let Some(current) = batch.as_mut() else { return Ok(None) };
        match current.pages.next().await {
            Some(Ok(wire)) => {
                current.remaining -= 1;
                if current.remaining == 0 { *batch = None; }
                Ok(Some(wire))
            }
            // The page is read again alone, where a lost key is explained by the erases and damage is told.
            Some(Err(rtdb_blob::error::Error::MemoryLimit { .. } | rtdb_blob::error::Error::KeyPunctured { .. }
                | rtdb_blob::error::Error::CorruptUnit { .. })) => { *batch = None; Ok(None) }
            Some(Err(error)) => Err(error.into()),
            None => Err(invalid(crate::errors::SCAN_RANGES, "The scan returned fewer ranges than requested")),
        }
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

    async fn load_task_pages(
        &mut self, selected: &[usize], range_lower: Iid, range_upper: Iid, pruning: PruningOptions,
    ) -> Result<(Vec<Vec<ResolvedRow<(u32, u32)>>>, Vec<Arc<MemoryReservation>>, Vec<Head>)> {
        let (mut groups, mut group_reservations, mut heads) =
            (Vec::with_capacity(selected.len()), Vec::with_capacity(selected.len()), Vec::with_capacity(selected.len()));
        let mut batch = self.take_initial_batch(selected, pruning)?;
        for (group, index) in selected.iter().copied().enumerate() {
            if batch.is_none() { batch = self.scan_batch(&selected[group..]).await?; }
            let wire = Self::next_batch_wire(&mut batch).await?;
            self.load(index, wire).await?;
            let row_count = loaded_rows(&self.loaded, index)?.len();
            self.note_loaded_rows(row_count);
            let rows = loaded_rows(&self.loaded, index)?;
            groups.push(Vec::new());
            group_reservations.push(self.read.evaluator.memory().reserve(256)?);
            let low = rows.seek(0, |header| header.iid < range_lower)?;
            if low < rows.len() {
                let header = rows.header(low)?;
                if header.iid <= range_upper { heads.push(standing(header, (self.pages.page(index).priority, low, group))); }
            }
        }
        if let (Some(batch), [index]) = (batch, selected) {
            self.read_ahead = Some(ScanReadAhead { next_index: index + 1, batch });
        }
        Ok((groups, group_reservations, heads))
    }

    fn make_join_iid_probe(&self, scope: Option<IidScope<'_>>, range_lower: Iid) -> Option<impl IidProbe> {
        scope.is_none().then(|| {
            self.read.pushdowns.as_ref().and_then(|filters| {
                filters.sorted_iid_probe(&self.read.scan.columns, self.read.canonical_entity_iids, range_lower)
            })
        }).flatten()
    }

    fn resolve_batch_source(
        &self, rows: &ActiveRows, ordinal: usize, page: &mut Vec<u32>, batches: &mut Vec<Arc<IndexBatch>>,
    ) -> Result<(Arc<IndexBatch>, u32, (u32, u32))> {
        let (slot, batch, row) = rows.batch(ordinal)?;
        if page.len() <= slot { page.resize(slot + 1, u32::MAX); }
        let entry = page.get_mut(slot).ok_or_else(|| invalid(crate::errors::SCAN_ROW_SIZE, "A task batch slot is out of bounds"))?;
        if *entry == u32::MAX {
            batches.push(Arc::clone(batch));
            *entry = u32::try_from(batches.len() - 1).map_err(|_| invalid(crate::errors::SCAN_ROW_SIZE, "A task reads more batches than u32 names"))?;
        }
        Ok((Arc::clone(batch), row, (*entry, row)))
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

    #[allow(clippy::indexing_slicing, reason = "The last part of a head's rank numbers `selected`, and `active`, `caps`, `handles` and `groups` hold one entry for each of its pages.")]
    #[allow(clippy::too_many_arguments)]
    fn resolve_heads_loop(
        &self,
        active: &[&ActiveRows],
        caps: &[PageHide],
        range_lower: Iid,
        range_upper: Iid,
        heads: &mut Vec<Head>,
        resolver: &mut HistoryResolver,
        as_of: &mut Option<AsOfResolver>,
        groups: &mut [Vec<ResolvedRow<(u32, u32)>>],
        group_reservations: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Vec<Arc<IndexBatch>>> {
        let erasures = Arc::clone(self.read.snapshot.lineage_erasures());
        let table = &self.read.scan.table.name.table;
        let (mut batches, mut handles) = (Vec::new(), vec![Vec::new(); active.len()]);
        let scope = self.iid_scope();
        let mut join_iids = self.make_join_iid_probe(scope, range_lower);
        let join_filter_headers = self.join_filter_for(join_iids.is_some());
        let (mut visited, mut rejected_iids) = (0usize, 0u64);
        row_heads::arrange(heads);
        while let Some(&head) = heads.first() {
            self.read.evaluator.check_cancelled_at(visited)?;
            visited += 1;
            let (id, _, _, priority, ordinal, place) = head.rank;
            let rows = active[place];
            row_heads::take(heads, next_standing_head(rows, ordinal, priority, place, range_upper)?);
            let after = |pending: Head| active[pending.rank.5].after_iid(pending, range_upper);
            if !admit_head_iid(scope, &mut join_iids, head.header.iid, join_filter_headers.is_some(), &mut rejected_iids) { continue; }
            if !self.read.snapshot.admits_event_position(&head.header) { continue; }
            let Some(mut header) = caps[place].clip_header(head.header) else { continue; };
            let Some(op) = masked_event_op(&erasures, table, header, || {
                let (_, batch, row) = rows.batch(ordinal)?;
                let event = batch.view().borrow_event(row as usize)?;
                erasure_units_of(table, &event, self.read.evaluator.memory())
            })? else { continue };
            header.op = self.visibility.project_operation(op);
            self.dispatch_masked_head(
                header, rows, ordinal, &mut handles[place], &mut batches,
                resolver, as_of, heads, id, after, &mut groups[place], group_reservations,
            )?;
        }
        record_join_filter_headers(join_filter_headers, visited, rejected_iids);
        Ok(batches)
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
        self.emit_head_fragments(header, point, &batch, row, source, resolver, heads, id, after, group, group_reservations)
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
            if covers_history(header, self.read.bounds)
                && admitted.is_none_or(|basis| basis.admit(header.system_from, header.op == EventOp::Erase, false)
                    == rtdb_fold_core::temporal::basis::Admission::Apply)
            {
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

    async fn resolve_task(&mut self, task: &ScanTask) -> Result<ResolvedScanTask> {
        let per_page = std::mem::size_of::<PageSummary>() + std::mem::size_of::<Head>() + std::mem::size_of::<rtdb_columnar::ColumnBatch>() + 256;
        let bound = partition_step::resolve_task_scratch_bytes(task.pages.len(), per_page)
            .ok_or_else(|| invalid(crate::errors::SCAN_TASK_SIZE, "Scan task scratch exceeds addressable memory"))?;
        let reservation = self.read.evaluator.memory().reserve(bound)?;
        let pruning = self.pruning();
        let selected = self.select_task_pages(task, pruning).await?;
        let PageRange { lower: range_lower, upper: range_upper } = task.range.confined(self.read.confined);
        let (mut groups, mut group_reservations, mut heads) = self.load_task_pages(&selected, range_lower, range_upper, pruning).await?;
        let admitted = self.read.policy.basis;
        let bounds = self.read.bounds;
        let mut resolver = {
            let memory = Arc::clone(self.read.evaluator.memory());
            match admitted {
                Some(basis) => HistoryResolver::new_with_basis(bounds, self.read.scan.clamp_valid_time, memory, basis),
                None => Ok(HistoryResolver::new_in(bounds, self.read.scan.clamp_valid_time, memory)),
            }
        }?;
        let mut as_of = point_resolver(bounds, self.read.scan.clamp_valid_time, admitted)?;
        let active: Vec<&ActiveRows> = selected.iter().map(|&index| loaded_rows(&self.loaded, index)).collect::<Result<_>>()?;
        let caps: Vec<PageHide> = selected.iter().map(|index| match self.pages.page(*index).source {
            PageSource::File { cap, .. } => PageHide { cap },
            PageSource::Live { .. } => PageHide::default(),
        }).collect();
        let batches = self.resolve_heads_loop(
            &active, &caps, range_lower, range_upper, &mut heads, &mut resolver, &mut as_of, &mut groups, &mut group_reservations,
        )?;
        // A page is kept for the tasks still to come that read it: those above this one.
        self.loaded.retain(|index, _| self.pages.page(*index).upper > task.range.upper);
        Ok(ResolvedScanTask { selected, groups, batches, reservation, _group_reservations: group_reservations })
    }

    async fn buffer_task(&mut self, task: ResolvedScanTask) -> Result<()> {
        let ResolvedScanTask { groups, batches, reservation, .. } = task;
        for rows in groups.iter().filter(|rows| !rows.is_empty()) {
            let output = self.gather_group(rows, &batches, false, None).await?;
            self.output.push_back(output);
        }
        self.output_reservation = Some(reservation);
        Ok(())
    }

    fn gather_nullness_column(
        field: &Field, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>], memory: &Arc<MemoryBudget>,
    ) -> Result<(Column, Option<Arc<MemoryReservation>>)> {
        let charge = memory.reserve(rows.len().saturating_add(512))?;
        let mut values = arrow_array::builder::BooleanBuilder::with_capacity(rows.len());
        for row in rows {
            let batch = batches.get(row.source.0 as usize).ok_or_else(no_batch)?;
            if batch.view().put_cell_is_present(row.source.1 as usize, &field.name)? { values.append_value(true); } else { values.append_null(); }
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
        let selected_rows = if filtered && retains_positions { output.len as u64 } else { 0 };
        self.observation.record_scan(ScanCounts { gathered_bytes: bytes, selected_rows, ..ScanCounts::default() });
    }

    async fn gather_group(&mut self, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>],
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

fn next_standing_head(rows: &ActiveRows, ordinal: usize, priority: usize, place: usize, range_upper: Iid) -> Result<Option<Head>> {
    if ordinal + 1 >= rows.len() { return Ok(None); }
    let header = rows.header(ordinal + 1)?;
    Ok((header.iid <= range_upper).then(|| standing(header, (priority, ordinal + 1, place))))
}

fn admit_head_iid(
    scope: Option<IidScope<'_>>, join_iids: &mut Option<impl IidProbe>,
    iid: Iid, track_rejected: bool, rejected_iids: &mut u64,
) -> bool {
    if let Some(scope) = scope { return scope.contains(&iid); }
    if let Some(probe) = join_iids.as_mut() && !probe.matches(iid) {
        if track_rejected { *rejected_iids = rejected_iids.saturating_add(1); }
        return false;
    }
    true
}

fn reuse_predicate_column(
    field: &Field, predicate_page: Option<(&Schema, &ColumnBatch)>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Option<Arc<MemoryReservation>>)>> {
    let Some((schema, input)) = predicate_page else { return Ok(None) };
    let Some(index) = schema.position(field.id) else { return Ok(None) };
    if schema.fields().get(index) != Some(field) { return Ok(None); }
    let Some(column) = input.columns.get(index) else { return Ok(None) };
    let (column, charge) = column.duplicate_for_projection(input.column_reservation(index), memory)?;
    Ok(Some((column, Some(charge))))
}

fn subtract_batch_buffers(output_buffers: &mut BTreeMap<(usize, usize), u64>, batches: &[Arc<IndexBatch>]) {
    for batch in batches {
        if output_buffers.is_empty() { break; }
        for column in batch.arrow().columns() {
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
    table: &rtdb_value::id::TableRef, pruning: PruningOptions, floor: Timestamp, cold_tries: &mut Vec<CatalogTrie>,
) -> Result<()> {
    let bounds = pruning.bounds;
    let mut next_floor = floor;
    for trie in cold_tries.iter() {
        next_floor = refine_cold_floor(trie_temporal(trie), trie.bounding_recency(), bounds, next_floor);
    }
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
    table: &rtdb_value::id::TableRef,
    pruning: PruningOptions,
    hot_tries: &[&CatalogTrie],
    live_pages: &[Page],
) -> Result<Vec<CatalogTrie>> {
    let Some(archive) = snapshot.cold_archive(table) else { return Ok(Vec::new()); };
    if archive.is_empty() { return Ok(Vec::new()); }
    let dependent = !pruning.bypass_temporal_pruning && pruning.projects_temporal_columns && !pruning.clamp_valid_time;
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
        min_valid_from: Timestamp(metadata.min_valid_from.unwrap_or(i64::MIN)),
        max_valid_to: Timestamp(metadata.max_valid_to.unwrap_or(i64::MAX)),
        min_system_from: Timestamp(metadata.min_system_from.unwrap_or(i64::MIN)),
        max_system_from: Timestamp(metadata.max_system_from.unwrap_or(i64::MAX)),
    })
}

/// Whether `table`'s offloaded [`rtdb_catalog::ColdArchiveRoot`] overlaps a scan with `bounds` and temporal projection
/// options, pruned strictly in memory without touching `BufferPool`.
pub fn cold_archive_overlaps_scan(
    snapshot: &Snapshot,
    table: &rtdb_value::id::TableRef,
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

    use rtdb_blob::key::ObjectKey;
    use rtdb_catalog::{TableCatalog, TrieCatalog, proto::publication};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_fold_persisted::live::LiveIndex;
    use rtdb_format::{
        batch::build_event_batch,
        event::{StoredEvent, StoredOperation},
        ipc::write_file,
        metadata::{LeafColumns, MetadataBuilder, MetadataFile, MetadataNode, OpenedPointDirectory},
        page_directory::PageDirectory,
        table_keys::TableSlug,
    };
    use rtdb_plan::{BinaryOp, ColumnId, QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
    use rtdb_value::{
        coord::Version,
        id::TableRef,
        scope::{ScopeGrant, ScopeFilter},
        logical::{ListKind, LogicalType, ScalarType},
        object::PhysicalObjectName,
        ordered::StructFields,
        time::Interval,
        key_id::KeyId,
    };

    use crate::{
        JoinFilterBuild, PointRead, PointRowRead, PointVisitor, RangeMetadata,
        page_metadata::{COL_PLACE, COL_UNITS},
    };

    #[derive(Clone)]
    struct TestNarrow;
    impl PartitionNarrowing for TestNarrow {
        fn path_matches(&self, _: &[Field], _: Iid, _: Iid, _: bool) -> bool { true }
        fn page_matches(&self, _: &[Field], _: &LeafStatistics<'_>, _: StatsSeed, _: &Arc<MemoryBudget>) -> Result<bool> { Ok(true) }
        fn sorted_iid_probe(&self, _: &[Field], _: bool, _: Iid) -> Option<impl IidProbe> { Option::<NoProbe>::None }
    }
    struct NoProbe;
    impl IidProbe for NoProbe {
        fn matches(&mut self, _: Iid) -> bool { true }
    }
    struct TestFilter(Schema);
    impl PartitionFilter for TestFilter {
        fn schema(&self) -> &Schema { &self.0 }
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
        async fn select_filter(&self, _: &Self::Filter, input: &ColumnBatch) -> Result<PredicateSelection> {
            PredicateSelection::from_bits(std::iter::repeat_n(true, input.len), &self.0)
        }
        fn cancellation(&self) -> Option<[&tokio_util::sync::CancellationToken; 2]> { None }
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
            &self, _: &TableSlug, trie: &CatalogTrie, memory: &Arc<MemoryBudget>,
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
        async fn read_grouped(&mut self, _: &[usize], _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> {
            let lost = Err(rtdb_blob::error::Error::KeyPunctured { key: self.key.to_string() });
            Ok(Some(RangeReadBatch { remaining: 1, pages: futures::StreamExt::boxed(futures::stream::iter([lost])) }))
        }
        fn read_ahead(&self, _: &mut dyn Iterator<Item = usize>, _: usize, _: &Arc<MemoryBudget>) -> Result<Option<RangeReadBatch>> { Ok(None) }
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
            (COL_PLACE.into(), Value::Binary(place.to_vec())),
            ("val".into(), Value::I64(val)),
        ]);
        if !units.is_empty() {
            cells.insert(
                COL_UNITS.into(),
                Value::list(units.iter().map(|u| Value::Binary(u.to_vec())).collect()),
            );
        }
        StoredEvent {
            admission: None, position: None, origin: None, commit_position: 0, entity_key: None,
            iid, system_from: Timestamp(system_from),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(),
            operation: StoredOperation::Put(cells),
            recency: None,
        }
    }

    #[test]
    fn visibility_lattice_prunes_bloom_collisions_and_matches_place_lists() {
        use rtdb_format::zone_map::{IndexedZoneMaps, PageZoneMapBuilder, ZoneMapQuery};
        use rtdb_value::zone_label::label_bit;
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
            admission: None, position: None, origin: None, commit_position: 0, entity_key: None,
            iid, system_from: Timestamp(system_from),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(),
            operation: StoredOperation::DELETE,
            recency: None,
        }
    }

    fn redacted_event(iid: Iid, system_from: i64, valid: (i64, i64)) -> StoredEvent {
        StoredEvent {
            admission: None,
            position: None,
            origin: Some(rtdb_value::time::EventOrigin([1u8; 32])),
            commit_position: 0, entity_key: None,
            iid, system_from: Timestamp(system_from),
            valid_time: Interval::from_micros(valid.0, valid.1).unwrap(),
            operation: StoredOperation::Redacted,
            recency: None,
        }
    }

    fn schema_fields(with_units: bool) -> StructFields<LogicalType> {
        let mut fields = StructFields::from([
            (COL_PLACE.into(), LogicalType::Scalar(ScalarType::Binary)),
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
                        if col.field("col-name") == Some(&Value::Utf8(COL_PLACE.into())) {
                            Value::Struct(StructFields::from([
                                ("col-name".into(), Value::Utf8(COL_PLACE.into())),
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
            snapshot = snapshot.with_label_columns(BTreeMap::from([(table.clone(), col.to_owned())]));
        }

        let mut columns = vec![
            Field {
                id: ColumnId(0), name: "val".into(), qualifier: None, qualified_only: false, unnamed: false,
                data_type: LogicalType::Scalar(ScalarType::I64),
            },
            Field {
                id: ColumnId(1), name: COL_PLACE.into(), qualifier: None, qualified_only: false, unnamed: false,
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
                    unit: rtdb_value::logical::TimeUnit::Microsecond,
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

    fn scoped_vis(places: &[&[u8]]) -> StatementScope {
        StatementScope::from(ScopeFilter::scoped(ScopeGrant {
            read: places.iter().map(|p| p.to_vec()).collect(),
            write: BTreeSet::new(),
        }))
    }

    #[tokio::test]
    async fn a_page_with_another_number_of_rows_than_its_leaf_records_is_a_corrupt_object() {
        let memory = MemoryBudget::new(8 << 20);
        let seed = rtdb_keys::memory::stats_seed();
        let events = [1, 2].map(|tag| put_event(make_iid(0, tag), 10, (0, 100), b"place-a", i64::from(tag), &[]));
        let key = TrieKey::new(1, None, vec![0], Version(1)).unwrap();
        let build = |events: &[StoredEvent]| build_single_page_fixture(key.clone(), 10, Some(0), events, false, false, None, false, seed, &memory);
        let (trie, mut fixture) = build(&events);
        fixture.batches = build(&events[..1]).1.batches;
        let bounds = TemporalBounds {
            valid_time: Interval::from_micros(10, 11).unwrap(), system_time: Interval::from_micros(50, 51).unwrap(),
        };
        let (rows, _, _) = run_scan(
            &TableRef::new("app", "orders"), vec![trie], BTreeMap::from([(key.clone(), fixture)]), None,
            LineageErasures::default(), scoped_vis(&[b"place-a"]), bounds, vec![], false, true,
        ).await;
        let refused = rows.unwrap_err();
        assert_eq!(refused.kind, rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::CorruptObject));
        assert_eq!(refused.context.get("key"), Some(&format!("test/{key}").into()));
    }

    #[tokio::test]
    async fn a_page_whose_key_is_lost_in_a_grouped_read_is_read_again_alone() {
        let memory = MemoryBudget::new(8 << 20);
        let seed = rtdb_keys::memory::stats_seed();
        let mut tries = Vec::new();
        let mut fixtures = BTreeMap::new();
        for (version, tags) in [(1, vec![1, 3]), (2, vec![2])] {
            let events: Vec<_> = tags.into_iter().map(|tag| put_event(make_iid(0, tag), 10, (0, 100), b"place-a", i64::from(tag), &[])).collect();
            let key = TrieKey::new(1, None, vec![0], Version(version)).unwrap();
            let (trie, fixture) = build_single_page_fixture(key.clone(), version * 10, Some(0), &events, false, false, None, false, seed, &memory);
            tries.push(trie);
            fixtures.insert(key, fixture);
        }
        let bounds = TemporalBounds {
            valid_time: Interval::from_micros(10, 11).unwrap(), system_time: Interval::from_micros(50, 51).unwrap(),
        };
        let (rows, decodes, _) = run_scan(
            &TableRef::new("app", "orders"), tries, fixtures, None,
            LineageErasures::default(), scoped_vis(&[b"place-a"]), bounds, vec![], false, true,
        ).await;
        assert_eq!(rows.unwrap(), vec![(1, None), (2, None), (3, None)]);
        assert_eq!(decodes, 2);
    }

    #[tokio::test]
    async fn unreadable_place_pages_are_skipped_before_decompression_while_mixed_and_unsummarized_pages_are_scanned() {
        let seed = rtdb_keys::memory::stats_seed();
        let table = TableRef::new("app", "orders");
        let bounds = TemporalBounds {
            valid_time: Interval::from_micros(10, 11).unwrap(),
            system_time: Interval::from_micros(50, 51).unwrap(),
        };
        for calculate_blooms in [false, true] {
            let memory = MemoryBudget::new(8 << 20);
            let page_specs: [(u8, Vec<StoredEvent>, bool); 4] = [
                // Page 0: ONLY unreadable place-b -> MUST BE SKIPPED!
                (0, vec![put_event(make_iid(0, 1), 10, (0, 100), b"place-b", 100, &[])], false),
                // Page 1: ONLY readable place-a -> MUST BE SCANNED!
                (1, vec![put_event(make_iid(1, 1), 10, (0, 100), b"place-a", 200, &[])], false),
                // Page 2: MIXED place-a + place-b -> MUST BE SCANNED!
                (2, vec![
                    put_event(make_iid(2, 1), 10, (0, 100), b"place-a", 300, &[]),
                    put_event(make_iid(2, 2), 10, (0, 100), b"place-b", 301, &[]),
                ], false),
                // Page 3: Unsummarized / legacy page (no bounds or bloom for _place) -> MUST NOT BE SKIPPED!
                (3, vec![put_event(make_iid(3, 1), 10, (0, 100), b"place-b", 400, &[])], true),
            ];
            let mut tries = Vec::new();
            let mut fixtures = BTreeMap::new();
            for (i, (bucket, events, strip)) in page_specs.into_iter().enumerate() {
                let key = TrieKey::new(1, None, vec![bucket], Version(1)).unwrap();
                let (trie, fixture) = build_single_page_fixture(
                    key.clone(), (i as u64 + 1) * 10, Some(bucket), &events, false,
                    calculate_blooms, None, strip, seed, &memory,
                );
                tries.push(trie);
                fixtures.insert(key, fixture);
            }

            // Scan for place-a: skips Page 0, decodes Pages 1, 2, 3.
            let (pruned_rows, pruned_decodes, pruned_counts) = run_scan(
                &table, tries.clone(), fixtures.iter().map(|(k, f)| (k.clone(), PageFixture {
                    metadata: Arc::clone(&f.metadata), point: f.point.clone(), batches: f.batches.clone(),
                })).collect(),
                Some(COL_PLACE), LineageErasures::default(), scoped_vis(&[b"place-a"]),
                bounds, vec![], false, false,
            ).await;
            let (unpruned_rows, unpruned_decodes, _) = run_scan(
                &table, tries.clone(), fixtures.iter().map(|(k, f)| (k.clone(), PageFixture {
                    metadata: Arc::clone(&f.metadata), point: f.point.clone(), batches: f.batches.clone(),
                })).collect(),
                Some(COL_PLACE), LineageErasures::default(), scoped_vis(&[b"place-a"]),
                bounds, vec![], false, true,
            ).await;
            assert_eq!(pruned_rows.unwrap(), vec![(200, None), (300, None)]);
            assert_eq!(unpruned_rows.unwrap(), vec![(200, None), (300, None)]);
            assert_eq!(unpruned_decodes, 4);
            assert_eq!(pruned_decodes, 3, "blooms={calculate_blooms}: page 0 must be skipped before decode");
            assert_eq!(pruned_counts.pages_pruned, 1);
            assert_eq!(pruned_counts.pages_used, 3);

            // Scan for place-c (present on no page): skips Pages 0, 1, 2; only unsummarized Page 3 is decoded.
            let (none_rows, none_decodes, none_counts) = run_scan(
                &table, tries, fixtures,
                Some(COL_PLACE), LineageErasures::default(), scoped_vis(&[b"place-c"]),
                bounds, vec![], false, false,
            ).await;
            assert_eq!(none_rows.unwrap(), vec![]);
            assert_eq!(none_decodes, 1, "blooms={calculate_blooms}: only legacy unsummarized page 3 may be decoded");
            assert_eq!(none_counts.pages_pruned, 3);
            assert_eq!(none_counts.pages_used, 1);
        }
    }

    #[tokio::test]
    async fn bitemporal_shadowing_by_newer_hidden_put_delete_and_decision_visibility_match_unpruned_scans() {
        let seed = rtdb_keys::memory::stats_seed();
        let memory = MemoryBudget::new(8 << 20);
        let table = TableRef::new("app", "accounts");
        let iid = make_iid(0, 7);

        let clone_fixtures = |fixtures: &BTreeMap<TrieKey, PageFixture>| -> BTreeMap<TrieKey, PageFixture> {
            fixtures.iter().map(|(k, f)| (k.clone(), PageFixture {
                metadata: Arc::clone(&f.metadata), point: f.point.clone(), batches: f.batches.clone(),
            })).collect()
        };

        // 1. File 1 (system_from=10): alice [0, 100); File 2 (system_from=20): bob [50, 100).
        let k1 = TrieKey::l0_in(vec![], Version(1)).unwrap();
        let k2 = TrieKey::l0_in(vec![], Version(2)).unwrap();
        let (t1, f1) = build_single_page_fixture(
            k1.clone(), 10, None, &[put_event(iid, 10, (0, 100), b"alice", 1, &[])],
            false, true, None, false, seed, &memory,
        );
        let (t2, f2) = build_single_page_fixture(
            k2.clone(), 20, None, &[put_event(iid, 20, (50, 100), b"bob", 2, &[])],
            false, true, None, false, seed, &memory,
        );
        let tries = vec![t1, t2];
        let fixtures = BTreeMap::from([(k1, f1), (k2, f2)]);

        // 1a. At valid=[60, 61): bob MUST shadow alice -> 0 rows!
        let bounds_shadow = TemporalBounds {
            valid_time: Interval::from_micros(60, 61).unwrap(),
            system_time: Interval::from_micros(30, 31).unwrap(),
        };
        let (pruned, decodes, _) = run_scan(
            &table, tries.clone(), clone_fixtures(&fixtures), Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"alice"]), bounds_shadow, vec![], false, false,
        ).await;
        let (unpruned, _, _) = run_scan(
            &table, tries.clone(), clone_fixtures(&fixtures), Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"alice"]), bounds_shadow, vec![], false, true,
        ).await;
        assert_eq!(pruned.unwrap(), vec![]);
        assert_eq!(unpruned.unwrap(), vec![]);
        assert_eq!(decodes, 2, "newer hidden page must be retained as dependent to shadow older visible put");

        // 1b. At valid=[10, 11) WITHOUT _valid_to projection: bob [50, 100) does not overlap -> File 2 skipped!
        let bounds_early = TemporalBounds {
            valid_time: Interval::from_micros(10, 11).unwrap(),
            system_time: Interval::from_micros(30, 31).unwrap(),
        };
        let (pruned, decodes, counts) = run_scan(
            &table, tries.clone(), clone_fixtures(&fixtures), Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"alice"]), bounds_early, vec![], false, false,
        ).await;
        assert_eq!(pruned.unwrap(), vec![(1, None)]);
        assert_eq!(decodes, 1);
        assert_eq!(counts.pages_pruned, 1);

        // 1c. At valid=[10, 11) WITH _valid_to projected unclamped: bob [50, 100) MUST be retained to trim _valid_to to 50!
        let (pruned, decodes, _) = run_scan(
            &table, tries.clone(), clone_fixtures(&fixtures), Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"alice"]), bounds_early, vec![], true, false,
        ).await;
        let (unpruned, _, _) = run_scan(
            &table, tries.clone(), clone_fixtures(&fixtures), Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"alice"]), bounds_early, vec![], true, true,
        ).await;
        assert_eq!(pruned.unwrap(), vec![(1, Some(50))]);
        assert_eq!(unpruned.unwrap(), vec![(1, Some(50))]);
        assert_eq!(decodes, 2);

        // 1d. Reader charlie sees neither alice nor bob -> BOTH pages skipped before decompression!
        let (pruned, decodes, counts) = run_scan(
            &table, tries.clone(), clone_fixtures(&fixtures), Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"charlie"]), bounds_shadow, vec![], false, false,
        ).await;
        assert_eq!(pruned.unwrap(), vec![]);
        assert_eq!(decodes, 0);
        assert_eq!(counts.pages_pruned, 2);

        // 2. Older hidden page (system_from=10, bob) + newer visible page (system_from=20, alice):
        //    older hidden page CANNOT shadow newer visible page -> SKIPPED!
        let k_old = TrieKey::l0_in(vec![], Version(10)).unwrap();
        let k_new = TrieKey::l0_in(vec![], Version(20)).unwrap();
        let (t_old, f_old) = build_single_page_fixture(
            k_old.clone(), 30, None, &[put_event(iid, 10, (0, 100), b"bob", 10, &[])],
            false, true, None, false, seed, &memory,
        );
        let (t_new, f_new) = build_single_page_fixture(
            k_new.clone(), 40, None, &[put_event(iid, 20, (0, 100), b"alice", 20, &[])],
            false, true, None, false, seed, &memory,
        );
        let (pruned, decodes, counts) = run_scan(
            &table, vec![t_old, t_new], BTreeMap::from([(k_old, f_old), (k_new, f_new)]),
            Some(COL_PLACE), LineageErasures::default(), scoped_vis(&[b"alice"]),
            bounds_shadow, vec![], false, false,
        ).await;
        assert_eq!(pruned.unwrap(), vec![(20, None)]);
        assert_eq!(decodes, 1, "strictly older unreadable page must be skipped");
        assert_eq!(counts.pages_pruned, 1);

        // 3. Newer Delete page deletes older alice put; both skipped for charlie.
        let k_put = TrieKey::l0_in(vec![], Version(30)).unwrap();
        let k_del = TrieKey::l0_in(vec![], Version(31)).unwrap();
        let (t_put, f_put) = build_single_page_fixture(
            k_put.clone(), 50, None, &[put_event(iid, 10, (0, 100), b"alice", 1, &[])],
            false, true, None, false, seed, &memory,
        );
        let (t_del, f_del) = build_single_page_fixture(
            k_del.clone(), 60, None, &[delete_event(iid, 20, (0, 100))],
            false, true, None, false, seed, &memory,
        );
        let del_tries = vec![t_put, t_del];
        let del_fixtures = BTreeMap::from([(k_put, f_put), (k_del, f_del)]);
        let (alice_res, alice_decodes, _) = run_scan(
            &table, del_tries.clone(), clone_fixtures(&del_fixtures), Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"alice"]), bounds_shadow, vec![], false, false,
        ).await;
        assert_eq!(alice_res.unwrap(), vec![]);
        assert_eq!(alice_decodes, 2, "newer delete page must be retained for alice");
        let (charlie_res, charlie_decodes, charlie_counts) = run_scan(
            &table, del_tries, del_fixtures, Some(COL_PLACE), LineageErasures::default(),
            scoped_vis(&[b"charlie"]), bounds_shadow, vec![], false, false,
        ).await;
        assert_eq!(charlie_res.unwrap(), vec![]);
        assert_eq!(charlie_decodes, 0);
        assert_eq!(charlie_counts.pages_pruned, 2);

        // 4. Decision visibility MUST NOT skip unreadable pages: fails with ProtectedRowUnreadable.
        let k_bob = TrieKey::l0_in(vec![], Version(40)).unwrap();
        let (t_bob, f_bob) = build_single_page_fixture(
            k_bob.clone(), 70, None, &[put_event(iid, 10, (0, 100), b"bob", 9, &[])],
            false, true, None, false, seed, &memory,
        );
        let decision = StatementScope::from(ScopeFilter::scoped(ScopeGrant {
            read: BTreeSet::from([b"alice".to_vec()]),
            write: BTreeSet::new(),
        }).for_decision());
        let (dec_res, dec_decodes, _) = run_scan(
            &table, vec![t_bob], BTreeMap::from([(k_bob, f_bob)]), Some(COL_PLACE), LineageErasures::default(),
            decision, bounds_shadow, vec![], false, false,
        ).await;
        assert_eq!(dec_decodes, 1);
        assert_eq!(
            dec_res.unwrap_err().code,
            rtdb_value::error::Kind::Forbidden(rtdb_value::error::ForbiddenKind::ProtectedRowUnreadable).code(),
        );
    }

    #[tokio::test]
    async fn erasure_unit_and_rtdbdir3_zone_map_pruning_skips_closed_unit_and_disjoint_unit_pages_soundly() {
        let seed = rtdb_keys::memory::stats_seed();
        let memory = MemoryBudget::new(8 << 20);
        let table = TableRef::new("app", "records");
        let iid = make_iid(0, 1);
        let bounds = TemporalBounds {
            valid_time: Interval::from_micros(10, 11).unwrap(),
            system_time: Interval::from_micros(50, 51).unwrap(),
        };

        let clone_fixtures = |fixtures: &BTreeMap<TrieKey, PageFixture>| -> BTreeMap<TrieKey, PageFixture> {
            fixtures.iter().map(|(k, f)| (k.clone(), PageFixture {
                metadata: Arc::clone(&f.metadata), point: f.point.clone(), batches: f.batches.clone(),
            })).collect()
        };

        // 1. RTDBDIR3 closed-unit page: all rows bound to `unit-closed` and labeled `alice`.
        let mut closed_erasures = LineageErasures::default();
        closed_erasures.close_units([KeyId::of(b"unit-closed").0], Timestamp(40));

        let k_closed = TrieKey::l0_in(vec![], Version(2)).unwrap();
        let (t_closed, f_closed) = build_single_page_fixture(
            k_closed.clone(), 10, None,
            &[put_event(iid, 20, (0, 100), b"alice", 77, &[b"unit-closed"])],
            true, false, Some(Some(COL_PLACE)), false, seed, &memory,
        );
        assert!(f_closed.point.as_ref().unwrap().pages.zone_maps().is_some());

        // 1a. Under Restricted Query (`alice`): RTDBDIR3 zone map proves all rows belong to closed unit -> SKIPPED before decode!
        let (restricted_res, restricted_decodes, restricted_counts) = run_scan(
            &table, vec![t_closed.clone()], BTreeMap::from([(k_closed.clone(), PageFixture {
                metadata: Arc::clone(&f_closed.metadata), point: f_closed.point.clone(), batches: f_closed.batches.clone(),
            })]),
            Some(COL_PLACE), closed_erasures.clone(), scoped_vis(&[b"alice"]),
            bounds, vec![], false, false,
        ).await;
        assert_eq!(restricted_res.unwrap(), vec![]);
        assert_eq!(restricted_decodes, 0, "closed-unit RTDBDIR3 page must skip before decompression for restricted reader");
        assert_eq!(restricted_counts.pages_pruned, 1);

        // 1b. Under Unrestricted Query: MUST NOT skip closed-unit page -> raises ERASED_ASSERTION!
        let (unres_res, unres_decodes, _) = run_scan(
            &table, vec![t_closed.clone()], BTreeMap::from([(k_closed.clone(), PageFixture {
                metadata: Arc::clone(&f_closed.metadata), point: f_closed.point.clone(), batches: f_closed.batches.clone(),
            })]),
            Some(COL_PLACE), closed_erasures.clone(), StatementScope::from(ScopeFilter::Unrestricted),
            bounds, vec![], false, false,
        ).await;
        assert_eq!(unres_decodes, 1);
        assert_eq!(unres_res.unwrap_err().code, rtdb_fold_core::errors::ERASED_ASSERTION);

        // 1c. Older open-unit `alice` page (system_from=10) shadowed by newer closed-unit `alice` page (system_from=20):
        //     under restricted query, newer closed-unit page MUST be retained in dependent so it shadows older put!
        let k_open = TrieKey::l0_in(vec![], Version(1)).unwrap();
        let (t_open, f_open) = build_single_page_fixture(
            k_open.clone(), 20, None,
            &[put_event(iid, 10, (0, 100), b"alice", 55, &[b"unit-open"])],
            true, false, Some(Some(COL_PLACE)), false, seed, &memory,
        );
        let shadow_tries = vec![t_open, t_closed];
        let shadow_fixtures = BTreeMap::from([(k_open, f_open), (k_closed, f_closed)]);
        let (pruned_shadow, decodes_shadow, _) = run_scan(
            &table, shadow_tries.clone(), clone_fixtures(&shadow_fixtures),
            Some(COL_PLACE), closed_erasures.clone(), scoped_vis(&[b"alice"]),
            bounds, vec![], false, false,
        ).await;
        let (unpruned_shadow, _, _) = run_scan(
            &table, shadow_tries, shadow_fixtures,
            Some(COL_PLACE), closed_erasures, scoped_vis(&[b"alice"]),
            bounds, vec![], false, true,
        ).await;
        assert_eq!(pruned_shadow.unwrap(), vec![]);
        assert_eq!(unpruned_shadow.unwrap(), vec![]);
        assert_eq!(decodes_shadow, 2);

        // 2. Explicit `_units = [b"unit-y"]` predicate prunes disjoint `_units = [b"unit-x"]` page before decode!
        let kx = TrieKey::new(1, None, vec![0], Version(1)).unwrap();
        let ky = TrieKey::new(1, None, vec![1], Version(1)).unwrap();
        let (tx, fx) = build_single_page_fixture(
            kx.clone(), 30, Some(0),
            &[put_event(make_iid(0, 1), 10, (0, 100), b"alice", 11, &[b"unit-x"])],
            true, true, Some(None), false, seed, &memory,
        );
        let (ty, fy) = build_single_page_fixture(
            ky.clone(), 40, Some(1),
            &[put_event(make_iid(1, 1), 10, (0, 100), b"alice", 22, &[b"unit-y"])],
            true, true, Some(None), false, seed, &memory,
        );
        let units_pred = Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(Expr::Column {
                id: ColumnId(2),
                data_type: LogicalType::List { kind: ListKind::List, element: Box::new(LogicalType::Scalar(ScalarType::Binary)) },
            }),
            right: Box::new(Expr::Literal(Value::list(vec![Value::Binary(b"unit-y".to_vec())]))),
        };
        let (unit_rows, unit_decodes, unit_counts) = run_scan(
            &table, vec![tx, ty], BTreeMap::from([(kx, fx), (ky, fy)]),
            None, LineageErasures::default(), StatementScope::from(ScopeFilter::Unrestricted),
            bounds, vec![units_pred], false, false,
        ).await;
        assert_eq!(unit_rows.unwrap(), vec![(22, None)]);
        assert_eq!(unit_decodes, 1, "page with disjoint _units must be skipped before decompression");
        assert_eq!(unit_counts.pages_pruned, 1);
    }

    #[tokio::test]
    async fn randomized_bitemporal_visibility_scans_have_zero_false_negatives_and_match_unpruned_scans() {
        let seed = rtdb_keys::memory::stats_seed();
        let table = TableRef::new("app", "randomized");
        let places: [&[u8]; 4] = [b"p0", b"p1", b"p2", b"p3"];
        let mut rng: u64 = 0xD1A7_E501_2026_5EED;
        let mut next = || -> u64 {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            rng
        };

        let mut total_pages_pruned = 0u64;
        for trial in 0..60 {
            let memory = MemoryBudget::new(8 << 20);
            let blooms = (trial % 2) == 0;
            let num_files = (next() % 3) as usize + 2;
            let mut tries = Vec::new();
            let mut fixtures = BTreeMap::new();
            for f in 0..num_files {
                let sys = (f as i64 + 1) * 10;
                let bucket = (next() % 2) as u8;
                let n_events = (next() % 3) as usize + 1;
                let mut events = Vec::new();
                for _ in 0..n_events {
                    let iid = make_iid(bucket, (next() % 3) as u8 + 1);
                    let vf = (next() % 60) as i64;
                    let vt = vf + (next() % 40) as i64 + 1;
                    match next() % 6 {
                        0 => events.push(delete_event(iid, sys, (vf, vt))),
                        1 => events.push(redacted_event(iid, sys, (vf, vt))),
                        _ => {
                            let place = places[(next() % places.len() as u64) as usize];
                            let val = (next() % 1000) as i64;
                            events.push(put_event(iid, sys, (vf, vt), place, val, &[]));
                        }
                    }
                }
                // Deduplicate identical (iid, system_from) within one file for valid page ordering.
                events.sort_by(|a, b| a.iid.cmp(&b.iid));
                events.dedup_by(|a, b| a.iid == b.iid);
                let key = TrieKey::l0_in(vec![], Version(f as u64 + 1)).unwrap();
                let (trie, fixture) = build_single_page_fixture(
                    key.clone(), (f as u64 + 1) * 10, Some(bucket), &events,
                    false, blooms, None, false, seed, &memory,
                );
                tries.push(trie);
                fixtures.insert(key, fixture);
            }

            let allow_count = (next() % 3) as usize;
            let mut allowed = Vec::new();
            for _ in 0..allow_count {
                allowed.push(places[(next() % places.len() as u64) as usize]);
            }
            let vis = scoped_vis(&allowed);
            let qv = (next() % 80) as i64;
            let qs = ((next() % num_files as u64) as i64 + 1) * 10 + 5;
            let bounds = TemporalBounds {
                valid_time: Interval::from_micros(qv, qv + 1).unwrap(),
                system_time: Interval::from_micros(qs, qs + 1).unwrap(),
            };
            let project_valid_to = (next() % 2) == 0;

            let fixtures_copy: BTreeMap<TrieKey, PageFixture> = fixtures.iter().map(|(k, f)| (k.clone(), PageFixture {
                metadata: Arc::clone(&f.metadata), point: f.point.clone(), batches: f.batches.clone(),
            })).collect();
            let (pruned, _, counts) = run_scan(
                &table, tries.clone(), fixtures, Some(COL_PLACE), LineageErasures::default(),
                vis.clone(), bounds, vec![], project_valid_to, false,
            ).await;
            let (unpruned, _, _) = run_scan(
                &table, tries, fixtures_copy, Some(COL_PLACE), LineageErasures::default(),
                vis, bounds, vec![], project_valid_to, true,
            ).await;
            assert_eq!(pruned.unwrap(), unpruned.unwrap(), "trial {trial} mismatch!");
            total_pages_pruned += counts.pages_pruned;
        }
        assert!(total_pages_pruned > 0, "randomized sweep must exercise pruning");
    }
}
