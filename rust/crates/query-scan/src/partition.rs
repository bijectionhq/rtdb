use std::{collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque}, ops::ControlFlow, sync::Arc};

use arrow_array::{Array, builder::Float64Builder};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Field as ArrowField};
use async_trait::async_trait;
use futures::StreamExt;
use rtdb_columnar::{BufferIdentity, MemoryBudget, MemoryReservation, arrow_flow};
use rtdb_fold::{inventory::{CatalogTrie, TrieState}, live::{IndexBatch, LiveTable, LocatedRows, RowSource}};
use rtdb_fold::temporal::{HistoryResolver, ResolvedRow, basis::Basis, repr::{PointCell as AsOfResolver, covers_history}};
use rtdb_format::{data::PutText, metadata::{LeafStatistics, MetadataNode, iid_path::{MAX_IID_DEPTH, path_range}}};
use rtdb_format::trie::{PageSummary, PruningOptions, TemporalSummary, select_pages_from_iter, select_pages_with_scratch};
use rtdb_fold::snapshot::Snapshot;
use rtdb_keys::storage::cache::{BufferPool, CacheLease};
use rtdb_plan::{Expr, Field, OwnedPage, PageBuilder, QualifiedTable, Scan, ScanCounts, Schema, TemporalFilter};
use rtdb_query_columnar::{BatchCursor, BatchWork, BoxBatchCursor, Column, ColumnBatch, PredicateSelection};
use rtdb_types::{ARCHIVE_TX_FROM, ARCHIVE_TX_TO, Anomaly, EventHeader, EventOp, Iid, Interval, Result, StatsSeed, TableRef, TemporalBounds, Timestamp, Value};
use rtdb_types::object_keys::TrieKey;

use crate::{invalid, CandidateIids, CandidateScores, Head, LiveSearchTerms, MatchAnswers, OpenedRange, PageRange, PageTest, RangeFile,
    RangePageRead, RangeReadBatch, SCAN_LOOK_AHEAD_TASKS, ScanPage, ScanSource, ScanTask, ScanTaskPlan,
    check_page_order, file_iid_range, gather, gather_with_funded_columns, history_column, may_satisfy_not_null,
    page_temporal, resolved_match_column, resolved_text, summarize_headers};

const SCAN_BATCH_PAGES: usize = 4;

/// A scan selecting fewer IIDs than a leaf's rows over this locates only those IIDs' rows of the leaf rather than all of them.
const LOCATED_IID_FRACTION: usize = 8;

pub trait IidProbe {
    fn matches(&mut self, iid: Iid) -> bool;
}

pub trait PartitionNarrowing: Clone + Send + Sync {
    fn path_matches(&self, schema: &[Field], lower: Iid, upper: Iid, canonical: bool) -> bool;
    fn page_matches(&self, schema: &[Field], columns: &LeafStatistics<'_>, seed: StatsSeed, memory: &Arc<MemoryBudget>) -> Result<bool>;
    fn sorted_iid_probe(&self, schema: &[Field], canonical: bool, lower: Iid) -> Option<impl IidProbe>;
}

pub trait PartitionFilter: Send + Sync {
    fn schema(&self) -> &Schema;
}

#[async_trait]
pub trait PartitionWork: BatchWork + Clone + Send + 'static {
    type Narrowing: PartitionNarrowing;
    type Filter: PartitionFilter;

    fn source_for(&self, database: &str, storage: &Arc<BufferPool>) -> Result<Arc<dyn ScanSource>>;
    fn spatial_refinement(&self) -> bool;
    fn bypass_temporal_pruning(&self) -> bool;
    fn observes_operators(&self) -> bool;
    fn admits_range_event_positions(&self, table: &QualifiedTable) -> bool;
    fn admits_archive_history(&self, table: &QualifiedTable) -> bool;
    fn admitted_basis(&self, database: &str, upper: Timestamp) -> Result<Option<Basis>>;
    async fn evaluate_constant(&self, expression: &Expr) -> Result<Value>;
    async fn select_filter(&self, filter: &Self::Filter, input: &ColumnBatch) -> Result<PredicateSelection>;
    async fn open_retained_metadata_scan(&self, snapshot: &Snapshot, storage: &Arc<BufferPool>,
        qualified: QualifiedTable, iids: Option<BTreeSet<Iid>>, names: &[&str], valid_time: TemporalFilter,
    ) -> Result<Option<BoxBatchCursor>>;
}

pub fn projects_retained_metadata(scan: &Scan) -> bool {
    scan.table.name.table == TableRef::new("xt", "txs")
        && scan.columns.iter().any(|field| field.name == "user_metadata")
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

struct ScanReadAhead {
    next_index: usize,
    batch: RangeReadBatch,
}

/// The events of `keys`, or of every entity, in one primary trie, read from the data pages whose metadata path covers them.
/// `None` once more than `max_rows` rows would be inspected.
#[derive(Default)]
struct FileDescriptors {
    entries: Vec<Box<dyn RangeFile>>,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl FileDescriptors {
    fn admit(&mut self, count: usize, descriptor_bytes: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self._reservation.is_some() { return Ok(()); }
        let bytes = count.checked_mul(descriptor_bytes)
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(|| invalid("scan-file-size", "Scan file descriptor capacity exceeds addressable memory"))?;
        let reservation = memory.reserve(bytes)?;
        self.entries.try_reserve_exact(count).map_err(|error| invalid("scan-file-size", error))?;
        self._reservation = Some(reservation);
        Ok(())
    }
}

/// A file page carries its trie's fork cap, if the file is a fork ancestor's: the scan skips its events above it.
pub enum PageSource { Live { table: Arc<LiveTable>, rows: Arc<LocatedRows> }, File { file: usize, page: usize, trie: Arc<TrieKey>, cap: Option<Timestamp> } }
pub struct Page { pub lower: Iid, pub upper: Iid, pub priority: usize, pub source: PageSource, summary: PageSummary, content_matches: bool }

#[derive(Default)]
struct PageDescriptors {
    entries: Vec<Page>,
    capacity: usize,
    _reservation: Option<Arc<MemoryReservation>>,
}

impl PageDescriptors {
    fn push(&mut self, page: Page, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.entries.len() == self.capacity {
            let size_error = || invalid("scan-page-size", "Scan page descriptor capacity exceeds addressable memory");
            let capacity = self.capacity.checked_mul(2).ok_or_else(size_error)?.max(1);
            let bytes = capacity.checked_mul(std::mem::size_of::<Page>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let reservation = memory.reserve(bytes)?;
            self.entries.try_reserve_exact(capacity - self.entries.len()).map_err(|error| invalid("scan-page-size", error))?;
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
            let size_error = || invalid("scan-metadata-size", "Scan metadata traversal capacity exceeds addressable memory");
            let capacity = self.capacity.checked_mul(2).ok_or_else(size_error)?.max(1);
            let bytes = capacity.checked_mul(std::mem::size_of::<MetadataVisit>())
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
            let reservation = memory.reserve(bytes)?;
            self.entries.try_reserve_exact(capacity - self.entries.len()).map_err(|error| invalid("scan-metadata-size", error))?;
            self.capacity = capacity;
            self._reservation = Some(reservation);
        }
        self.entries.push(visit);
        Ok(())
    }
}

fn summary_bytes(count: usize) -> Result<usize> {
    count.checked_mul(std::mem::size_of::<PageSummary>()).and_then(|bytes| bytes.checked_add(256))
        .ok_or_else(|| invalid("scan-summary-size", "Scan summary capacity exceeds addressable memory"))
}

/// A loaded page's rows.
/// `Absent` is a file page whose key is lost and which the read law explains: it holds no row.
enum ActiveRows { Live { table: Arc<LiveTable>, rows: Arc<LocatedRows> }, File(Arc<IndexBatch>), Absent }
struct LoadedPage { rows: ActiveRows, deferred: bool, _reservation: Arc<MemoryReservation>, _charge: Option<Arc<MemoryReservation>> }
impl ActiveRows {
    fn len(&self) -> usize { match self { Self::Live { rows, .. } => rows.located.len(), Self::File(batch) => batch.len(), Self::Absent => 0 } }
    fn row(&self, index: usize) -> Result<RowSource> {
        match self {
            Self::Live { table, rows } => table.row_at(rows.located[index]),
            Self::File(batch) => Ok(RowSource { batch: Arc::clone(batch), row: index }),
            Self::Absent => Err(absent_row()),
        }
    }
    /// The batch holding row `index`, the slot that names it within this page, and the row's position in it.
    fn batch(&self, index: usize) -> Result<(usize, &Arc<IndexBatch>, u32)> {
        match self {
            Self::Live { table, rows } => { let at = rows.located[index]; let (batch, row) = table.batch_at(at)?; Ok((at.0 as usize, batch, row)) }
            Self::File(batch) => Ok((0, batch, u32::try_from(index).map_err(|_| invalid("page-size", "A page row exceeds u32 addressing"))?)),
            Self::Absent => Err(absent_row()),
        }
    }
    fn header(&self, index: usize) -> Result<EventHeader> {
        match self { Self::Live { rows, .. } => Ok(rows.headers[index]), Self::File(batch) => batch.header(index), Self::Absent => Err(absent_row()) }
    }
    fn after_iid(&self, head: Head, upper: Iid) -> Result<Option<Head>> {
        let start = head.ordinal + 1;
        for ordinal in start..self.len().min(start.saturating_add(2)) {
            let header = self.header(ordinal)?;
            if header.iid > head.header.iid {
                return Ok((header.iid <= upper).then_some(Head { header, ordinal, ..head }));
            }
        }
        let low = self.seek(start.saturating_add(2).min(self.len()), |header| header.iid <= head.header.iid)?;
        if low == self.len() { return Ok(None); }
        let header = self.header(low)?;
        Ok((header.iid <= upper).then_some(Head { header, ordinal: low, ..head }))
    }

    fn seek(&self, mut low: usize, before: impl Fn(EventHeader) -> bool) -> Result<usize> {
        let mut high = self.len();
        while low < high {
            let middle = (low + high) / 2;
            if before(self.header(middle)?) { low = middle + 1; }
            else { high = middle; }
        }
        Ok(low)
    }
}
fn absent_row() -> Anomaly { invalid("absent-page", "A page the read law reads as absent holds no row") }

fn skip_entity(mut next: Option<Head>, heads: &mut BinaryHeap<Head>, active: &[&ActiveRows], iid: Iid, upper: Iid) -> Result<Option<Head>> {
    while let Some(pending) = next.filter(|pending| pending.header.iid == iid) {
        if let Some(following) = active[pending.active].after_iid(pending, upper)? {
            heads.push(following);
        }
        next = heads.pop();
    }
    Ok(next)
}

#[derive(Clone)]
pub struct RankProjection {
    pub output: rtdb_plan::ColumnId,
    pub source: String,
    pub scorer: Option<Arc<rtdb_text::Scorer>>,
    pub verified: Option<CandidateScores>,
    pub live: Option<Arc<dyn LiveSearchTerms>>,
}

pub struct ScanMatch {
    pub query: Option<Arc<rtdb_text::Query>>,
    pub files: Option<MatchAnswers>,
    pub live: Option<Arc<dyn LiveSearchTerms>>,
}

pub struct ResolvedScanTask {
    pub selected: Vec<usize>,
    pub groups: Vec<Vec<ResolvedRow<(u32, u32)>>>,
    pub batches: Vec<Arc<IndexBatch>>,
    file_pages: Vec<Option<ScanFilePage>>,
    reservation: Arc<MemoryReservation>,
    _group_reservations: Vec<Arc<MemoryReservation>>,
}

#[derive(Clone, Copy)]
struct ScanFilePage {
    file: usize,
    page: usize,
    deferred: bool,
}

struct FilteredScan<F> {
    filter: Arc<F>,
    pending: Option<(ResolvedScanTask, usize)>,
    projection_samples: u8,
    output_reads: u8,
}

impl<F: PartitionFilter> FilteredScan<F> {
    fn new(filter: Arc<F>) -> Self {
        Self { filter, pending: None, projection_samples: 0, output_reads: 0 }
    }

    async fn next_batch<W: PartitionWork<Filter = F>>(&mut self, scan: &mut PartitionScan<W>) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        loop {
            scan.read.execution.check_cancelled()?;
            let (mut task, mut group) = match self.pending.take() {
                Some(pending) => pending,
                None => {
                    let project_first = self.projection_samples < 4 || self.output_reads < 3;
                    let Some(task) = scan.next_resolved_task(project_first.then_some(self.filter.schema())).await? else { return Ok(None); };
                    (task, 0)
                }
            };
            while let Some(rows) = task.groups.get_mut(group) {
                let mut rows = std::mem::take(rows);
                let page = task.selected[group];
                group += 1;
                if rows.is_empty() { continue; }
                let filter = &self.filter;
                let memory = scan.read.execution.memory();
                let input = gather(&rows, &task.batches, filter.schema().fields(), memory, |_| Ok(None))?;
                let selection = scan.read.execution.select_filter(filter, &input).await?;
                selection.validate_len(rows.len())?;
                scan.read.execution.check_cancelled()?;
                if self.projection_samples < 4 && rows.iter().any(|row| {
                    task.file_pages.get(row.source.0 as usize).and_then(|page| *page).is_some_and(|page| page.deferred)
                }) {
                    self.projection_samples += 1;
                    self.output_reads += u8::from(!selection.is_empty());
                }
                if selection.is_empty() { continue; }
                let predicate_page = if selection.is_all() {
                    Some(input)
                } else {
                    drop(input);
                    let mut row = 0;
                    rows.retain(|_| {
                        let keep = selection.contains(row);
                        row += 1;
                        keep
                    });
                    None
                };
                drop(selection);
                scan.materialize_output(&rows, &mut task).await?;
                let output = scan.gather_group(page, &rows, &task.batches, true,
                    predicate_page.as_ref().map(|input| (filter.schema(), input))).await?;
                self.pending = Some((task, group));
                return Ok(Some(output));
            }
        }
    }
}

#[derive(Clone, Copy, Default)]
pub struct ProjectionEvidence {
    pub decoded_bytes: u64,
    pub gathered_bytes: u64,
    pub selected_rows: u64,
}

impl ProjectionEvidence {
    pub fn add(&mut self, other: Self) {
        self.decoded_bytes = self.decoded_bytes.saturating_add(other.decoded_bytes);
        self.gathered_bytes = self.gathered_bytes.saturating_add(other.gathered_bytes);
        self.selected_rows = self.selected_rows.saturating_add(other.selected_rows);
    }

    pub fn decoded(&mut self, batch: &arrow_array::RecordBatch) {
        for column in batch.columns() {
            visit_arrow_buffers(&column.to_data(), &mut |buffer| {
                self.decoded_bytes = self.decoded_bytes.saturating_add(buffer.len() as u64);
            });
        }
    }
}

fn visit_arrow_buffers(data: &arrow_data::ArrayData, visit: &mut impl FnMut(&Buffer)) {
    for buffer in data.buffers().iter().chain(data.nulls().map(arrow_buffer::NullBuffer::buffer)) {
        visit(buffer);
    }
    for child in data.child_data() {
        visit_arrow_buffers(child, visit);
    }
}

/// What one partition's scan reads, fixed when it opens.
#[derive(Clone)]
pub struct PartitionRead<W: PartitionWork> {
    pub snapshot: Snapshot,
    pub storage: Arc<BufferPool>,
    pub scan: Scan,
    pub execution: W,
    pub bounds: TemporalBounds,
    pub pushdowns: Option<W::Narrowing>,
    pub canonical_entity_iids: bool,
    /// The inclusive IID range the scan is confined to, by its fragment's prefix and its `_id` range predicates; every IID, otherwise.
    pub confined: Option<(Iid, Iid)>,
}

pub struct PartitionScan<W: PartitionWork> {
    read: PartitionRead<W>,
    initialized: bool,
    files: FileDescriptors,
    pages: PageDescriptors,
    tasks: Option<ScanTaskPlan>,
    read_ahead: Option<ScanReadAhead>,
    loaded: BTreeMap<usize, LoadedPage>,
    output: VecDeque<rtdb_query_columnar::ColumnBatch>,
    output_reservation: Option<Arc<MemoryReservation>>,
    filter: Option<FilteredScan<W::Filter>>,
    pub evidence: Option<ProjectionEvidence>,
    pub counts: ScanCounts,
    observe_join_iids: bool,
    /// Parallel to the scan's matches: the query (`None` where it is null, so MATCH is too), and an accelerator's answers for some of the partition's data files.
    matches: Vec<ScanMatch>,
    ranking: Option<RankProjection>,
    candidate_iids: Option<CandidateIids>,
    /// Parallel to the scan's columns: the match each evaluates, if any.
    slots: Vec<Option<usize>>,
    metadata_time: Option<Option<Value>>,
}

impl<W: PartitionWork> PartitionScan<W> {
    pub fn new(read: PartitionRead<W>) -> Self {
        let slots = vec![None; read.scan.columns.len()];
        let observe_join_iids = read.pushdowns.is_some() && read.execution.observes_operators();
        Self { read, matches: Vec::new(), ranking: None, candidate_iids: None, slots, metadata_time: None, initialized: false, files: FileDescriptors::default(), pages: PageDescriptors::default(), tasks: None, read_ahead: None, loaded: BTreeMap::new(),
            output: VecDeque::new(), output_reservation: None, filter: None, evidence: None, counts: ScanCounts::default(), observe_join_iids }
    }
    pub fn projected(mut self, matches: Vec<ScanMatch>, ranking: Option<RankProjection>,
        candidates: Option<CandidateIids>, slots: Vec<Option<usize>>, observe: bool, observe_join_iids: bool) -> Self {
        self.matches = matches;
        self.ranking = ranking;
        self.candidate_iids = candidates;
        self.slots = slots;
        self.evidence = observe.then(ProjectionEvidence::default);
        self.observe_join_iids = observe_join_iids;
        self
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
impl<W: PartitionWork> BatchCursor for PartitionScan<W> {
    async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> { PartitionScan::next_batch(self).await }
}

pub fn projects_archive_history(scan: &Scan) -> bool {
    scan.columns.iter().any(|field| matches!(field.name.as_str(), ARCHIVE_TX_FROM | ARCHIVE_TX_TO))
}

fn scan_put_columns(scan: &Scan, ranking: &Option<RankProjection>) -> Vec<String> {
    scan.columns.iter().map(|field| &field.name)
        .chain(scan.matches.iter().map(|matched| &matched.column))
        .chain(ranking.iter().map(|rank| &rank.source)).cloned().collect()
}

impl<W: PartitionWork> PartitionScan<W> {
    pub fn can_filter_before_gather(&self) -> bool {
        self.read.scan.matches.is_empty() && self.read.scan.top_k.is_none() && self.read.scan.ordered_top_k.is_none()
            && !projects_archive_history(&self.read.scan)
            && !projects_retained_metadata(&self.read.scan)
            && !self.read.execution.admits_range_event_positions(&self.read.scan.table.name)
    }

    pub fn bounds(&self) -> TemporalBounds { self.read.bounds }

    pub fn clear_candidates(&mut self) {
        self.candidate_iids = None;
    }

    pub fn reset_candidates(&mut self, candidates: CandidateIids) {
        debug_assert!(self.loaded.is_empty() && self.output.is_empty());
        self.candidate_iids = Some(candidates);
        self.initialized = false;
        self.files = FileDescriptors::default();
        self.pages = PageDescriptors::default();
        self.tasks = None;
        self.read_ahead = None;
    }

    fn pruning(&self) -> PruningOptions {
        let iid = match &self.candidate_iids {
            Some(iids) if iids.len() == 1 => iids.iter().next(),
            _ => self.read.scan.iids.as_ref().filter(|iids| iids.len() == 1).and_then(|iids| iids.first().copied()),
        };
        PruningOptions { bounds: self.read.bounds, projects_temporal_columns: self.read.scan.columns.iter().any(|field| matches!(field.name.as_str(), "_valid_from" | "_valid_to" | "_system_from" | "_system_to")),
            clamp_valid_time: self.read.scan.clamp_valid_time,
            bypass_temporal_pruning: self.read.execution.bypass_temporal_pruning()
                || projects_archive_history(&self.read.scan),
            iid }
    }
    fn path_matches(&self, lower: Iid, upper: Iid) -> bool {
        if self.read.confined.is_some_and(|(first, last)| upper < first || last < lower) { return false; }
        if let Some(iids) = &self.candidate_iids { return iids.intersects(lower, upper); }
        match &self.read.scan.iids {
            Some(iids) => iids.range(lower..=upper).next().is_some(),
            None => self.read.pushdowns.as_ref().is_none_or(|filters| filters.path_matches(&self.read.scan.columns, lower, upper, self.read.canonical_entity_iids)),
        }
    }
    pub async fn initialize(&mut self) -> Result<()> {
        self.read.execution.check_cancelled()?;
        if self.candidate_iids.as_ref().is_some_and(CandidateIids::is_empty)
            || self.read.scan.iids.as_ref().is_some_and(BTreeSet::is_empty) || self.read.bounds.valid_time.is_empty() || self.read.bounds.system_time.is_empty() {
            self.initialized = true;
            return Ok(());
        }
        let execution = &self.read.execution;
        let page_test = PageTest::for_scan(&self.read.scan, self.read.snapshot.stats_seed(), |expression| async move {
            execution.evaluate_constant(expression).await
        }).await?;
        let table = &self.read.scan.table.name.table;
        let catalog = self.read.snapshot.trie_catalog();
        // A trie without rows has no temporal bounds to record, and a candidate without bounds stops the selection below
        // from pruning any other: compaction writes such a current trie whenever every row it merges has a finite recency.
        let candidate = |trie: &CatalogTrie| trie.state == TrieState::Live
            && !trie.metadata.as_ref().is_some_and(|metadata| metadata.row_count == Some(0));
        let current_tries = || catalog.iter_tries(table).filter(|trie| candidate(trie));
        let trie_count = current_tries().count();
        let candidate_reservation = if trie_count == 0 { None } else {
            let bytes = trie_count.checked_mul(std::mem::size_of::<&CatalogTrie>()).and_then(|bytes| bytes.checked_add(256))
                .ok_or_else(|| invalid("scan-candidate-size", "Scan trie candidate capacity exceeds addressable memory"))?;
            Some(self.read.execution.memory().reserve(bytes)?)
        };
        let mut tries = Vec::new();
        tries.try_reserve_exact(trie_count).map_err(|error| invalid("scan-candidate-size", error))?;
        tries.extend(current_tries());
        tries.sort_unstable_by(|left, right| right.key.through().cmp(&left.key.through()).then_with(|| left.key.cmp(&right.key)));
        let memory = self.read.execution.memory();
        let mut summary_reservation = if tries.is_empty() { None } else { Some(memory.reserve(summary_bytes(tries.len())?)?) };
        let mut combined = Vec::new();
        combined.try_reserve_exact(tries.len()).map_err(|error| invalid("scan-summary-size", error))?;
        for (index, trie) in tries.iter().enumerate() {
            let temporal = trie.metadata.as_ref().and_then(|metadata| metadata.temporal_metadata.as_ref()).map(|metadata| TemporalSummary {
                min_valid_from: Timestamp(metadata.min_valid_from.unwrap_or(i64::MIN)), max_valid_to: Timestamp(metadata.max_valid_to.unwrap_or(i64::MAX)),
                min_system_from: Timestamp(metadata.min_system_from.unwrap_or(i64::MIN)), max_system_from: Timestamp(metadata.max_system_from.unwrap_or(i64::MAX)),
            });
            // A capped file's recency counts the versions its hidden events closed, which the fork still reads as open:
            // without a recency, the selection prunes nothing by time.
            let trie_recency = if trie.fork_cap.is_some() { None } else { Some(recency(trie.key.recency())?) };
            combined.push(PageSummary { page_index: u32::try_from(index).map_err(|error| invalid("file-count", error))?, temporal,
                recency: trie_recency, iid_range: Some(file_iid_range(trie)?), iid_filter: None });
        }
        let slug = self.read.snapshot.table_entry(table).map(|entry| entry.slug.clone());
        let mut pages = PageDescriptors::default();
        let mut live_segment_count = 0;
        for segment in self.read.snapshot.iter_segments(table) {
            let priority = live_segment_count;
            live_segment_count += 1;
            segment.trie().try_visit_leaves(|leaf| {
                if leaf.is_empty() { return Ok(()); }
                let (lower, upper) = path_range(leaf.path().as_slice())?;
                if !self.path_matches(lower, upper) { return Ok(()); }
                let rows = if let Some(iids) = self.read.scan.iids.as_ref()
                    .filter(|iids| self.candidate_iids.is_none() && iids.len().saturating_mul(LOCATED_IID_FRACTION) < leaf.len())
                {
                    // The merge drops rows of other IIDs, so the page never needs them located; a page left with no rows
                    // contributes nothing, and an empty summary would stop the file pages' pruning.
                    let rows = segment.located_rows_of(leaf, iids, self.read.execution.memory())?;
                    if rows.located.is_empty() { return Ok(()); }
                    rows
                } else {
                    segment.located_rows(leaf)?
                };
                let temporal = summarize_headers(rows.headers.iter().copied());
                pages.push(Page { lower, upper, priority, source: PageSource::Live { table: Arc::clone(segment), rows }, content_matches: true,
                    summary: PageSummary { page_index: 0, temporal, recency: Some(Timestamp::MAX), iid_range: Some((lower, upper)), iid_filter: None } }, self.read.execution.memory())
            })?;
        }
        let live_count = pages.entries.len();
        if live_count != 0 {
            let count = tries.len().checked_add(live_count).ok_or_else(|| invalid("page-count", "Candidate count overflow"))?;
            let reservation = memory.reserve(summary_bytes(count)?)?;
            combined.try_reserve_exact(live_count).map_err(|error| invalid("scan-summary-size", error))?;
            summary_reservation = Some(reservation);
        }
        for (index, page) in pages.entries.iter().enumerate() {
            let mut summary = page.summary.clone();
            summary.page_index = u32::try_from(tries.len().checked_add(index).ok_or_else(|| invalid("page-count", "Candidate count overflow"))?).map_err(|error| invalid("page-count", error))?;
            combined.push(summary);
        }
        let (selected, selected_reservation) = {
            let count = combined.len();
            let _selector_reservation = if count == 0 { None } else {
                let bytes = count.checked_mul(std::mem::size_of::<&PageSummary>()).and_then(|bytes| bytes.checked_add(256))
                    .and_then(|bytes| bytes.checked_mul(3))
                    .ok_or_else(|| invalid("scan-selector-size", "Scan selector capacity exceeds addressable memory"))?;
                Some(memory.reserve(bytes)?)
            };
            let references = || -> Result<_> {
                let mut entries = Vec::new();
                entries.try_reserve_exact(count).map_err(|error| invalid("scan-selector-size", error))?;
                Ok(entries)
            };
            let mut eligible = references()?;
            let mut emitted = references()?;
            let mut dependent = references()?;
            select_pages_with_scratch(&combined, self.pruning(), |_| true, &mut eligible, &mut emitted, &mut dependent);
            emitted.retain(|summary| summary.iid_range.is_none_or(|(lower, upper)| self.path_matches(lower, upper))
                && (summary.page_index as usize) < tries.len());
            let count = emitted.len();
            let selected_reservation = if count == 0 { None } else {
                let bytes = count.checked_mul(std::mem::size_of::<usize>()).and_then(|bytes| bytes.checked_add(256))
                    .ok_or_else(|| invalid("scan-selected-file-size", "Selected scan index capacity exceeds addressable memory"))?;
                Some(memory.reserve(bytes)?)
            };
            let mut selected = Vec::new();
            selected.try_reserve_exact(count).map_err(|error| invalid("scan-selected-file-size", error))?;
            selected.extend(emitted.iter().map(|summary| summary.page_index as usize));
            (selected, selected_reservation)
        };
        drop(combined);
        drop(summary_reservation);
        let file_count = selected.len();
        self.counts.files_pruned = (tries.len() - file_count) as u64;
        self.counts.files_used = file_count as u64;
        let mut files = FileDescriptors::default();
        for index in selected {
            let trie = &tries[index];
            let (lower, upper) = path_range(trie.key.part())?;
            if !self.path_matches(lower, upper) { continue; }
            let slug = slug.as_ref().ok_or_else(|| invalid("missing-table-slug", "Persisted trie has no recorded table registry entry"))?;
            let source = self.read.execution.source_for(&self.read.scan.table.name.database, &self.read.storage)?;
            let memory = self.read.execution.memory();
            let OpenedRange { metadata, file: reader } = source.open_range(slug, trie, memory,
                &mut |descriptor_bytes| files.admit(file_count, descriptor_bytes, memory)).await?;
            let file = files.entries.len();
            files.entries.push(reader);
            let metadata = &metadata.file;
            let trie_recency = recency(trie.key.recency())?;
            let trie_key = Arc::new(trie.key.clone());
            let memory = self.read.execution.memory();
            let mut pending = MetadataStack::default();
            if let Some(node) = metadata.root_index() {
                pending.push(MetadataVisit { node, path: [0; MAX_IID_DEPTH], depth: 0, recency: trie_recency }, memory)?;
            }
            while let Some(visit) = pending.entries.pop() {
                self.read.execution.check_cancelled()?;
                let path = visit.path.get(..visit.depth)
                    .ok_or_else(|| invalid("iid-path", "Trie path exceeds 64 base-four buckets"))?;
                let (lower, upper) = path_range(path)?;
                if !self.path_matches(lower, upper) { continue; }
                match &metadata.nodes()[visit.node] {
                    MetadataNode::Nil => {}
                    MetadataNode::IidBranch(children) => for (bucket, child) in children.iter().enumerate().rev() {
                        if let Some(node) = child {
                            let mut next = MetadataVisit { node: *node, depth: visit.depth + 1, ..visit };
                            if let Some(slot) = next.path.get_mut(visit.depth) { *slot = bucket as u8; }
                            pending.push(next, memory)?;
                        }
                    },
                    MetadataNode::RecencyBranch(children) => {
                        for (upper, node) in children.iter().rev() {
                            pending.push(MetadataVisit { node: *node, recency: visit.recency.min(*upper), ..visit }, memory)?;
                        }
                    }
                    MetadataNode::Leaf { data_page_index, columns } => {
                        let columns = &columns.statistics()?;
                        let (content_matches, temporal) = (self.leaf_matches(columns, &page_test)?, page_temporal(columns));
                        pages.push(Page { lower, upper, priority: live_segment_count + index, content_matches,
                            source: PageSource::File { file, page: *data_page_index, trie: Arc::clone(&trie_key), cap: trie.fork_cap },
                            summary: PageSummary { page_index: 0, temporal,
                                recency: trie.fork_cap.is_none().then_some(visit.recency), iid_range: Some((lower, upper)), iid_filter: None } }, self.read.execution.memory())?
                    }
                }
            }
        }
        drop(selected_reservation);
        drop(tries);
        drop(candidate_reservation);
        for (index, page) in pages.entries.iter_mut().enumerate() { page.summary.page_index = u32::try_from(index).map_err(|error| invalid("page-count", error))?; }
        self.tasks = Some(ScanTaskPlan::new(pages.entries.iter().map(|page|PageRange { lower: page.lower,upper: page.upper }),self.read.execution.memory())?);
        self.files = files;
        self.pages = pages;
        self.initialized = true;
        Ok(())
    }
    /// A redacted candidate needs temporal resolution even when no put can satisfy the predicates.
    fn leaf_matches(&self, columns: &rtdb_format::metadata::LeafStatistics<'_>, page_test: &PageTest) -> Result<bool> {
        if columns.has_redacted_assertions() { return Ok(true); }
        Ok(self.read.pushdowns.as_ref().map(|filters| filters.page_matches(&self.read.scan.columns, columns, self.read.snapshot.stats_seed(), self.read.execution.memory())).transpose()?.unwrap_or(true)
            && may_satisfy_not_null(&self.read.scan, columns) && page_test.matches(columns)?)
    }
    async fn scan_batch(&mut self, selected: &[usize]) -> Result<Option<RangeReadBatch>> {
        if self.read.execution.spatial_refinement() || selected.len() < 2 || self.loaded.contains_key(&selected[0]) {
            return Ok(None);
        }
        let PageSource::File { file, .. } = self.pages.entries[selected[0]].source else { return Ok(None) };
        let source = self.read.execution.source_for(&self.read.scan.table.name.database, &self.read.storage)?;
        let data = &mut self.files.entries[file];
        let columns = scan_put_columns(&self.read.scan, &self.ranking);
        if !data.can_group_reads() { return Ok(None); }
        let mut candidates = [0; SCAN_BATCH_PAGES];
        let mut count = 0;
        for &index in selected.iter().take(SCAN_BATCH_PAGES) {
            let PageSource::File { file: candidate, page, .. } = self.pages.entries[index].source else { break };
            if candidate != file || self.loaded.contains_key(&index) || source.cached_page(data.view_key(), page).is_some() {
                break;
            }
            candidates[count] = page;
            count += 1;
        }
        data.read_grouped(&candidates[..count], &columns, self.read.execution.memory()).await
    }

    fn scan_ahead(&mut self, index: usize, pruning: PruningOptions) -> Result<Option<RangeReadBatch>> {
        if self.counts.rows_read == 0 || self.read.confined.is_some() || self.read.scan.iids.is_some()
            || self.candidate_iids.is_some() || self.read.pushdowns.is_some() || self.read.execution.spatial_refinement()
        {
            return Ok(None);
        }
        let PageSource::File { file, page, .. } = self.pages.entries[index].source else { return Ok(None); };
        let source = self.read.execution.source_for(&self.read.scan.table.name.database, &self.read.storage)?;
        let data = &self.files.entries[file];
        let columns = scan_put_columns(&self.read.scan, &self.ranking);
        let memory = self.read.execution.memory();
        let is_loaded = |index, page| self.loaded.contains_key(&index)
            || source.cached_page(data.view_key(), page).is_some();
        let tasks = &mut self.tasks;
        let mut candidates = (0..=SCAN_LOOK_AHEAD_TASKS).map_while(|offset| {
            if offset == 0 { return (!is_loaded(index, page) && tasks.is_some()).then_some(page); }
            let task = tasks.as_mut()?.look_ahead(offset - 1)?;
            let [next] = task.pages.as_slice() else { return None; };
            if *next != index + offset { return None; }
            let entry = &self.pages.entries[*next];
            let PageSource::File { file: next_file, page, .. } = entry.source else { return None; };
            if next_file != file || is_loaded(*next, page)
                || select_pages_from_iter(std::iter::once(&entry.summary), pruning, |_| entry.content_matches).is_empty()
            {
                return None;
            }
            Some(page)
        });
        data.read_ahead(page, &mut candidates, &columns, SCAN_LOOK_AHEAD_TASKS + 1, memory)
    }

    /// Loads page `index`; a file page whose key is lost reads as absent where the read law explains it.
    pub async fn load(&mut self, index: usize, wire: Option<CacheLease>, filter: Option<&Schema>) -> Result<()> {
        match self.load_page(index, wire, filter).await {
            Err(error) if error.code == rtdb_fold::meta::UNIT_UNREADABLE => {
                let page = &self.pages.entries[index];
                let PageSource::File { .. } = page.source else { return Err(error) };
                let Some(temporal) = page.summary.temporal else { return Err(error) };
                let missing = rtdb_fold::erase_mask::MissingPage {
                    iids: page.summary.iid_range.unwrap_or((page.lower, page.upper)),
                    system_from: (temporal.min_system_from, temporal.max_system_from),
                    valid: (temporal.min_valid_from, temporal.max_valid_to),
                };
                rtdb_fold::read::explain_missing_page_remasked(&self.read.snapshot, &self.read.scan.table.name.table, &missing).await?;
                let reservation = self.read.execution.memory().reserve(std::mem::size_of::<LoadedPage>() + 256)?;
                self.loaded.insert(index, LoadedPage { rows: ActiveRows::Absent, deferred: false, _reservation: reservation, _charge: None });
                Ok(())
            }
            loaded => loaded,
        }
    }

    async fn load_page(&mut self, index: usize, wire: Option<CacheLease>, filter: Option<&Schema>) -> Result<()> {
        self.read.execution.check_cancelled()?;
        if self.loaded.contains_key(&index) { return Ok(()); }
        let reservation = self.read.execution.memory().reserve(std::mem::size_of::<LoadedPage>() + 256)?;
        let source = self.read.execution.source_for(&self.read.scan.table.name.database, &self.read.storage)?;
        let page = &self.pages.entries[index];
        let mut charge = None;
        let mut cached = false;
        let mut deferred = false;
        let mut admitted: Option<(Arc<IndexBatch>, usize)> = None;
        let hit = match &page.source {
            PageSource::File { file, page: page_index, .. } => {
                let data = &self.files.entries[*file];
                source.cached_page(data.view_key(), *page_index)
            }
            PageSource::Live { .. } => None,
        };
        let rows = match (&page.source, hit) {
            (PageSource::Live { table, rows }, _) => ActiveRows::Live { table: Arc::clone(table), rows: Arc::clone(rows) },
            (PageSource::File { file, .. }, Some(held)) => {
                self.files.entries[*file].record_cached_read();
                if !self.read.execution.spatial_refinement() {
                    charge = Some(self.read.execution.memory().reserve(held.bound)?);
                }
                cached = true;
                ActiveRows::File(Arc::clone(&held.batch))
            }
            (PageSource::File { file, page: page_index, .. }, None) => {
                let context = &self.read.execution;
                let scan = &self.read.scan;
                let columns = if context.spatial_refinement() {
                    scan.columns.iter().map(|field| field.name.clone()).collect()
                } else {
                    scan_put_columns(scan, &self.ranking)
                };
                let filter = filter.filter(|_| self.ranking.is_none() && scan.matches.is_empty());
                let decoded = self.files.entries[*file].decode(RangePageRead {
                    page: *page_index, columns, filter, spatial: context.spatial_refinement(), wire, memory: context.memory(),
                }).await?;
                let batch = decoded.rows;
                deferred = decoded.deferred;
                if !deferred && let Some(charged) = &decoded.reservation {
                    admitted = Some((Arc::clone(&batch), charged.bytes()));
                }
                charge = decoded.reservation;
                if let Some(evidence) = &mut self.evidence { evidence.decoded(batch.arrow()); }
                ActiveRows::File(batch)
            }
        };
        if let ActiveRows::File(batch) = &rows
            && batch.view().has_entity_keys()
        {
            return Err(invalid("owned-entity-key", "Data page has the wrong physical entity-key layout"));
        }
        // A live page is a slice of this process's own trie, ordered as it was built; a file page is checked when first decoded.
        if let ActiveRows::File(batch) = &rows && !cached { check_page_order(batch, page.lower, page.upper)?; }
        if let (Some((batch, bound)), PageSource::File { file, page: page_index, .. }) = (admitted, &page.source) {
            let data = &self.files.entries[*file];
            source.cache_page(data.view_key(), *page_index, Arc::new(ScanPage { batch, bound }));
        }
        self.loaded.insert(index,LoadedPage { rows, deferred, _reservation: reservation,_charge: charge });
        Ok(())
    }
    pub async fn next_batch(&mut self) -> Result<Option<rtdb_query_columnar::ColumnBatch>> {
        if let Some(mut filter) = self.filter.take() {
            let result = filter.next_batch(self).await;
            self.filter = Some(filter);
            return result;
        }
        loop {
            self.read.execution.check_cancelled()?;
            if let Some(page) = self.output.pop_front() { return Ok(Some(page)); }
            self.output_reservation = None;
            let Some(task) = self.next_resolved_task(None).await? else { return Ok(None); };
            self.buffer_task(task).await?;
        }
    }

    async fn prune_covered_iid_pages(&mut self, selected: &mut Vec<usize>, iid: Iid) -> Result<()> {
        if selected.len() < 2
            || self.candidate_iids.as_ref().is_some_and(|iids| iids.len() != 1)
        {
            return Ok(());
        }
        let system_lower = self.read.bounds.system_time.lower();
        let page_time = |index: usize| self.pages.entries[index].summary.temporal;
        let Some((index, newest)) = selected.iter().copied().filter_map(|index| {
            page_time(index).filter(|summary| summary.min_system_from <= system_lower)
                .map(|summary| (index, summary.max_system_from))
        }).max_by_key(|(_, newest)| *newest) else { return Ok(()); };
        if !selected.iter().any(|&index| page_time(index).is_some_and(|summary| summary.max_system_from < newest)) {
            return Ok(());
        }
        self.load(index, None, None).await?;
        let rows = &self.loaded[&index].rows;
        let row = rows.seek(0, |header| header.iid < iid || (header.iid == iid && header.system_from > system_lower))?;
        if row == rows.len() { return Ok(()); }
        let anchor = rows.header(row)?;
        if anchor.iid == iid && covers_history(anchor, self.read.bounds) {
            // A newer page may still shadow the anchor. Every page at its timestamp may affect an equal-time tie.
            selected.retain(|&index| self.pages.entries[index].summary.temporal
                .is_none_or(|summary| summary.max_system_from >= anchor.system_from));
        }
        Ok(())
    }

    pub async fn next_resolved_task(&mut self, filter: Option<&Schema>) -> Result<Option<ResolvedScanTask>> {
        if !self.initialized { self.initialize().await?; }
        loop {
            self.read.execution.check_cancelled()?;
            let task = self.tasks.as_mut().map(ScanTaskPlan::next).transpose()?.flatten();
            let Some(task) = task else { self.read_ahead = None; self.loaded.clear(); return Ok(None); };
            if self.path_matches(task.range.lower, task.range.upper) {
                return self.resolve_task(task, filter).await.map(Some);
            }
        }
    }

    async fn resolve_task(&mut self, task: ScanTask, filter: Option<&Schema>) -> Result<ResolvedScanTask> {
        let bound = task.pages.len().checked_mul(std::mem::size_of::<PageSummary>() + std::mem::size_of::<Head>() + std::mem::size_of::<PageBuilder>() + std::mem::size_of::<OwnedPage>() + 256).and_then(|bytes|bytes.checked_add(4096)).ok_or_else(||invalid("scan-task-size","Scan task scratch exceeds addressable memory"))?;
        let reservation = self.read.execution.memory().reserve(bound)?;
        let entries = &self.pages.entries;
        let summaries = task.pages.iter().map(|&index| &entries[index].summary);
        let pruning = self.pruning();
        let mut selected: Vec<_> = select_pages_from_iter(summaries, pruning, |summary| entries[summary.page_index as usize].content_matches)
            .into_iter().map(|summary| summary.page_index as usize).collect();
        if let Some(iid) = pruning.iid.filter(|_| !pruning.bypass_temporal_pruning) {
            self.prune_covered_iid_pages(&mut selected, iid).await?;
        }
        self.counts.pages_pruned = self.counts.pages_pruned.saturating_add((task.pages.len() - selected.len()) as u64);
        self.counts.pages_used = self.counts.pages_used.saturating_add(selected.len() as u64);
        selected.sort_by_key(|index| (matches!(self.pages.entries[*index].source,PageSource::Live { .. }),self.pages.entries[*index].priority,*index));
        let filter = filter.filter(|_| selected.iter().any(|index| {
            let PageSource::File { file, page, .. } = self.pages.entries[*index].source else { return false; };
            let data = &self.files.entries[file];
            data.can_read_projected(page)
        }));
        let track_file_pages = filter.is_some()
            || selected.iter().any(|index| self.loaded.get(index).is_some_and(|page| page.deferred));
        // The task's rows the scan is confined to; `path_matches` admitted the task, so the two ranges share an IID.
        let (range_lower, range_upper) = match self.read.confined {
            Some((first, last)) => (task.range.lower.max(first), task.range.upper.min(last)),
            None => (task.range.lower, task.range.upper),
        };
        let mut groups = Vec::with_capacity(selected.len());
        let mut group_reservations = Vec::with_capacity(selected.len());
        let mut heads = BinaryHeap::with_capacity(selected.len());
        let ahead = self.read_ahead.take();
        let mut batch = match selected.as_slice() {
            _ if filter.is_some() => None,
            [index] => match ahead {
                Some(ahead) if ahead.next_index == *index => Some(ahead.batch),
                _ => self.scan_ahead(*index, pruning)?,
            },
            _ => None,
        };
        for (group,index) in selected.iter().copied().enumerate() {
            if batch.is_none() && filter.is_none() { batch = self.scan_batch(&selected[group..]).await?; }
            let wire = match &mut batch {
                Some(current) => match current.pages.next().await {
                    Some(Ok(wire)) => {
                        current.remaining -= 1;
                        if current.remaining == 0 { batch = None; }
                        Some(wire)
                    }
                    Some(Err(rtdb_types::store::Error::MemoryLimit { .. })) => {
                        batch = None;
                        None
                    }
                    Some(Err(error)) => return Err(error.into()),
                    None => return Err(invalid("scan-ranges", "The scan returned fewer ranges than requested")),
                },
                None => None,
            };
            self.load(index, wire, filter).await?;
            let rows = &self.loaded[&index].rows;
            self.counts.rows_read = self.counts.rows_read.saturating_add(rows.len() as u64);
            groups.push(Vec::new());
            group_reservations.push(self.read.execution.memory().reserve(256)?);
            let low = rows.seek(0, |header| header.iid < range_lower)?;
            if low < rows.len() {
                let header = rows.header(low)?;
                if header.iid <= range_upper { heads.push(Head { header,active: group,priority: self.pages.entries[index].priority,ordinal: low }); }
            }
        }
        if let (Some(batch), [index]) = (batch, selected.as_slice()) {
            self.read_ahead = Some(ScanReadAhead { next_index: index + 1, batch });
        }
        let archive_history = projects_archive_history(&self.read.scan);
        if archive_history && !self.read.execution.admits_archive_history(&self.read.scan.table.name) {
            return Err(invalid("archive-history", "The scan has no frozen archive authority"));
        }
        let mut resolver_bounds = self.read.bounds;
        if archive_history {
            // The held SQL cap still limits input events. On those events,
            // resolve the system dimension by transaction position.
            resolver_bounds.system_time = Interval::ALL;
        }
        let admitted = if archive_history { None } else {
            self.read.execution.admitted_basis(&self.read.scan.table.name.database, resolver_bounds.system_time.upper())?
        };
        let new_resolver = |bounds| {
            let memory = Arc::clone(self.read.execution.memory());
            match admitted {
                Some(basis) => HistoryResolver::new_with_basis(bounds, self.read.scan.clamp_valid_time, memory, basis),
                None => Ok(HistoryResolver::new_in(bounds, self.read.scan.clamp_valid_time, memory)),
            }
        };
        let mut resolver = new_resolver(resolver_bounds)?;
        let mut as_of = if archive_history { None } else {
            point_resolver(self.read.bounds, self.read.scan.clamp_valid_time, admitted)?
        };
        let mut visited = 0usize;
        let active: Vec<&ActiveRows> = selected.iter().map(|index| &self.loaded[index].rows).collect();
        let erasures = Arc::clone(self.read.snapshot.lineage_erasures());
        let erased = erasures.table(&self.read.scan.table.name.table);
        let caps: Vec<Option<Timestamp>> = selected.iter().map(|index| match self.pages.entries[*index].source {
            PageSource::File { cap, .. } => cap,
            PageSource::Live { .. } => None,
        }).collect();
        // Resolved rows name their batch by its place here, so a row costs no handle on its batch.
        let mut batches: Vec<Arc<IndexBatch>> = Vec::new();
        let mut file_pages = Vec::new();
        let mut handles: Vec<Vec<u32>> = vec![Vec::new(); active.len()];
        let mut join_iids = if self.candidate_iids.is_none() && self.read.scan.iids.is_none() {
            self.read.pushdowns.as_ref().and_then(|filters| {
                filters.sorted_iid_probe(&self.read.scan.columns, self.read.canonical_entity_iids, range_lower)
            })
        } else { None };
        let observe_join_iids = self.observe_join_iids && join_iids.is_some();
        let mut rejected_iids = 0u64;
        let mut next = heads.pop();
        while let Some(head) = next.take() {
            self.read.execution.check_cancelled_at(visited)?;
            visited += 1;
            let rows = active[head.active];
            let ordinal = head.ordinal + 1;
            let following = if ordinal < rows.len() {
                let header = rows.header(ordinal)?;
                (header.iid <= range_upper).then_some(Head { header,ordinal,..head })
            } else { None };
            // A page's next row that still precedes every other page's head is taken without passing through the heap.
            next = match following {
                Some(following) if heads.peek().is_none_or(|top| following > *top) => Some(following),
                Some(following) => { heads.push(following); heads.pop() }
                None => heads.pop(),
            };
            if let Some(iids) = &self.candidate_iids {
                if !iids.contains(head.header.iid) { continue; }
            } else if let Some(iids) = &self.read.scan.iids {
                if !iids.contains(&head.header.iid) { continue; }
            } else if let Some(probe) = &mut join_iids && !probe.matches(head.header.iid) {
                if observe_join_iids { rejected_iids = rejected_iids.saturating_add(1); }
                continue;
            }
            // A fork ancestor's assertion above the fork's cap is no state of the fork; its erases still apply.
            if caps[head.active].is_some_and(|cap| head.header.op != EventOp::Erase && head.header.system_from > cap) {
                continue;
            }
            // An erase of this database or of its lineage hides every version at or below its `t_e`, the database's own
            // later versions and unflushed rows included.
            if let Some(erased) = erased && head.header.op != EventOp::Erase && erased.hides(head.header.iid, head.header.system_from, head.header.ordinal(), head.header.valid_time) {
                continue;
            }
            let mut header = head.header;
            if archive_history {
                if !self.read.bounds.system_time.contains(header.system_from) { continue; }
                let position = header.position.filter(|position| (0..i64::MAX).contains(&position.transaction.0))
                    .ok_or_else(|| invalid("archive-event-position", "An archive control lacks its original position"))?;
                header.system_from = Timestamp(position.transaction.0);
            }
            let point = if let Some(resolver) = &mut as_of {
                match resolver.resolve(header)? {
                    ControlFlow::Continue(()) => continue,
                    ControlFlow::Break(fragment) => {
                        next = skip_entity(next, &mut heads, &active, header.iid, range_upper)?;
                        let Some(fragment) = fragment else { continue; };
                        Some(fragment)
                    }
                }
            } else { None };
            let (slot, batch, row) = rows.batch(head.ordinal)?;
            let page = &mut handles[head.active];
            if page.len() <= slot { page.resize(slot + 1, u32::MAX); }
            if page[slot] == u32::MAX {
                batches.push(Arc::clone(batch));
                if track_file_pages {
                    let file = match self.pages.entries[selected[head.active]].source {
                        PageSource::File { file, page, .. } => Some(ScanFilePage {
                            file, page, deferred: self.loaded[&selected[head.active]].deferred,
                        }),
                        PageSource::Live { .. } => None,
                    };
                    file_pages.push(file);
                }
                page[slot] = u32::try_from(batches.len() - 1).map_err(|_| invalid("scan-row-size", "A task reads more batches than u32 names"))?;
            }
            let source = (page[slot], row);
            let group: &mut Vec<_> = &mut groups[head.active];
            let memory = self.read.execution.memory();
            let mut emit = |valid_time, system_time| {
                if group.len() == group.capacity() {
                    let capacity = group.capacity().saturating_mul(2).max(64);
                    let bytes = capacity.checked_mul(std::mem::size_of::<ResolvedRow<(u32, u32)>>()).ok_or_else(|| invalid("scan-row-size", "Scan rows exceed addressable memory"))?;
                    group_reservations.push(memory.reserve(bytes)?);
                    group.reserve_exact(capacity - group.len());
                }
                group.push(ResolvedRow { source, valid_time, system_time });
                Ok(())
            };
            if let Some(fragment) = point {
                emit(fragment.valid_time, fragment.system_time)?;
            } else {
                resolver.resolve_fragments(&header, emit)?;
                if covers_history(head.header, self.read.bounds)
                    && admitted.is_none_or(|basis| basis.admit(head.header.system_from, head.header.op == EventOp::Erase, false)
                        == rtdb_fold::temporal::basis::Admission::Apply)
                {
                    next = skip_entity(next, &mut heads, &active, head.header.iid, range_upper)?;
                }
            }
        }
        if observe_join_iids {
            self.counts.join_iid_headers_checked = self.counts.join_iid_headers_checked.saturating_add(visited as u64);
            self.counts.join_iid_headers_rejected = self.counts.join_iid_headers_rejected.saturating_add(rejected_iids);
        }
        // A page is kept for the tasks still to come that read it: those above this one.
        self.loaded.retain(|index,_| self.pages.entries[*index].upper > task.range.upper);
        Ok(ResolvedScanTask { selected, groups, batches, file_pages, reservation, _group_reservations: group_reservations })
    }

    async fn buffer_task(&mut self, task: ResolvedScanTask) -> Result<()> {
        let ResolvedScanTask { selected, groups, batches, reservation, .. } = task;
        for (group, rows) in groups.iter().enumerate().filter(|(_, rows)| !rows.is_empty()) {
            let output = self.gather_group(selected[group], rows, &batches, false, None).await?;
            self.output.push_back(output);
        }
        self.output_reservation = Some(reservation);
        Ok(())
    }

    async fn materialize_output(&mut self, rows: &[ResolvedRow<(u32, u32)>], task: &mut ResolvedScanTask) -> Result<()> {
        let memory = self.read.execution.memory();
        for row in rows {
            let index = row.source.0 as usize;
            let Some(Some(source)) = task.file_pages.get_mut(index) else { continue; };
            if !source.deferred { continue; }
            let data = &mut self.files.entries[source.file];
            let columns = scan_put_columns(&self.read.scan, &self.ranking);
            let decoded = data.decode(RangePageRead { page: source.page, columns, filter: None, spatial: false, wire: None, memory }).await?;
            let batch = decoded.rows;
            let charge = decoded.reservation;
            let original = &task.batches[index];
            if batch.len() != original.len() {
                return Err(invalid("page-projection", "The projected row ordinals differ from the source run"));
            }
            for row in 0..batch.len() {
                if batch.header(row)? != original.header(row)? {
                    return Err(invalid("page-projection", "The projected row ordinals differ from the source run"));
                }
            }
            if let Some(charge) = charge { task._group_reservations.push(charge); }
            task.batches[index] = batch;
            source.deferred = false;
        }
        Ok(())
    }

    async fn gather_group(&mut self, page: usize, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>],
        filtered: bool, predicate_page: Option<(&Schema, &ColumnBatch)>,
    ) -> Result<ColumnBatch> {
        let archive_history = projects_archive_history(&self.read.scan);
        let evidence = self.read.execution.admits_range_event_positions(&self.read.scan.table.name);
        let mut metadata = crate::retained_metadata::MetadataRead {
            read: &self.read, metadata_time: &mut self.metadata_time,
        }.retained_transaction_metadata(rows, batches).await?;
        let page = &self.pages.entries[page].source;
        let memory = self.read.execution.memory();
        let output = gather_with_funded_columns(rows, batches, &self.read.scan.columns, memory, |position| {
            let field = &self.read.scan.columns[position];
            if self.read.scan.nullness.contains(&field.id) {
                let charge = memory.reserve(rows.len().saturating_add(512))?;
                let mut values = arrow_array::builder::BooleanBuilder::with_capacity(rows.len());
                for row in rows {
                    let batch = row.source.0 as usize;
                    let row = row.source.1 as usize;
                    if batches[batch].view().put_cell_is_present(row, &field.name)? { values.append_value(true); } else { values.append_null(); }
                }
                return Ok(Some((Column::Arrow { array: Arc::new(values.finish()),
                    field: Arc::new(ArrowField::new(&field.name, DataType::Boolean, true)), logical: Some(field.data_type.clone()) }, Some(charge))));
            }
            if let Some(ranking) = &self.ranking && field.id == ranking.output {
                return self.rank_column(ranking, rows, batches).map(|column| Some((column, None)));
            }
            if let Some((column, charge)) = history_column(&field.name, rows, batches, archive_history, evidence, memory)? {
                return Ok(Some((column, Some(charge))));
            }
            if !archive_history && field.name == "user_metadata" && let Some((column, charge)) = metadata.take() {
                return Ok(Some((column, Some(charge))));
            }
            if let Some(slot) = self.slots[position] {
                return self.match_column(slot, page, rows, batches).map(|column| Some((column, None)));
            }
            if let Some((schema, input)) = predicate_page
                && let Some(index) = schema.position(field.id)
                && schema.fields()[index] == *field
            {
                let (column, charge) = input.columns[index].duplicate_for_projection(input.column_reservation(index), memory)?;
                return Ok(Some((column, Some(charge))));
            }
            Ok(None)
        })?;
        let flow = arrow_flow::sample();
        if self.evidence.is_some() || flow.is_some() {
            let mut output_buffers = BTreeMap::<BufferIdentity, u64>::new();
            let mut retains_positions = false;
            for column in &output.columns {
                match column {
                    Column::Arrow { array, .. } => visit_arrow_buffers(&array.to_data(), &mut |buffer| {
                        let bytes = output_buffers.entry(BufferIdentity::of(buffer)).or_default();
                        *bytes = bytes.saturating_add(buffer.len() as u64);
                    }),
                    Column::Selected(_) => retains_positions = true,
                    Column::Values(_) => {}
                }
            }
            for batch in batches {
                if output_buffers.is_empty() { break; }
                for column in batch.arrow().columns() {
                    visit_arrow_buffers(&column.to_data(), &mut |buffer| {
                        output_buffers.remove(&BufferIdentity::of(buffer));
                    });
                }
            }
            let bytes = output_buffers.into_values().fold(0u64, u64::saturating_add);
            if let Some(evidence) = &mut self.evidence {
                evidence.gathered_bytes = evidence.gathered_bytes.saturating_add(bytes);
                if filtered && retains_positions {
                    evidence.selected_rows = evidence.selected_rows.saturating_add(output.len as u64);
                }
            }
            if let Some(flow) = flow {
                flow.record("rtdb.scan/gather", arrow_flow::Measures {
                    rows: Some(output.len), new_backing_bytes: usize::try_from(bytes).ok(),
                    layout: Some(if filtered { "late" } else { "ordinary" }),
                    ..arrow_flow::Measures::default()
                });
            }
        }
        Ok(output)
    }

    fn match_column(&self, evaluated: usize, source: &PageSource, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>]) -> Result<rtdb_query_columnar::Column> {
        let ScanMatch { query, files, live } = &self.matches[evaluated];
        let page_answers = match (files, source) {
            (Some(answers), PageSource::File { file, page, .. }) => answers.file(self.files.entries[*file].key()).map(|matches| (matches, *page)),
            _ => None,
        };
        resolved_match_column(&self.read.scan.matches[evaluated].column, query.as_deref(), rows, batches, self.read.execution.memory(), |_, row, query| {
            page_answers.and_then(|(matches, page)| matches.value(page, row.source.1 as usize).ok())
                .or_else(|| live_match(live.as_deref(), row, batches, query))
        })
    }

    fn rank_column(&self, ranking: &RankProjection, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>]) -> Result<rtdb_query_columnar::Column> {
        let mut values = Float64Builder::with_capacity(rows.len());
        for row in rows {
            let Some(scorer) = &ranking.scorer else {
                values.append_null();
                continue;
            };
            let batch = &batches[row.source.0 as usize];
            let position = row.source.1 as usize;
            let iid = batch.header(position)?.iid;
            if let Some(score) = ranking.verified.as_ref().and_then(|verified| verified.score(iid)) {
                values.append_value(score);
                continue;
            }
            if let Some(score) = ranking.live.as_ref().and_then(|live| live.score(batch, position, scorer)) {
                values.append_value(score);
                continue;
            }
            values.append_option(match resolved_text(&ranking.source, row, batches)? {
                PutText::Missing => None,
                PutText::Other => Some(scorer.bm25_text("")),
                PutText::Utf8(text) => {
                    let _tokens = self.read.execution.memory().reserve(256usize.saturating_add(text.len().saturating_mul(32)))?;
                    Some(scorer.bm25_text(text))
                }
            });
        }
        Ok(rtdb_query_columnar::Column::Arrow {
            array: Arc::new(values.finish()),
            field: Arc::new(arrow_schema::Field::new("search_score", DataType::Float64, true)),
            logical: Some(rtdb_types::LogicalType::Scalar(rtdb_types::ScalarType::F64).maybe()),
        })
    }
}

pub fn live_match(live: Option<&dyn LiveSearchTerms>, row: &ResolvedRow<(u32, u32)>, batches: &[Arc<IndexBatch>],
    query: &rtdb_text::Query) -> Option<Option<bool>> {
    live?.matches(&batches[row.source.0 as usize], row.source.1 as usize, query).map(Some)
}

fn recency(date: Option<rtdb_types::CivilDate>) -> Result<Timestamp> {
    date.map(|date| date.epoch_day().checked_mul(86_400_000_000).map(Timestamp).ok_or_else(|| invalid("recency", "Trie recency exceeds microsecond range"))).unwrap_or(Ok(Timestamp::MAX))
}
