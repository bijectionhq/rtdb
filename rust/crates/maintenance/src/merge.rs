#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod dealt;
mod input_io;
pub(crate) mod layout;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod merge_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod merge_w35_step;
mod planner;
mod publication;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod row_heap;
mod schema;

use std::{collections::{BTreeMap, BTreeSet}, path::PathBuf, sync::Arc};

use arrow_schema::DataType;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::{DroppedBelow, PublishRecord, RecordedUnits, io::read_event_page};
use rtdb_columnar::FundedBatch;
use rtdb_fold_persisted::{PartitionValue, index::Maintained, persisted::{data_told, metadata_told}, snapshot::Snapshot};
use rtdb_format::{batch::EventBatch, event::{EncodedEvent, EventPositionLayout, PageEvent}};
use rtdb_ipc::ArrowFileWriter;
use rtdb_scratch::{ScratchFile as SpilledFile, ScratchRegion as SpillRegion, ScratchWriter as SpillWriter};
use rtdb_blob::{HeldView, ReadContext};
use rtdb_unit_store::unit_store::UnitStore;
use {
    rtdb_storage_encoding::{coord::DatabaseId, id::StatsSeed, time::EventOp},
    rtdb_storage_encoding::calendar::CivilDate,
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp},
    rtdb_reclaim::row_fate::{RowFate, RowRead, row_fate},
};
use crate::merge_step;
use crate::unjudged_row::UnjudgedRow;
use bijection_effects::{Monotonic, run_offloaded};
use tokio_util::sync::CancellationToken;

use rtdb_file_rewrite::{HeldUnits, findings::EvidenceRewrite};
use crate::{CompactionJob, RecencyMode, SnapshotSource, UnaccountedFile};
use rtdb_catalog::account::{Accounted, Grants, Tally};
use crate::compact::{row_fate::{Fate, Found, judge}, step::{MergeStep, needs_same_time_resolution, resolve_same_time, row_bytes}};
pub use crate::compact::route::{RecencyPartition, recency_partition};
pub(crate) use input_io::{PrimaryData, RETAINED_INPUT_METADATA_BYTES, open_metadata, primary_data_budget};
use dealt::Dealt;
use merge_w35_step::{MetCell, ToldRecency};
use input_io::{InputMetadata, InputSegment, page_events_bound};
use schema::{OutputSchema, merged_put_schema};

#[derive(Clone, Debug)]
pub struct MergeConfig {
    pub page_size: usize,
    pub recency_partition: RecencyPartition,
    pub temporary_directory: PathBuf,
    /// Upper bound on temporary work per job. `u64::MAX` leaves it to the filesystem.
    pub temporary_byte_limit: u64,
    /// The cold-tier Parquet policy, `None` unless a caller asks for one: aged historical runs graduate once
    /// `cold_promotion_now` is populated from keeper-witnessed time. `None` writes every merge output in Arrow IPC.
    pub cold_tier: Option<crate::compact::cold_tier::ColdTierPolicy>,
    /// Workload profile governing cold Parquet Row Group size (`16,384` indexed vs `65,536` archive).
    pub cold_table_profile: crate::compact::cold_tier::ColdTableProfile,
    /// Optional keeper-witnessed reference timestamp used to evaluate whether historical `r<date>` outputs have aged past `warm_window`.
    pub cold_promotion_now: Option<Timestamp>,
}

impl MergeConfig {
    pub fn new(temporary_directory: PathBuf) -> Self {
        Self {
            page_size: 1024,
            recency_partition: RecencyPartition::Week,
            temporary_directory,
            temporary_byte_limit: u64::MAX,
            cold_tier: None,
            cold_table_profile: crate::compact::cold_tier::ColdTableProfile::Indexed,
            cold_promotion_now: None,
        }
    }

    /// Configures the cold-tier Parquet graduation policy (`None` keeps all outputs in Arrow IPC).
    pub fn with_cold_tier(mut self, policy: Option<crate::compact::cold_tier::ColdTierPolicy>) -> Self {
        self.cold_tier = policy;
        self
    }

    /// Configures the cold Parquet Row Group profile (`Indexed` vs `Archive`).
    pub fn with_cold_table_profile(mut self, profile: crate::compact::cold_tier::ColdTableProfile) -> Self {
        self.cold_table_profile = profile;
        self
    }

    /// Configures the keeper-witnessed reference timestamp for cold-tier graduation.
    pub fn with_cold_promotion_now(mut self, now: Option<Timestamp>) -> Self {
        self.cold_promotion_now = now;
        self
    }
    /// Resolves the physical output format and Row Group size for a normalized merge output.
    #[cfg(test)]
    pub fn target_for_output(
        &self,
        recency: Option<CivilDate>,
        max_recency: Option<Timestamp>,
    ) -> Result<crate::compact::cold_tier::ColdTarget> {
        if let (Some(policy), Some(now), Some(date)) = (self.cold_tier, self.cold_promotion_now, recency) {
            let bound = max_recency.or_else(|| partition_ceiling(date));
            policy.select_target(
                rtdb_format::trie::FileClass::Historical,
                1,
                bound,
                now,
                self.page_size,
                self.cold_table_profile,
            )
        } else {
            Ok(crate::compact::cold_tier::ColdTarget::arrow(self.page_size))
        }
    }

    /// The bytes at which a merge ends a dated output and begins the next one of that date.
    pub fn dated_output_target(&self) -> u64 {
        crate::compact::neighbour_step::target_bytes(
            self.cold_tier.map(|policy| policy.target_cold_file_bytes),
            crate::compact::cold_tier::DEFAULT_TARGET_COLD_FILE_BYTES,
        )
    }

    /// Resolves the physical output format and Row Group size for one published [`rtdb_format_keys::table_keys::TrieKey`].
    pub fn target_for_trie(
        &self,
        key: &rtdb_format_keys::table_keys::TrieKey,
        max_recency: Option<Timestamp>,
    ) -> Result<crate::compact::cold_tier::ColdTarget> {
        if let (Some(policy), Some(now)) = (self.cold_tier, self.cold_promotion_now) {
            policy.select_target_for_trie(key, max_recency, now, self.page_size, self.cold_table_profile)
        } else {
            Ok(crate::compact::cold_tier::ColdTarget::arrow(self.page_size))
        }
    }
}

#[derive(Clone)]
pub struct SegmentCompactor {
    /// The database whose files are rewritten: the account of their rows names it.
    pub(crate) database: DatabaseId,
    pub(crate) store: Arc<UnitStore>,
    snapshots: Arc<dyn SnapshotSource>,
    pub(crate) memory: Arc<MemoryBudget>,
    pub(crate) config: MergeConfig,
    pub(crate) projections: Option<(Arc<Maintained>, Arc<rtdb_unit_store::cache::BufferPool>)>,
    /// The runtime port: whether the merge may run beside its caller, and the ranged inputs' reads.
    monotonic: Arc<dyn Monotonic>,
    observer: Arc<dyn crate::CompactionObserver>,
}

impl SegmentCompactor {
    pub fn new(database: DatabaseId, store: Arc<UnitStore>, snapshots: Arc<dyn SnapshotSource>, memory: Arc<MemoryBudget>,
        config: MergeConfig, monotonic: Arc<dyn Monotonic>) -> Result<Self> {
        if !merge_step::limits_positive(config.page_size, config.temporary_byte_limit) { return Err(crate::invalid("Compaction page size and temporary byte limit must be positive")); }
        Ok(Self { database, store, snapshots, memory, config, projections: None, monotonic,
            observer: Arc::new(crate::LoggingCompactionObserver) })
    }

    pub(crate) fn with_observer(mut self, observer: Arc<dyn crate::CompactionObserver>) -> Self {
        self.observer = observer;
        self
    }

    pub(crate) fn with_projections(mut self, projections: Maintained, storage: Arc<rtdb_unit_store::cache::BufferPool>) -> Self {
        self.projections = Some((Arc::new(projections), storage));
        self
    }
}

/// A task either contains the needed history (pruning or occupancy only),
/// or resolves predecessors from the same root as the compaction inputs.
/// A pruning task of a table with an archive contains only part of it, and reads what the archive holds of its rows.
struct OutputProjections<'a> {
    maintained: &'a Maintained,
    keys: std::collections::BTreeSet<&'a rtdb_index::section::SectionKey>,
    retained: Option<(&'a Snapshot, &'a Arc<rtdb_unit_store::cache::BufferPool>)>,
    archived: Option<(&'a Snapshot, &'a Arc<rtdb_unit_store::cache::BufferPool>)>,
}

/// Leaves in `histories` the rows of which a run outside the merge holds an event from before `horizon`, and returns what
/// such runs hold of each other row. Every hot file is an input of a pruning merge, so an event it did not read lies in an
/// archived run, whose sections stay as they are. An event at the horizon or after it retracts no version that ended before
/// the horizon, so its row can lose those, and the kept rows still derive their entries beside it.
fn keep_rows_held_outside(
    histories: &mut BTreeMap<rtdb_storage_encoding::id::Iid, Vec<rtdb_format::event::StoredEvent>>,
    read: &std::collections::BTreeSet<(rtdb_storage_encoding::time::RowVersion, Timestamp)>, horizon: Timestamp,
) -> BTreeMap<rtdb_storage_encoding::id::Iid, Vec<rtdb_format::event::StoredEvent>> {
    let mut later = BTreeMap::new();
    histories.retain(|iid, history| match held_outside(history, read, horizon) {
        HeldOutside::Nothing => false,
        HeldOutside::Whole => true,
        HeldOutside::Later(events) => {
            later.insert(*iid, events);
            false
        }
    });
    later
}

/// What the runs outside a pruning merge hold of one row.
enum HeldOutside {
    Nothing,
    /// An event from before the horizon, so the row keeps its whole history.
    Whole,
    /// Only these events, none of them from before the horizon.
    Later(Vec<rtdb_format::event::StoredEvent>),
}

/// Takes the events out of `history` where none that the merge did not read is from before `horizon`.
fn held_outside(
    history: &mut Vec<rtdb_format::event::StoredEvent>,
    read: &std::collections::BTreeSet<(rtdb_storage_encoding::time::RowVersion, Timestamp)>, horizon: Timestamp,
) -> HeldOutside {
    let outside = |event: &rtdb_format::event::StoredEvent| !read.contains(&(event.header().version(), event.valid_time.lower()));
    let later = |event: &rtdb_format::event::StoredEvent| rtdb_catalog::holds_none_below(event.system_from.0, horizon.0);
    // Probe each identity at most once. An older archive event protects the row before any of it is removed.
    if history.iter().rev().any(|event| !later(event) && outside(event)) { return HeldOutside::Whole; }
    let mut events = std::mem::take(history);
    events.retain(|event| later(event) && outside(event));
    if events.is_empty() { HeldOutside::Nothing } else { HeldOutside::Later(events) }
}

pub(crate) struct MergeOutput {
    spill: Arc<SpillRegion>,
    part: Vec<u8>,
    pub(crate) recency: Option<CivilDate>,
    /// How many outputs of its date the merge ended before it.
    pub(crate) nth: u64,
    /// What its rows take on its pages.
    bytes: u64,
    schema: OutputSchema,
    pages: MergePages,
    pub(crate) leaves: Vec<layout::Leaf>,
    pub(crate) sections: Option<crate::key_tables::SectionRuns>,
    pub(crate) label_column: Option<String>,
    /// Optional per-run erasure-puncturable salt for `RTDBDIR3` `PageZoneMap` derivation.
    /// Real compaction jobs draw fresh OS-CSPRNG entropy per run; direct normalization tests
    /// that leave this `None` derive deterministically from `(StatsSeed, table, recency)`.
    pub(crate) unit_salt: Option<[u8; 32]>,
}

enum MergePages {
    Retained(RetainedPages),
    Writing(ArrowFileWriter<SpillWriter>),
    Spilled(SpilledFile),
}

/// Where a page goes: it is kept in memory, or the file takes it, with the page already encoded where nothing came before it.
enum PagePlace {
    Kept,
    Spills(Option<FundedBatch>),
}

#[derive(Default)]
struct RetainedPages {
    batches: Vec<FundedBatch>,
    bytes: usize,
}

/// The outputs of a merge, and the account of the rows of every input file ([`rtdb_catalog::account`]).
pub(crate) struct Merged {
    pub(crate) outputs: Vec<MergeOutput>,
    /// Where the writing events of carried index entries went.
    written: Option<crate::key_tables::Written>,
    pub(crate) accounted: Accounted<rtdb_storage_encoding::object::ObjectName>,
    /// The inputs with a cell that no reader decodes and that the outputs hold as it was stored.
    pub(crate) unread: Vec<UnaccountedFile>,
}

struct MergePlan {
    tasks: Vec<planner::Task>,
    source_precedence: Vec<usize>,
}

/// How the first output of a merge begins.
struct MergeStart {
    recency: Option<CivilDate>,
    schema: OutputSchema,
    /// Whether the pages of several tasks may stay in memory.
    several_tasks: bool,
    /// Whether the output keeps its pages in memory. A merge that ran out of it begins again without.
    retains: bool,
}

/// The one identity this index tests for each surviving put, either its place or its row key.
struct IndexSurvivors {
    kind: rtdb_typed_index::seek::Index,
    kept: BTreeSet<Vec<u8>>,
}

impl IndexSurvivors {
    /// Both the source put and the index posting carry their identity in an admitted Arrow column.
    /// Plain binary needs only the checked cell. For encoded fields the logical reader selects the leg.
    fn index_identity<'a>(column: Option<rtdb_format::event::PutColumn<'a>>) -> Option<&'a [u8]> {
        let rtdb_format::event::PutColumn::Stored(field, array, row) = column? else { return None };
        if field.data_type() == &DataType::Binary && field.metadata().is_empty() {
            return rtdb_columnar::ArrowCell { field, array, row }.binary();
        }
        let reader = rtdb_columnar::ColumnReader::new(field).ok()?;
        let Ok(Some(rtdb_columnar::EntityIdRef::Binary(key))) = reader.read_owned_entity_id(array, row) else { return None };
        Some(key)
    }

    fn keeps(&self, event: &PageEvent) -> bool {
        use rtdb_typed_index::seek::Index;

        let membership = Self::index_identity(event.put_column("_id")).and_then(|entry| match self.kind {
            Index::Places => Some(self.kept.contains(entry)),
            Index::Changes | Index::Units | Index::Expires => self.kind.row_of(entry).map(|key| self.kept.contains(&key)),
        });
        merge_step::keep_index_entry(membership)
    }

    async fn scan_index_tries(
        &mut self, tries: &[&rtdb_catalog::CatalogTrie], storage: &Arc<rtdb_unit_store::cache::BufferPool>,
        mask: &rtdb_fold_core::erasure::LineageErasures, table: &rtdb_storage_encoding::id::TableRef,
        compactor: &SegmentCompactor, cancellation: &CancellationToken,
    ) -> Result<()> {
        use rtdb_fold_persisted::persisted::PageReader;

        for &trie in tries {
            crate::unless_closed(cancellation)?;
            let reader = PageReader::for_trie(storage, trie)?;
            let Some((mut file, _res)) = Self::readable_index_unit(reader.open_event_file(&compactor.memory).await)? else { continue };
            self.scan_index_file(&mut file, trie.fork_cap, mask, table, compactor, cancellation).await?;
        }
        Ok(())
    }

    async fn scan_index_file(
        &mut self, file: &mut rtdb_format::EventFile, cap: Option<rtdb_catalog::ForkCap>, mask: &rtdb_fold_core::erasure::LineageErasures,
        table: &rtdb_storage_encoding::id::TableRef, compactor: &SegmentCompactor, cancellation: &CancellationToken,
    ) -> Result<()> {
        for page in 0..file.page_count() {
            crate::unless_closed(cancellation)?;
            if let Some(funded) = Self::readable_index_unit(read_event_page(file, page, &compactor.memory))? {
                let batch = EventBatch::new(funded.as_record_batch().clone())?;
                self.collect_index_page(&batch, cap, mask, table, &compactor.memory)?;
            }
            compactor.monotonic.yield_now().await;
        }
        Ok(())
    }

    fn readable_index_unit<T>(read: Result<T>) -> Result<Option<T>> {
        match read {
            Ok(unit) => Ok(Some(unit)),
            Err(error) if error.code == rtdb_unit_contract::error::UNIT_UNREADABLE => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn collect_index_page(
        &mut self, batch: &EventBatch, cap: Option<rtdb_catalog::ForkCap>, mask: &rtdb_fold_core::erasure::LineageErasures,
        table: &rtdb_storage_encoding::id::TableRef, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        if batch.is_empty() { return Ok(()); }
        let headers = batch.header_reader()?;
        for row in 0..headers.len() {
            let header = headers.get(row)?;
            let put = header.op == EventOp::Put;
            let cap_visible = Self::shown_under(cap, &header);
            if !merge_step::inspect_index_row(put, cap_visible) { continue; }
            let event = batch.borrow_event(row)?;
            let op = rtdb_fold_persisted::erasure::masked_event_op(mask, table, header, || {
                rtdb_catalog::erasure_units_of(table, &event, memory)
            })?;
            if op != Some(EventOp::Put) { continue; }
            if let Some(key) = Self::index_identity(EncodedEvent::put_column(&event, "_id")) { self.keep_key_of(key); }
        }
        Ok(())
    }

    /// Whether the fork sees the put of `header` under its cap, if it is a put and has one.
    fn shown_under(cap: Option<rtdb_catalog::ForkCap>, header: &rtdb_storage_encoding::time::EventHeader) -> Option<bool> {
        cap.filter(|_| header.op == EventOp::Put).map(|cap| {
            let version = header.version().transaction_version().0;
            cap.leaves(false, header.system_from, Some(version), header.valid_time.lower().0, header.valid_time.upper().0).is_some()
        })
    }

    /// A places entry is the leading ordered component of the row key, including its terminator.
    fn keep_key_of(&mut self, key: &[u8]) {
        use rtdb_storage_encoding::index_key::{consumed, skip_ordered_component};
        use rtdb_typed_index::seek::Index;

        let target = match self.kind {
            Index::Places => skip_ordered_component(key).and_then(|rest| consumed(key, rest)),
            Index::Changes | Index::Units | Index::Expires => Some(key),
        };
        if let Some(target) = target && !self.kept.contains(target) { self.kept.insert(target.to_vec()); }
    }
}

/// The immutable row rules a ranged read takes off the caller's task.
/// The input descriptors and their section inventories stay with the caller.
struct ReadJob {
    table: rtdb_storage_encoding::id::TableRef,
    dropped_below: Option<DroppedBelow>,
    retry_floor: Option<rtdb_catalog::RetryFloor>,
    mask: Option<Arc<rtdb_fold_core::erasure::LineageErasures>>,
}

impl ReadJob {
    fn of(job: &CompactionJob) -> Self {
        Self { table: job.table.clone(), dropped_below: job.dropped_below, retry_floor: job.retry_floor, mask: job.mask.clone() }
    }
}

/// What a merge carries from one task to the next.
struct MergeRun<'a> {
    job: &'a CompactionJob,
    read_job: Arc<ReadJob>,
    executor: Arc<SegmentCompactor>,
    positions: EventPositionLayout,
    /// The date that no kept date of a historical output may pass.
    historical_ceiling: Option<Timestamp>,
    outputs: Vec<MergeOutput>,
    recording: Option<crate::key_tables::Recording>,
    /// Partitioning opens dated outputs after the current one. Only the newest of each date can take another task.
    last_by_date: BTreeMap<CivilDate, usize>,
    /// What became of the rows of each input.
    tallies: Vec<Tally>,
    /// Whether an input holds an erase.
    marker: bool,
    survivors: Option<Arc<IndexSurvivors>>,
}

/// The rows of one page, after the input that holds it and its place there.
type PageOfRows = (usize, usize, Vec<PageEvent>);

/// One inclusive IID interval, shared by every page of the task.
enum TaskPath {
    Whole,
    Part(std::ops::RangeInclusive<[u8; 16]>),
}

impl TaskPath {
    fn of(path: &[u8]) -> Result<Self> {
        if path.is_empty() { return Ok(Self::Whole); }
        let (first, last) = rtdb_format::metadata::iid_path::path_range(path)?;
        Ok(Self::Part(first.0..=last.0))
    }

    /// Count without assuming that a damaged page is ordered.
    fn count(&self, page: &EventBatch) -> Result<usize> {
        let Self::Part(range) = self else { return Ok(page.len()); };
        let view = page.iids()?;
        if let Some(keys) = view.plain_keys() {
            return Ok(keys.iter().filter(|key| range.contains(*key)).count());
        }
        (0..page.len()).try_fold(0, |n, row| Ok(n + usize::from(range.contains(&view.get(row)?.0))))
    }

    /// Validate every header, including the ones another task takes.
    /// A selected event keeps its physical row ordinal for redaction and merge precedence.
    fn select(&self, page: &EventBatch, count: usize) -> Result<Vec<PageEvent>> {
        if count == page.len() { return page.page_events(); }
        let Self::Part(range) = self else { return Err(unplaced()); };
        let event_at = page.prepare_page_events()?;
        let mut selected = Vec::with_capacity(count);
        for row in 0..page.len() {
            let event = event_at(row)?;
            if range.contains(&event.iid.0) {
                if selected.len() == count { return Err(unplaced()); }
                selected.push(event);
            }
        }
        if selected.len() != count { return Err(unplaced()); }
        Ok(selected)
    }

    /// The page owns its Arrow buffers. Fund only the selected descriptors and one transient header.
    fn read(
        &self, raw: &arrow_array::RecordBatch, memory: &Arc<MemoryBudget>, charges: &mut Vec<Arc<MemoryReservation>>,
        damaged: impl Fn(Anomaly) -> Anomaly + Copy,
    ) -> Result<Vec<PageEvent>> {
        let initial = match self { Self::Whole => raw.num_rows(), Self::Part(_) => raw.num_rows().min(1) };
        let mut charge = memory.reserve(page_events_bound(initial)?)?;
        let held = Arc::get_mut(&mut charge).ok_or_else(unplaced)?;
        let page = EventBatch::new(raw.clone()).map_err(damaged)?;
        let count = self.count(&page).map_err(damaged)?;
        held.cover(page_events_bound(count.saturating_add(1).min(page.len()))?)?;
        let events = self.select(&page, count).map_err(damaged)?;
        if !events.is_empty() {
            held.settle_to(page_events_bound(count)?)?;
            charges.push(charge);
        }
        Ok(events)
    }
}

#[derive(Clone, Copy)]
enum EraseTimes { Ignore, Track }

/// The rows of one task.
struct TaskRows {
    rows: Vec<planner::PageRows>,
    /// The input and the page of each entry of `rows`.
    sources: Vec<(usize, usize)>,
    erase_times: EraseTimes,
}

/// The rows of a task that a run outside the merge keeps whole, and what such runs hold of each other row ([`keep_rows_held_outside`]).
type OutsideRows = (rtdb_fold_persisted::persisted::SectionRows, RowHistories);

/// The stored events of each row.
type RowHistories = BTreeMap<rtdb_storage_encoding::id::Iid, Vec<rtdb_format::event::StoredEvent>>;

/// A row that does not show every cell, and what its read gave.
type UnreadRow = (rtdb_storage_encoding::id::Iid, RowRead<String, Anomaly>);

const RETAINED_MERGE_BYTES: usize = 2 * 1024 * 1024;
const RETAINED_MERGE_TASKS: usize = 16;

/// What a merge holds for each byte of its input pages if every row is kept: two for the page as it is read, two for a row beside
/// its index entries, one for the output page and four for encoding it.
const MERGE_COPIES: usize = 9;

/// The memory with which a merge of a full level 0 and the current file fits however large the rows are. Each file can have a full
/// page at one path, and a merge holds the pages of a path together. The rest is for the index entries that it holds.
pub const FULL_MERGE_BYTES: usize = (rtdb_catalog::LEVEL_ZERO_FILES as usize + 1) * MERGE_COPIES * rtdb_format::page_limit::PAGE_BYTES
    + crate::key_tables::HELD_SECTION_BYTES as usize;

/// What a kept row takes beside its page. Its values stay in the buffers of the page, which are charged for as long as a row points
/// into them.
pub(crate) const KEPT_ROW_BYTES: usize = 2 * (std::mem::size_of::<PageEvent>() + 128);

/// What writing `events` holds: each row as the output page holds it, and as an event with values of its own.
fn event_reservation(memory: &Arc<MemoryBudget>, events: &[PageEvent], multiplier: usize) -> Result<Arc<MemoryReservation>> {
    let size = events.iter().try_fold(65_536usize, |size, event| size.checked_add(row_bytes(event)?).ok_or_else(|| crate::invalid("Compaction row size overflow")))?;
    memory.reserve(size.checked_mul(multiplier).ok_or_else(|| crate::invalid("Compaction allocation bound overflow"))?)
}

/// Whether an input has the column `field`.
fn any_has(inputs: &[InputSegment], field: &str) -> bool {
    inputs.iter().any(|input| input.data.reader.schema().index_of(field).is_ok())
}

/// Whether an operation column of this type tells a redacted row by a leg of its own.
fn tells_redaction(operation: &DataType) -> bool {
    match operation {
        DataType::Union(legs, _) => legs.iter().any(|(_, leg)| leg.name() == "redacted"),
        _ => false,
    }
}

/// Whether an input tells a redacted row by a leg of its own.
fn has_redacted_leg(inputs: &[InputSegment]) -> bool {
    inputs.iter().any(|input| input.data.reader.schema().field_with_name("op").is_ok_and(|op| tells_redaction(op.data_type())))
}

/// The layout that tells the position of every row of the inputs. Where theirs differ, the output is mixed.
fn output_positions(inputs: &[InputSegment]) -> EventPositionLayout {
    let mut layouts = inputs.iter().map(InputSegment::position_layout);
    match layouts.next() {
        Some(first) if layouts.all(|layout| layout == first) => first,
        Some(_) => EventPositionLayout::Mixed,
        None => EventPositionLayout::Unpositioned,
    }
}

/// The columns that the outputs need to hold every row of the inputs.
fn merged_schema(job: &CompactionJob, inputs: &[InputSegment]) -> Result<OutputSchema> {
    let include_units = any_has(inputs, rtdb_format::event::DELETE_UNITS_FIELD);
    let include_retry_horizons = merge_w33_step::keeps_retry_horizons(
        job.table == rtdb_fold_core::temporal::time_map::receipts_table(), any_has(inputs, rtdb_format::event::RETRY_HORIZON_FIELD),
    );
    let include_origins = any_has(inputs, rtdb_format::event::EVENT_ORIGIN_FIELD);
    let positions = output_positions(inputs);
    let redacted_leg = has_redacted_leg(inputs);
    let put = merged_put_schema(inputs)?.map(Arc::new);
    Ok(OutputSchema {
        put, iid_encoding: None, recency: false, include_origins, positions, redacted_leg, include_units,
        include_retry_horizons,
    })
}

/// The place of each input in the order in which a scan prefers them.
fn precedence_of<'a>(keys: impl Iterator<Item = &'a rtdb_format_keys::table_keys::TrieKey>) -> Result<Vec<usize>> {
    let mut sources: Vec<_> = keys.enumerate().collect();
    sources.sort_unstable_by(|(i, left), (j, right)| {
        left.scan_precedence().cmp(&right.scan_precedence()).then_with(|| i.cmp(j))
    });
    let mut priorities = vec![0; sources.len()];
    for (priority, (source, _)) in sources.into_iter().enumerate() {
        *priorities.get_mut(source).ok_or_else(unplaced)? = priority;
    }
    Ok(priorities)
}

/// The sections of the job's table that its outputs derive. An erase that masks a router's model takes its section too.
fn derived_keys<'a>(projections: &'a Maintained, job: &CompactionJob) -> std::collections::BTreeSet<&'a rtdb_index::section::SectionKey> {
    let masked = job.mask.as_deref().map(rtdb_fold_persisted::erasure::masked_router_sections).unwrap_or_default();
    projections.keys.iter().filter(|key| key.table == job.table && !masked.contains(&key.identity)).collect()
}

/// A merge names its inputs, pages and outputs by place. A row whose place is unknown stops the merge, since it would be lost.
fn unplaced() -> rtdb_value::error::Anomaly {
    crate::invalid("A merge names an input, a page or an output that its job does not hold")
}

/// Whether a row stays by what was found of it, counted by the one decision of its fate.
fn row_stays(tally: &mut Tally, found: &Found) -> bool {
    let (counted, fate) = judge(*tally, found);
    *tally = counted;
    fate == Fate::Stays
}

/// A fork ancestor's file shows the fork none of its assertions above the cap, as every read skips them;
/// its erases stay, as reads apply them. This runs before every other rule, so none of them sees a
/// capped event.
fn rows_under_cap(input: &InputSegment, mut events: Vec<PageEvent>, tally: &mut Tally) -> Vec<PageEvent> {
    let mut stays = |found: Found| row_stays(tally, &found);
    if let Some(cap) = input.cap {
        events = events.into_iter().filter_map(|event| {
            let erase = event.op == EventOp::Erase;
            let clipped = cap.clip_page_event(event);
            stays(Found::Cap { erase, shown: clipped.is_some() }).then_some(clipped).flatten()
        }).collect();
    }
    events
}

/// Leaves out the rows that a drop of the table hides.
fn undropped_rows(job: &ReadJob, mut events: Vec<PageEvent>, tally: &mut Tally) -> Vec<PageEvent> {
    // A row without a recorded transaction has no version to judge it by.
    if let Some(DroppedBelow(below)) = job.dropped_below {
        events.retain(|event| {
            let header = event.header();
            row_stays(tally, &Found::Generation { dead: header.position.is_some() && header.version().transaction_version() < below })
        });
    }
    events
}

/// Gives a receipt the horizon that its row records, and counts it by whether that has passed `floor`.
fn judge_receipt(event: &mut PageEvent, floor: Option<Timestamp>, tally: &mut Tally) -> Result<()> {
    event.retry_horizon = rtdb_fold_persisted::live::receipt_horizon(event)?;
    row_stays(tally, &Found::Retry { expired: rtdb_domain::retry_identity::expired(event.retry_horizon, floor) });
    Ok(())
}

/// Leaves out the receipts whose retry horizon has passed, and records that of each other one.
fn unexpired_rows(job: &ReadJob, mut events: Vec<PageEvent>, tally: &mut Tally) -> Result<Vec<PageEvent>> {
    if rtdb_fold_core::temporal::time_map::is_receipts_table(&job.table) {
        let floor = job.retry_floor.map(|floor| floor.0);
        for event in &mut events { judge_receipt(event, floor, tally)?; }
        rtdb_domain::retry_identity::retain_unexpired(&mut events, floor, |event| event.retry_horizon);
    }
    Ok(events)
}

/// The column of a cell that no reader decodes. A row that is whole has none.
fn undecoded_column(read: RowRead<String, Anomaly>) -> Result<Option<String>> {
    match row_fate(read, true) {
        RowFate::Taken | RowFate::Hidden => Ok(None),
        RowFate::Refused(column) => Ok(Some(column)),
        RowFate::Again(error) => Err(error),
    }
}

/// Whether a run outside the merge keeps the row of `event` whole.
fn kept_whole(outside: Option<&OutsideRows>, event: &PageEvent) -> bool {
    outside.is_some_and(|(held, _)| held.histories.contains_key(&event.iid))
}

/// Ends the last output of a date, if it has one, and returns the number of the next.
fn end_output(ended: Option<&mut MergeOutput>) -> Result<u64> {
    let Some(ended) = ended else { return Ok(0) };
    ended.close()?;
    Ok(ended.nth + 1)
}

/// Takes what the runs outside the merge hold of its rows. Their charge stays with `outside`.
fn histories_outside(outside: Option<&mut OutsideRows>) -> (RowHistories, RowHistories) {
    match outside {
        Some((held, later)) => (std::mem::take(&mut held.histories), std::mem::take(later)),
        None => (BTreeMap::new(), BTreeMap::new()),
    }
}

/// A row that the archive keeps whole already has its history, including the versions on this page.
fn add_output_history(histories: &mut RowHistories, whole: &RowHistories, events: &[rtdb_format::event::StoredEvent]) {
    for group in events.chunk_by(|a, b| a.iid == b.iid) {
        let Some(first) = group.first() else { continue };
        if whole.contains_key(&first.iid) { continue; }
        histories.entry(first.iid).or_insert_with(|| Vec::with_capacity(group.len())).extend_from_slice(group);
    }
}

/// Gives the kept rows the events that runs outside the merge hold of them, and puts each history in the order of its versions.
fn complete_histories(histories: &mut RowHistories, mut outside: RowHistories, later: RowHistories) {
    for (iid, events) in later { histories.entry(iid).or_default().extend(events); }
    histories.append(&mut outside);
    for history in histories.values_mut() {
        history.sort_by_key(|event| std::cmp::Reverse(event.header().precedence()));
    }
}

/// Why rows of `input` may be missing from the outputs of the job.
fn granted_losses(job: &CompactionJob, input: &InputSegment, marker: bool) -> Grants {
    let grants = Grants {
        cap: input.cap.is_some(), level_zero: input.key.level() == 0,
        retry_floor: job.retry_floor.is_some(), mask: job.mask.is_some(), marker, horizon: job.horizon.is_some(),
        generation: job.dropped_below.is_some(),
    };
    if rtdb_fold_core::temporal::time_map::is_receipts_table(&job.table) { grants.of_receipts() } else { grants }
}

/// The row of the input at `segment`, with the recency that the output tells.
fn kept_row(event: &PageEvent, recency: Timestamp, (inputs, segment): (&[InputSegment], usize), mode: RecencyMode,
    historical_ceiling: Option<Timestamp>, output: &MergeOutput) -> Result<PageEvent> {
    let mut event = event.clone();
    event.recency = match merge_w35_step::told_recency(output.schema.recency, mode == RecencyMode::Partition) {
        ToldRecency::Nothing => None,
        ToldRecency::Own => Some(recency),
        ToldRecency::Kept => {
            let ceiling = historical_ceiling.ok_or_else(|| crate::invalid("Historical output has no recency ceiling"))?;
            let source = inputs.get(segment).ok_or_else(unplaced)?;
            Some(preserved_recency(source.cap.is_some(), event.recency, source.key.recency(), ceiling)?)
        }
    };
    Ok(event)
}

impl SegmentCompactor {
    /// Cooperatively cancels the merge, allowing a started upload to complete before returning.
    pub async fn execute(&self, job: &CompactionJob, cancellation: &CancellationToken) -> Result<PublishRecord> {
        let snapshot = self.snapshots.snapshot();
        let view = HeldView::new(snapshot.clone());
        let read_ctx = ReadContext::foreground().with_held_view(view);
        let mut executor = self.clone();
        executor.store = Arc::new(executor.store.with_read_context(&read_ctx));
        let cancellation = cancellation.child_token();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        // Keep storage and its timers on this task, including on parallel hosts (RTDB #10).
        executor.execute_job(job, snapshot, &cancellation).await
    }

    async fn execute_job(&self, job: &CompactionJob, snapshot: Arc<PartitionValue>, cancellation: &CancellationToken) -> Result<PublishRecord> {
        let entry = snapshot.table_catalog().entry(&job.table).cloned().ok_or_else(|| crate::invalid("Compaction table has no recorded slug"))?;
        if merge_step::prunes_blind(job.horizon.is_some(), job.carries_sections(), self.projections.is_some()) {
            return Err(crate::invalid("A pruning merge must derive the index sections from the rows it keeps"));
        }
        let basis = snapshot.snapshot();
        let merged = self.merge_retaining(job, &basis, cancellation).await?;
        if rtdb_buggify::buggify!("maintenance.merge.yield_before_publish", 120_000) {
            self.monotonic.yield_now().await;
        }
        self.publish_outputs(job, &entry, merged, basis.stats_seed(), cancellation).await
    }

    /// The memory that may hold the inputs of a merge beside its work.
    fn retained_inputs(&self) -> Arc<MemoryBudget> {
        if rtdb_buggify::buggify!("maintenance.merge.zero_retained_budget", 120_000) { self.memory.scope_with_limit(0) }
        else { primary_data_budget(&self.memory) }
    }

    /// Merges the inputs with what the memory holds of them, and once more with none of it held where that runs out.
    async fn merge_retaining(&self, job: &CompactionJob, basis: &Snapshot, cancellation: &CancellationToken) -> Result<Merged> {
        let label_column = basis.label_column(&job.table).map(str::to_owned);
        let mut retained_data = self.retained_inputs();
        let mut retained_metadata = self.memory.scope_with_limit(RETAINED_INPUT_METADATA_BYTES.min(self.memory.limit_bytes() / 8));
        loop {
            let spill = SpillRegion::in_directory(self.store.keys().entropy().as_ref(), &self.config.temporary_directory, self.config.temporary_byte_limit).map_err(crate::invalid)?;
            match self.merge_inputs(job, basis, label_column.as_deref(), &spill, &retained_data, &retained_metadata, cancellation).await {
                Err(error) if merge_step::gives_up_retention(
                    error.is_memory_exhausted(), retained_data.peak_bytes(), retained_metadata.peak_bytes(),
                ) => {
                    crate::unless_closed(cancellation)?;
                    retained_data = self.memory.scope_with_limit(0);
                    retained_metadata = self.memory.scope_with_limit(0);
                }
                result => return result,
            }
        }
    }

    /// The length of a metadata object. Older Arrow metadata descriptors can omit it.
    async fn metadata_length(&self, key: &rtdb_unit_contract::key::ObjectKey, stated: Option<u64>) -> Result<u64> {
        match stated {
            Some(length) => Ok(length),
            None => Ok(self.store.head(key).await?.size),
        }
    }

    /// Opens one input: its rows, its metadata and the units that it records.
    async fn open_input(&self, job: &CompactionJob, input: &crate::CompactionInput, spill: &Arc<SpillRegion>,
        retained_data: &Arc<MemoryBudget>, retained_metadata: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<(InputSegment, input_io::InputMetadata)> {
        crate::unless_closed(cancellation)?;
        let key = input.trie().key.clone();
        let data_key = input.trie().data_key();
        let meta_key = input.trie().metadata_key();
        let (data_object, metadata_object) = (input.trie().data_object(), input.metadata_object());
        let of_data = |error| data_told(&self.store, &data_key, error);
        let of_metadata = |error| metadata_told(&self.store, &meta_key, error);
        // An input this node's cache lacks may come whole from a zone peer before the reads below.
        if let Some(expected) = &data_object {
            self.store.prefetch_sealed(&data_key, expected).await.map_err(|error| of_data(error.into()))?;
        }
        self.store.prefetch_sealed(&meta_key, &metadata_object).await.map_err(|error| of_metadata(error.into()))?;
        let data_size = u64::try_from(input.trie().data_file_size)
            .map_err(|_| crate::invalid("A compaction input has no data length"))?;
        let metadata_size = self.metadata_length(&meta_key, metadata_object.length).await?;
        let data = PrimaryData::cached(&self.store, &data_key, data_object.as_ref(), spill,
            data_size, &self.memory, retained_data, cancellation, &self.monotonic).await.map_err(of_data)?;
        let opened = open_metadata(&self.store, &meta_key, &metadata_object, spill,
            metadata_size, &self.memory, retained_metadata, cancellation, None).await.map_err(of_metadata)?;
        let memory = Arc::clone(&self.memory);
        let token = cancellation.clone();
        let mut data = run_offloaded(self.monotonic.as_ref(), move || data.read(&memory, &token, Ok)).await.map_err(of_data)?;
        data.hold_to(&opened, &self.memory).map_err(of_data)?;
        let units = HeldUnits::of(RecordedUnits::read(&job.table, input.trie(), &self.store, &self.memory).await?);
        Ok((InputSegment {
            name: input.name(), data_key, key, data, cap: input.cap(), data_digest: input.data_digest(),
            rows: input.recorded_rows(), units, unread: None,
        }, opened))
    }

    /// Opens the inputs one after the other, in the order in which the job names them.
    async fn open_inputs(&self, job: &CompactionJob, spill: &Arc<SpillRegion>, retained_data: &Arc<MemoryBudget>,
        retained_metadata: &Arc<MemoryBudget>, cancellation: &CancellationToken,
    ) -> Result<(Vec<InputSegment>, Vec<input_io::InputMetadata>)> {
        let mut inputs = Vec::new();
        let mut metadata = Vec::new();
        for input in &job.inputs {
            let (segment, opened) = self.open_input(job, input, spill, retained_data, retained_metadata, cancellation).await?;
            metadata.push(opened);
            inputs.push(segment);
        }
        if any_has(&inputs, rtdb_format::event::ENTITY_KEY_FIELD) {
            return Err(crate::invalid("Compaction input carries the retired owned event layout"));
        }
        Ok((inputs, metadata))
    }

    /// The index sections that the outputs derive, and the snapshots from which their rows resolve what the inputs lack.
    fn output_projections<'a>(&'a self, job: &CompactionJob, basis: &'a Snapshot) -> Option<OutputProjections<'a>> {
        let (projections, storage) = self.projections.as_ref()?;
        let keys = derived_keys(projections, job);
        if keys.is_empty() { return None; }
        let paired = keys.iter().any(|key| !rtdb_index::occupancy::is_occupancy(key));
        let retained = merge_w33_step::resolves_predecessors(paired, job.horizon.is_some()).then_some((basis, storage));
        let archived = merge_w33_step::reads_archive(paired, job.horizon.is_some(), basis.cold_archive(&job.table).is_some()).then_some((basis, storage));
        Some(OutputProjections { maintained: projections, keys, retained, archived })
    }

    /// A section without an entry for each key that the outputs derive.
    fn empty_sections(&self, projections: &OutputProjections<'_>) -> Result<crate::key_tables::SectionRuns> {
        let mut sections = crate::key_tables::SectionRuns::derived(&self.memory.scope());
        for &key in &projections.keys {
            sections.extend(key.clone(), rtdb_index::section::Section::default())?;
        }
        Ok(sections)
    }

    /// The output that every merge begins with. One that deals its rows by date closes it empty and opens others beside it.
    fn first_output(&self, job: &CompactionJob, spill: &Arc<SpillRegion>, start: &MergeStart,
        label_column: Option<&str>, rebuild: Option<&OutputProjections<'_>>, cancellation: &CancellationToken) -> Result<MergeOutput> {
        let initial_recency = start.recency;
        let mut initial = MergeOutput::pending(spill.clone(), initial_recency, job.output.part(), start.schema.clone());
        initial.label_column = label_column.map(str::to_owned);
        initial.unit_salt = Some(fresh_unit_salt(&self.store)?);
        initial.sections = rebuild.map(|projections| self.empty_sections(projections)).transpose()?;
        if !start.retains { initial.start_spill(&self.memory, cancellation)?; }
        Ok(initial)
    }

    /// The pool that holds the pages of the indexed table: that of the projections, or one that keeps nothing.
    fn index_pool(&self) -> Arc<rtdb_unit_store::cache::BufferPool> {
        match &self.projections {
            Some((_, pool)) => Arc::clone(pool),
            None => Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&self.store), 0, Arc::clone(&self.monotonic))),
        }
    }

    async fn index_survivors(&self, job: &CompactionJob, basis: &Snapshot, cancellation: &CancellationToken) -> Result<Option<Arc<IndexSurvivors>>> {
        let Some((kind, indexed)) = rtdb_typed_index::seek::Index::named(&job.table) else { return Ok(None) };
        let Some(mask) = job.mask.as_deref().filter(|mask| !mask.is_empty()) else { return Ok(None) };
        let indexed_ref = indexed.table_ref();
        if basis.table_entry(&indexed_ref).is_none() { return Ok(None); }
        let mut survivors = IndexSurvivors { kind, kept: BTreeSet::new() };
        self.index_source_tries(basis, &indexed_ref, mask, &mut survivors, cancellation).await?;
        Ok(Some(Arc::new(survivors)))
    }

    /// Borrow the hot descriptors and resolve one cold run at a time through the same snapshot.
    async fn index_source_tries(
        &self, basis: &Snapshot, table: &rtdb_storage_encoding::id::TableRef,
        mask: &rtdb_fold_core::erasure::LineageErasures, survivors: &mut IndexSurvivors, cancellation: &CancellationToken,
    ) -> Result<()> {
        use rtdb_fold_persisted::persisted::cold_run_trie;

        let storage = self.index_pool();
        survivors.scan_index_tries(&basis.trie_entries(table)?, &storage, mask, table, self, cancellation).await?;
        if let Some(archive) = basis.cold_archive(table) {
            for summary in &archive.manifests {
                crate::unless_closed(cancellation)?;
                let manifest = rtdb_catalog::read_cold_manifest(self.store.as_ref(), &summary.manifest_key, &self.memory).await?;
                for entry in &manifest.entries {
                    crate::unless_closed(cancellation)?;
                    let trie = cold_run_trie(basis, table, entry).await?;
                    survivors.scan_index_tries(&[&trie], &storage, mask, table, self, cancellation).await?;
                }
            }
        }
        Ok(())
    }

    /// The tasks of a merge of `inputs`, and how its first output begins.
    fn plan_merge(&self, job: &CompactionJob, inputs: &[InputSegment], metadata: Vec<input_io::InputMetadata>) -> Result<(MergePlan, MergeStart)> {
        let tasks = planner::plan(&metadata, &job.part)?;
        let recency = if job.recency_mode == RecencyMode::Partition { None } else { job.output.recency() };
        let schema = merged_schema(job, inputs)?.with_unit_redaction(job).with_recency_layout(recency);
        let several_tasks = merge_step::retains_tasks(job.recency_mode == RecencyMode::Preserve, tasks.len(), RETAINED_MERGE_TASKS);
        let retains = merge_step::retains_pages(schema.supports_retention(), tasks.len(), several_tasks);
        let source_precedence = precedence_of(inputs.iter().map(|input| &input.key))?;
        Ok((MergePlan { tasks, source_precedence }, MergeStart { recency, schema, several_tasks, retains }))
    }

    async fn merge_inputs(&self, job: &CompactionJob, basis: &Snapshot, label_column: Option<&str>, spill: &Arc<SpillRegion>,
        retained_data: &Arc<MemoryBudget>, retained_metadata: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<Merged> {
        let (mut inputs, metadata) = self.open_inputs(job, spill, retained_data, retained_metadata, cancellation).await?;
        let (plan, mut start) = self.plan_merge(job, &inputs, metadata)?;
        let rebuild = self.output_projections(job, basis);
        let survivors = self.index_survivors(job, basis, cancellation).await?;
        loop {
            let initial = self.first_output(job, spill, &start, label_column, rebuild.as_ref(), cancellation)?;
            match self.merge_tasks(job, &mut inputs, &plan, initial, rebuild.as_ref(), survivors.as_ref(), cancellation).await {
                // The next task can run out of scratch before it can spill the retained pages.
                Err(error) if merge_step::spills_retained(start.retains, start.several_tasks, error.is_memory_exhausted()) => {
                    crate::unless_closed(cancellation)?;
                    start.retains = false;
                }
                result => return result,
            }
        }
    }

    /// The rows of one page that the task of `path` takes.
    fn read_rows(
        &self, job: &ReadJob, input: &mut InputSegment, place: &planner::Page, path: &TaskPath,
        charges: &mut Vec<Arc<MemoryReservation>>, tally: &mut Tally,
    ) -> Result<Vec<PageEvent>> {
        let page = place.page;
        let damaged = |error| data_told(&self.store, &input.data_key, error);
        let batch = read_event_page(&mut input.data.reader, page, &self.memory).map_err(damaged)?;
        let events = path.read(batch.as_record_batch(), &self.memory, charges, damaged)?;
        *tally = tally.reading(events.len() as u64);
        // The output gets bounds of its own, so the rewrite repairs what it tells here, and it goes on.
        let passed_over = place.passed_over(&events);
        if merge_w35_step::tells_outside_bounds(passed_over) {
            self.observer.outside_bounds(&rtdb_file_rewrite::findings::OutsideBounds {
                database: self.database.uuid(), table: job.table.clone(), file: rtdb_storage_encoding::object::published_object_key(input.name)?,
                page, rows: passed_over,
            });
        }
        Ok(events)
    }

    /// An erase searches the files whose filter and set name its unit. The output gets both from its own rows, so the rewrite
    /// repairs them too, and the mask judges each row later by its own units.
    fn note_units(&self, job: &ReadJob, input: &mut InputSegment, page: usize, events: &[PageEvent]) -> Result<()> {
        for event in events {
            let Some(units) = rtdb_catalog::readable(rtdb_catalog::erasure_units_of(&job.table, event, &self.memory))? else {
                // No mask can judge the row. The file is refused by name, so that the table's other files are merged without it.
                return Err(UnaccountedFile::unjudged(input.name, &input.key, input.rows, UnjudgedRow::new(page, event.iid, None)));
            };
            input.units.hold_to(units, |unit| job.mask.as_deref().is_some_and(|mask| mask.closes_in_memory(&unit.0)));
        }
        Ok(())
    }

    /// What the newer rows of one time leave of a level-0 file, after the rows that a drop of the table hides.
    fn living_rows(
        &self, job: &ReadJob, input: &InputSegment, events: Vec<PageEvent>,
        original: Option<&mut Arc<MemoryReservation>>, tally: &mut Tally,
    ) -> Result<Vec<PageEvent>> {
        let mut events = undropped_rows(job, events, tally);
        let mut stays = |found: Found| row_stays(tally, &found);
        if input.key.level() == 0 && needs_same_time_resolution(&events) {
            let (resolved, mut reservation) = resolve_same_time(&events, &self.memory, &mut stays)?;
            events = resolved;
            // The input descriptors are gone. Keep the page overhead and transfer the charge for their replacements.
            let page = original.and_then(Arc::get_mut).ok_or_else(unplaced)?;
            page.settle_to(page_events_bound(0)?)?;
            page.absorb(Arc::get_mut(&mut reservation).ok_or_else(unplaced)?)?;
        }
        Ok(events)
    }

    /// Whether the mask leaves `event`, which it redacts as it says, and the index that holds it still names a row.
    fn mask_leaves(
        &self, job: &ReadJob, mask: &rtdb_fold_core::erasure::LineageErasures, input: &InputSegment, page: usize, event: &mut PageEvent,
        survivors: Option<&IndexSurvivors>,
    ) -> Result<bool> {
        Ok(rtdb_fold_persisted::erasure::mask_page_for_compaction(mask, &job.table, event, input.data_digest, page, |event| {
            rtdb_catalog::erasure_units_of(&job.table, event, &self.memory)
        })? && survivors.is_none_or(|survivors| survivors.keeps(event)))
    }

    /// The rows that the mask of the job leaves, each redacted as it says, and what the read of each one's cells gave where that
    /// is not the whole row. A row that the mask took is gone by then, so its erase makes the file whole again.
    fn unmasked_rows(
        &self, job: &ReadJob, input: &InputSegment, page: usize, mut events: Vec<PageEvent>,
        survivors: Option<&IndexSurvivors>, tally: &mut Tally,
    ) -> Result<(Vec<PageEvent>, Vec<UnreadRow>)> {
        let mut stays = |found: Found| row_stays(tally, &found);
        if let Some(mask) = &job.mask {
            let (mut row, mut retained) = (0, 0);
            while let Some(event) = events.get_mut(row) {
                let erase = event.op == EventOp::Erase;
                let left = self.mask_leaves(job, mask, input, page, event, survivors)?;
                if stays(Found::Mask { erase, stays: left }) {
                    events.swap(row, retained);
                    retained += 1;
                }
                row += 1;
            }
            events.truncate(retained);
        }
        let unread = self.unread_rows(&events);
        Ok((events, unread))
    }

    fn unread_rows(&self, events: &[PageEvent]) -> Vec<UnreadRow> {
        let mut unread = Vec::new();
        for event in events {
            let read = match event.unread_column(&self.memory) {
                Ok(None) => continue,
                Ok(Some(column)) => RowRead::Unread(column.to_owned()),
                Err(error) => RowRead::NoAnswer(error),
            };
            unread.push((event.iid, read));
        }
        unread
    }

    /// Tells the observer of the first cell of a file that no reader decodes.
    fn tell_unread(&self, job: &ReadJob, input: &mut InputSegment, row: UnjudgedRow) -> Result<()> {
        let file = UnaccountedFile::holding(input.name, &input.key, input.rows, row)?;
        self.observer.unread_cell(&crate::RefusedFile { database: self.database.uuid(), table: job.table.clone(), file: file.clone() });
        input.unread = Some(file);
        Ok(())
    }

    /// Goes on over a cell that no reader decodes, or refuses its file by the row that holds it.
    fn judge_unread(&self, job: &ReadJob, input: &mut InputSegment, page: usize, (iid, read): UnreadRow, indexed: bool) -> Result<()> {
        let Some(column) = undecoded_column(read)? else { return Ok(()) };
        let row = UnjudgedRow::new(page, iid, Some(column));
        match merge_w35_step::met_cell(indexed, input.unread.is_some()) {
            // The entries of an indexed output are derived from its rows, and a row without its cell would have no entry
            // there: a search would pass over it in silence.
            MetCell::Refused => Err(UnaccountedFile::unjudged(input.name, &input.key, input.rows, row)),
            // Without entries the cell is copied as it is stored, or an erase of another row of the file would never end.
            MetCell::First => self.tell_unread(job, input, row),
            MetCell::Known => Ok(()),
        }
    }

    #[expect(clippy::too_many_arguments, reason = "one page of one input, and what the merge asks of its rows")]
    fn masked_page(
        &self, job: &ReadJob, input: &mut InputSegment, place: planner::Page, path: &TaskPath,
        positions: EventPositionLayout, indexed: bool, survivors: Option<&IndexSurvivors>,
        charges: &mut Vec<Arc<MemoryReservation>>, tally: &mut Tally,
    ) -> Result<Vec<PageEvent>> {
        let previous = charges.len();
        let page = place.page;
        let events = self.read_rows(job, input, &place, path, charges, tally)?;
        self.note_units(job, input, page, &events)?;
        let events = rows_under_cap(input, events, tally);
        let events = self.living_rows(job, input, events, charges.get_mut(previous), tally)?;
        let events = unexpired_rows(job, events, tally)?;
        let (mut events, unread) = self.unmasked_rows(job, input, page, events, survivors, tally)?;
        for row in unread {
            self.judge_unread(job, input, page, row, indexed)?;
        }
        if positions == EventPositionLayout::Mixed {
            for event in &mut events {
                event.identify_legacy(input.data_digest, page);
            }
        }
        if events.is_empty() {
            drop(events);
            charges.truncate(previous);
            return Ok(Vec::new());
        }
        Ok(events)
    }

    async fn merge_tasks(&self, job: &CompactionJob, inputs: &mut Vec<InputSegment>, plan: &MergePlan, initial: MergeOutput,
        rebuild: Option<&OutputProjections<'_>>, survivors: Option<&Arc<IndexSurvivors>>, cancellation: &CancellationToken) -> Result<Merged> {
        let historical_ceiling = initial.recency.map(|date| {
            partition_ceiling(date).ok_or_else(|| crate::invalid("Historical output partition is outside the timestamp range"))
        }).transpose()?;
        let positions = initial.schema.positions;
        let recording = self.recording_for(job);
        let mut run = MergeRun {
            job, read_job: Arc::new(ReadJob::of(job)), executor: Arc::new(self.clone()),
            positions, historical_ceiling, outputs: vec![initial], recording,
            last_by_date: BTreeMap::new(), tallies: vec![Tally::default(); inputs.len()], marker: false,
            survivors: survivors.cloned(),
        };
        for input in inputs.iter_mut() { input.units.restart(); }
        let mut carried = std::collections::VecDeque::new();
        for (number, task) in plan.tasks.iter().enumerate() {
            crate::unless_closed(cancellation)?;
            let requests = task.requests(number, &mut carried)?;
            self.merge_task(inputs, plan, (&task.path, requests), &mut run, rebuild, cancellation).await?;
            self.monotonic.yield_now().await;
        }
        self.tell_missed_units(job, inputs);
        let accounted = self.settle_rows(job, inputs, run.tallies, run.marker)?;
        let written = run.recording.map(crate::key_tables::Recording::finish).transpose()?;
        Ok(Merged { outputs: run.outputs, written, accounted, unread: unread_files(inputs) })
    }

    /// Reads the pages of a task, each with its input and its place there.
    /// The synchronous reader can wait for a ranged fetch. Move it off the executor,
    /// then return every cursor even on a budget refusal so the spill retry can reuse it.
    async fn read_pages(&self, inputs: &mut Vec<InputSegment>, (path, requests): (&[u8], Vec<planner::Page>), run: &mut MergeRun<'_>, indexed: bool,
        cancellation: &CancellationToken) -> Result<(Vec<PageOfRows>, Vec<Arc<MemoryReservation>>)> {
        let path = TaskPath::of(if merge_w35_step::job_path_leads(run.job.part.len(), path.len()) { &run.job.part } else { path })?;
        let mut readers = std::mem::take(inputs);
        let mut tallies = std::mem::take(&mut run.tallies);
        let executor = Arc::clone(&run.executor);
        let read_job = Arc::clone(&run.read_job);
        let survivors = run.survivors.clone();
        let positions = run.positions;
        let token = cancellation.clone();
        let (returned, result) = run_offloaded(self.monotonic.as_ref(), move || {
            let mut charges = Vec::new();
            let pages = requests.into_iter().map(|page| {
                crate::unless_closed(&token)?;
                let input = readers.get_mut(page.segment).ok_or_else(unplaced)?;
                let tally = tallies.get_mut(page.segment).ok_or_else(unplaced)?;
                let events = executor.masked_page(&read_job, input, page, &path, positions, indexed, survivors.as_deref(), &mut charges, tally)?;
                Ok((page.segment, page.page, events))
            }).collect::<Result<Vec<_>>>();
            (readers, pages.map(|pages| (pages, charges, tallies)))
        }).await;
        *inputs = returned;
        let (pages, charges, read) = result?;
        run.tallies = read;
        Ok((pages, charges))
    }

    /// The rows of the pages in the order of the task.
    fn take_rows(&self, job: &CompactionJob, plan: &MergePlan, pages: Vec<PageOfRows>, marker: &mut bool) -> Result<TaskRows> {
        let erase_times = Self::note_erase_times(job, &pages, marker);
        let mut taken = TaskRows { rows: Vec::with_capacity(pages.len()), sources: Vec::with_capacity(pages.len()), erase_times };
        for (segment, page, events) in pages {
            taken.sources.push((segment, page));
            let source_precedence = *plan.source_precedence.get(segment).ok_or_else(unplaced)?;
            taken.rows.push(planner::PageRows { source_precedence, events });
        }
        Ok(taken)
    }

    /// Even a lone marker grants the merge authority to omit the rows it covers.
    /// Only tasks with an erase and a choice of dates or a pruning horizon need to check ties.
    fn note_erase_times(job: &CompactionJob, pages: &[PageOfRows], marker: &mut bool) -> EraseTimes {
        let notes = merge_w33_step::notes_erase_times(job.recency_mode == RecencyMode::Partition, job.horizon.is_some());
        if *marker && !notes { return EraseTimes::Ignore; }
        let found = pages.iter().flat_map(|(_, _, events)| events).any(|event| event.op == EventOp::Erase);
        *marker |= found;
        if notes && found { EraseTimes::Track } else { EraseTimes::Ignore }
    }

    /// An archived section from before the horizon can assert or retract any version of a row it shares with this
    /// task. The merge cannot drop such a version with both of its entries, so the horizon leaves out none of that
    /// row. What an erase it read covers still goes: the erase masks both entries, in every section.
    async fn rows_outside(&self, job: &CompactionJob, rebuild: Option<&OutputProjections<'_>>, taken: &TaskRows,
        cancellation: &CancellationToken) -> Result<Option<OutsideRows>> {
        match rebuild.and_then(|projections| projections.archived).zip(job.horizon) {
            Some(((basis, storage), horizon)) => {
                let events = || taken.rows.iter().flat_map(|page| &page.events);
                let iids = events().map(|event| event.iid).collect();
                let read = events().map(|event| (event.header().version(), event.valid_time.lower())).collect();
                let mut held = rtdb_fold_persisted::persisted::retained_histories(
                    basis, storage, &self.memory, &job.table, &iids, cancellation,
                ).await?;
                let later = keep_rows_held_outside(&mut held.histories, &read, horizon);
                Ok(Some((held, later)))
            }
            None => Ok(None),
        }
    }

    /// Deals each row that the merge keeps to one output, charging the task before copying each row.
    fn deal_rows(&self, inputs: &[InputSegment], taken: &TaskRows, outside: Option<&OutsideRows>,
        run: &mut MergeRun<'_>, cancellation: &CancellationToken) -> Result<(Dealt<PageEvent>, Arc<MemoryReservation>)> {
        let mut heap = planner::RowHeap::new(&taken.rows, taken.erase_times)?;
        let mut step = MergeStep::new(run.job.horizon);
        let mut whole = MergeStep::new(None);
        let mut reservation = self.memory.reserve(0)?;
        let charge = Arc::get_mut(&mut reservation).ok_or_else(|| crate::invalid("Shared reservation for a new merge task"))?;
        let mut dealt = Dealt::none();
        while let Some((stream, row)) = heap.next() {
            let event = taken.rows.get(stream).and_then(|page| page.events.get(row)).ok_or_else(unplaced)?;
            let segment = taken.sources.get(stream).ok_or_else(unplaced)?.0;
            let tally = run.tallies.get_mut(segment).ok_or_else(unplaced)?;
            let step = if kept_whole(outside, event) { &mut whole } else { &mut step };
            let found = step.visit(event, || heap.shared_erase(), &self.memory)?;
            let (counted, fate) = judge(*tally, &found);
            *tally = counted;
            let Fate::Kept(until) = fate else { continue };
            let (target, event) = self.place_row(event, Timestamp(until), (inputs, segment), run, charge, cancellation)?;
            dealt = dealt.with(target, event);
        }
        Ok((dealt, reservation))
    }

    /// The place of a kept row, and the row as the output there holds it.
    fn place_row(&self, event: &PageEvent, recency: Timestamp, source: (&[InputSegment], usize), run: &mut MergeRun<'_>,
        charge: &mut MemoryReservation, cancellation: &CancellationToken) -> Result<(usize, PageEvent)> {
        let target = self.output_of(run, recency, cancellation)?;
        charge.extend(KEPT_ROW_BYTES)?;
        let output = run.outputs.get(target).ok_or_else(unplaced)?;
        let event = kept_row(event, recency, source, run.job.recency_mode, run.historical_ceiling, output)?;
        if let Some(recording) = &mut run.recording { recording.insert(&event, target)?; }
        Ok((target, event))
    }

    /// Whether the last output of a date takes the rows of one more task.
    fn takes_more(&self, outputs: &[MergeOutput], last: usize) -> bool {
        outputs.get(last).is_some_and(|output| {
            crate::compact::neighbour_step::takes_another_task(output.bytes, self.config.dated_output_target())
        })
    }

    /// The date to which the job deals a row that stays current until `recency`.
    fn dealt_date(&self, job: &CompactionJob, recency: Timestamp) -> Result<Option<CivilDate>> {
        if job.recency_mode != RecencyMode::Partition { return Ok(None); }
        historical_partition(recency, self.config.recency_partition)
    }

    /// The output for a row that stays current until `recency`, opened if no output of its date takes another task.
    fn output_of(&self, run: &mut MergeRun<'_>, recency: Timestamp, cancellation: &CancellationToken) -> Result<usize> {
        let Some(date) = self.dealt_date(run.job, recency)? else { return Ok(0) };
        // An output grows only at the end of a task, so the rows that a task has for one date go to one output, and no
        // row's history is cut in two.
        let outputs = &mut run.outputs;
        let last = run.last_by_date.get(&date).copied();
        if let Some(index) = last && self.takes_more(outputs, index) { return Ok(index); }
        let nth = end_output(last.and_then(|index| outputs.get_mut(index)))?;
        let index = outputs.len();
        let first = outputs.first_mut().ok_or_else(unplaced)?;
        let output = self.dated_output(run.job, first, date, nth, cancellation)?;
        outputs.push(output);
        run.last_by_date.insert(date, index);
        Ok(index)
    }

    /// Opens the `nth` output of `date` beside the `first` one, which spills its pages before that.
    fn dated_output(&self, job: &CompactionJob, first: &mut MergeOutput, date: CivilDate, nth: u64,
        cancellation: &CancellationToken) -> Result<MergeOutput> {
        first.spill_retained(&self.memory, cancellation)?;
        let schema = first.schema.clone().with_recency_layout(Some(date));
        let mut output = MergeOutput::pending(first.spill.clone(), Some(date), job.output.part(), schema);
        output.nth = nth;
        output.label_column = first.label_column.clone();
        output.unit_salt = first.unit_salt.map(|_| fresh_unit_salt(&self.store)).transpose()?;
        output.sections = first.sections.as_ref().map(crate::key_tables::SectionRuns::sibling);
        output.start_spill(&self.memory, cancellation)?;
        Ok(output)
    }

    /// Merges the pages of one path into the outputs of the run. Its rows stay charged until they are written.
    async fn merge_task(&self, inputs: &mut Vec<InputSegment>, plan: &MergePlan, (path, requests): (&[u8], Vec<planner::Page>), run: &mut MergeRun<'_>,
        rebuild: Option<&OutputProjections<'_>>, cancellation: &CancellationToken) -> Result<()> {
        let job = run.job;
        let (pages, _charges) = self.read_pages(inputs, (path, requests), run, rebuild.is_some(), cancellation).await?;
        let taken = self.take_rows(job, plan, pages, &mut run.marker)?;
        let mut outside = self.rows_outside(job, rebuild, &taken, cancellation).await
            .map_err(|error| names_its_input(error, inputs, &taken.rows, &taken.sources))?;
        let (dealt, _row_charge) = self.deal_rows(inputs, &taken, outside.as_ref(), run, cancellation)?;
        match rebuild {
            Some(projections) => {
                let (outside, later) = histories_outside(outside.as_mut());
                self.write_indexed_pages(projections, &job.table, &mut run.outputs, dealt, outside, later, path, cancellation).await
                    .map_err(|error| names_its_input(error, inputs, &taken.rows, &taken.sources))?;
            }
            None => self.write_plain_pages(inputs, &mut run.outputs, dealt, path, cancellation)?,
        }
        Ok(())
    }

    /// Writes the rows dealt to each output as pages of a table without an index section.
    fn write_plain_pages(&self, inputs: &[InputSegment], outputs: &mut [MergeOutput], dealt: Dealt<PageEvent>, path: &[u8],
        cancellation: &CancellationToken) -> Result<()> {
        for (index, events) in dealt.into_outputs() {
            outputs.get_mut(index).ok_or_else(unplaced)?.write(&events, path, &self.config, &self.memory, cancellation)
                .map_err(|error| UnaccountedFile::blamed(error, &unread_files(inputs)))?;
        }
        Ok(())
    }

    fn tell_missed_units(&self, job: &CompactionJob, inputs: &[InputSegment]) {
        for input in inputs {
            if let Some(missed) = input.units.missed(self.database.uuid(), &job.table, &input.data_key, EvidenceRewrite::Merge) { self.observer.units_missed(&missed); }
        }
    }

    /// Accounts for the rows of every input.
    /// Every input is judged, so that one refusal names each file the next plan must leave out.
    fn settle_rows(&self, job: &CompactionJob, inputs: &[InputSegment], tallies: Vec<Tally>, marker: bool,
    ) -> Result<Accounted<rtdb_storage_encoding::object::ObjectName>> {
        let (mut accounted, mut refused, mut found) = (Accounted::none(self.database), Vec::new(), Vec::new());
        for (input, tally) in inputs.iter().zip(tallies) {
            let grants = granted_losses(job, input, marker);
            accounted = match accounted.settle(input.name, tally, grants, input.rows) {
                Some(next) => next,
                None => {
                    refused.push(UnaccountedFile::new(input.name, &input.key, input.rows, Some(tally.read))?);
                    found.push(format!("{}: {tally:?} under {grants:?}, of {:?} recorded", input.key, input.rows));
                    Accounted::none(self.database)
                }
            };
        }
        if !refused.is_empty() {
            return Err(UnaccountedFile::refuse(format!("A rewrite does not account for the rows of {}", found.join("; ")), &refused));
        }
        Ok(accounted)
    }

    /// Pruning establishes a new history across the task's recency outputs. A row of `outside` keeps its whole one, and a row
    /// of `later` has the events there beside those of the outputs.
    /// Ordinary merges must also observe predecessors outside the merge.
    #[expect(clippy::too_many_arguments, reason = "one task's rows, the outputs they go to and the histories they derive from")]
    async fn write_indexed_pages(
        &self, projections: &OutputProjections<'_>, table: &rtdb_storage_encoding::id::TableRef, outputs: &mut [MergeOutput],
        dealt: Dealt<PageEvent>,
        outside: RowHistories, later: RowHistories,
        path: &[u8], cancellation: &CancellationToken,
    ) -> Result<()> {
        if let Some((basis, storage)) = projections.retained {
            return self.index_outputs(projections, (table, basis, storage), outputs, dealt, path, cancellation).await;
        }
        let mut histories = RowHistories::new();
        let dealt = dealt.into_outputs();
        let mut output_events = Vec::with_capacity(dealt.len());
        let mut charges = Vec::with_capacity(dealt.len());
        for (index, events) in dealt {
            let (stored, charge) = self.write_dealt_page(outputs, index, &events, path, cancellation)?;
            add_output_history(&mut histories, &outside, &stored);
            output_events.push((index, stored));
            charges.push(charge);
        }
        complete_histories(&mut histories, outside, later);
        for (index, events) in output_events {
            crate::unless_closed(cancellation)?;
            Self::extend_sections(projections, outputs, index, &events, &histories)?;
            drop(events);
            self.spill_sections(outputs).await?;
        }
        Ok(())
    }

    /// With predecessors from a fixed root, each output is independent.
    /// Release its events and its retained histories before spilling runs or opening the next page.
    async fn index_outputs(
        &self, projections: &OutputProjections<'_>,
        (table, basis, storage): (&rtdb_storage_encoding::id::TableRef, &Snapshot, &Arc<rtdb_unit_store::cache::BufferPool>),
        outputs: &mut [MergeOutput], dealt: Dealt<PageEvent>, path: &[u8], cancellation: &CancellationToken,
    ) -> Result<()> {
        for (index, events) in dealt.into_outputs() {
            let (stored, charge) = self.write_dealt_page(outputs, index, &events, path, cancellation)?;
            drop(events);
            crate::unless_closed(cancellation)?;
            let rows = rtdb_fold_persisted::persisted::output_section_rows(
                basis, storage, &self.memory, table, stored, cancellation,
            ).await?;
            Self::extend_sections(projections, outputs, index, &rows.events, &rows.histories)?;
            drop(rows);
            drop(charge);
            self.spill_sections(outputs).await?;
        }
        Ok(())
    }

    async fn spill_sections(&self, outputs: &mut [MergeOutput]) -> Result<()> {
        if outputs.first().and_then(|output| output.sections.as_ref()).is_some_and(crate::key_tables::SectionRuns::group_fits) {
            return Ok(());
        }
        let mut held: Vec<_> = outputs.iter_mut().filter_map(|output| output.sections.as_mut()).collect();
        crate::key_tables::store_past_limit(&mut held, &self.memory, &self.store).await
    }

    /// Writes the rows dealt to one output as a page, and returns them as they are stored with the charge that holds them.
    fn write_dealt_page(
        &self, outputs: &mut [MergeOutput], index: usize, events: &[PageEvent], path: &[u8], cancellation: &CancellationToken,
    ) -> Result<(Vec<rtdb_format::event::StoredEvent>, Arc<MemoryReservation>)> {
        let charge = event_reservation(&self.memory, events, 2)?;
        let page_memory = self.memory.scope();
        let output = outputs.get_mut(index).ok_or_else(unplaced)?;
        let batch = output.schema.batch(events, &page_memory)?;
        let page = EventBatch::new(batch.as_record_batch().clone())?;
        let mut stored = Vec::with_capacity(events.len());
        for row in 0..events.len() { stored.push(page.read_event(row)?); }
        drop(page);
        output.write_page(batch, page_memory.used_bytes(), events, path, &self.config, &self.memory, cancellation)?;
        Ok((stored, charge))
    }

    /// Derives the index entries of one output from its events and the histories of their rows.
    fn extend_sections(
        projections: &OutputProjections<'_>, outputs: &mut [MergeOutput], index: usize,
        events: &[rtdb_format::event::StoredEvent], histories: &RowHistories,
    ) -> Result<()> {
        let output = outputs.get_mut(index).and_then(|output| output.sections.as_mut())
            .ok_or_else(|| crate::invalid("An indexed merge output has no section admission"))?;
        for &key in &projections.keys {
            let section = projections.maintained.derivation.derive(key, events, histories)?;
            output.extend(key.clone(), section)?;
        }
        Ok(())
    }
}

/// The input and the page that hold the row `iid`, with its id as they hold it.
fn holder_of<'a>(iid: &str, inputs: &'a [InputSegment], rows: &[planner::PageRows], sources: &[(usize, usize)],
) -> Option<(&'a InputSegment, usize, rtdb_storage_encoding::id::Iid)> {
    rows.iter().zip(sources).find_map(|(held, &(segment, page))| {
        let iid = held.events.iter().map(|event| event.iid).find(|held| held.to_string() == iid)?;
        Some((inputs.get(segment)?, page, iid))
    })
}

/// `error`, or, where it is of a cell in a version of a row that this merge only reads, the refusal of the input that holds the
/// row. That input alone is set aside, so the table's other files are merged without it. `sources` has the input and the page of
/// each entry of `rows`.
fn names_its_input(error: Anomaly, inputs: &[InputSegment], rows: &[planner::PageRows], sources: &[(usize, usize)]) -> Anomaly {
    let Some(cell) = rtdb_fold_persisted::unread_cell::UnreadCell::of(&error) else { return error };
    let Some((input, page, iid)) = holder_of(&cell.iid, inputs, rows, sources) else { return error };
    let elsewhere = cell.file.unwrap_or_else(|| "the live rows".to_owned());
    let row = UnjudgedRow { elsewhere: Some(elsewhere), ..UnjudgedRow::new(page, iid, Some(cell.column)) };
    UnaccountedFile::unjudged(input.name, &input.key, input.rows, row)
}

fn unread_files(inputs: &[InputSegment]) -> Vec<UnaccountedFile> { inputs.iter().filter_map(|input| input.unread.clone()).collect() }

fn partition_ceiling(date: CivilDate) -> Option<Timestamp> {
    merge_step::ceiling_micros(date.year(), date.epoch_day()).map(Timestamp)
}

fn historical_partition(recency: Timestamp, partition: RecencyPartition) -> Result<Option<CivilDate>> {
    if recency == Timestamp::MAX {
        return Ok(None);
    }
    let date = recency_partition(recency, partition)?;
    // A date that does not pass the row would hide it, so such a row stays with the current ones.
    let holds = crate::compact::fate_step::date_holds(date.epoch_day(), recency.0);
    Ok(merge_step::dated(date.year(), holds).then_some(date))
}

/// The date a row keeps from its source, which no cap may cover ([`crate::compact::kept_date`]).
fn preserved_recency(capped: bool, stored: Option<Timestamp>, source: Option<CivilDate>, ceiling: Timestamp) -> Result<Timestamp> {
    let source = source.and_then(partition_ceiling);
    crate::compact::kept_date::kept(capped, stored.map(|bound| bound.0), source.map(|bound| bound.0), ceiling.0)
        .map(|date| Timestamp(date.bound()))
        .ok_or_else(|| crate::invalid(if capped {
            "A capped historical file keeps no date, because the cap can hide the version that closed a row"
        } else if stored.or(source).is_none() {
            "Historical input has no representable recency bound"
        } else {
            "Historical recency exceeds the output partition"
        }))
}

impl MergeOutput {
    fn pending(spill: Arc<SpillRegion>, recency: Option<CivilDate>, part: &[u8], schema: OutputSchema) -> Self {
        Self {
            spill, part: part.to_vec(), recency, nth: 0, bytes: 0, schema, pages: MergePages::Retained(RetainedPages::default()),
            leaves: Vec::new(), sections: None, label_column: None, unit_salt: None,
        }
    }

    fn start_spill(&mut self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        crate::unless_closed(cancellation)?;
        let MergePages::Retained(retained) = &mut self.pages else { return Err(crate::invalid("Merge spill already started")); };
        let writer = ArrowFileWriter::new_reserved_sink(self.spill.create().map_err(crate::invalid)?, self.schema.schema()?.as_ref(), memory)?;
        let batches = std::mem::take(&mut retained.batches);
        self.pages = MergePages::Writing(writer);
        for batch in batches {
            self.spill_page(&batch, memory, cancellation)?;
        }
        Ok(())
    }

    fn is_retained(&self) -> bool { matches!(self.pages, MergePages::Retained(_)) }

    /// Moves the pages that the output holds in memory, if it does, to a file that takes the next ones.
    fn spill_retained(&mut self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        if self.is_retained() { self.start_spill(memory, cancellation) } else { Ok(()) }
    }

    /// Writes `events` to the file of the output, as the page `encoded` if that holds them.
    fn spill_events(&mut self, encoded: Option<FundedBatch>, events: &[PageEvent], memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<()> {
        self.spill_retained(memory, cancellation)?;
        let batch = match encoded { Some(batch) => batch, None => self.schema.batch(events, memory)? };
        self.spill_page(&batch, memory, cancellation)
    }

    fn write(&mut self, events: &[PageEvent], path: &[u8], config: &MergeConfig, memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<()> {
        crate::unless_closed(cancellation)?;
        if events.is_empty() { return Ok(()); }
        match self.keep_page(events, config, memory)? {
            PagePlace::Kept => {}
            PagePlace::Spills(encoded) => self.spill_events(encoded, events, memory, cancellation)?,
        }
        self.record_leaf(path, events)
    }

    /// Keeps `events` in memory as a page, where they are one and there is room for it.
    fn keep_page(&mut self, events: &[PageEvent], config: &MergeConfig, memory: &Arc<MemoryBudget>) -> Result<PagePlace> {
        let MergePages::Retained(retained) = &self.pages else { return Ok(PagePlace::Spills(None)) };
        let first = retained.batches.is_empty();
        if !merge_step::one_page(events.len(), config.page_size) { return Ok(PagePlace::Spills(None)); }
        // Appended origin columns can hold separate buffer reservations.
        let page_memory = memory.scope();
        let batch = self.schema.batch(events, &page_memory)?;
        Ok(match self.retain_page(batch, page_memory.used_bytes(), events.len(), config.page_size)? {
            None => PagePlace::Kept,
            Some(batch) => PagePlace::Spills(first.then_some(batch)),
        })
    }

    /// Takes `batch` among the pages in memory, or gives it back where they have no room for it.
    fn retain_page(&mut self, batch: FundedBatch, bytes: usize, rows: usize, page: usize) -> Result<Option<FundedBatch>> {
        let MergePages::Retained(retained) = &mut self.pages else { return Ok(Some(batch)) };
        let alike = batch.as_record_batch().schema() == self.schema.schema()?;
        if !merge_step::stays_in_memory(rows, page, retained.bytes, RETAINED_MERGE_BYTES, bytes, alike) { return Ok(Some(batch)); }
        retained.bytes += bytes;
        retained.batches.push(batch);
        Ok(None)
    }

    fn write_page(&mut self, batch: FundedBatch, bytes: usize, events: &[PageEvent], path: &[u8],
        config: &MergeConfig, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        crate::unless_closed(cancellation)?;
        if let Some(batch) = self.retain_page(batch, bytes, events.len(), config.page_size)? {
            self.spill_retained(memory, cancellation)?;
            self.spill_page(&batch, memory, cancellation)?;
        }
        self.record_leaf(path, events)
    }

    fn spill_page(&mut self, batch: &FundedBatch, memory: &Arc<MemoryBudget>,
        cancellation: &CancellationToken) -> Result<()> {
        crate::unless_closed(cancellation)?;
        let MergePages::Writing(writer) = &mut self.pages else { return Err(crate::invalid("Merge file already ended")); };
        writer.write_event_page(batch.as_record_batch(), memory)
    }

    fn record_leaf(&mut self, path: &[u8], events: &[PageEvent]) -> Result<()> {
        let leaf = layout::Leaf::of(self.leaves.len(), path, events)?;
        self.bytes = self.bytes.saturating_add(leaf.bytes as u64);
        self.leaves.push(leaf);
        Ok(())
    }

    fn finish(&mut self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken) -> Result<()> {
        crate::unless_closed(cancellation)?;
        let (retained, pages) = match &self.pages {
            MergePages::Retained(retained) => (true, retained.batches.len()),
            MergePages::Writing(_) | MergePages::Spilled(_) => (false, 0),
        };
        if merge_step::ends_empty(retained, pages) {
            self.start_spill(memory, cancellation)?;
        }
        self.close()
    }

    /// Ends the file that the output is written to, if there is one. No row follows.
    fn close(&mut self) -> Result<()> {
        self.pages = match std::mem::replace(&mut self.pages, MergePages::Retained(RetainedPages::default())) {
            MergePages::Writing(writer) => MergePages::Spilled(writer.finish()?.finish().map_err(crate::invalid)?),
            pages => pages,
        };
        Ok(())
    }

    pub(crate) fn max_recency(&self) -> Option<Timestamp> {
        self.leaves.iter().filter_map(|leaf| leaf.recency.map(|(_, high)| high)).max()
    }

    #[cfg(test)]
    pub(crate) fn normalize(self, table: &rtdb_storage_encoding::id::TableRef, config: &MergeConfig, memory: &Arc<MemoryBudget>, seed: StatsSeed,
        cancellation: &CancellationToken) -> Result<layout::Normalized> {
        let target = config.target_for_output(self.recency, self.max_recency())?;
        self.normalize_with_target(table, target, target, memory, seed, cancellation)
    }

    /// Writes this output as `target`, or as `otherwise` when the cold form cannot hold one of its values.
    pub(crate) fn normalize_with_target(mut self, table: &rtdb_storage_encoding::id::TableRef, mut target: crate::compact::cold_tier::ColdTarget,
        otherwise: crate::compact::cold_tier::ColdTarget, memory: &Arc<MemoryBudget>, seed: StatsSeed,
        cancellation: &CancellationToken) -> Result<layout::Normalized> {
        loop {
            let error = match layout::normalize_with_target(&self, table, target, memory, seed, cancellation) {
                Ok(normalized) => return Ok(normalized),
                Err(error) => error,
            };
            crate::unless_closed(cancellation)?;
            let refused = crate::failure::refused_by_cold_form(&error);
            match merge_step::after_refusal(self.is_retained(), error.is_memory_exhausted(), target != otherwise, refused) {
                merge_step::Renormalize::Spilled => {
                    self.start_spill(memory, cancellation)?;
                    self.finish(memory, cancellation)?;
                }
                merge_step::Renormalize::Otherwise => target = otherwise,
                merge_step::Renormalize::GiveUp => return Err(error),
            }
        }
    }
}

#[cfg(test)]
mod tests;

fn fresh_unit_salt(store: &UnitStore) -> Result<[u8; 32]> {
    let mut salt = [0; 32];
    store.keys().entropy().fill_bytes(&mut salt).map_err(|_| rtdb_value::errors::entropy_failed())?;
    Ok(salt)
}
