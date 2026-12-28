#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_files_step;

use self::read_files_step::{Ended, PageKind};
use super::read_capture::{CapturedHead, HeadAt};

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{HeadState, persisted::{self, KeySeek, RangeSeek, ReadKey, ReadSet, RowWindowAllowance}};
pub use rtdb_fold_persisted::persisted::ScopedCut;
use rtdb_catalog::{CatalogTrie, Admission};
use rtdb_format::event::StoredEvent;
use rtdb_format::batch::EventBatch;
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_domain::scope::{ScopeGrant, ScopeFilter}, rtdb_storage_encoding::{id::Iid, coord::Cut as Basis}, rtdb_value::{id::TableRef, error::Result, timestamp::Timestamp},
    rtdb_budget::memory::MemoryBudget,
    rtdb_storage_encoding::coord::TimedCut as Cut,
    rtdb_format::table_keys::TableSlug,
};
use tokio_util::sync::CancellationToken;

/// The byte admission for one retained read. Its fetched rows and the state built from them add up.
#[derive(Debug)]
pub struct ReadBudget(pub(crate) Admission);

impl ReadBudget {
    pub fn new(bytes: u64) -> Result<Self> {
        Self::bounded(&MemoryBudget::new(read_files_step::admitted_bytes(bytes)), bytes)
    }

    /// A read's admission charged to `memory` and its ancestors, refusing past `bytes` or once `memory` has no room.
    pub fn bounded(memory: &Arc<MemoryBudget>, bytes: u64) -> Result<Self> {
        Admission::typed_read(&memory.scope_of_read(read_files_step::admitted_bytes(bytes))).map(Self)
    }

    pub fn charge(&mut self, bytes: u64) -> Result<()> {
        self.0.charge(bytes)
    }

    /// A separate reservation for projected values held alongside this scan.
    pub fn projection(&self) -> Result<Self> {
        Admission::typed_read(self.0.reservation().budget()).map(Self)
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> { self.0.reservation().budget() }

    pub fn limit_bytes(&self) -> u64 { read_files_step::reported_bytes(self.0.reservation().budget().limit_bytes()) }
}

impl rtdb_budget::admission::Admission for ReadBudget {
    fn admit(&mut self, bytes: u64) -> Result<()> { ReadBudget::charge(self, bytes) }
    fn charged(&self) -> u64 { rtdb_budget::admission::Admission::charged(&self.0) }
    fn release(&mut self, bytes: u64) { rtdb_budget::admission::Admission::release(&mut self.0, bytes) }
    fn ceiling(&mut self) -> &mut Option<u64> { rtdb_budget::admission::Admission::ceiling(&mut self.0) }
    fn headroom(&self) -> Option<u64> { rtdb_budget::admission::Admission::headroom(&self.0) }
}

/// The file capability of one captured placement.
#[derive(Clone)]
pub struct DatabaseFiles(Arc<BufferPool>);

impl From<Arc<BufferPool>> for DatabaseFiles {
    fn from(buffers: Arc<BufferPool>) -> Self {
        Self(buffers)
    }
}

/// The future owns this observation across awaits, including a dropped request.
struct FeedObservation {
    io: Option<Arc<rtdb_unit_store::cache::ReadIo>>,
    kind: &'static str,
    outcome: &'static str,
    retained_bytes: usize,
}

impl FeedObservation {
    fn finish(&mut self, read: std::result::Result<usize, &rtdb_value::error::Anomaly>) {
        let (ended, retained_bytes) = read_files_step::settled(read);
        self.outcome = match ended {
            Ended::Complete => "complete",
            Ended::Refused => "refused",
        };
        self.retained_bytes = retained_bytes;
    }
}

impl Drop for FeedObservation {
    fn drop(&mut self) {
        if let Some(io) = &self.io {
            tracing::debug!(target: "rtdb::operator::physical_read", ?io, kind = self.kind,
                outcome = self.outcome, retained_bytes = self.retained_bytes, "feed history");
        }
    }
}

impl DatabaseFiles {
    /// Supplies files to a query or resolution engine at its existing typed entry point.
    pub fn engine_files(&self) -> &Arc<BufferPool> {
        &self.0
    }

    /// Returns a view of these database files whose reads run under `ctx` (Pass G §3.2).
    pub fn with_read_context(&self, ctx: &rtdb_unit_store::ReadContext) -> Self {
        Self(self.0.with_read_context(ctx))
    }

    /// Returns a view of these database files bound to `source` (Pass G §3.2).
    pub fn with_read_context_source(&self, source: &rtdb_unit_store::ReadContextSource) -> Self {
        Self(self.0.with_read_context_source(source.clone()))
    }

    pub fn pool_retained_bytes(&self) -> usize {
        self.0.pool_retained_bytes()
    }

    pub fn scan_byte_limit(&self) -> usize {
        self.0.scan_byte_limit()
    }

    pub fn read_budget(&self) -> Result<ReadBudget> {
        ReadBudget::bounded(self.0.read_memory(), u64::MAX)
    }

    /// Builds an isolated analytical file view over the shared sealed [`rtdb_unit_store::unit_store::UnitStore`]
    /// with its own dedicated [`BufferPool`] cache budget, so analytical scans never evict or starve OLTP RAM.
    pub fn analytical_isolated(
        store: Arc<rtdb_unit_store::unit_store::UnitStore>,
        cache_bytes: usize,
        monotonic: Arc<dyn bijection_effects::Monotonic>,
    ) -> Self {
        Self(Arc::new(BufferPool::new(store, cache_bytes, monotonic)))
    }

    /// Derives an isolated analytical file view sharing this handle's sealed object store and `rtdb-read-tiers`
    /// backing store under a separate `cache_bytes` cache budget.
    pub fn isolated_for_analytics(&self, cache_bytes: usize) -> Self {
        Self::analytical_isolated(
            Arc::clone(self.0.object_store()),
            cache_bytes,
            Arc::clone(self.0.monotonic()),
        )
    }

    /// Creates a read budget funded strictly from an isolated analytical [`MemoryBudget`].
    pub fn analytical_budget(&self, memory: &Arc<MemoryBudget>) -> Result<ReadBudget> {
        ReadBudget::bounded(memory, read_files_step::reported_bytes(memory.limit_bytes()))
    }

    pub async fn point_histories(
        &self, head: &CapturedHead, cut: Cut, entities: impl IntoIterator<Item = (TableRef, Iid)>, bytes: u64, scope: &ScopeFilter,
    ) -> Result<PointHistories> {
        let keys = entities.into_iter().map(|(table, iid)| ReadKey::Point { table, iid }).collect();
        let head = &head.read_at(cut);
        let mut reads = persisted::read_with_limit(head.fold(), &self.0, &keys, head.selected(), bytes).await?;
        reads.leave_dropped(|table| head.fold().meta.shown_from(table, cut.basis.version()));
        reads.project_point_redactions(|table| scope.for_table(crate::scope_filter::scope_column_at_cut(head, table, cut.basis).is_some()));
        Ok(PointHistories(reads))
    }

    /// What stood of each of `entities` at `cut`: all that a change there can replace. A row that every commit writes again
    /// keeps its whole history, so a feed reads this and not [`Self::point_histories`].
    pub async fn standing_rows(
        &self, head: &CapturedHead, cut: Cut, entities: impl IntoIterator<Item = (TableRef, Iid)>, bytes: u64, scope: &ScopeFilter,
    ) -> Result<StandingRows> {
        let keys = entities.into_iter().map(|(table, iid)| ReadKey::Believed { table, iid, from: Timestamp::MIN }).collect();
        let head = &head.read_at(cut);
        let mut reads = persisted::read_with_limit(head.fold(), &self.0, &keys, head.selected(), bytes).await?;
        reads.leave_dropped(|table| head.fold().meta.shown_from(table, cut.basis.version()));
        reads.project_point_redactions(|table| scope.for_table(crate::scope_filter::scope_column_at_cut(head, table, cut.basis).is_some()));
        Ok(StandingRows(reads))
    }

    /// One observed view shares the captured read's cache, admission and cancellation.
    /// No storage counters enter a change frame or a restricted reader's diagnostics.
    fn feed_storage(&self, scope: &ScopeFilter, kind: &'static str) -> (Arc<BufferPool>, FeedObservation) {
        let enabled = tracing::enabled!(target: "rtdb::operator::physical_read", tracing::Level::DEBUG);
        let (storage, io) = if read_files_step::observes(matches!(scope, ScopeFilter::Unrestricted), enabled) {
            let (storage, io) = self.0.observe_io();
            (storage, Some(io))
        } else {
            (Arc::clone(&self.0), None)
        };
        (storage, FeedObservation { io, kind, outcome: "cancelled", retained_bytes: 0 })
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn feed_point_histories(
        &self, head: &CapturedHead, table: &TableRef, entities: impl ExactSizeIterator<Item = Iid>, window: Option<persisted::FeedWindow>,
        columns: Option<&BTreeSet<String>>, scope: &ScopeFilter, budget: &mut ReadBudget,
    ) -> Result<ReadSet> {
        let (storage, mut observation) = self.feed_storage(scope, "keyed");
        let readable = |event: &StoredEvent| crate::feeds::readable(head, table, event, scope);
        let reads = read_files_step::filters_events(matches!(scope, ScopeFilter::Unrestricted)).then_some(&readable as persisted::ReadsPut<'_>);
        let result = async {
            let reader = persisted::FeedReader::open(head.fold(), &storage, table, &mut budget.0, columns).await?;
            reader.within(window, reads).points(entities).await
        }.await;
        observation.finish(result.as_ref().map(|points| points.bytes()));
        result
    }

    fn range_keys(table: &TableRef, ranges: &[(Vec<u8>, Option<Vec<u8>>)]) -> BTreeSet<ReadKey> {
        ranges.iter().map(|(lo, hi)| ReadKey::Range {
            table: table.clone(), lo: lo.clone(), hi: read_files_step::upper_end(hi.clone(), Vec::new()),
        }).collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn feed_range_histories(
        &self, head: &CapturedHead, table: &TableRef, ranges: &[(Vec<u8>, Option<Vec<u8>>)], window: persisted::FeedWindow,
        cells: Option<rtdb_domain::cell::CellRange>, columns: Option<&BTreeSet<String>>,
        scope: &ScopeFilter, budget: &mut ReadBudget,
    ) -> Result<persisted::FeedRanges> {
        let (storage, mut observation) = self.feed_storage(scope, "range");
        let readable = |event: &StoredEvent| crate::feeds::readable(head, table, event, scope);
        let reads = read_files_step::filters_events(matches!(scope, ScopeFilter::Unrestricted)).then_some(&readable as persisted::ReadsPut<'_>);
        let result = async {
            let reader = persisted::FeedReader::open(head.fold(), &storage, table, &mut budget.0, columns).await?;
            reader.within(Some(window), reads).ranges(ranges, cells).await
        }.await;
        observation.finish(result.as_ref().map(|ranges| ranges.bytes()));
        result
    }

    /// The rows of `ranges` that a page names: by the owner's postings, by a commit of its window, or by an erase.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn feed_named_histories(
        &self, head: &CapturedHead, table: &TableRef, rows: persisted::PageRows<'_>, ranges: &[(Vec<u8>, Option<Vec<u8>>)],
        window: persisted::FeedWindow, cells: Option<rtdb_domain::cell::CellRange>,
        columns: Option<&BTreeSet<String>>, scope: &ScopeFilter, budget: &mut ReadBudget,
    ) -> Result<persisted::FeedRanges> {
        let kind = match read_files_step::page_kind(rows.signed.is_some()) {
            PageKind::Signed => "signed",
            PageKind::Changed => "changed",
        };
        let (storage, mut observation) = self.feed_storage(scope, kind);
        let readable = |event: &StoredEvent| crate::feeds::readable(head, table, event, scope);
        let reads = read_files_step::filters_events(matches!(scope, ScopeFilter::Unrestricted)).then_some(&readable as persisted::ReadsPut<'_>);
        let result = async {
            let reader = persisted::FeedReader::open(head.fold(), &storage, table, &mut budget.0, columns).await?;
            reader.within(Some(window), reads).named(rows, ranges, cells).await
        }.await;
        observation.finish(result.as_ref().map(|ranges| ranges.bytes()));
        result
    }

    pub async fn range_histories(
        &self, head: &CapturedHead, cut: Cut, table: &TableRef, ranges: &[(Vec<u8>, Option<Vec<u8>>)], budget: &mut ReadBudget,
    ) -> Result<RangeHistories> {
        let keys = Self::range_keys(table, ranges);
        let head = &head.read_at(cut);
        let mut reads = persisted::prefetch(head.fold(), &self.0, &keys, head.selected(), &mut budget.0).await?;
        reads.leave_dropped(|table| head.fold().meta.shown_from(table, cut.basis.version()));
        Ok(RangeHistories(reads))
    }

    /// Reads `keys` at the head, charging what it holds to `budget`.
    pub(crate) async fn read_under(
        &self, head: &HeadState, keys: &BTreeSet<ReadKey>, budget: &mut ReadBudget,
    ) -> Result<ReadSet> {
        persisted::prefetch(head, &self.0, keys, head.cut(), &mut budget.0).await
    }

    pub async fn batch_time(&self, head: &CapturedHead, position: u64) -> Result<Timestamp> {
        persisted::batch_time(head.fold(), &self.0, rtdb_storage_encoding::coord::Version(position)).await
    }

    pub async fn recorded_time(&self, head: &CapturedHead, position: u64) -> Result<Option<Timestamp>> {
        persisted::surviving_data_time(head.fold(), &self.0, rtdb_storage_encoding::coord::Version(position)).await
    }

    pub(crate) async fn first_surviving_version_at_or_after(&self, head: &CapturedHead, time: Timestamp) -> Result<Option<u64>> {
        persisted::first_surviving_version_at_or_after(head.fold(), &self.0, time).await
            .map(|version| version.map(|version| version.0))
    }

    pub async fn batch_written_at(&self, head: &CapturedHead, time: Timestamp) -> Result<u64> {
        persisted::batch_written_at(head.fold(), &self.0, time).await.map(|version| version.0)
    }

    pub async fn projected(
        &self, head: &CapturedHead, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, cut: Cut,
    ) -> Result<Basis> {
        persisted::projected(head.fold(), &self.0, memory, scope, cut).await
    }

    /// Whether the batch at `position` names a label `scope` reads, or none where the head no longer holds its row.
    pub async fn batch_names(
        &self, head: &CapturedHead, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, position: u64,
    ) -> Result<Option<bool>> {
        persisted::batch_names(head.fold(), &self.0, memory, position, scope).await
    }

    pub async fn source_cut(
        &self, head: &CapturedHead, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, projected: Basis,
    ) -> Result<Cut> {
        persisted::source_cut(head.fold(), &self.0, memory, scope, projected).await
    }

    /// Where the cursor `projected` of a feed of `scope` lies on the line.
    pub async fn scoped_cut(
        &self, head: &CapturedHead, memory: &Arc<MemoryBudget>, scope: &ScopeGrant, projected: Basis,
    ) -> Result<persisted::ScopedCut> {
        persisted::scoped_cut(head.fold(), &self.0, memory, scope, projected).await
    }

    pub(crate) async fn seek_ranges(
        &self, head: &HeadAt<'_>, table: &TableRef, seeks: &[KeySeek<'_>],
        counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync), admission: &mut Admission,
    ) -> Result<RangeSeek> {
        persisted::seek_ranges(head.fold(), &self.0, table, head.selected(), seeks, counts, admission).await
    }

    pub(crate) async fn seek_row_window(
        &self, head: &HeadAt<'_>, table: &TableRef, range: &rtdb_value::id::TypedRange,
        reverse: bool, wanted: std::num::NonZeroUsize, allowance: &mut RowWindowAllowance, admission: &mut Admission,
    ) -> Result<RangeSeek> {
        persisted::seek_row_window(head.fold(), &self.0, table, head.selected(), range, reverse, wanted, allowance, admission).await
    }

    pub(crate) async fn visit_full_trie_events(
        &self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, slug: &TableSlug, trie: &CatalogTrie,
        visit: impl FnMut(&EventBatch) -> Result<()>,
    ) -> Result<()> {
        persisted::visit_full_trie_events(&self.0, memory, cancellation, slug, trie, visit).await
    }
}

/// The versions of some rows that stood at one cut, newest first.
pub struct StandingRows(ReadSet);

impl StandingRows {
    pub fn of(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> { self.0.believed(table, iid, Timestamp::MIN) }
}

/// Entity histories retained for a feed.
pub struct PointHistories(ReadSet);

impl PointHistories {
    pub fn point(&self, table: &TableRef, iid: Iid) -> Result<&[StoredEvent]> {
        self.0.point(table, iid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_restricted_point_history_reads_a_closed_unit_as_a_delete() -> Result<()> {
        use rtdb_fold_core::erasure::LineageErasures;
        use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer, meta::BranchTable};
        use rtdb_format::event::StoredOperation;
        use {rtdb_domain::scope::ScopeTagColumn, rtdb_storage_encoding::{position::{TransactionKey, TxId}, key_id::KeyId}, rtdb_value::{ordered::StructFields, time::Interval, value::Value}};

        let database = [1; 16];
        let base = CapturedHead::empty_in_memory(database);
        let rows = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys())?;
        let table = TableRef::new("public", "docs");
        let cut = Cut { basis: Basis::new(database, 1), system_time: Timestamp(10) };
        let valid = Interval::from_micros(20, 30)?;
        let mut batch = TransactionBuffer::new(rows.snapshot(), TransactionKey { tx_id: TxId(1), system_time: cut.system_time }, MemoryBudget::new(1 << 20))?;
        batch.put(table.clone(), StructFields::from([
            ("_id".into(), Value::I64(1)),
            ("label".into(), Value::Binary(vec![1])),
            (rtdb_typed_model::model::UNITS.into(), Value::list(vec![Value::Binary(b"closed".to_vec())])),
        ]), valid)?;
        let iid = batch.last_buffered_event(&table).unwrap().iid;
        rows.apply(&batch.stage()?)?;
        let mut mask = LineageErasures::default();
        mask.close_units([KeyId::of(b"closed").0], Timestamp(40));
        let meta = base.fold().meta.advance(cut)?.define(table.clone(), BranchTable {
            visibility: Some(ScopeTagColumn { column: "label".into() }), ..BranchTable::default()
        }, Timestamp::MIN)?;
        let head = CapturedHead::from(base.fold().clone().with_snapshot(rows.snapshot())
            .with_meta(Arc::new(meta)).with_lineage_erasures(Arc::new(mask)));
        let files = DatabaseFiles::from(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())));
        let all = files.point_histories(&head, cut, [(table.clone(), iid)], 1 << 20, &ScopeFilter::Unrestricted).await?;
        let unrestricted = all.point(&table, iid)?;
        assert_eq!(unrestricted[0].operation, StoredOperation::Redacted);
        assert_eq!(unrestricted[0].valid_time, valid);
        let scope = ScopeFilter::scoped(ScopeGrant { read: BTreeSet::from([vec![1]]), ..ScopeGrant::default() });
        let points = files.point_histories(&head, cut, [(table.clone(), iid)], 1 << 20, &scope).await?;
        let restricted = points.point(&table, iid)?;
        assert_eq!(restricted, [StoredEvent { operation: StoredOperation::DELETE, ..unrestricted[0].clone() }]);
        Ok(())
    }

    #[test]
    fn adapter_read_admissions_share_the_configured_memory_above_sixty_four_mib() {
        let mib = 1 << 20;
        let buffers = Arc::new(BufferPool::in_memory(96 * mib, rtdb_effects::system::monotonic()));
        let files = DatabaseFiles::from(Arc::clone(&buffers));
        let mut first = files.read_budget().unwrap();
        let mut second = files.read_budget().unwrap();

        assert_eq!(first.limit_bytes(), (96 * mib) as u64);
        first.charge((65 * mib) as u64).unwrap();
        assert!(second.charge((32 * mib) as u64).is_err());
        assert_eq!(buffers.pool_retained_bytes(), 65 * mib);
        drop(first);
        second.charge((32 * mib) as u64).unwrap();
        assert_eq!(buffers.pool_retained_bytes(), 32 * mib);
        drop(second);
        assert_eq!(buffers.pool_retained_bytes(), 0);
    }

    #[test]
    fn isolated_analytical_files_isolate_cache_and_memory_budgets_from_oltp() {
        let mib = 1 << 20;
        let oltp_buffers = Arc::new(BufferPool::in_memory(64 * mib, rtdb_effects::system::monotonic()));
        let oltp_files = DatabaseFiles::from(Arc::clone(&oltp_buffers));
        let analytical_files = oltp_files.isolated_for_analytics(8 * mib);

        assert!(Arc::ptr_eq(oltp_files.engine_files().object_store(), analytical_files.engine_files().object_store()));
        let analytical_memory = MemoryBudget::new(4 * mib);
        let mut analytical_budget = analytical_files.analytical_budget(&analytical_memory).unwrap();
        assert_eq!(analytical_budget.limit_bytes(), (4 * mib) as u64);

        analytical_budget.charge((3 * mib) as u64).unwrap();
        assert_eq!(analytical_memory.used_bytes(), 3 * mib);
        assert_eq!(oltp_buffers.pool_retained_bytes(), 0);
        assert!(analytical_budget.charge((2 * mib) as u64).is_err());

        drop(analytical_budget);
        assert_eq!(analytical_memory.used_bytes(), 0);
    }
}

/// The retained histories of the keys in each requested range.
pub struct RangeHistories(ReadSet);

impl RangeHistories {
    pub fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.0.range(table, lo, hi)
    }
}
