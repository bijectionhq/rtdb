use super::read_capture::CapturedHead;

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{HeadState, catalog::CatalogTrie, persisted::{self, KeySeek, RangeSeek, ReadKey, ReadSet, RowWindowAllowance}, catalog::Admission};
use rtdb_format::event::StoredEvent;
use rtdb_format::batch::EventBatch;
use rtdb_unit_store::cache::BufferPool;
use {
    rtdb_value::{labels::LabelScope, id::{Iid, TableRef}, error::Result, timestamp::Timestamp, coord::Cut as Basis},
    rtdb_budget::memory::MemoryBudget,
    rtdb_value::coord::TimedCut as Cut,
    rtdb_format::table_keys::TableSlug,
};
use tokio_util::sync::CancellationToken;

/// The byte admission for one retained read.
#[derive(Debug)]
pub struct ReadBudget(pub(crate) Admission);

impl ReadBudget {
    pub fn new(bytes: u64) -> Result<Self> {
        persisted::read_admission(bytes).map(Self)
    }

    pub fn charge(&mut self, bytes: u64) -> Result<()> {
        self.0.charge(bytes)
    }

    pub fn limit_bytes(&self) -> u64 { self.0.reservation().budget().limit_bytes() as u64 }
}

impl rtdb_typed::read::Admission for ReadBudget {
    fn charge(&mut self, bytes: u64) -> Result<()> { ReadBudget::charge(self, bytes) }
}

/// The file capability of one captured placement.
#[derive(Clone)]
pub struct DatabaseFiles(Arc<BufferPool>);

impl From<Arc<BufferPool>> for DatabaseFiles {
    fn from(buffers: Arc<BufferPool>) -> Self {
        Self(buffers)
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
        Admission::read(self.0.read_memory()).map(ReadBudget)
    }

    pub async fn point_histories(
        &self, head: &CapturedHead, cut: Cut, entities: impl IntoIterator<Item = (TableRef, Iid)>, bytes: u64,
    ) -> Result<PointHistories> {
        let keys = entities.into_iter().map(|(table, iid)| ReadKey::Point { table, iid }).collect();
        self.read_with_limit(head.fold(), &keys, cut, bytes).await.map(PointHistories)
    }

    pub(crate) async fn point_histories_in(
        &self, head: &CapturedHead, cut: Cut, table: &TableRef, entities: impl IntoIterator<Item = Iid>, budget: &mut ReadBudget,
    ) -> Result<PointHistories> {
        let keys = entities.into_iter().map(|iid| ReadKey::Point { table: table.clone(), iid }).collect();
        persisted::prefetch(head.fold(), &self.0, &keys, cut, &mut budget.0).await.map(PointHistories)
    }

    pub async fn range_histories(
        &self, head: &CapturedHead, cut: Cut, table: &TableRef, ranges: &[(Vec<u8>, Option<Vec<u8>>)], budget: &mut ReadBudget,
    ) -> Result<RangeHistories> {
        let keys = ranges.iter().map(|(lo, hi)| ReadKey::Range {
            table: table.clone(), lo: lo.clone(), hi: hi.clone().unwrap_or_default(),
        }).collect();
        persisted::prefetch(head.fold(), &self.0, &keys, cut, &mut budget.0).await.map(RangeHistories)
    }

    pub(crate) async fn read_with_limit(
        &self, head: &HeadState, keys: &BTreeSet<ReadKey>, at: Cut, bytes: u64,
    ) -> Result<ReadSet> {
        persisted::read_with_limit(head, &self.0, keys, at, bytes).await
    }

    pub async fn batch_time(&self, head: &CapturedHead, position: u64) -> Result<Timestamp> {
        persisted::batch_time(head.fold(), &self.0, rtdb_value::coord::Version(position)).await
    }

    pub async fn recorded_time(&self, head: &CapturedHead, position: u64) -> Result<Option<Timestamp>> {
        persisted::recorded_time(head.fold(), &self.0, rtdb_value::coord::Version(position)).await
    }

    pub async fn batch_at(&self, head: &CapturedHead, time: Timestamp) -> Result<u64> {
        persisted::batch_at(head.fold(), &self.0, time).await.map(|version| version.0)
    }

    pub async fn batch_written_at(&self, head: &CapturedHead, time: Timestamp) -> Result<u64> {
        persisted::batch_written_at(head.fold(), &self.0, time).await.map(|version| version.0)
    }

    pub async fn projected(
        &self, head: &CapturedHead, memory: &Arc<MemoryBudget>, scope: &LabelScope, cut: Cut,
    ) -> Result<Basis> {
        persisted::projected(head.fold(), &self.0, memory, scope, cut).await
    }

    pub async fn source_cut(
        &self, head: &CapturedHead, memory: &Arc<MemoryBudget>, scope: &LabelScope, projected: Basis,
    ) -> Result<Cut> {
        persisted::source_cut(head.fold(), &self.0, memory, scope, projected).await
    }

    pub(crate) async fn seek_ranges(
        &self, head: &HeadState, table: &TableRef, cut: Cut, seeks: &[KeySeek<'_>],
        counts: &(dyn Fn(&[StoredEvent]) -> bool + Send + Sync), admission: &mut Admission,
    ) -> Result<RangeSeek> {
        persisted::seek_ranges(head, &self.0, table, cut, seeks, counts, admission).await
    }

    pub(crate) async fn seek_row_window(
        &self, head: &HeadState, table: &TableRef, cut: Cut, range: &rtdb_value::id::TypedRange,
        reverse: bool, wanted: std::num::NonZeroUsize, allowance: &mut RowWindowAllowance, admission: &mut Admission,
    ) -> Result<RangeSeek> {
        persisted::seek_row_window(head, &self.0, table, cut, range, reverse, wanted, allowance, admission).await
    }

    pub(crate) async fn visit_full_trie_events(
        &self, memory: &Arc<MemoryBudget>, cancellation: &CancellationToken, slug: &TableSlug, trie: &CatalogTrie,
        visit: impl FnMut(&EventBatch) -> Result<()>,
    ) -> Result<()> {
        persisted::visit_full_trie_events(&self.0, memory, cancellation, slug, trie, visit).await
    }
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
}

/// The retained histories of the keys in each requested range.
pub struct RangeHistories(ReadSet);

impl RangeHistories {
    pub fn range(&self, table: &TableRef, lo: &[u8], hi: &[u8]) -> Result<&[(Vec<u8>, Vec<StoredEvent>)]> {
        self.0.range(table, lo, hi)
    }
}
