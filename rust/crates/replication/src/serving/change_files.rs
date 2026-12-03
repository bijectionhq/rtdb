use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::{Stream, StreamExt, stream};
use rtdb_format::data::StoredOperation;
use rtdb_index::{
    catalog::{Limits, UnannouncedBudget},
    head::{Cut, HeadState},
};
use rtdb_query::{ReadKey, prefetch, visit_full_trie_events};
use rtdb_storage::cache::BufferPool;
use rtdb_temporal::time_map::{BATCH_T, batch_pos, batches_table};
use rtdb_columnar::MemoryBudget;
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, Value, kernel::Pos, rtdb_v1::Basis};
use tokio_util::sync::CancellationToken;

use super::ChangedBatch;

pub const CHANGE_FEED_COMPACTED: &str = "rtdb/change-feed-compacted";

/// What one `(pos, t)` row costs against the read's budget.
const ROW_BYTES: u64 = 64;

/// The batches of `(from, to]`, ascending, from the `rtdb$batches` rows in the files of `head`'s catalog whose position
/// ranges meet `(from, to]`.
/// The first batch above a restore the range crosses reports it, and a range resuming after a batch a restore undid
/// refuses `rtdb/feed-restored`.
/// The rows are held within `bytes`; a range that needs more refuses `Overloaded`, and the caller asks for a shorter one.
pub(super) fn changes(
    head: HeadState, storage: Arc<BufferPool>, memory: Arc<MemoryBudget>, from: Pos, to: Pos, bytes: u64,
) -> impl Stream<Item = Result<ChangedBatch>> + Send + 'static {
    stream::once(async move { batches(&head, &storage, &memory, from, to, bytes).await })
        .flat_map(|read| stream::iter(match read {
            Ok(batches) => batches.into_iter().map(Ok).collect::<Vec<_>>(),
            Err(error) => vec![Err(error)],
        }))
}

async fn batches(
    head: &HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, from: Pos, to: Pos, bytes: u64,
) -> Result<Vec<ChangedBatch>> {
    let floor = head.catalog.fold().history_floor;
    if from.0 < floor {
        return Err(Anomaly::new(AnomalyCategory::NotFound, CHANGE_FEED_COMPACTED,
            format!("Changes after {} are older than the history floor {floor}", from.0))
            .with_context("history-floor", floor.into()));
    }
    head.meta.check_feed_resume(from.0)?;
    if to <= from { return Ok(Vec::new()); }
    let mut crossing = head.meta.restore_within(from.0, to.0);
    let table = batches_table();
    let flushed = head.catalog.flushed(&table).unwrap_or_default();
    if to > flushed {
        return Err(Anomaly::incorrect("rtdb/change-feed-unflushed",
            format!("Changes through {} reach past the flushed batches at {}", to.0, flushed.0)));
    }
    let mut admission = UnannouncedBudget::new(Limits { unannounced_bytes: bytes, l0_files_per_table: u32::MAX })?.admit(0, 0)?;
    let mut rows = BTreeMap::<u64, Timestamp>::new();
    if let Some(entry) = head.snapshot.table_entry(&table) {
        let cancellation = CancellationToken::new();
        for trie in head.snapshot.trie_entries_covering(&table, from, to) {
            visit_full_trie_events(storage, memory, &cancellation, &entry.slug, trie, |events| {
                for row in 0..events.len() {
                    let event = events.read_event(row)?;
                    if trie.hides(&event.header()) { continue; }
                    let (Some(position), StoredOperation::Put(cells)) = (batch_pos(event.iid), &event.operation) else { continue };
                    if position <= from.0 || position > to.0 { continue; }
                    admission.charge(ROW_BYTES)?;
                    rows.insert(position, batch_time(cells.get(BATCH_T))?);
                }
                Ok(())
            }).await?;
        }
    }
    let incarnation = head.cut().basis.incarnation();
    let cut = |position: u64, system_time: Timestamp| Cut { basis: Basis::new(incarnation, position), system_time };
    // The cut before the first batch is `from` at the time of the last batch at or below it.
    let before = BTreeSet::from([ReadKey::BatchTime { pos: from.0 }]);
    let before = prefetch(head, storage, &before, head.cut(), &mut admission).await?.batch_time(from.0)?;
    let mut previous = cut(from.0, before.unwrap_or(Timestamp::MIN));
    Ok(rows.into_iter().map(|(position, time)| {
        let restored = crossing.filter(|restore| position > restore.at);
        if restored.is_some() { crossing = None; }
        let batch = ChangedBatch { cut: cut(position, time), previous, restored };
        previous = batch.cut;
        batch
    }).collect())
}

fn batch_time(value: Option<&Value>) -> Result<Timestamp> {
    match value {
        Some(Value::I64(micros) | Value::Timestamp { value: micros, .. }) => Ok(Timestamp(*micros)),
        _ => Err(Anomaly::fault("rtdb/batch-time-invalid", "An `rtdb$batches` row has no batch time")),
    }
}

#[cfg(test)]
mod tests {
    use futures::TryStreamExt;
    use rtdb_index::{catalog::PageCache, fold_meta::FoldMeta};
    use rtdb_storage::{MemoryStore, ObjectStore};
    use rtdb_trie::TrieConfig;
    use rtdb_types::kernel::Incarnation;

    use super::*;

    /// `catalog` with `record`'s table given its oid, as the transaction that wrote it would have.
    fn registered(catalog: &rtdb_index::catalog::BoundedCatalog, record: &rtdb_format::PublishRecord) -> rtdb_index::catalog::BoundedCatalog {
        catalog.with_allocations_of(&catalog.table_catalog().with_entries_for([record.publication().table.clone()]).unwrap()).unwrap()
    }

    fn head(history_floor: u64) -> HeadState {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let head = HeadState::empty(Incarnation([1; 32]), FoldMeta::new([1; 16]), &store, PageCache::new(MemoryBudget::new(1 << 20)), TrieConfig::default(),
            rtdb_types::LineageKeys::for_tests());
        let catalog = head.catalog.with_fold(rtdb_index::catalog::FoldImage { history_floor, ..head.catalog.fold().clone() });
        HeadState { catalog: Arc::new(catalog), ..head }
    }

    async fn read(head: HeadState, from: u64, to: u64) -> Result<Vec<ChangedBatch>> {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let storage = Arc::new(BufferPool::new(store, 1 << 20));
        changes(head, storage, MemoryBudget::new(1 << 20), Pos(from), Pos(to), 1 << 20).try_collect().await
    }

    /// A head whose `rtdb$batches` table has two flushed files, of batches 1 and 2 and of batches 4 and 5, with the
    /// later file's data object deleted from the store both share.
    async fn head_without_the_later_file() -> (HeadState, Arc<dyn ObjectStore>) {
        use rtdb_index::{LiveIndex, StagedWrite, TableCatalog, catalog::{BoundedCatalog, CatalogEvent}};
        use rtdb_types::{TransactionKey, TxId};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 22);
        let key = |tx: i64| TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx * 10) };
        let frozen = |flushed: Option<TransactionKey>, txs: [i64; 2]| {
            let mut live = LiveIndex::new(flushed, TrieConfig::default());
            let mut previous = flushed;
            for tx in txs {
                live = live.apply(&StagedWrite::new(key(tx), previous, BTreeMap::new()).unwrap()).unwrap();
                previous = Some(key(tx));
            }
            live.freeze(key(txs[1])).unwrap()
        };
        let catalog = BoundedCatalog::empty(Incarnation([1; 32]), TableCatalog::default(), &store, rtdb_types::ObjectNameKey::for_tests(), PageCache::new(MemoryBudget::new(1 << 20)));
        let [earlier] = <[_; 1]>::try_from(crate::flush_cut(&frozen(None, [1, 2]), Pos(2), &catalog, &store, &memory, rtdb_types::StatsSeed::for_tests()).await.unwrap()).unwrap();
        let catalog = registered(&catalog, &earlier).step(Pos(3), &CatalogEvent::Publish(earlier)).unwrap();
        let [later] = <[_; 1]>::try_from(crate::flush_cut(&frozen(Some(key(2)), [4, 5]), Pos(5), &catalog, &store, &memory, rtdb_types::StatsSeed::for_tests()).await.unwrap()).unwrap();
        let data = later.publication().outputs[0].name;
        let catalog = registered(&catalog, &later).step(Pos(6), &CatalogEvent::Publish(later)).unwrap();
        store.delete(&rtdb_storage::ObjectKey::new(rtdb_format::keys::published_object_key(data).unwrap()).unwrap()).await.unwrap();
        let meta = FoldMeta::new([1; 16]).advance(Cut { basis: Basis::new([1; 16], 6), system_time: Timestamp(60) }).unwrap();
        let head = HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(key(5)), TrieConfig::default()), rtdb_types::LineageKeys::for_tests()).unwrap();
        (head, store)
    }

    #[tokio::test]
    async fn a_change_feed_does_not_open_files_that_start_after_its_upper_bound() {
        let (head, store) = head_without_the_later_file().await;
        let storage = Arc::new(BufferPool::new(store, 1 << 20));
        let batches: Vec<ChangedBatch> = changes(head, storage, MemoryBudget::new(1 << 20), Pos(0), Pos(2), 1 << 20).try_collect().await.unwrap();
        assert_eq!(batches.iter().map(|batch| batch.cut.basis.position()).collect::<Vec<_>>(), vec![1, 2]);
    }

    #[tokio::test]
    async fn a_range_below_the_history_floor_is_compacted_and_one_above_the_flushed_batches_is_refused() {
        assert_eq!(read(head(5), 4, 8).await.unwrap_err().code, CHANGE_FEED_COMPACTED);
        assert_eq!(read(head(5), 5, 8).await.unwrap_err().code, "rtdb/change-feed-unflushed");
        assert!(read(head(5), 5, 5).await.unwrap().is_empty(), "an empty range at the floor reads nothing");
    }
}
