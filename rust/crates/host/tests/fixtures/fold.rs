//! In-memory database fixtures for tests above the cell, so a session or protocol test builds a database without
//! naming the store, the fold's heads or its partition state.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_blob::key::ObjectKey;
use rtdb_budget::{kernel::DatabaseId, memory::MemoryBudget};
use rtdb_cell::database_handle::{read_capture::CapturedHead, read_files::DatabaseFiles};
use rtdb_columnar::object_keys::published_object_key;
use rtdb_fold_persisted::{
    HeadState, PartitionState,
    catalog::{BoundedCatalog, CatalogEvent, PageCache, TableCatalog},
    history::{Restore, ShardPlacement},
    live::{IndexBatch, LiveIndex, StagedWrite, TableWrite, TransactionBuffer},
    history::DbHead, meta::Visibility,
    read::{DatabaseCapture, Read},
};
use rtdb_format::{
    event::{StoredEvent, StoredOperation},
    log_record::shard::{PlaceRange, ShardId, ShardRecord},
    trie::TrieConfig,
};
use rtdb_query::DatabaseSnapshot;
use rtdb_tx::transact::Declaration;
use rtdb_store::{ObjectStore as _, memory::MemoryStore};
use rtdb_unit_store::{ObjectStore, cache::BufferPool};
use rtdb_value::{
    coord::{Cut as Basis, TimedCut as Cut, Version},
    id::{EntityId, TableRef},
    ordered::StructFields,
    position::{TransactionKey, TxId},
    time::Interval,
    timestamp::Timestamp,
    value::Value,
};

/// A fresh in-memory object store.
pub fn memory_store() -> Arc<dyn ObjectStore> {
    Arc::new(MemoryStore::default())
}

/// A 1 MiB buffer pool over a fresh in-memory object store.
pub fn buffer_pool() -> Arc<BufferPool> {
    Arc::new(BufferPool::new(memory_store(), 1 << 20, rtdb_effects::system::monotonic()))
}

fn empty_fold(database: [u8; 16], store: &Arc<dyn ObjectStore>) -> HeadState {
    let mut raw = [0u8; 32];
    raw[..16].copy_from_slice(&database);
    HeadState::empty(
        DatabaseId(raw), DbHead::genesis(database), store, PageCache::new(MemoryBudget::new(1 << 20)), Default::default(),
        rtdb_keys::memory::lineage_keys(),
    )
}

/// The empty head of `database`, born with no table, over a fresh in-memory store.
pub fn empty_head(database: [u8; 16]) -> CapturedHead {
    empty_fold(database, &memory_store()).into()
}

/// The read of `database`'s empty head at its own cut, over a fresh buffer pool.
pub fn empty_capture(database: [u8; 16]) -> DatabaseCapture {
    let store = memory_store();
    let head = empty_fold(database, &store);
    let read = rtdb_fold_persisted::read::read(&head, None, head.cut()).unwrap();
    DatabaseCapture::from_read(read, Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()))).unwrap()
}

/// The placement in which shard `shard` owns `ranges` and home the rest, as one placement record at version 1 sets it.
pub fn placement(ranges: &[PlaceRange], shard: ShardId) -> ShardPlacement {
    let place = ShardRecord::Place { places: ranges.to_vec(), shard, epoch: 1 };
    DbHead::genesis([1; 16]).fold_shard_record(&place, 1).unwrap().shard_placement().clone()
}

/// An in-memory database of committed writes with no store behind it, for statement tests that need rows.
pub struct MemoryDatabase(PartitionState);

impl Default for MemoryDatabase {
    fn default() -> Self {
        Self(PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap())
    }
}

impl MemoryDatabase {
    /// Commits a put of `document` into `table` over `valid`, as the transaction `key`.
    pub fn put(&self, key: TransactionKey, table: TableRef, document: StructFields<Value>, valid: Interval, memory: &Arc<MemoryBudget>) {
        let mut buffer = TransactionBuffer::new(self.0.value().snapshot(), key, Arc::clone(memory)).unwrap();
        buffer.put(table, document, valid).unwrap();
        self.0.apply(&buffer.stage().unwrap()).unwrap();
    }

    /// The engine's database over the committed writes so far, over a fresh buffer pool.
    pub fn snapshot(&self) -> DatabaseSnapshot {
        DatabaseSnapshot::new(
            vec![rtdb_fold_persisted::read::over_bare_snapshot(self.0.value().snapshot())],
            buffer_pool(),
            rtdb_query::open_source,
        )
    }
}

/// A database at position 9 whose `docs` table has two flushed files, of the rows batches 1 and 2 wrote and of those
/// batches 5 and 6 wrote, each flush published at the two positions after it, with the later file's data object
/// deleted from the store both share.
pub struct FlushedDocs {
    head: HeadState,
    storage: DatabaseFiles,
}

impl FlushedDocs {
    pub async fn without_the_later_file() -> Self {
        let store = memory_store();
        let memory = MemoryBudget::new(1 << 22);
        let key = |tx: i64| TransactionKey { tx_id: TxId(tx), system_time: Timestamp(tx * 10) };
        let put = |tx: i64| {
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_keys::memory::lineage_keys().table(&docs()).of(&EntityId::Integer(tx)),
                system_from: Timestamp(tx * 10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(tx))])), recency: None };
            let batch = IndexBatch::copy_events(&[event], &StructFields::new(), &memory).unwrap();
            BTreeMap::from([(docs(), TableWrite::new(StructFields::new(), Some(batch)))])
        };
        let frozen = |flushed: Option<TransactionKey>, txs: [i64; 2]| {
            let mut live = LiveIndex::new(flushed, TrieConfig::default());
            let mut previous = flushed;
            for tx in txs {
                live = live.apply(&StagedWrite::new(key(tx), previous, put(tx)).unwrap()).unwrap();
                previous = Some(key(tx));
            }
            live.freeze(key(txs[1])).unwrap()
        };
        let mut catalog = BoundedCatalog::empty(DatabaseId([1; 32]), TableCatalog::default().with_system_tables().unwrap().with_entries_for([docs()]).unwrap(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(MemoryBudget::new(1 << 20)));
        let stores = |_: &TableRef| Arc::clone(&store);
        for (at, record) in (3..).zip(rtdb_writer::flush_cut::flush_cut(&frozen(None, [1, 2]), Version(2), &catalog, &stores, &memory, rtdb_keys::memory::stats_seed()).await.unwrap()) {
            catalog = catalog.step(Version(at), &CatalogEvent::Publish(record)).unwrap();
        }
        let later = rtdb_writer::flush_cut::flush_cut(&frozen(Some(key(2)), [5, 6]), Version(6), &catalog, &stores, &memory, rtdb_keys::memory::stats_seed()).await.unwrap();
        let data = later.iter().find(|record| catalog.published_table(record).unwrap() == &docs()).unwrap().publication().outputs[0].name;
        for (at, record) in (7..).zip(later) {
            catalog = catalog.step(Version(at), &CatalogEvent::Publish(record)).unwrap();
        }
        store.delete(&ObjectKey::new(published_object_key(data).unwrap()).unwrap()).await.unwrap();
        let meta = DbHead::genesis([1; 16]).advance(Cut { basis: Basis::new([1; 16], 9), system_time: Timestamp(90) }).unwrap();
        let head = HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(Some(key(6)), TrieConfig::default()), rtdb_keys::memory::lineage_keys()).unwrap();
        Self { head, storage: Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic())).into() }
    }

    /// The head at position 9.
    pub fn head(&self) -> CapturedHead {
        self.head.clone().into()
    }

    /// The head after a restore back to batch 2 (cap 20) by the record at 10, advanced to `folded` when the head has
    /// folded that record.
    pub fn restored(&self, folded: Option<Cut>) -> CapturedHead {
        let restore = Restore { position: 2, cap: Timestamp(20), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None };
        let meta = self.head.meta.restored(restore).unwrap();
        let meta = match folded {
            Some(cut) => meta.advance(cut).unwrap(),
            None => meta,
        };
        self.head.clone().with_meta(Arc::new(meta)).into()
    }

    pub fn storage(&self) -> &DatabaseFiles {
        &self.storage
    }
}

fn docs() -> TableRef {
    TableRef::new("public", "docs")
}

/// The declaration that scopes a table's rows by the labels in `column`.
pub fn label_visibility(column: &str) -> Declaration {
    Declaration::Visibility(Visibility { column: column.into() })
}

/// `base` read through an empty buffer of the transaction `own`, as a transaction's read of its own writes.
pub fn with_own_writes(base: &Read, own: TransactionKey, memory: &Arc<MemoryBudget>) -> Read {
    let buffer = TransactionBuffer::new(base.snapshot().clone(), own, Arc::clone(memory)).unwrap();
    rtdb_fold_persisted::read::with_own_writes(base, &buffer).unwrap()
}

/// The keys of the published objects `store` holds.
pub async fn stored_objects(store: &Arc<dyn ObjectStore>) -> BTreeSet<ObjectKey> {
    store.list(Some(&ObjectKey::new("~objects").unwrap())).await.unwrap().into_iter().map(|object| object.key).collect()
}

/// Deletes each of `keys` from `store`.
pub async fn delete_objects(store: &Arc<dyn ObjectStore>, keys: &BTreeSet<ObjectKey>) {
    for key in keys {
        store.delete(key).await.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_memory_database_holds_the_tables_its_puts_wrote() {
        let database = MemoryDatabase::default();
        let docs = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) };
        database.put(key, docs.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL, &MemoryBudget::new(1 << 20));
        assert!(database.snapshot().partitions()[0].contains_table(&docs));
        assert!(!empty_head([7; 16]).contains_table(&docs));
    }
}
