//! In-memory database fixtures for tests above the cell, so a session or protocol test builds a database without
//! naming the store, the fold's heads or its partition state.

use std::sync::Arc;

use rtdb_budget::{kernel::DatabaseId, memory::MemoryBudget};
use rtdb_cell::database_handle::read_capture::CapturedHead;
use rtdb_fold_persisted::{
    HeadState, PartitionState,
    catalog::PageCache,
    history::{ShardPlacement, place_effect},
    live::TransactionBuffer,
    meta::FoldMeta,
    read::DatabaseCapture,
};
use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_query::DatabaseSnapshot;
use rtdb_store::memory::MemoryStore;
use rtdb_unit_store::{ObjectStore, cache::BufferPool};
use rtdb_value::{
    id::TableRef,
    ordered::StructFields,
    position::TransactionKey,
    time::Interval,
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
        DatabaseId(raw), FoldMeta::new(database), store, PageCache::new(MemoryBudget::new(1 << 20)), Default::default(),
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
    FoldMeta::new([1; 16]).apply(place_effect(ranges, shard, 1, 1)).unwrap().shard_placement().clone()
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

#[cfg(test)]
mod tests {
    use rtdb_value::{position::TxId, timestamp::Timestamp};

    use super::*;

    #[test]
    fn a_memory_database_holds_the_tables_its_puts_wrote() {
        let database = MemoryDatabase::default();
        let docs = TableRef::new("public", "docs");
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) };
        database.put(key, docs.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::ALL, &MemoryBudget::new(1 << 20));
        assert!(database.snapshot().partitions()[0].contains_table(&docs));
        assert!(!empty_head([7; 16]).fold().snapshot().contains_table(&docs));
    }
}
