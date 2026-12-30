use rtdb_unit_store::unit_store::UnitStore;
use std::{collections::BTreeMap, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_catalog::{PublishRecord, proto::publication};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_catalog::CatalogEvent;
use rtdb_fold_persisted::catalog::PageCache;
use rtdb_fold_persisted::head::HeadState;
use rtdb_fold_persisted::live::{LiveIndex, StagedWrite, TableWrite};
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::read::{AdmittedCut, ReadCut};

use rtdb_adapter_feeds::read_capture::CapturedHead;
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {
    rtdb_storage_encoding::{coord::Version, position::{TransactionKey, TxId}},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value},
    rtdb_value::{time::Interval, timestamp::Timestamp},
    rtdb_storage_encoding::object::{ObjectName, ObjectRef, PhysicalObjectName},
    rtdb_storage_encoding::coord::SpaceId,
    rtdb_catalog::publish::Publication,
};

fn docs() -> TableRef { TableRef::new("public", "docs") }
fn other() -> TableRef { TableRef::new("public", "other") }
fn registry() -> rtdb_catalog::TableCatalog {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(MemoryBudget::new(1 << 20)), TrieConfig::default(),
        rtdb_keys::memory::lineage_keys()).catalog().table_catalog().with_entries_for([docs(), other()]).unwrap()
}

fn put(live: &LiveIndex, table: &TableRef, id: i64, memory: &Arc<MemoryBudget>) -> LiveIndex {
    let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_keys::memory::lineage_keys().table(table).of(&EntityId::Integer(id)),
        system_from: Timestamp(id), valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None };
    let batch = IndexBatch::copy_events(&[event], &StructFields::new(), memory).unwrap();
    let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id) };
    let staged = StagedWrite::new(key, live.latest_completed_tx(), BTreeMap::from([(table.clone(), TableWrite::new(StructFields::new(), Some(batch)))])).unwrap();
    live.apply(&staged).unwrap()
}

fn flush(table: TableRef, hi: u64, seq: u64) -> CatalogEvent {
    let allocator = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0001);
    let name = PhysicalObjectName { database_id: allocator, sequence: seq }.history_name();
    let output = ObjectRef { name, digest: [seq as u8; 32] };
    let descriptor = publication::File {
        data: Some(publication::PhysicalObject { sealed: None, name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
        metadata: Some(publication::PhysicalObject { sealed: None,
            name: Some(ObjectName { seq: seq + 100, ..output.name }.into()),
            sha256: Some(vec![1; 32]),
            length: Some(32),
            version: None,
        }),
        trie_key: Some(TrieKey::l0(Version(hi)).unwrap().to_string()),
        ..Default::default()
    };
    let publication = Publication { table_oid: registry().entry(&table).unwrap().oid, base: rtdb_storage_encoding::coord::Lsn(0), inputs: vec![], tail: Some((Version(0), Version(hi))), outputs: vec![output],
        absorbs_erase: None, horizon: None };
    CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![descriptor]).unwrap())
}

/// A head whose catalog holds a file for each of two tables, installed from its image so that neither is resident.
async fn installed_head() -> HeadState {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let memory = MemoryBudget::new(1 << 24);
    let empty = HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        PageCache::new(MemoryBudget::new(1 << 20)), TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &other(), 2, &memory).seal();
    let registered = empty.catalog().with_allocations_of(&registry()).unwrap();
    let flushed = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_keys::memory::lineage_keys()).unwrap()
        .step(Version(3), &flush(docs(), 2, 10)).unwrap()
        .step(Version(4), &flush(other(), 2, 11)).unwrap();
    let delta = flushed.catalog().with_head_image_with(&flushed.meta, &rtdb_fold_persisted::BaseHead, &rtdb_fold_persisted::catalog::roots::base_inventory()).unwrap().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(empty.catalog(), rtdb_storage_encoding::coord::Lsn(4)).unwrap();
    for (key, bytes) in delta.objects().unwrap() {
        store.put_unit(&rtdb_unit_contract::unit_name::UnitName::new(key).unwrap(), &FIXED, bytes).await.unwrap();
    }
    HeadState::install(delta.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20)),
        LiveIndex::new(None, TrieConfig::default()), rtdb_keys::memory::lineage_keys()).await.unwrap()
}

fn admitted(head: HeadState) -> AdmittedCut {
    let cut = ReadCut::row_fold(&head, head.cut());
    AdmittedCut::from_head(head, cut, None).unwrap()
}

fn buffers() -> Arc<BufferPool> {
    Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()))
}

#[tokio::test]
async fn held_catalog_and_resident_tables_share_the_admitted_fold() {
    use rtdb_fold_core::erasure::EraseBasis;

    let cut = admitted(installed_head().await);
    let held = super::held_read::HeldRead::from(cut.clone());
    let selected = held.into_admitted();
    let catalog = selected.unloaded(buffers()).unwrap();
    let resident = selected.open(&[docs()], buffers()).await.unwrap();
    for capture in [catalog, resident] {
        let read = capture.read();
        assert_eq!(read.cut(), cut.cut());
        assert!(Arc::ptr_eq(&read.head().meta, &cut.head().meta));
        assert_eq!(read.erase_head(), cut.erase_head());
        assert!(Arc::ptr_eq(&read.erase_masks(), &cut.erase_masks()));
    }
}

#[tokio::test]
async fn an_admitted_read_opens_only_the_tables_a_statement_scans() {
    let head = installed_head().await;
    assert!(head.snapshot().trie_entries(&docs()).unwrap().is_empty() && head.snapshot().trie_entries(&other()).unwrap().is_empty());
    let admitted = admitted(head);

    let opened = admitted.open(&[docs()], buffers()).await.unwrap();
    assert_eq!(opened.read().snapshot().trie_entries(&docs()).unwrap().len(), 1);
    assert!(opened.read().snapshot().trie_entries(&other()).unwrap().is_empty());

    let opened = admitted.open(&[other()], buffers()).await.unwrap();
    assert_eq!(opened.read().snapshot().trie_entries(&other()).unwrap().len(), 1);
    assert!(opened.read().snapshot().trie_entries(&docs()).unwrap().is_empty());
    opened.read().check_opened(&other()).unwrap();
    let refused = opened.read().check_opened(&docs()).unwrap_err();
    assert_eq!(refused.code.name, rtdb_fold_persisted::errors::RANGE_SEEK_UNRESIDENT.name);
}

#[tokio::test]
async fn an_admitted_read_binds_unloaded_with_no_table_resident() {
    let unloaded = admitted(installed_head().await).unloaded(buffers()).unwrap();
    let catalog = unloaded.read().snapshot();
    assert!(catalog.contains_table(&docs()));
    assert!(catalog.trie_entries(&docs()).unwrap().is_empty());
    assert!(catalog.trie_entries(&other()).unwrap().is_empty());
}

#[tokio::test]
async fn a_read_makes_only_the_tables_it_names_resident() {
    let head = installed_head().await;

    let read = CapturedHead::from(head.clone()).read(head.cut(), &[docs()]).await.unwrap();
    assert_eq!(read.engine_read().trie_entries(&docs()).unwrap().len(), 1);
    assert!(read.engine_read().trie_entries(&other()).unwrap().is_empty());
}
