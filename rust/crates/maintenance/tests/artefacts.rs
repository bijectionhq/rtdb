use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rtdb_budget::kernel::DatabaseId;
use rtdb_columnar::object_keys::{ArtefactOwner, TrieKey};
use rtdb_fold_persisted::{
    PartitionState, PartitionValue,
    derived::{BuiltDerived, DerivedBuilder, DerivedPublisher, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy},
    catalog::{CatalogTrie, TrieCatalog, TrieState},
    history::DbHead,
    catalog::{BoundedCatalog, PageCache},
    catalog::{Decision, TableCatalog},
};
use rtdb_format::{
    PublishRecord,
    derived::{FormatGeneration, IndexDeclaration, KindId, ReadPattern},
    log::proto::ArtefactRecord,
    trie::TrieConfig,
};
use rtdb_maintenance::{DerivedLane, RepairCause, RepairRequest, SnapshotSource};
use rtdb_unit_store::ObjectStore;
use rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp};
use tokio_util::sync::CancellationToken;

fn table() -> TableRef { TableRef::new("public", "docs") }
fn trie(key: &str, size: i64) -> CatalogTrie {
    let mut trie = CatalogTrie::notification(key.parse().unwrap(), size, None).unwrap();
    trie.state = TrieState::Live;
    trie
}

fn headed(value: PartitionValue) -> Arc<PartitionState> {
    let store: Arc<dyn ObjectStore> = Arc::new(rtdb_store::memory::MemoryStore::default());
    let catalog = BoundedCatalog::empty(DatabaseId([0; 32]), value.table_catalog().as_ref().clone(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)));
    let trie_catalog = Arc::clone(value.trie_catalog());
    let state = Arc::new(PartitionState::new(value));
    state.install_head(Arc::new(catalog), Arc::new(DbHead::genesis([0; 16])), trie_catalog);
    state
}

#[derive(Default)]
struct RecordingPublisher(Mutex<Vec<PublishRecord>>);

#[async_trait]
impl DerivedPublisher for RecordingPublisher {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
        self.0.lock().unwrap().push(record);
        Ok(Decision::Applied)
    }
}

struct DummySearchBuilder;

#[async_trait]
impl DerivedBuilder for DummySearchBuilder {
    fn descriptor(&self) -> KindDescriptor {
        KindDescriptor {
            id: KindId::literal("search"),
            format: FormatGeneration::new(17).unwrap(),
            owner: OwnerPolicy::Trie,
        }
    }

    async fn build(&self, _: Option<&IndexDeclaration>, _: &OwnerEvents, stager: &dyn DerivedStager, _: &dyn rtdb_fold_persisted::derived::CancelCheck) -> Result<BuiltDerived> {
        let object = stager.stage_bytes(b"derived")?;
        Ok(BuiltDerived { object, read: ReadPattern::Whole, receipt: vec![1] })
    }
}

#[tokio::test]
async fn derived_lane_retires_uncovered_records_when_idle_and_accepts_repair_requests() {
    let live: TrieKey = "l02-rc-p0-b00".parse().unwrap();
    let stale = ArtefactRecord {
        kind: Some("search".into()),
        definition_ordinal: Some(5),
        encoding: Some("17".into()),
        definition_version: Some(5),
        format_generation: Some(17),
        ..Default::default()
    };
    let catalog = TrieCatalog::new(100).unwrap()
        .with_tries(table(), [trie("l02-rc-p0-b00", 100)], Timestamp(100)).unwrap()
        .with_artefacts(&table(), [(live.clone(), stale)]);
    let tables = TableCatalog::default().with_seeded_table(table(), Vec::new()).unwrap();
    let state = headed(PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys()));
    let store: Arc<dyn ObjectStore> = Arc::new(rtdb_store::memory::MemoryStore::default());
    let publisher = Arc::new(RecordingPublisher::default());
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let (lane, handle) = DerivedLane::new(
        "xtdb",
        state as Arc<dyn SnapshotSource>,
        [Arc::new(DummySearchBuilder) as Arc<dyn DerivedBuilder>],
        publisher.clone(),
        store,
        memory,
        1,
        4,
        false,
    ).unwrap();
    assert!(handle.request_repair(RepairRequest {
        database: "xtdb".into(),
        kind: KindId::literal("search"),
        table: table(),
        owner: ArtefactOwner::Trie(live),
        cause: RepairCause::Corrupt,
    }));
    let cancellation = CancellationToken::new();
    let running = tokio::spawn(lane.run(cancellation.clone()));
    let _ = handle.build_all().await;
    cancellation.cancel();
    running.await.unwrap().unwrap();
    assert!(!publisher.0.lock().unwrap().is_empty(), "idle pass retired the dropped search declaration record");
}
