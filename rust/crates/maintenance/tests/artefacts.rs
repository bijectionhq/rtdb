use rtdb_unit_store::unit_store::UnitStore;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rtdb_value::coord::SpaceId;
use rtdb_format::table_keys::{BUILT_IN_ARTEFACT_ORDINAL, TrieKey};
use rtdb_catalog::proto::publication;
use rtdb_catalog::derived::entity_history::DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR;
use rtdb_fold_persisted::{PartitionState, PartitionValue, history::DbHead, catalog::{BoundedCatalog, PageCache}};
use rtdb_catalog::{derived::DerivedPublisher, CatalogTrie, TrieCatalog, Decision, TableCatalog};
use rtdb_format::trie::TrieConfig;
use rtdb_format::trie::proto::ArtefactRecord;
use rtdb_catalog::{PublishRecord, Retirement};
use rtdb_maintenance::{DerivedLane, SnapshotSource};
use rtdb_value::{error::Result, id::TableRef, object::PhysicalObjectName};
use tokio_util::sync::CancellationToken;

fn table() -> TableRef { TableRef::new("public", "docs") }
fn headed(value: PartitionValue) -> Arc<PartitionState> {
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let catalog = BoundedCatalog::empty(SpaceId([0; 32]), value.table_catalog().as_ref().clone(), store.clone(), rtdb_keys::memory::object_name_key(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)));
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

#[tokio::test]
async fn derived_lane_retires_sql_pack_records_when_idle() {
    let live: TrieKey = "l01-rc-b00".parse().unwrap();
    let stale = ArtefactRecord {
        kind: Some("search".into()),
        definition_ordinal: Some(5),
        encoding: Some("17".into()),
        definition_version: Some(5),
        format_generation: Some(17),
        ..Default::default()
    };
    let history = ArtefactRecord {
        kind: Some(ENTITY_HISTORY_DESCRIPTOR.id.to_string()),
        definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
        encoding: Some(ENTITY_HISTORY_DESCRIPTOR.format.to_string()),
        definition_version: Some(i64::from(ENTITY_HISTORY_DESCRIPTOR.format.get())),
        format_generation: Some(ENTITY_HISTORY_DESCRIPTOR.format.get()),
        ..Default::default()
    };
    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let name = |sequence| PhysicalObjectName { sequence, ..producer }.history_name();
    let object = |sequence| Some(publication::PhysicalObject {
        name: Some(name(sequence).into()), length: Some(100), ..Default::default()
    });
    let trie = CatalogTrie::published(&publication::File {
        data: object(1), metadata: object(2), trie_key: Some(live.to_string()),
        artefacts: vec![
            publication::DerivedFile { object: object(3), metadata: Some(history), planned: None },
            publication::DerivedFile { object: object(4), metadata: Some(stale), planned: None },
        ],
        ..Default::default()
    }).unwrap();
    let catalog = TrieCatalog::default().with_live_tries(table(), [trie]).unwrap();
    let tables = TableCatalog::default().with_seeded_table(table(), Vec::new()).unwrap();
    let state = headed(PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys()));
    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let publisher = Arc::new(RecordingPublisher::default());
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let (lane, handle) = DerivedLane::new(
        "xtdb",
        state as Arc<dyn SnapshotSource>,
        publisher.clone(),
        store,
        memory,
        rtdb_effects::system::monotonic(),
        1,
        4,
        false,
    ).unwrap();
    let cancellation = CancellationToken::new();
    let running = tokio::spawn(lane.run(cancellation.clone()));
    handle.build_all().await.unwrap();
    cancellation.cancel();
    running.await.unwrap().unwrap();
    let records = publisher.0.lock().unwrap();
    let [retirement] = records.as_slice() else { panic!("expected one retirement publication") };
    assert_eq!(retirement.retirements(), [Retirement::File(name(4))]);
}
