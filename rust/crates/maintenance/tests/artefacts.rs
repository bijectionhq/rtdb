use rtdb_store::ObjectStore as _;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use rtdb_format::log::proto::{ArtefactRecord, ArtefactScope};
use rtdb_fold_persisted::inventory::{CatalogTrie, TrieCatalog, TrieState};
use rtdb_fold_persisted::{PartitionState, PartitionValue};
use rtdb_fold_persisted::pages::{BoundedCatalog, PageCache};
use rtdb_fold_persisted::table_catalog::Decision;
use rtdb_fold_persisted::artefact_contracts::DerivedPublisher;
use rtdb_fold_persisted::meta::FoldMeta;
use rtdb_fold_persisted::table_catalog::TableCatalog;
use rtdb_format::PublishRecord;
use rtdb_columnar::object_keys::{ArtefactId, ArtefactOwner, TableSlug, TrieKey};
use rtdb_maintenance::ArtefactDriver;
use rtdb_fold_persisted::artefact_contracts::{ArtefactBuilder, SnapshotSource};
use rtdb_maintenance::{available_artefact_jobs, retired_artefacts, stray_artefacts};
use rtdb_fold_persisted::artefact_contracts::{ArtefactDefinition, ArtefactJob};
use rtdb_store::key::ObjectKey;
use rtdb_unit_store::{ObjectStore, catalog_authority::CatalogAuthority};
use rtdb_format::trie::TrieConfig;
use {rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp, coord::Version}, rtdb_budget::{position::{StorageEpoch, StorageVersion}, kernel::DatabaseId}};
use tokio_util::sync::CancellationToken;

fn table() -> TableRef { TableRef::new("public", "docs") }
fn trie(key: &str, size: i64) -> CatalogTrie {
    let mut trie = CatalogTrie::notification(key.parse().unwrap(), size, None).unwrap();
    trie.state = TrieState::Live;
    trie
}
fn aid(encoding: &str) -> ArtefactId { ArtefactId::new(16_390, encoding) }
fn definition(id: &str) -> ArtefactDefinition { ArtefactDefinition { table: table(), kind: "search".into(), id: aid(id), version: 1, historical: true, group_bytes: None, packed: false } }
fn record(id: &str) -> ArtefactRecord { ArtefactRecord { kind: Some("search".into()), definition_ordinal: Some(16_390), encoding: Some(id.into()), definition_version: Some(1), stats: None, scope: None, file_size: None, published_version: None, pack_members: Vec::new() } }
fn catalog() -> TrieCatalog {
    let mut catalog = TrieCatalog::new(100).unwrap();
    for (key, size) in [("l00-rc-b00", 10), ("l01-rc-b00", 10), ("l01-r20200106-b00", 10), ("l02-rc-p0-b00", 100), ("l02-rc-p1-b00", 100), ("l02-rc-p2-b00", 100), ("l02-rc-p3-b00", 100), ("l01-rc-b01", 10), ("l00-rc-b02", 10)] {
        catalog = catalog.with_tries(table(), [trie(key, size)], Timestamp(100)).unwrap();
    }
    catalog
}
fn keys(jobs: &[ArtefactJob]) -> Vec<String> { jobs.iter().map(|job| format!("{}:{}", job.definition.id.encoding, job.owner)).collect() }

#[test]
fn settled_live_tries_lacking_an_artefact_become_jobs_current_side_and_higher_levels_first() {
    let catalog = catalog();
    let live: Vec<_> = catalog.current_tries(&table()).iter().map(|trie| trie.key.to_string()).collect();
    assert!(live.contains(&"l00-rc-b02".into()) && live.contains(&"l01-rc-b01".into()), "{live:?}");
    let jobs = available_artefact_jobs(&catalog, &[definition("body")]);
    assert_eq!(keys(&jobs), ["body:l02-rc-p0-b00", "body:l02-rc-p1-b00", "body:l02-rc-p2-b00", "body:l02-rc-p3-b00", "body:l01-r20200106-b00"]);
    let recorded = catalog.with_artefacts(&table(), jobs.iter().flat_map(|job| job.tries()).map(|trie| (trie, record("body"))));
    assert!(available_artefact_jobs(&recorded, &[definition("body")]).is_empty());
    assert_eq!(available_artefact_jobs(&recorded, &[definition("title")]).len(), jobs.len());
    let current_only = ArtefactDefinition { historical: false, ..definition("body") };
    assert_eq!(keys(&available_artefact_jobs(&catalog, &[current_only])), ["body:l02-rc-p0-b00", "body:l02-rc-p1-b00", "body:l02-rc-p2-b00", "body:l02-rc-p3-b00"], "a definition without history leaves historical tries alone");
}

/// A partition over `value` with a catalog root installed, as the lane plans derived publications against one.
fn headed(value: PartitionValue) -> Arc<PartitionState> {
    let store: Arc<dyn ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
    let catalog = BoundedCatalog::empty(DatabaseId([0; 32]), value.table_catalog().as_ref().clone(), store.clone(), rtdb_testkit::keys::object_name_key(), PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)));
    let trie_catalog = Arc::clone(value.trie_catalog());
    let state = Arc::new(PartitionState::new(value));
    state.install_head(Arc::new(catalog), Arc::new(FoldMeta::new([0; 16])), trie_catalog);
    state
}

/// Records each artefact on its tries itself, standing in for the catalog folding its publication.
struct Builder { state: Arc<PartitionState>, built: Mutex<Vec<ArtefactJob>> }
#[async_trait]
impl ArtefactBuilder<PartitionValue> for Builder {
    async fn definitions(&self, _: &Arc<PartitionValue>, _: &CancellationToken) -> Result<Vec<ArtefactDefinition>> { Ok(vec![definition("body")]) }
    async fn build_derived(&self, job: &ArtefactJob, _: rtdb_fold_persisted::artefact_contracts::ArtefactSource<'_>, _: &Arc<PartitionValue>, _: Version,
        _: &dyn DerivedPublisher, _: &CancellationToken) -> Result<Decision> {
        self.built.lock().unwrap().push(job.clone());
        self.state.add_artefacts(&job.definition.table, job.tries().into_iter().map(|trie| (trie, record(&job.definition.id.encoding))).collect());
        Ok(Decision::Applied)
    }
}
struct Applying;
#[async_trait]
impl DerivedPublisher for Applying {
    async fn publish_derived(&self, _: PublishRecord) -> Result<Decision> { panic!("the test builders record their own artefacts") }
}

#[tokio::test]
async fn building_all_records_every_available_artefact_once() {
    let state = headed(PartitionValue::loaded(catalog(), TableCatalog::default().with_seeded_table(table(), Vec::new()).unwrap(), None, TrieConfig::default(), rtdb_testkit::keys::lineage_keys()));
    let builder = Arc::new(Builder { state: state.clone(), built: Mutex::new(Vec::new()) });
    let (driver, handle) = ArtefactDriver::new(state.clone() as Arc<dyn SnapshotSource<PartitionValue>>, builder.clone(), Arc::new(Applying), (StorageVersion(7), StorageEpoch(0)), "search", Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 2, 4, false).unwrap();
    let cancellation = CancellationToken::new();
    let running = tokio::spawn(driver.run(cancellation.clone()));
    handle.build_all().await.unwrap();
    let built = builder.built.lock().unwrap().len();
    assert_eq!(built, available_artefact_jobs(&catalog(), &[definition("body")]).len());
    assert!(available_artefact_jobs(state.value().trie_catalog(), &[definition("body")]).is_empty());
    handle.build_all().await.unwrap();
    assert_eq!(builder.built.lock().unwrap().len(), built, "a recorded artefact is not built again");
    cancellation.cancel();
    running.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_stored_artefact_build_registers_no_catalog() {
    use rtdb_budget::position::{CatalogCut, ReplicaPosition};
    use tokio::sync::Notify;

    #[derive(Default)]
    struct HeldBuild { started: Notify, finish: Notify }

    #[async_trait]
    impl ArtefactBuilder<PartitionValue> for HeldBuild {
        async fn definitions(&self, _: &Arc<PartitionValue>, _: &CancellationToken) -> Result<Vec<ArtefactDefinition>> {
            Ok(vec![definition("body")])
        }
        async fn build_derived(&self, _: &ArtefactJob, _: rtdb_fold_persisted::artefact_contracts::ArtefactSource<'_>, _: &Arc<PartitionValue>, _: Version,
            _: &dyn DerivedPublisher, _: &CancellationToken,
        ) -> Result<Decision> {
            self.started.notify_one();
            self.finish.notified().await;
            Ok(Decision::AlreadyApplied)
        }
    }

    let catalog = TrieCatalog::new(100).unwrap().with_tries(table(), [trie("l01-rc-b00", 100)], Timestamp(100)).unwrap();
    let tables = TableCatalog::default().with_seeded_table(table(), Vec::new()).unwrap();
    let state = headed(PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_testkit::keys::lineage_keys()));
    let selected = CatalogCut { storage_version: StorageVersion(7), storage_epoch: StorageEpoch(0),
        replica_epoch: StorageEpoch(0), through: ReplicaPosition(1) };
    state.publish_catalog_cut(selected, rtdb_budget::position::CatalogCheckpoint { boundary: selected.through, root: [1; 32] }).unwrap();

    let directory = tempfile::tempdir().unwrap();
    let open = || Arc::new(rtdb_testkit::filesystem::open_catalog(directory.path(), StorageEpoch(0)).unwrap());
    let collector = open();
    let builder = Arc::new(HeldBuild::default());
    let (driver, handle) = ArtefactDriver::new(state, builder.clone(), Arc::new(Applying),
        (StorageVersion(7), StorageEpoch(0)), "search", open(), 1, 1, false).unwrap();
    let cancellation = CancellationToken::new();
    let running = tokio::spawn(driver.run(cancellation.clone()));
    let build = tokio::spawn(async move { handle.build_all().await });
    tokio::time::timeout(std::time::Duration::from_secs(5), builder.started.notified()).await.unwrap();
    let newer = CatalogCut { through: ReplicaPosition(2), ..selected };
    assert!(collector.advance_catalog_floor(newer).await.unwrap(), "a running build registers no catalog and never holds the floor");
    builder.finish.notify_one();
    build.await.unwrap().unwrap();
    assert!(collector.advance_catalog_floor(newer).await.unwrap());
    cancellation.cancel();
    running.await.unwrap().unwrap();
}

#[test]
fn a_stray_is_an_unrecorded_object_of_a_settled_definition_no_longer_in_force_under_a_live_trie() {
    let slug = TableSlug::recorded("public$docs").unwrap();
    let live = "l02-rc-p0-b00".parse().unwrap();
    let catalog = catalog().with_artefacts(&table(), [(live, record("body"))]);
    let object = |trie: &str, kind: &str, id: &str, version: i64| ObjectKey::new(slug.artefact_key(&trie.parse().unwrap(), kind, &aid(id), version).unwrap()).unwrap();
    let in_force = ArtefactDefinition { version: 5, ..definition("title") };
    let listed = [
        object("l02-rc-p0-b00", "search", "body", 1),
        object("l02-rc-p0-b00", "search", "title", 5),
        object("l02-rc-p0-b00", "search", "title", 4),
        object("l02-rc-p0-b00", "search", "title", 9),
        object("l02-rc-p0-b00", "other", "title", 4),
        object("l01-rc-b00", "search", "title", 4),
        object("l02-rc-p1-b00", "search", "body~a1f1", 1),
        ObjectKey::new("tables/public$docs/artefacts/l02-rc-p1-b00/search/scratch.tmp").unwrap(),
    ];
    let strays = stray_artefacts(&catalog, &table(), &slug, "search", &[in_force.clone()], 8, &listed);
    assert_eq!(strays, [listed[2].clone(), listed[6].clone()], "recorded, in force, newer than the basis, of another kind, under a superseded trie, or not an artefact key: kept");
}

#[test]
fn a_retired_record_is_one_of_the_kind_on_a_live_trie_whose_settled_definition_left_force() {
    let live: rtdb_columnar::object_keys::TrieKey = "l02-rc-p0-b00".parse().unwrap();
    let with = |id: &str, version: i64| ArtefactRecord { definition_version: Some(version), ..record(id) };
    let other = ArtefactRecord { kind: Some("other".into()), ..record("gone") };
    let catalog = catalog().with_artefacts(&table(), [(live.clone(), with("body", 1)), (live.clone(), with("title", 5)), (live.clone(), with("title", 9)), (live.clone(), other),
        ("l01-rc-b00".parse().unwrap(), with("body", 1))]);
    let in_force = ArtefactDefinition { version: 5, ..definition("title") };
    let retired = retired_artefacts(&catalog, &table(), "search", &[in_force], 8);
    assert_eq!(retired, [(live, with("body", 1))], "in force, newer than the basis, of another kind, or on a superseded trie: kept");
}

fn grouped(id: &str, limit: i64) -> ArtefactDefinition { ArtefactDefinition { group_bytes: Some(limit), ..definition(id) } }
fn group_record(id: &str) -> ArtefactRecord { ArtefactRecord { scope: Some(ArtefactScope::PartGroup as i32), ..record(id) } }

#[test]
fn a_partition_group_whose_members_all_lack_the_artefact_is_one_job_within_its_byte_limit() {
    let catalog = catalog();
    assert_eq!(keys(&available_artefact_jobs(&catalog, &[grouped("body", 400)])), ["body:g02-rc-b00", "body:l01-r20200106-b00"]);
    assert_eq!(keys(&available_artefact_jobs(&catalog, &[grouped("body", 399)])), keys(&available_artefact_jobs(&catalog, &[definition("body")])), "a group above the limit is built a member at a time");
    let one_recorded = catalog.with_artefacts(&table(), [("l02-rc-p2-b00".parse().unwrap(), record("body"))]);
    assert_eq!(keys(&available_artefact_jobs(&one_recorded, &[grouped("body", 400)])), ["body:l02-rc-p0-b00", "body:l02-rc-p1-b00", "body:l02-rc-p3-b00", "body:l01-r20200106-b00"], "a member that has the artefact already leaves its siblings to their own");
    let mut compacted = catalog;
    for bucket in 0..4 { compacted = compacted.with_tries(table(), [trie(&format!("l03-rc-p0{bucket}-b01"), 25)], Timestamp(101)).unwrap(); }
    assert!(matches!(compacted.trie(&table(), &"l02-rc-p0-b00".parse().unwrap()).unwrap().state, TrieState::Garbage { .. }));
    assert_eq!(keys(&available_artefact_jobs(&compacted, &[grouped("body", 400)])), ["body:g03-rc-p0-b01", "body:l02-rc-p1-b00", "body:l02-rc-p2-b00", "body:l02-rc-p3-b00", "body:l01-r20200106-b00"],
        "a group one of whose members has been superseded is built a live member at a time");
}

#[test]
fn a_pack_can_replace_existing_singletons_with_live_primaries_from_different_blocks() {
    let mut catalog = catalog();
    for bucket in 0..4 {
        catalog = catalog.with_tries(table(), [trie(&format!("l03-rc-p0{bucket}-b01"), 25)], Timestamp(101)).unwrap();
    }
    let body = ArtefactDefinition { packed: true, ..grouped("body", 400) };
    let first = "l03-rc-p00-b01".parse::<TrieKey>().unwrap();
    let second = "l02-rc-p1-b00".parse::<TrieKey>().unwrap();
    let catalog = catalog.with_artefacts(&table(), [(first.clone(), record("body")), (second.clone(), record("body"))]);
    let jobs = available_artefact_jobs(&catalog, &[body]);
    let job = jobs.iter().filter(|job| matches!(job.owner, ArtefactOwner::Pack(_)))
        .find(|job| job.tries().contains(&first)).unwrap();
    assert!(job.tries().contains(&second));
    let pack = ArtefactRecord { scope: Some(ArtefactScope::Pack as i32),
        pack_members: job.tries().iter().map(ToString::to_string).collect(), ..record("body") };
    let packed = catalog.with_artefacts(&table(), job.tries().into_iter().map(|trie| (trie, pack.clone())));
    for member in job.tries() {
        let trie = packed.trie(&table(), &member).unwrap();
        let recorded = trie.artefact("search", &aid("body"), 1).unwrap();
        assert_eq!(rtdb_format::artefact_keys::artefact_owner(&member, recorded).unwrap(), job.owner);
    }
}

#[test]
fn a_group_stray_is_an_unrecorded_group_object_of_a_retired_definition_with_a_live_member() {
    let slug = TableSlug::recorded("public$docs").unwrap();
    let group = |key: &str| ArtefactOwner::Group(key.parse::<TrieKey>().unwrap().part_group().unwrap());
    let object = |owner: &ArtefactOwner, id: &str| ObjectKey::new(slug.owner_artefact_key(owner, "search", &aid(id), 1).unwrap()).unwrap();
    let live = group("l02-rc-p0-b00");
    let listed = [object(&live, "body"), object(&live, "title"), object(&group("l02-rc-p0-b05"), "title")];
    let recorded = catalog().with_artefacts(&table(), live.tries().into_iter().map(|trie| (trie, group_record("body"))));
    let strays = stray_artefacts(&recorded, &table(), &slug, "search", &[], 8, &listed);
    assert_eq!(strays, [listed[1].clone()], "recorded by its members, or of a group the catalog holds no member of: kept");
}

struct Deciding(Decision);
#[async_trait]
impl ArtefactBuilder<PartitionValue> for Deciding {
    async fn definitions(&self, _: &Arc<PartitionValue>, _: &CancellationToken) -> Result<Vec<ArtefactDefinition>> { Ok(vec![definition("body")]) }
    async fn build_derived(&self, _: &ArtefactJob, _: rtdb_fold_persisted::artefact_contracts::ArtefactSource<'_>, _: &Arc<PartitionValue>, _: Version,
        _: &dyn DerivedPublisher, _: &CancellationToken) -> Result<Decision> { Ok(self.0.clone()) }
}

async fn build_all_deciding(decision: Decision) -> Result<()> {
    let state = headed(PartitionValue::loaded(catalog(), TableCatalog::default().with_seeded_table(table(), Vec::new()).unwrap(), None, TrieConfig::default(), rtdb_testkit::keys::lineage_keys()));
    let (driver, handle) = ArtefactDriver::new(state, Arc::new(Deciding(decision)), Arc::new(Applying),
        (StorageVersion(7), StorageEpoch(0)), "search", Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 2, 4, false).unwrap();
    let cancellation = CancellationToken::new();
    let running = tokio::spawn(driver.run(cancellation.clone()));
    let result = handle.build_all().await;
    cancellation.cancel();
    running.await.unwrap().unwrap();
    result
}

#[tokio::test]
async fn a_superseded_input_or_a_repeated_publication_is_an_outcome_and_any_other_refusal_fails_the_job() {
    let superseded = rtdb_budget::kernel::ObjectName { database_id: DatabaseId([0; 32]), seq: 1 };
    build_all_deciding(Decision::InputNotLive(superseded)).await.unwrap();
    build_all_deciding(Decision::AlreadyApplied).await.unwrap();
    assert!(build_all_deciding(Decision::TailMismatch).await.is_err());
}

#[tokio::test]
async fn an_idle_pass_retires_the_derived_files_of_a_definition_that_left_force_and_sweeps_its_strays() {
    #[derive(Default)]
    struct Recording(Mutex<Vec<PublishRecord>>);
    #[async_trait]
    impl DerivedPublisher for Recording {
        async fn publish_derived(&self, record: PublishRecord) -> Result<Decision> {
            self.0.lock().unwrap().push(record);
            Ok(Decision::Applied)
        }
    }

    let live: TrieKey = "l02-rc-p0-b00".parse().unwrap();
    let catalog = TrieCatalog::new(100).unwrap().with_tries(table(), [trie("l02-rc-p0-b00", 100)], Timestamp(100)).unwrap()
        .with_artefacts(&table(), [(live.clone(), record("body")), (live.clone(), record("title"))]);
    let tables = TableCatalog::default().with_seeded_table(table(), Vec::new()).unwrap();
    let flushed = rtdb_value::position::TransactionKey { tx_id: rtdb_value::position::TxId(8), system_time: Timestamp(100) };
    let state = headed(PartitionValue::loaded(catalog, tables, Some(flushed), TrieConfig::default(), rtdb_testkit::keys::lineage_keys()));
    let slug = state.value().snapshot().table_entry(&table()).unwrap().slug.clone();
    let store: Arc<dyn ObjectStore> = Arc::new(rtdb_testkit::memory_store::MemoryStore::default());
    let stray = ObjectKey::new(slug.artefact_key(&live, "search", &aid("gone"), 1).unwrap()).unwrap();
    store.put(&stray, bytes::Bytes::from_static(b"stray")).await.unwrap();

    let publisher = Arc::new(Recording::default());
    let (driver, handle) = ArtefactDriver::new(state.clone(), Arc::new(Deciding(Decision::Applied)), publisher.clone(),
        (StorageVersion(7), StorageEpoch(0)), "search", Arc::clone(&store), 1, 1, false).unwrap();
    let cancellation = CancellationToken::new();
    let running = tokio::spawn(driver.run(cancellation.clone()));
    handle.build_all().await.unwrap();
    cancellation.cancel();
    running.await.unwrap().unwrap();

    let published = publisher.0.lock().unwrap().clone();
    let retirement = rtdb_format::Retirement::Version { kind: "search".into(), definition: aid("title"), version: 1 };
    assert_eq!(published.iter().map(|record| record.retirements().to_vec()).collect::<Vec<_>>(), [vec![retirement]],
        "one retirement, of the version no longer in force");
    assert!(store.list(Some(&ObjectKey::new(slug.artefacts_prefix()).unwrap())).await.unwrap().is_empty(), "the stray is swept");
}
