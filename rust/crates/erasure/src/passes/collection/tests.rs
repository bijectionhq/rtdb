use rtdb_unit_store::reclaim_ledger::{CollectionRecords, DisposalEnd, FinalRetirement, Retirement};
use {rtdb_keys::StorageDomain, rtdb_unit_store::crypt::{lineage, lineage_secrets}};

use bytes::Bytes;
use logkeeper_proto::{Bucket, Condition, Objects, RegisterError, Tag, Versioning};
use logkeeper_contract::{CellId, EndCause, Head, KeyDigest, NodeId, PoolId, RootFetch, Scope};
use logkeeper_testkit::{MemoryLog, MemoryLogWorld};
use rtdb_log::lost_end::LostEnd;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::passthrough::delete_missing_ok;

use std::{sync::{Arc, Mutex, atomic::AtomicI64}, time::Duration};
use uuid::Uuid;
use rtdb_blob::{BlobStore as _, ReadContext, StorageRoot, memory::MemoryBlobStore};
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}};
use super::{Collected, Disposal, Reclamation, disposal};

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);

#[tokio::test]
async fn history_collection_stops_at_unproved_gaps_and_overlapping_keys() {
    use logkeeper_contract::Lsn;
    use rtdb_log::WitnessedDeadline;
    use rtdb_unit_store::reclaim_ledger::{CollectionKey, SegmentExtent, SegmentRetirementState, segment_collection_frontier};

    let (cell, store) = fixture();
    let records = CollectionRecords::new(store.as_ref());
    let birth = Uuid::from_u128(1);
    let crossing = Uuid::from_u128(2);
    let tail = Uuid::from_u128(3);
    let expired = WitnessedDeadline::from_micros(0);
    let now = cell.keeper_time(DATABASE).witness().await.unwrap();
    let extents = || async {
        records.segment_retirements(DATABASE).await.unwrap().into_iter().map(|(_, record)| record).collect()
    };

    records.record_segment_drop(DATABASE, tail, SegmentExtent { base: 15, end: 20, begins_log: false }).await.unwrap();
    records.settle_segment_drop(DATABASE, tail, expired).await.unwrap();
    assert_eq!(segment_collection_frontier(Lsn(0), now, extents().await), Lsn(1));

    records.record_segment_drop(DATABASE, birth, SegmentExtent { base: 7, end: 10, begins_log: true }).await.unwrap();
    records.settle_segment_drop(DATABASE, birth, expired).await.unwrap();
    assert_eq!(segment_collection_frontier(Lsn(0), now, extents().await), Lsn(11));

    let extent = SegmentExtent { base: 9, end: 15, begins_log: false };
    let mut withdrawn = records.record_segment_drop(DATABASE, crossing, extent).await.unwrap();
    assert_eq!(segment_collection_frontier(Lsn(0), now, extents().await), Lsn(9));
    withdrawn.state = SegmentRetirementState::Withdrawn;
    let key = CollectionKey::SegmentRetirement { database: DATABASE, segment: crossing }.encode().unwrap();
    let (_, tag) = store.get_tagged(&key).await.unwrap().unwrap();
    let bytes = Bytes::from(serde_json::to_vec(&withdrawn).unwrap());
    assert!(matches!(store.replace(&key, &tag, bytes).await.unwrap(), rtdb_blob::ReplaceOutcome::Replaced(_)));
    assert_eq!(segment_collection_frontier(Lsn(0), now, extents().await), Lsn(9));
    records.record_segment_drop(DATABASE, crossing, SegmentExtent { base: 9, end: 15, begins_log: false }).await.unwrap();
    records.settle_segment_drop(DATABASE, crossing, expired).await.unwrap();
    assert_eq!(segment_collection_frontier(Lsn(0), now, extents().await), Lsn(21));
}

#[test]
fn collection_requires_recovery_settlement_for_recorded_keys_and_retried_punctures() {
    use super::{KeyringCollection, KeyringRegions, require_regional_collection};
    use {rtdb_keys::names::KeyringId, rtdb_keys::names::LineageId};

    let ring = KeyringId { lineage: LineageId([1; 16]), keyring: [2; 16] };
    for collection in [KeyringCollection::RecordedRetirement, KeyringCollection::PuncturedObjects] {
        assert!(require_regional_collection(ring, collection, KeyringRegions::Behind).is_err());
        assert!(require_regional_collection(ring, collection, KeyringRegions::Absent).is_err());
        assert!(require_regional_collection(ring, collection, KeyringRegions::Retired).is_ok());
    }
    assert!(require_regional_collection(ring, KeyringCollection::RecordedRetirement, KeyringRegions::Live).is_err());
    assert!(require_regional_collection(ring, KeyringCollection::PuncturedObjects, KeyringRegions::Live).is_ok());
    assert!(require_regional_collection(ring, KeyringCollection::UploadClaim, KeyringRegions::Absent).is_ok());
}

struct NoopParkedFloor;

#[async_trait::async_trait]
impl crate::ParkedFloorReader for NoopParkedFloor {
    async fn retention_floor(
        &self,
        _log: &rtdb_log::DatabaseLog,
        head: &logkeeper_contract::Versioned<Head>,
        _witnessed: rtdb_value::timestamp::Timestamp,
    ) -> rtdb_value::error::Result<rtdb_log::restorable_floor::RestorableFloor> {
        rtdb_log::restorable_floor::RestorableFloor::from_head(head).map_err(rtdb_log::log_anomaly)
    }

    async fn retains_terminal_root(&self, _database: Uuid, _through: u64) -> rtdb_value::error::Result<bool> {
        Ok(false)
    }
}

/// The provider leaf under the fixture's unit store, planting and observing units past their sealing.
struct Raw(Arc<MemoryBlobStore>);

impl Raw {
    fn at(key: &ObjectKey) -> ObjectKey { ObjectKey::new(rtdb_blob::UNIT_SPACE_PREFIX).unwrap().join(key).unwrap() }

    async fn plant(&self, key: &ObjectKey, bytes: Bytes) {
        assert!(matches!(self.0.create(&Self::at(key), bytes).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
    }

    async fn holds(&self, key: &ObjectKey) -> bool {
        match self.0.head(&Self::at(key), &ReadContext::foreground()).await {
            Ok(_) => true,
            Err(rtdb_blob::error::Error::MissingObject(_)) => false,
            Err(error) => panic!("{error}"),
        }
    }
}

struct Fixture {
    world: Arc<Mutex<MemoryLogWorld>>,
    store: Arc<UnitStore>,
    raw: Raw,
    roots: Arc<rtdb_fold_persisted::durable_roots::ParentRoots>,
    erasure: crate::ErasureStorage,
}

impl Fixture {
    fn scope() -> Scope {
        Scope { cell: CellId::new("cell").unwrap(), pool: logkeeper_testkit::test_pool("pool") }
    }

    fn handle(&self, node: u8) -> MemoryLog {
        let scope = Self::scope();
        MemoryLog::handle(&self.world, KeyDigest::from([node; 32]), NodeId(u128::from(node)), scope.cell, scope.pool, Arc::clone(&self.roots) as Arc<dyn RootFetch>)
    }

    fn observer(&self, db: Uuid) -> rtdb_log::DatabaseLog {
        let identities = self.world.lock().unwrap().identities();
        rtdb_log::DatabaseLog::over(Arc::new(self.handle(0)), self.world.lock().unwrap().segment_keys(), identities, rtdb_log::CellLimits::TEST_DEFAULT, &Self::scope(), db)
    }

    fn keeper_time(&self, db: Uuid) -> rtdb_log::KeeperTime {
        rtdb_log::KeeperTime::new(&self.observer(db))
    }

    async fn create(&self, db: Uuid) {
        let cold = rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW).unwrap();
        rtdb_fold_persisted::durable_roots::put_birth_root(self.store.as_ref(), db, &cold, None).await.unwrap();
        self.observer(db).create(cold.root).await.unwrap();
    }
}

fn fixture() -> (Fixture, Arc<UnitStore>) {
    let lease = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let keyrings = futures::executor::block_on(rtdb_keys::memory::memory_keyrings(lease)).unwrap();
    fixture_with_keyrings(keyrings)
}

fn fixture_with_keyrings(keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>) -> (Fixture, Arc<UnitStore>) {
    let blob = MemoryBlobStore::new("ns-collection");
    let (opened, retirement) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
    let keys = Arc::new(rtdb_keys::memory::LocalKeyService::default());
    let lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets> = Arc::new(rtdb_keys::memory::FixedLineageSecret);
    let (units, spaces) = UnitStore::open_provider(opened, Arc::clone(&keyrings), PlaintextTier::Off).unwrap();
    let store = Arc::new(units.clone());
    let unit_store: Arc<UnitStore> = Arc::new(units.clone());
    let families = rtdb_unit_store::crypt::lineage_secrets::KeyHomeLineageSecrets::new(Arc::clone(&unit_store), Arc::clone(keyrings.lineages()));
    let options = crate::ErasureOptions {
        cache_bytes: 1 << 20,
        memory: rtdb_budget::memory::MemoryBudget::new(64 << 20),
        buffer_bytes: 1 << 20,
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::manual::SharedWall::over(Arc::new(AtomicI64::new(10))),
        disposal_pace: Duration::from_secs(60),
        lineage_secrets,
        erase_ledger_bytes: 64 << 20,
        erase_audit_pages: 1024,
    };
    let erasure = crate::ErasureStorage::new(
        StorageDomain::new("test").unwrap(),
        Arc::clone(&unit_store),
        keys,
        options,
        families,
        units,
        rtdb_log::terminal_register::Registers::new(spaces.registers),
        Arc::new(rtdb_observe::recording::IncidentRecorder::default()),
        Arc::new(NoopParkedFloor),
        ObjectRetirement::new(Arc::new(retirement)),
    );
    let roots = Arc::new(rtdb_fold_persisted::durable_roots::ParentRoots::cached());
    roots.read_objects(unit_store);
    let world = MemoryLog::world(Duration::from_millis(100));
    world.lock().unwrap().set_time(10);
    (Fixture { world, store: Arc::clone(&store), raw: Raw(blob), roots, erasure }, store)
}

fn collector(cell: &Fixture) -> crate::Collector {
    crate::Collector::over(&cell.erasure, cell.keeper_time(Uuid::from_u128(1)))
}

struct RecoveryBucket {
    objects: keyhome::MemoryKeyBucket,
    refuse_writes: std::sync::atomic::AtomicBool,
}

impl Objects for RecoveryBucket {
    fn get<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Option<(Bytes, Tag)>, RegisterError>> {
        self.objects.get(path)
    }

    fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition)
        -> futures::future::BoxFuture<'a, std::result::Result<Tag, RegisterError>>
    {
        Box::pin(async move {
            if self.refuse_writes.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(RegisterError::Busy);
            }
            self.objects.put_if(path, bytes, condition).await
        })
    }
}

impl Bucket for RecoveryBucket {
    fn name(&self) -> &str { self.objects.name() }

    fn versioning(&self) -> futures::future::BoxFuture<'_, std::result::Result<Versioning, RegisterError>> {
        self.objects.versioning()
    }

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<Vec<String>, RegisterError>> {
        self.objects.list(prefix)
    }

    fn delete<'a>(&'a self, path: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<(), RegisterError>> {
        Box::pin(async move {
            if self.refuse_writes.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(RegisterError::Busy);
            }
            self.objects.delete(path).await
        })
    }
}

async fn keyrings_with_interruptible_recovery() -> (Arc<rtdb_keys::keyrings::UnitKeyrings>, Arc<RecoveryBucket>) {
    let recovery = Arc::new(RecoveryBucket {
        objects: keyhome::MemoryKeyBucket::new("recovery"),
        refuse_writes: std::sync::atomic::AtomicBool::new(false),
    });
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", Arc::new(keyhome::MemoryKeyBucket::new("serving")), recovery.clone()).await.unwrap();
    let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::random().unwrap()));
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::with_clock(Arc::new(home), kms, clock.clone()));
    let keyrings = Arc::new(rtdb_keys::keyrings::UnitKeyrings::with_clock(lineages, clock));
    (keyrings, recovery)
}

#[tokio::test]
async fn an_orphan_stays_stored_until_keyring_retirement_reaches_recovery() {
    use std::sync::atomic::Ordering;
    use rtdb_keys::keyrings::{KeyringRegions, PublicationKeys};
    use rtdb_keys::names::LineageId;

    let (keyrings, recovery) = keyrings_with_interruptible_recovery().await;
    let (cell, _) = fixture_with_keyrings(Arc::clone(&keyrings));
    cell.create(DATABASE).await;
    let object = ObjectKey::new(format!("~objects/{}/expired-archive", DATABASE.simple())).unwrap();
    cell.raw.plant(&object, Bytes::from_static(b"orphaned-object")).await;
    let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([1; 16]));
    let seal = publication.assign(&object).await.unwrap().seal;
    publication.publish().await.unwrap();
    recovery.refuse_writes.store(true, Ordering::SeqCst);
    assert!(keyrings.retire(seal.ring()).await.is_err());
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Behind);

    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    let mut family = super::Reachability::of(&reclamation, DATABASE).await.unwrap();
    assert!(reclamation.puncture_then_delete(&mut family, DATABASE, &object, Some(seal)).await.is_err());
    assert!(cell.raw.holds(&object).await);

    recovery.refuse_writes.store(false, Ordering::SeqCst);
    let mut restarted = super::Reachability::of(&reclamation, DATABASE).await.unwrap();
    assert_eq!(reclamation.puncture_then_delete(&mut restarted, DATABASE, &object, Some(seal)).await.unwrap(), Some(seal));
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Retired);
    assert!(!cell.raw.holds(&object).await);
}

#[tokio::test]
async fn a_collection_pass_keeps_the_retirement_record_until_recovery_has_the_keyring_tombstone() {
    use std::sync::atomic::Ordering;
    use rtdb_keys::{keyrings::{KeyringRegions, PublicationKeys}, names::LineageId};

    let (keyrings, recovery) = keyrings_with_interruptible_recovery().await;
    let (cell, store) = fixture_with_keyrings(Arc::clone(&keyrings));
    cell.create(DATABASE).await;
    let object = ObjectKey::new(format!("~objects/{}/retired", DATABASE.simple())).unwrap();
    let publication = PublicationKeys::new(Arc::clone(&keyrings), LineageId([1; 16]));
    let seal = publication.assign(&object).await.unwrap().seal;
    publication.publish().await.unwrap();

    let collection = CollectionRecords::new(store.as_ref());
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(DATABASE, &record).await.unwrap();
    let records = collection.retirements(DATABASE).await.unwrap();
    let [(record_key, _)] = records.as_slice() else { panic!("expected one retirement record") };
    super::retirement_seals::seals(store.as_ref(), record_key, async { Ok(vec![(object.clone(), seal)]) })
        .await.unwrap();
    assert!(!cell.raw.holds(&object).await);

    recovery.refuse_writes.store(true, Ordering::SeqCst);
    assert!(keyrings.retire(seal.ring()).await.is_err());
    assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), None);
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Behind);

    let log = cell.observer(DATABASE);
    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    let error = reclamation.collect_db(&log).await.unwrap_err();
    assert_eq!(error.code, rtdb_blob::error::REMOTE);
    assert_eq!(collection.retirements(DATABASE).await.unwrap().len(), 1);
    let retained = super::retirement_seals::seals(store.as_ref(), record_key, async {
        panic!("collection must keep the original seal while recovery is behind");
    }).await.unwrap();
    assert_eq!(retained, [(object, seal)]);

    recovery.refuse_writes.store(false, Ordering::SeqCst);
    assert_eq!(reclamation.collect_db(&log).await.unwrap().pending, 0);
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Retired);
    assert!(collection.retirements(DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn collection_checks_for_children_without_listing_the_index() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let key = ObjectKey::new(format!("lineage/{}/children/invalid", DATABASE.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));

    assert!(lineage::children(store, DATABASE).await.is_err());
    assert!(!reclamation.has_lineage_holds(DATABASE).await.unwrap());
    lineage::record_child(store, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }, None).await.unwrap();
    assert!(reclamation.has_lineage_holds(DATABASE).await.unwrap());
    lineage::forget_child(store, DATABASE, CHILD).await.unwrap();
    assert!(!reclamation.has_lineage_holds(DATABASE).await.unwrap());
}

#[tokio::test]
async fn a_lost_head_fences_collection_before_the_release_marker() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/release-test", CHILD.simple())).unwrap();
    cell.raw.plant(&object, Bytes::new()).await;
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();
    let lost = Head::End {
        end: logkeeper_contract::Lsn(0), root: None, chain: [0; 32], basis: logkeeper_contract::RootBasis::Empty,
        cause: EndCause::Lost { successor: None }, last_masking: logkeeper_contract::Lsn(0),
    };
    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    assert_eq!(reclamation.collect_after_head(CHILD, LostEnd::is_lost(&lost), None, None).await.unwrap(), Collected::default());
    assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    assert!(cell.raw.holds(&object).await);
}

#[tokio::test]
async fn collection_of_a_checked_loss_waits_for_the_named_successor_to_root() {
    use logkeeper_contract::{Ending, LossEvidence, Next, Sealed};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let log = cell.observer(CHILD);
    let born = log.head().await.unwrap();
    let Sealed::Hot { head, writer } = log.seal(born.version, Next::Hot { checkpoint: None, last_allowed: None }).await.unwrap() else {
        panic!("expected a hot predecessor");
    };
    let segment = writer.segment();
    let keepers = segment.genesis.members[..2].iter().map(|member| member.keeper).collect();
    cell.world.lock().unwrap().lose_quorum(segment.id);
    log.seal(head.version, Next::End(Ending::Lost {
        evidence: LossEvidence { keepers, statement: Bytes::from_static(b"lost quorum") },
        durable: None,
        successor: Some(rtdb_log::log_address::successor_ref(Fixture::scope().pool, DATABASE)),
    })).await.unwrap();

    let collection = CollectionRecords::new(store.as_ref());
    let object = ObjectKey::new(format!("~objects/{}/unreleased-loss", CHILD.simple())).unwrap();
    cell.raw.plant(&object, Bytes::new()).await;
    let retirement = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &retirement).await.unwrap();

    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(CHILD));
    assert_eq!(reclamation.collect_db(&log).await.unwrap(), Collected::default());
    assert!(!collection.has_final_retirement(CHILD).await.unwrap());
    assert!(!collection.is_disposed(CHILD).await.unwrap());
    assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    assert!(cell.raw.holds(&object).await);
}

#[tokio::test]
async fn a_collection_pass_deletes_unreached_retired_objects_over_fresh_evidence() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/unreached", CHILD.simple())).unwrap();
    cell.raw.plant(&object, Bytes::from_static(b"pending")).await;
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();

    let collected = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE)).collect_db(&cell.observer(CHILD)).await.unwrap();
    assert_eq!(collected, Collected { deleted: 1, pending: 0 });
    assert!(!cell.raw.holds(&object).await);
}

#[tokio::test]
async fn a_child_disposal_can_resume_after_removing_its_lineage_and_birth() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    lineage::record_child(store, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }, None).await.unwrap();
    lineage_secrets::write_birth(store, CHILD, DATABASE).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();

    // Tombstone remains while lineage or birth records still reference the child.
    collection.forget_left_child(DATABASE, CHILD).await.unwrap();
    assert!(collection.is_disposed(CHILD).await.unwrap());

    lineage::forget_child(store, DATABASE, CHILD).await.unwrap();
    lineage::remove(store, CHILD).await.unwrap();
    lineage_secrets::forget_birth(store, CHILD).await.unwrap();
    Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE)).forget_ended(CHILD, None).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
}

#[tokio::test]
async fn a_child_disposal_resumes_its_parents_sweep_after_the_loss_marker_goes() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    collection.write_tombstone(DATABASE, None, DisposalEnd::Unborn).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();

    Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE)).forget_ended(CHILD, None).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
    assert!(!collection.is_disposed(DATABASE).await.unwrap());
}

#[tokio::test]
async fn collection_does_not_open_an_unshared_siblings_catalog() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let sibling = Uuid::from_u128(8);
    let birth = lineage::Birth::Fork { at: 1, as_of: None };
    lineage::record_child(store.as_ref(), DATABASE, CHILD, birth, None).await.unwrap();
    lineage::record_child(store.as_ref(), DATABASE, sibling, birth, None).await.unwrap();
    let corrupt = rtdb_fold_persisted::durable_roots::root_key(sibling, logkeeper_contract::Lsn(1)).unwrap();
    store.put(&corrupt, Bytes::from_static(b"bad root")).await.unwrap();

    let collection = CollectionRecords::new(store.as_ref());
    let upload = ObjectKey::new(format!("~objects/{}/isolated-retirement", CHILD.simple())).unwrap();
    cell.raw.plant(&upload, Bytes::new()).await;
    let record = Retirement::from_keys(1, [0; 32], [upload.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();
    let result = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE)).collect_after_head(CHILD, false, None, None).await.unwrap();
    assert_eq!(result.pending, 0);
    assert!(!cell.raw.holds(&upload).await);
}

#[tokio::test]
async fn a_stale_tombstone_observation_leaves_the_replacement_intact() {
    let store = rtdb_unit_store::memory::units();
    let collection = CollectionRecords::new(&store);
    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();
    let mut observed = collection.tombstones(CHILD).await.unwrap();
    let old = store.list(None).await.unwrap().pop().unwrap();
    delete_missing_ok(&store, &old.key).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();

    collection.delete_tombstone(observed.pop().unwrap()).await.unwrap();
    assert_eq!(collection.tombstones(CHILD).await.unwrap().len(), 1);
}

#[tokio::test]
async fn an_unversioned_disposal_tombstone_is_refused() {
    let store = rtdb_unit_store::memory::units();
    let key = ObjectKey::new(format!("collection/tombstone/{}", CHILD.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    assert_eq!(CollectionRecords::new(&store).tombstones(CHILD).await.unwrap_err().code.name, "rtdb/collection-key");
}

#[tokio::test]
async fn certified_leaf_birth_release_withholds_until_disposed_and_leaf_is_clear() {
    let (cell, store) = fixture();
    let store_ref = store.as_ref();
    let collection = CollectionRecords::new(store_ref);
    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    let grandchild = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();
    let mut collected = Collected { pending: 1, ..Collected::default() };

    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "a database without an incoming birth reference never enters leaf birth release"
    );

    lineage::record_child(store_ref, DATABASE, CHILD, lineage::Birth::Fork { at: 1, as_of: None }, None).await.unwrap();
    lineage::reference_birth_root(store_ref, DATABASE, CHILD, 1, [4; 32]).await.unwrap();

    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "an undisposed database never enters leaf birth release"
    );

    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();

    lineage::record_child(store_ref, CHILD, grandchild, lineage::Birth::Fork { at: 2, as_of: None }, None).await.unwrap();
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "a member with a live child never enters leaf birth release"
    );
    lineage::forget_child(store_ref, CHILD, grandchild).await.unwrap();

    collection.write_root_register(CHILD, 1, [(1, [5; 32])], None).await.unwrap();
    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "a member with a pending live root registry never enters leaf birth release"
    );
}

#[tokio::test]
async fn home_reclamation_walks_the_scan_snapshot_after_the_current_root_changes() {
    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let records = CollectionRecords::new(store.as_ref());
    let snapshot = (10, [1; 32]);
    let compacted = (20, [2; 32]);
    records.write_root_register(DATABASE, 1, [snapshot], None).await.unwrap();
    records.hold_first_split_root(DATABASE, 1, snapshot).await.unwrap();
    records.write_root_register(DATABASE, 1, [compacted], None).await.unwrap();
    let roots = super::current_roots(store.as_ref(), DATABASE, false).await.unwrap();
    assert!(roots.contains(&(DATABASE, snapshot.0, snapshot.1)));
    assert!(roots.contains(&(DATABASE, compacted.0, compacted.1)));
    records.release_first_split_root(DATABASE, 1, snapshot).await.unwrap();
    let roots = super::current_roots(store.as_ref(), DATABASE, false).await.unwrap();
    assert!(!roots.contains(&(DATABASE, snapshot.0, snapshot.1)));
}

#[tokio::test]
async fn a_fork_childs_objects_stay_claimed_until_it_publishes_its_own_roots() {
    use rtdb_unit_store::reclaim_ledger::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/fork-birth-object", CHILD.simple())).unwrap();
    cell.raw.plant(&object, Bytes::from_static(b"birth-object")).await;
    collection.claim(CHILD, Claimant::WriterEpoch(0), None, object.clone()).await.unwrap();

    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    assert_eq!(reclamation.collect_after_head(CHILD, false, None, None).await.unwrap(), Collected::default());
    assert!(cell.raw.holds(&object).await);
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    collection.write_root_register(CHILD, 1, [], None).await.unwrap();
    assert!(!collection.has_registered_root(CHILD).await.unwrap());
    assert_eq!(reclamation.collect_after_head(CHILD, false, None, None).await.unwrap(), Collected::default());
    assert!(cell.raw.holds(&object).await);
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    collection.write_root_register(CHILD, 1, [(1, [7; 32])], None).await.unwrap();
    assert!(collection.has_registered_root(CHILD).await.unwrap());
}

#[tokio::test]
async fn settle_retired_objects_refuses_foreign_database_records_and_objects() {
    use std::collections::BTreeMap;

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    cell.create(CHILD).await;
    let store_ref = store.as_ref();
    let foreign_root = rtdb_fold_persisted::durable_roots::root_key(DATABASE, logkeeper_contract::Lsn(1)).unwrap();
    store_ref.put(&foreign_root, Bytes::from_static(b"parent-root")).await.unwrap();

    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();
    let claims = BTreeMap::new();

    let foreign_record = FinalRetirement::from_keys(DATABASE, DisposalEnd::DeclaredLoss, [foreign_root.clone()]).unwrap();
    let err = reclamation
        .settle_final_retirement(&mut family, CHILD, &foreign_record, false)
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign record must not delete any object");

    let err = reclamation
        .settle_retired_objects(
            &mut family, CHILD, CHILD, None, vec![foreign_root.clone()], Vec::new(), &claims, &std::collections::BTreeSet::new(), false,
        )
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign database object must not be deleted");
}

/// SHARD-v2 §2, K11 (unrun): a record that names one object as both retired and added, as a root of roots that dropped a
/// merged shard wrote for each file home re-admitted before `Retirement::from_keys` subtracted the added keys, never deletes it:
/// the object is not the record's to take, and the record settles without it. Written through `Retirement::new`, which keeps
/// such a record as an older node stored it.
#[tokio::test]
async fn a_record_that_retires_an_object_it_also_adds_keeps_it_and_settles() {
    use rtdb_unit_store::reclaim_ledger::RetiredObject;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let readmitted = ObjectKey::new(format!("~objects/{}/readmitted", CHILD.simple())).unwrap();
    let dropped = ObjectKey::new(format!("~objects/{}/dropped", CHILD.simple())).unwrap();
    cell.raw.plant(&readmitted, Bytes::from_static(b"readmitted")).await;
    cell.raw.plant(&dropped, Bytes::from_static(b"dropped")).await;
    let object = |key: &ObjectKey| RetiredObject::from_key(key.clone()).unwrap();
    let record = Retirement::new(1, [0; 32], [object(&readmitted), object(&dropped)].into(), [object(&readmitted)].into());
    collection.write_retirement(CHILD, &record).await.unwrap();

    let collected = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE)).collect_db(&cell.observer(CHILD)).await.unwrap();
    assert_eq!(collected, Collected { deleted: 1, pending: 0 }, "the dropped object goes and the record settles");
    assert!(cell.raw.holds(&readmitted).await, "the object the record also adds is kept");
    assert!(!cell.raw.holds(&dropped).await);
    assert!(collection.retirements(CHILD).await.unwrap().is_empty());
}

/// SHARD-v2 R60 P1 §6 (unrun; the referrers' roots are projected by hand, a guessed fixture, since no catalog is published
/// here): a collection of an owner database reads the references to it, and keeps what a merge's home, a split receiver (and
/// the root of roots listing it) or a birth's child reaches; a collection of a database no reference names reads none.
#[tokio::test]
async fn an_owner_s_collection_keeps_what_each_reference_to_it_reaches() {
    use rtdb_reclaim::ReachReaders;
    use lineage::CollectionReference;

    let (cell, store) = fixture();
    let store = store.as_ref();
    let [giver, receiver, child] = [21, 22, 23].map(Uuid::from_u128);
    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    let unreferenced = super::Reachability::of(&reclamation, giver).await.unwrap();
    assert!(unreferenced.evidence.incoming_refs.is_empty(), "N = 1: no reference is read");

    lineage::reference(store, giver, CollectionReference { referrer: DATABASE, listing_catalog: None }).await.unwrap();
    lineage::reference(store, giver, CollectionReference { referrer: receiver, listing_catalog: Some(DATABASE) }).await.unwrap();
    lineage::reference_owners(store, child, [giver]).await.unwrap();
    let mut family = super::Reachability::of(&reclamation, giver).await.unwrap();
    assert_eq!(family.evidence.incoming_refs.get(&giver).map(Vec::len), Some(3));
    let key = |name: &str| ObjectKey::new(format!("~objects/{}/{name}", giver.simple())).unwrap();
    for (reader, name) in [(DATABASE, "composed"), (receiver, "split"), (child, "born")] {
        let root = (reader, 9, [reader.as_bytes()[15]; 32]);
        family.evidence.member_roots.insert(reader, std::collections::BTreeSet::from([root]));
        family.evidence.root_objects.insert(root, std::collections::BTreeSet::from([key(name)]));
    }
    for (reader, name) in [(DATABASE, "composed"), (receiver, "split"), (child, "born")] {
        assert_eq!(family.reader(giver, &key(name), ReachReaders::OtherThan(giver)).await.unwrap(), Some(reader), "{name}");
    }
    assert_eq!(family.reader(giver, &key("unreached"), ReachReaders::OtherThan(giver)).await.unwrap(), None);
}

/// SHARD-v2 R60 P1 §6 (unrun): an owner's disposal retires a reference whose referrer's roots reach nothing the owner governs.
/// (A reference written again after the judgement is kept: `lineage`'s own test covers the tag.)
#[tokio::test]
async fn a_disposal_retires_a_reference_that_reaches_nothing_its_owner_governs() {
    use lineage::CollectionReference;

    let (cell, store) = fixture();
    let store = store.as_ref();
    let giver = Uuid::from_u128(21);
    let collection = CollectionRecords::new(store);
    let governed = ObjectKey::new(format!("~objects/{}/governed", giver.simple())).unwrap();
    collection.write_final_retirement(&FinalRetirement::from_keys(giver, DisposalEnd::Unborn, [governed.clone()]).unwrap()).await.unwrap();
    lineage::reference(store, giver, CollectionReference { referrer: DATABASE, listing_catalog: None }).await.unwrap();
    let reclamation = Reclamation::over(&cell.erasure, cell.keeper_time(DATABASE));
    let family = super::Reachability::of(&reclamation, giver).await.unwrap();
    assert!(!family.visit_governed(giver, |object| std::future::ready(Ok(object != governed))).await.unwrap(),
        "a final retirement's objects are governed");

    let mut family = super::Reachability::of(&reclamation, giver).await.unwrap();
    reclamation.retire_references(&mut family, giver).await.unwrap();
    assert!(lineage::incoming_references(store, giver).await.unwrap().is_empty(),
        "home has no root reaching what the merged giver governs: the reference holds nothing");
}

// Generation-range coverage over the stored roots and sealed packs (Pass D law 5).
#[test]
fn a_root_at_the_end_covers_the_whole_range() {
    let generations = super::coverage::StoredGenerations::from_evidence(Some(12), 0, &[(1, 8), (9, 12)]);
    assert_eq!(generations.stored(), rtdb_reclaim::Coverage::Known);
    assert_eq!(generations.through_end(12), rtdb_reclaim::Coverage::Known);
    assert_eq!(generations.through_end(13), rtdb_reclaim::Coverage::Unknown, "an unsealed generation past the newest root");
}

#[test]
fn contiguous_packs_past_the_root_extend_coverage_and_a_gap_is_unknown() {
    let contiguous = super::coverage::StoredGenerations::from_evidence(Some(10), 0, &[(5, 12), (13, 20)]);
    assert_eq!(contiguous.stored(), rtdb_reclaim::Coverage::Known);
    assert_eq!(contiguous.through_end(20), rtdb_reclaim::Coverage::Known);

    let gapped = super::coverage::StoredGenerations::from_evidence(Some(10), 0, &[(5, 12), (15, 20)]);
    assert_eq!(gapped.stored(), rtdb_reclaim::Coverage::Unknown, "generations 13 and 14 are neither rooted nor sealed");
    assert_eq!(gapped.through_end(20), rtdb_reclaim::Coverage::Unknown);
}

#[test]
fn without_roots_the_stored_generations_start_at_the_first_pack() {
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[(40, 60), (61, 90)]).stored(), rtdb_reclaim::Coverage::Known);
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[(40, 60), (70, 90)]).stored(), rtdb_reclaim::Coverage::Unknown);
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[]).stored(), rtdb_reclaim::Coverage::Known, "nothing is stored");
}

#[test]
fn a_root_past_the_checked_end_is_unknown() {
    assert_eq!(super::coverage::StoredGenerations::from_evidence(Some(9), 0, &[]).through_end(5), rtdb_reclaim::Coverage::Unknown);
}

/// A declared loss whose volatile end lies past everything it sealed completes its disposal: the checked loss
/// evidence certifies the generations above its durable point dead, so the orphan its lost tail named is deleted. A
/// drop of the same shape keeps waiting for its range to be archived.
#[tokio::test]
async fn a_declared_loss_past_its_seals_disposes_its_dead_tail_while_a_drop_of_that_shape_waits() {
    use bytes::Bytes;
    use logkeeper_contract::{DurablePoint, LossEvidence, Lsn, PoolId, RootBasis};
    use rtdb_log::ended::{EndWitness, LogEnded};
    use rtdb_unit_store::reclaim_ledger::Claimant;

    const DROPPED: Uuid = Uuid::from_u128(0x423456789abcdef0123456789abcdef0);
    let (cell, store) = fixture();
    cell.create(DROPPED).await;
    let store_ref = store.as_ref();
    let collection = CollectionRecords::new(store_ref);
    collection.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    lineage::record_child(store_ref, DROPPED, CHILD, lineage::Birth::Fork { at: 0, as_of: None }, None).await.unwrap();
    assert_eq!(disposal(store_ref, CHILD).await.unwrap(), Disposal::Absent);
    let tail = ObjectKey::new(format!("~objects/{}/lost-tail", CHILD.simple())).unwrap();
    cell.raw.plant(&tail, Bytes::from_static(b"lost tail")).await;
    collection.claim(CHILD, Claimant::LogTail(7), None, tail.clone()).await.unwrap();

    let named = rtdb_log::log_address::successor_ref(logkeeper_testkit::test_pool("pool"), DATABASE);
    let lost = Head::End {
        end: Lsn(7), root: None, chain: [0; 32],
        basis: RootBasis::Lost { durable: DurablePoint::Empty, evidence: LossEvidence { keepers: Vec::new(), statement: Bytes::new() } },
        cause: EndCause::Lost { successor: Some(named) }, last_masking: Lsn(0),
    };
    let lost = LostEnd::checked(CHILD, &lost).unwrap();
    Reclamation::over(&cell.erasure, cell.keeper_time(CHILD)).release_lost(lost).await.unwrap();
    assert!(collection.has_final_retirement(CHILD).await.unwrap() || !collection.is_disposed(CHILD).await.unwrap());
    assert!(!cell.raw.holds(&tail).await, "the dead tail's orphan is collected");

    let dropped = Head::End {
        end: Lsn(7), root: None, chain: [0; 32], basis: RootBasis::Empty,
        cause: EndCause::Terminal { last: None, memo: Bytes::new() }, last_masking: Lsn(0),
    };
    let dropped = LogEnded::checked(DROPPED, EndWitness::Drop(&dropped)).unwrap();
    assert_eq!(collector(&cell).dispose(&cell.observer(DROPPED), dropped).await.unwrap_err().code.name, "rtdb.reclaim/uncertified-coverage");
    assert!(!collection.is_disposed(DROPPED).await.unwrap(), "the drop waits for its range to be archived");
}

/// SHARD-v2 R60 §2 H5, R1 (unrun): the history floor receipt of the successor of a lost home of shards waits on every retired owner of
/// that home: a database that succeeds none waits on nothing, and an owner with no published disposal receipt holds it.
#[tokio::test]
async fn a_successors_floor_receipt_waits_on_every_retired_owner_of_the_lost_home_it_succeeds() {
    use std::collections::BTreeSet;
    use rtdb_fold_persisted::{HeadExtension, SuccessorLineage};
    use rtdb_value::{coord::Version, error::Result};

    struct LineageFixture;
    impl HeadExtension for LineageFixture {
        fn register_schemas(&self, _: &mut rtdb_history::admission::SchemaInventory) -> Result<()> { Ok(()) }
        fn successor_lineage(&self) -> Option<&'static dyn SuccessorLineage> { Some(&LineageFixture) }
    }
    #[async_trait::async_trait]
    impl SuccessorLineage for LineageFixture {
        async fn register_retirements(
            &self, _: &UnitStore, _: Uuid, _: Uuid, _: Version, _: BTreeSet<Uuid>,
        ) -> Result<()> {
            unreachable!("the fixture only opens a manifest")
        }

        async fn retired_members(&self, _: &UnitStore, successor: Uuid, lost: Uuid) -> Result<Vec<Uuid>> {
            assert_eq!((successor, lost), (CHILD, DATABASE));
            Ok(vec![Uuid::from_u128(7)])
        }
    }

    let (mut cell, _) = fixture();
    let time = cell.keeper_time(CHILD);
    let predecessor = Some(DATABASE.into_bytes());
    assert_eq!(Reclamation::over(&cell.erasure, time.clone()).lost_owners_settled(CHILD, predecessor).await.unwrap_err().code,
        rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
    cell.erasure = cell.erasure.with_head_codec(&LineageFixture);
    let reclamation = Reclamation::over(&cell.erasure, time);
    assert!(reclamation.lost_owners_settled(CHILD, None).await.unwrap());
    assert!(!reclamation.lost_owners_settled(CHILD, predecessor).await.unwrap());
}
#[test]
fn collection_refuses_an_inventory_that_exceeds_its_workspace() {
    assert_eq!(super::admit_reach_entries(super::REACH_ENTRIES - 2, 2).unwrap(), super::REACH_ENTRIES);
    assert_eq!(
        super::admit_reach_entries(super::REACH_ENTRIES - 2, 3).unwrap_err().kind,
        rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted),
    );
}
