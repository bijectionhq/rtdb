use rtdb_reclaim_ledger::deadline::RetirementClock;
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::DisposalEnd, collection::FinalRetirement, collection::Retirement};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_unit_store::{birth_records, lineage};

use bytes::Bytes;
use bijection_object_store::{Bucket, RegisterError, Condition, BucketEntries, Objects, BucketListPage, Tag, Versioning};
use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
use rtdb_log::State;
use rtdb_reclaim_ledger::collection::ContinuedLoss;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_writer_retention::standing::End;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::passthrough::delete_missing_ok;

use std::{sync::{Arc, Mutex, atomic::AtomicI64}, time::Duration};
use uuid::Uuid;
use rtdb_blob::{BlobStore as _, ReadContext, memory::MemoryBlobStore};
use rtdb_unit_contract::StorageRoot;
use rtdb_unit_store::{retirement::ObjectRetirement, unit_store::{PlaintextTier, UnitStore}};
use rtdb_log::test_support::timed::ProvenTime;
use crate::test_log::TestLog;
use rtdb_writer_retention::standing::memory::MemoryStandings;
use super::{Collected, Disposal, Reclamation, RetirementProbe, RetirementState, disposal};

const DATABASE: Uuid = Uuid::from_u128(0x123456789abcdef0123456789abcdef0);
const CHILD: Uuid = Uuid::from_u128(0x223456789abcdef0123456789abcdef0);

#[tokio::test]
async fn retirement_must_be_confirmed_and_the_confirmation_time_reached() {
    use rtdb_domain::time::TimeWindow;
    use rtdb_reclaim_ledger::deadline::{Deadline, Observation};
    use rtdb_reclaim_ledger::collection::{Held, RetainedFrame};
    use crate::passes::erasure::frames::frames_destroyed;

    let (_, store) = fixture();
    let records = CollectionRecords::new(store.as_ref());
    let judge = async |at| {
        let now = Observation::from(TimeWindow::from_readings(at, at, 0, 0).unwrap());
        frames_destroyed(12, now, &records.log_retirement(DATABASE).await.unwrap())
    };
    assert_eq!(judge(10).await, Err(RetainedFrame { held: Held::Kept, position: 1 }));
    records.end_log_for_test(DATABASE, 12, None).await;
    assert_eq!(judge(10).await, Err(RetainedFrame { held: Held::Retiring, position: 1 }));
    records.end_log_for_test(DATABASE, 12, Some(Deadline::from_micros(20))).await;
    assert_eq!(judge(19).await, Err(RetainedFrame { held: Held::Retiring, position: 1 }));
    assert_eq!(judge(20).await, Ok(()));
}

#[tokio::test]
async fn a_database_without_a_head_stays_due_while_its_log_is_owed() {
    let (cell, store) = fixture();
    let reclamation = cell.reclamation();
    let records = CollectionRecords::new(store.as_ref());
    assert_eq!(reclamation.collect_db(DATABASE).await.unwrap(), Collected::default());

    records.end_log_for_test(DATABASE, 12, None).await;
    assert_eq!(reclamation.collect_db(DATABASE).await.unwrap(), Collected { deleted: 0, pending: 1, revisit: None });
    assert!(records.log_retirement(DATABASE).await.unwrap().is_owed(), "a missing head ends no retirement");
}

#[test]
fn collection_requires_recovery_settlement_for_recorded_keys_and_retried_punctures() {
    use super::{KeyringCollection, KeyringRegions, require_regional_collection};
    use {rtdb_keys::names::KeyringId, rtdb_keys::names::LineageId};

    let ring = KeyringId { lineage: LineageId([1; 16]), keyring: [2; 16] };
    for collection in [KeyringCollection::RecordedRetirement, KeyringCollection::PuncturedObjects] {
        assert_eq!(require_regional_collection(ring, collection, KeyringRegions::Behind).unwrap_err().code, rtdb_unit_contract::error::KEY_HOME_BUSY);
        assert!(require_regional_collection(ring, collection, KeyringRegions::Absent).is_err());
        assert!(require_regional_collection(ring, collection, KeyringRegions::Retired).is_ok());
    }
    assert_eq!(require_regional_collection(ring, KeyringCollection::RecordedRetirement, KeyringRegions::Live).unwrap_err().code, rtdb_unit_contract::error::KEY_HOME_CONFLICT);
    assert!(require_regional_collection(ring, KeyringCollection::PuncturedObjects, KeyringRegions::Live).is_ok());
    assert!(require_regional_collection(ring, KeyringCollection::UploadClaim, KeyringRegions::Absent).is_err(),
        "an absent upload-claim keyring must be tombstoned before its claim leaves (X08-3)");
    assert!(require_regional_collection(ring, KeyringCollection::UploadClaim, KeyringRegions::Retired).is_ok());
}

struct NoopParkedFloor;

#[async_trait::async_trait]
impl crate::ParkedFloorReader for NoopParkedFloor {
    async fn retention_floor(
        &self,
        _log: &dyn rtdb_log::RtdbLog,
        _database: Uuid,
        _root: &rtdb_log::DurableRoot,
        _witnessed: rtdb_domain::lapse::WitnessedLower,
    ) -> rtdb_value::error::Result<rtdb_fold_contract::restorable_floor::RestorableFloor> {
        Ok(Default::default())
    }

    async fn retains_terminal_root(&self, _database: Uuid, _through: u64) -> rtdb_value::error::Result<bool> {
        Ok(false)
    }
}

/// The provider leaf under the fixture's unit store, planting and observing units past their sealing.
struct Raw(Arc<MemoryBlobStore>);

impl Raw {
    fn at(key: &ObjectKey) -> ObjectKey {
        let space = rtdb_unit_contract::unit_name::KeyFamily::of(key).unwrap().space();
        ObjectKey::new(space.prefix()).unwrap().join(key).unwrap()
    }

    async fn plant(&self, key: &ObjectKey, bytes: Bytes) {
        assert!(matches!(self.0.create(&Self::at(key), bytes).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
    }

    /// What is stored under `key`, as the provider has it.
    async fn stored(&self, key: &ObjectKey) -> Bytes {
        self.0.get_tagged(&Self::at(key), &ReadContext::foreground()).await.unwrap().expect("the unit is stored").0
    }

    async fn remove(&self, key: &ObjectKey) {
        let at = Self::at(key);
        let (_, tag) = self.0.get_tagged(&at, &ReadContext::foreground()).await.unwrap().expect("the unit is stored");
        assert!(self.0.delete_tagged(&at, &tag).await.unwrap().is_deleted());
    }

    /// Puts `bytes` in the place of what is stored under `key`, and answers what was stored.
    async fn overwrite(&self, key: &ObjectKey, bytes: Bytes) -> Bytes {
        let before = self.stored(key).await;
        self.remove(key).await;
        self.plant(key, bytes).await;
        before
    }

    async fn holds(&self, key: &ObjectKey) -> bool {
        match self.0.head(&Self::at(key), &ReadContext::foreground()).await {
            Ok(_) => true,
            Err(rtdb_unit_contract::error::Error::MissingObject(_)) => false,
            Err(error) => panic!("{error}"),
        }
    }
}

struct Fixture {
    log: TestLog,
    standings: Arc<MemoryStandings>,
    store: Arc<UnitStore>,
    raw: Raw,
    incidents: Arc<rtdb_observe::recording::IncidentRecorder>,
    erasure: crate::ErasureStorage,
    key_retirement: rtdb_keys::KeyRetirement,
}

impl Fixture {
    fn reclamation(&self) -> Reclamation<'_> {
        Reclamation::over(&self.erasure, self.keeper_time()).with_retirement(&self.key_retirement)
    }

    fn keeper_time(&self) -> Arc<dyn rtdb_log::RtdbLog> { Arc::clone(&self.log.log) }

    fn cold() -> rtdb_fold_persisted::durable_roots::ColdImage {
        rtdb_fold_persisted::durable_roots::ColdImage::empty(rtdb_fold_contract::head::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap()
    }

    /// The cold log of a fork whose lineage the test records itself.
    async fn create_log(&self, db: Uuid) {
        self.log.log.birth(DatabaseId::from_uuid(db), Self::cold().digest()).await.unwrap();
        self.standings.found(db);
    }

    /// Founds the database `db`.
    async fn create(&self, db: Uuid) {
        rtdb_fold_persisted::durable_roots::put_birth_root(self.store.as_ref(), db, &Self::cold(), None).await.unwrap();
        self.create_log(db).await;
    }

    /// Declares `db` lost to `DATABASE`. Its log keeps a root over `records` commits, which the store does not have.
    async fn lose(&self, db: Uuid, records: u64) -> ContinuedLoss {
        let cut = self.log.lose(db, records).await;
        self.standings.end(db, End::Lost { successor: DATABASE, proof: cut.proof().clone() });
        ContinuedLoss::new(&cut, DATABASE).unwrap()
    }

    async fn publish_unit(&self, database: Uuid, founder: Uuid, key: &ObjectKey, bytes: Bytes) {
        use rtdb_keys::names::LineageId;
        use rtdb_unit_store::publication::UploadTag;
        use rtdb_unit_contract::unit_name::UnitName;

        let tag = UploadTag::erase_job(Arc::clone(&self.store), database, 1);
        let (keys, writer) = self.store.as_ref().clone().confined_to(LineageId(*founder.as_bytes())).publication(tag.clone());
        writer.put_unit(&UnitName::new(key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, bytes).await.unwrap();
        keys.publish().await.unwrap();
        tag.release_all().await.unwrap();
    }
}

async fn puncture_retired(owner: &Reclamation<'_>, batch: super::RetirementBatch<'_>)
    -> rtdb_value::error::Result<std::collections::BTreeSet<rtdb_keys::names::KeyringId>>
{
    let mut family = super::Reachability::of(owner, batch.leases.db).await?;
    owner.puncture_retired(&mut family, batch).await
}

fn fixture() -> (Fixture, Arc<UnitStore>) {
    let lease = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let keyrings = rtdb_keys::memory::memory_keyrings(lease).unwrap();
    fixture_with_keyrings(keyrings)
}

/// A trust root that accepts the signature `[1]`.
struct SignsAsOne;

#[async_trait::async_trait]
impl rtdb_recovery_proof::replaced::ControlStatements for SignsAsOne {
    fn cell(&self) -> &str { "here" }

    async fn verify(&self, statement: &rtdb_recovery_proof::replaced::SignedDestroyedRegion) -> rtdb_value::error::Result<()> {
        if statement.signature == [1] { return Ok(()); }
        Err(rtdb_value::error::Anomaly::from_code(rtdb_unit_contract::errors::BIRTH_RECORD, "No registered trust root signed the statement"))
    }
}

fn fixture_with_keyrings(keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>) -> (Fixture, Arc<UnitStore>) {
    let blob = MemoryBlobStore::new("ns-collection");
    let (opened, retirement) = blob.open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
    fixture_with_provider(keyrings, blob, opened, retirement)
}

fn fixture_with_provider(
    keyrings: Arc<rtdb_keys::keyrings::UnitKeyrings>, blob: Arc<MemoryBlobStore>,
    opened: rtdb_blob::OpenedProvider, retirement: rtdb_blob::RetirementHandle,
) -> (Fixture, Arc<UnitStore>) {
    let (keys, key_retirement) = rtdb_keys::memory::LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
    let lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets> = Arc::new(rtdb_keys::memory::FixedLineageSecret);
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(&keyrings), PlaintextTier::Off).unwrap();
    let units = units.with_statement_roots(Arc::new(SignsAsOne));
    let store = Arc::new(units.clone());
    let unit_store: Arc<UnitStore> = Arc::new(units.clone());
    let families = rtdb_unit_store::birth_records::StorageKeys::new(Arc::clone(&unit_store), Arc::clone(keyrings.lineages().unwrap()));
    let options = crate::ErasureOptions {
        cache_bytes: 1 << 20,
        memory: rtdb_budget::memory::MemoryBudget::new(64 << 20),
        buffer_bytes: 1 << 20,
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::manual::SharedWall::over(Arc::new(AtomicI64::new(10))),
        disposal_pace: Duration::from_secs(60),
        lineage_secrets,
        erase_audit_pages: 1024,
    };
    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let standings = Arc::new(MemoryStandings::default());
    let erasure = crate::ErasureStorage::new(
        StorageDomain::new("test").unwrap(),
        Arc::clone(&unit_store),
        keys,
        options,
        families,
        units,
        rtdb_store::register::RegisterStore::new(spaces.registers),
        Arc::clone(&incidents) as Arc<dyn rtdb_observe::IncidentSink>,
        Arc::new(NoopParkedFloor),
        ObjectRetirement::new(Arc::new(retirement)),
        Arc::clone(&standings) as Arc<dyn rtdb_writer_retention::standing::Standings>,
    ).with_masking_marks(Some(rtdb_erase_ledger::erase_ledger::MaskingMarks::new(
        rtdb_store::register::RegisterStore::in_memory(), "test".into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()),
    )));
    let log = TestLog::new();
    log.time.set(10);
    (Fixture { log, standings, store: Arc::clone(&store), raw: Raw(blob), incidents, erasure, key_retirement }, store)
}

fn collector(cell: &Fixture) -> crate::Collector {
    crate::Collector::over(&cell.erasure, cell.keeper_time())
}

/// Unrun. The head of a retirement journal is damaged. The read refuses, and an operator is told each time.
#[tokio::test]
async fn a_damaged_head_of_a_retirement_journal_is_told() {
    let (cell, _) = fixture();
    let short = || cell.incidents.count(rtdb_reclaim::physical::LEDGER_SHORT_TOTAL);
    cell.erasure.active_erases(DATABASE).await.unwrap();
    assert_eq!(short(), 0);
    let head = format!("{}/rtdb/domain/test/domain-mutable/rtdb-erase-ledger/erase-retirement-head/{}", rtdb_unit_contract::FamilySpace::Register.prefix(), DATABASE.simple());
    assert!(matches!(cell.raw.0.create(&ObjectKey::new(head).unwrap(), Bytes::from_static(b"no head")).await.unwrap(), rtdb_blob::CreateOutcome::Created(_)));
    for told in 1..=2 {
        let Err(refused) = cell.erasure.active_erases(DATABASE).await else {
            panic!("expected damaged retirement journal head to refuse");
        };
        assert_eq!(refused.code, rtdb_store::errors::CODEC);
        assert_eq!(short(), told);
    }
}

/// A writer that the End cut off stores an upload and a staged payload after its database was swept for the last time. They
/// are found once it can store no more, also when the family's key went with its last member. An upload that is damaged, or
/// that lands later still, opens nowhere, because its claim names the keyring. A keyring that also opens an object that
/// nobody claims stays, and an operator is told.
#[tokio::test]
async fn what_a_cut_off_writer_stores_after_the_last_sweep_loses_its_key_once_it_can_store_no_more() {
    use rtdb_keys::{keyrings::Leaf, names::LineageId};
    use rtdb_reclaim_ledger::collection::StagedPayloadKey;
    use rtdb_unit_store::publication::UploadTag;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::{object::PhysicalObjectName, key_id::{ProtectedUnits, KeyId}};
    use rtdb_storage_encoding::coord::{Version, WriterEpoch};
    use super::Claimant;

    #[derive(PartialEq)]
    enum After { Nothing, FamilyKeyGone, DamagedUpload, UploadNotLanded, KeyringNotCreated, UnclaimedObject }

    for after in [After::Nothing, After::FamilyKeyGone, After::DamagedUpload, After::UploadNotLanded, After::KeyringNotCreated,
        After::UnclaimedObject]
    {
        let (cell, store) = fixture();
        let records = CollectionRecords::new(&store);
        birth_records::write_birth(&store, CHILD, CHILD).await.unwrap();
        records.prepare_declared_loss_completion(CHILD, 1, rtdb_reclaim_ledger::deadline::Deadline::from_micros(20)).await.unwrap();
        let settled = records.finish_disposal(CHILD, cell.erasure.object_retirement()).await.unwrap().unwrap();

        let family = LineageId(CHILD.into_bytes());
        let tag = UploadTag::writer(Arc::clone(&store), CHILD, WriterEpoch(1));
        let (keys, writer) = store.as_ref().clone().confined_to(family).publication(tag);
        let staged = PhysicalObjectName { database_id: CHILD, sequence: 7 };
        let [payload, upload, damaged] = [staged, PhysicalObjectName { sequence: 8, ..staged }, PhysicalObjectName { sequence: 9, ..staged }]
            .map(|name| ObjectKey::new(name.to_string()).unwrap());
        for object in [&payload, &upload, &damaged] {
            writer.put_unit(&UnitName::new(object.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"late")).await.unwrap();
        }
        keys.publish().await.unwrap();
        let seals = [store.seal_of(&payload).await.unwrap(), store.seal_of(&upload).await.unwrap()];
        records.claim_staged_payload(CHILD, StagedPayloadKey {
            address: staged, epoch: 1, seal: seals[0],
            units: ProtectedUnits::new([KeyId([4; 32])].into()).unwrap(),
        }).await.unwrap();
        match after {
            After::Nothing => {}
            After::FamilyKeyGone => {
                let child = rtdb_storage_encoding::coord::DatabaseId::from_uuid(CHILD);
                let condemned = rtdb_reclaim::CondemnedFamily::decide(child, rtdb_reclaim::FamilyEvidence::FoundedHere).unwrap();
                birth_records::destroy_last_member(&cell.store, cell.erasure.families(), condemned).await.unwrap();
            }
            After::DamagedUpload => { cell.raw.overwrite(&damaged, Bytes::from_static(b"no header")).await; }
            After::UploadNotLanded => cell.raw.remove(&upload).await,
            After::KeyringNotCreated => {
                let ring = rtdb_keys::names::KeyringId { lineage: family, keyring: [9; 16] };
                records.claim(CHILD, Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(0), expires: 0 }, Some(ring),
                    ObjectKey::new(PhysicalObjectName { sequence: 10, ..staged }.to_string()).unwrap()).await.unwrap();
            }
            After::UnclaimedObject => {
                let claims = records.claims(CHILD).await.unwrap().remove(&damaged).unwrap();
                records.release_claims(CHILD, &claims).await.unwrap();
            }
        }

        let clear = async || {
            let time = cell.keeper_time();
            let now = time.observe().await.unwrap();
            crate::Collector::over(&cell.erasure, time).clear_late_writes(CHILD, &settled, now).await.unwrap()
        };
        cell.log.time.set(120_000_000);
        assert!(clear().await.is_none(), "the leases are past, and its last request can still land");
        assert_eq!(records.staged_payload_page(CHILD, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().len(), 1);

        cell.log.time.set(400_000_000);
        assert_eq!(clear().await.is_some(), after != After::UnclaimedObject);
        assert_eq!(cell.incidents.count(rtdb_reclaim::physical::OBJECT_UNSETTLED_TOTAL), usize::from(after == After::UnclaimedObject));
        assert!(records.staged_payload_page(CHILD, &mut rtdb_blob::ListingWalk::begin()).await.unwrap().unwrap().is_empty());
        let claimed: Vec<_> = records.claims(CHILD).await.unwrap().into_keys().collect();
        assert_eq!(claimed, if after == After::UnclaimedObject { vec![payload.clone(), upload.clone()] } else { Vec::new() });
        for (object, seal, kept) in [(&payload, seals[0], false), (&upload, seals[1], after == After::UnclaimedObject)] {
            let opens = store.keys().fresh(object, seal).await
                .is_ok_and(|ring| ring.page_key(Leaf { object: u32::from(seal.object), page: 0 }).is_ok());
            assert!(opens == kept || after == After::FamilyKeyGone, "{object}");
        }
        if after == After::KeyringNotCreated {
            let ring = rtdb_keys::names::KeyringId { lineage: family, keyring: [9; 16] };
            assert_eq!(store.keys().settle(ring).await.unwrap(), rtdb_keys::keyrings::KeyringRegions::Retired,
                "the writer that slept can still create the keyring it claimed");
        }
    }
}

struct RecoveryBucket {
    objects: Arc<dyn bijection_object_store::Bucket>,
    refuse_writes: std::sync::atomic::AtomicBool,
    paused: Mutex<Option<String>>,
    blocked: tokio::sync::Notify,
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
            if self.paused.lock().unwrap().as_deref() == Some(path) {
                self.blocked.notify_one();
                return std::future::pending().await;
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

    fn list<'a>(&'a self, prefix: &'a str) -> futures::future::BoxFuture<'a, std::result::Result<BucketEntries, RegisterError>> {
        self.objects.list(prefix)
    }

    fn list_page<'a>(
        &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
    ) -> futures::future::BoxFuture<'a, std::result::Result<BucketListPage, RegisterError>> {
        self.objects.list_page(prefix, after, limit)
    }
}

async fn keyrings_with_interruptible_recovery() -> (Arc<rtdb_keys::keyrings::UnitKeyrings>, Arc<RecoveryBucket>) {
    let recovery = Arc::new(RecoveryBucket {
        objects: rtdb_keys::memory::memory_bucket("recovery"),
        refuse_writes: std::sync::atomic::AtomicBool::new(false),
        paused: Mutex::default(),
        blocked: tokio::sync::Notify::new(),
    });
    let home = rtdb_keys::keyrings::PublicationKeyHome::open("test", rtdb_keys::memory::memory_bucket("serving"), recovery.clone(), rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects())).await.unwrap();
    let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), rtdb_effects::system::entropy());
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::with_clock(Arc::new(home), kms, clock.clone()));
    let keyrings = Arc::new(rtdb_keys::keyrings::UnitKeyrings::with_clock(lineages, clock));
    (keyrings, recovery)
}

async fn keyrings_that_state_local_files() -> Arc<rtdb_keys::keyrings::UnitKeyrings> {
    let home = rtdb_keys::keyrings::PublicationKeyHome::open_on(
        "test", rtdb_keys::memory::memory_bucket("primary"), rtdb_keys::memory::memory_bucket("secondary"),
        &rtdb_keys::keyrings::HomeMedium::LocalFiles, rtdb_keys::keyrings::key_runtime(&rtdb_effects::system::effects()),
    ).await.unwrap();
    let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let kms = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([7; 32]), rtdb_effects::system::entropy());
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::with_clock(Arc::new(home), kms, clock.clone()));
    Arc::new(rtdb_keys::keyrings::UnitKeyrings::with_clock(lineages, clock))
}

#[tokio::test]
async fn an_orphan_stays_stored_until_keyring_retirement_reaches_recovery() {
    use std::sync::atomic::Ordering;
    use rtdb_keys::keyrings::KeyringRegions;

    let (keyrings, recovery) = keyrings_with_interruptible_recovery().await;
    let (cell, _) = fixture_with_keyrings(Arc::clone(&keyrings));
    cell.create(DATABASE).await;
    let object = ObjectKey::new(format!("~objects/{}/expired-archive", DATABASE.simple())).unwrap();
    cell.publish_unit(DATABASE, DATABASE, &object, Bytes::from_static(b"orphaned-object")).await;
    let seal = cell.store.seal_of(&object).await.unwrap();
    let probe = rtdb_unit_store::retirement::RetirementProbe::begin(&cell.store, &object).await.unwrap();
    assert!(probe.close(&cell.store).await.unwrap());
    recovery.refuse_writes.store(true, Ordering::SeqCst);
    assert!(keyrings.retire(seal.ring()).await.is_err());
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Behind);

    let reclamation = cell.reclamation();
    let mut family = super::Reachability::of(&reclamation, DATABASE).await.unwrap();
    let scopes = [super::LeaseScope::Unbounded];
    let mut interrupted = super::RetirementBatch::new(DATABASE);
    assert!(reclamation.puncture_then_delete(&mut family, &mut interrupted, &object, Some(seal), &scopes, None).await.is_err());
    let records = CollectionRecords::new(cell.store.as_ref());
    let before = records.retired_key_leases(DATABASE).await.unwrap();
    assert_eq!(before.entries.len(), 1);
    assert_eq!(before.entries[0].scope, scopes[0]);
    assert!(cell.raw.holds(&object).await);

    recovery.refuse_writes.store(false, Ordering::SeqCst);
    let mut restarted = super::Reachability::of(&reclamation, DATABASE).await.unwrap();
    let mut retry = super::RetirementBatch::new(DATABASE);
    reclamation.puncture_then_delete(&mut restarted, &mut retry, &object, Some(seal), &scopes, None).await.unwrap();
    cell.log.time.set(1_000_000);
    puncture_retired(&reclamation, retry).await.unwrap();
    let after = records.retired_key_leases(DATABASE).await.unwrap();
    assert_eq!(after.entries.len(), 1);
    assert!(after.entries[0].lease_deadline > before.entries[0].lease_deadline);
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Retired);
    assert!(!cell.raw.holds(&object).await);
}

#[test]
fn renewed_claims_keep_each_projection_for_every_ring_and_release_each_exact_name() {
    use super::{Claim, Claimant, LeaseScope, Release, RetirementBatch, RingScopes, claim_lease_scopes, distinct_claim_values};
    use rtdb_keys::names::{KeyringId, LineageId};
    use rtdb_storage_encoding::coord::WriterEpoch;
    use std::collections::BTreeSet;

    let ring = |i| KeyringId { lineage: LineageId(CHILD.into_bytes()), keyring: [i; 16] };
    let object = ObjectKey::new(format!("~objects/{}/renewed", CHILD.simple())).unwrap();
    let mut claims: Vec<_> = (0..512).map(|i| {
        let owner = Claimant::WriterEpoch { epoch: WriterEpoch(7), projected: Version(i % 89 + 1), expires: i + 1 };
        Claim::assumed(CHILD, owner, Some(ring(if i % 2 == 0 { 2 } else { 1 })), object.clone()).unwrap()
    }).collect();
    let genesis = Claimant::WriterEpoch { epoch: WriterEpoch::GENESIS, projected: Version(999), expires: 0 };
    claims.push(Claim::assumed(CHILD, genesis, None, object.clone()).unwrap());
    claims.reverse();
    let scopes = claim_lease_scopes(&claims);
    let expected = std::iter::once(LeaseScope::Unbounded).chain((423..512).rev()
        .map(|i| LeaseScope::OrphanProjected { projected: i % 89 + 1 }));
    assert!(scopes.iter().copied().eq(expected));
    assert!(claim_lease_scopes(&[]).is_empty());
    let rings = distinct_claim_values(claims.iter().filter_map(|claim| claim.ring));
    assert!(rings.eq([ring(1), ring(2)]));
    let mut batch = RetirementBatch::new(CHILD);
    batch.orphan(Release::Missing(&claims), &scopes);
    let expected: BTreeSet<_> = scopes.into_iter().collect();
    let RingScopes::Shared(a) = &batch.rings[&ring(1)].scopes else { panic!() };
    let RingScopes::Shared(b) = &batch.rings[&ring(2)].scopes else { panic!() };
    assert!(Arc::ptr_eq(a, b));
    for work in batch.rings.into_values() { assert!(work.scopes.into_iter().eq(expected.iter().copied())); }
    let names = Reclamation::released_names(&batch.releases);
    assert_eq!(names, [(ring(1), BTreeSet::from([object.clone()])), (ring(2), BTreeSet::from([object]))].into());
    assert!(std::ptr::eq(batch.releases[0].claims(), claims.as_slice()));
}

#[test]
fn each_ring_merges_shared_and_local_scopes_once_in_ledger_order() {
    use super::{LeaseScope::*, RingScopes};
    use std::collections::BTreeSet;

    let mut scopes = RingScopes::default();
    let a = OrphanProjected { projected: 0 };
    let b = RetirementAt { at: u64::MAX };
    let c = RetirementAt { at: 1 };
    assert!(RingScopes::default().into_iter().next().is_none());
    scopes.record(a);
    scopes.record(a);
    assert!(matches!(scopes, RingScopes::One(scope) if scope == a));
    assert!(scopes.into_iter().eq([a]));
    let earlier = Arc::new(BTreeSet::from([Unbounded, a, b]));
    let later = Arc::new(BTreeSet::from([b, c]));
    for direct in [vec![], vec![a], vec![a, b]] {
        let mut scopes = RingScopes::default();
        for scope in direct { scopes.record(scope); }
        scopes.share(&earlier);
        scopes.record(a);
        scopes.share(&later);
        scopes.share(&earlier);
        scopes.record(b);
        assert!(scopes.into_iter().eq([a, c, b, Unbounded]));
    }
    let mut separate = RingScopes::default();
    separate.share(&later);
    separate.record(Unbounded);
    assert!(separate.into_iter().eq([c, b, Unbounded]));
    assert!(later.iter().copied().eq([c, b]));
}

#[tokio::test]
async fn an_absent_ring_stays_creatable_while_another_claim_holds_it() {
    use rtdb_keys::{keyrings::KeyringRegions, names::{KeyringId, LineageId}};
    use super::{Claimant, Release, RetirementBatch, claim_lease_scopes};

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let owner = cell.reclamation();
    let records = CollectionRecords::new(store.as_ref());
    let ring = KeyringId { lineage: LineageId(DATABASE.into_bytes()), keyring: [7; 16] };
    let missing = ObjectKey::new(format!("~objects/{}/missing", DATABASE.simple())).unwrap();
    let writing = ObjectKey::new(format!("~objects/{}/writing", DATABASE.simple())).unwrap();
    records.claim(DATABASE, Claimant::Rewrite(CHILD), Some(ring), missing.clone()).await.unwrap();
    let active = records.claim(DATABASE, Claimant::Rewrite(DATABASE), Some(ring), writing).await.unwrap();
    let claims = records.claims(DATABASE).await.unwrap().remove(&missing).unwrap();
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &missing).await.unwrap().close(&store).await.unwrap());
    let mut batch = RetirementBatch::new(DATABASE);
    batch.orphan(Release::Missing(&claims), &claim_lease_scopes(&claims));
    assert_eq!(owner.other_ring_claims(DATABASE, &batch.releases, false).await.unwrap().0, [ring].into());
    assert!(puncture_retired(&owner, batch).await.unwrap().is_empty());
    assert_eq!(store.keys().settle(ring).await.unwrap(), KeyringRegions::Absent);
    assert!(records.retired_key_leases(DATABASE).await.unwrap().entries.is_empty());
    assert!(records.claims(DATABASE).await.unwrap().contains_key(&missing));

    records.release_claim_key(active.claim_key()).await.unwrap();
    let mut retry = RetirementBatch::new(DATABASE);
    retry.orphan(Release::Missing(&claims), &claim_lease_scopes(&claims));
    assert!(owner.other_ring_claims(DATABASE, &retry.releases, false).await.unwrap().0.is_empty());
    assert!(puncture_retired(&owner, retry).await.unwrap().contains(&ring));
    assert_eq!(store.keys().settle(ring).await.unwrap(), KeyringRegions::Retired);
    assert!(records.claims(DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_missing_upload_waits_for_the_undecided_uploads_of_its_ring_and_replays_each_scope_once() {
    use rtdb_keys::{keyrings::PublicationKeys, names::LineageId};
    use super::{Claimant, LeaseScope, Release, RetirementBatch, claim_lease_scopes};

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let records = CollectionRecords::new(store.as_ref());
    let owner = cell.reclamation();
    let missing = ObjectKey::new(format!("~objects/{}/missing", DATABASE.simple())).unwrap();
    let live = ObjectKey::new(format!("~objects/{}/other", DATABASE.simple())).unwrap();
    let lineage = LineageId(DATABASE.into_bytes());
    let first = PublicationKeys::new(Arc::clone(store.keys()), lineage);
    let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&store), DATABASE, 1);
    let (second, writer) = store.as_ref().clone().confined_to(lineage).publication(tag.clone());
    let a = first.assign(&missing).await.unwrap().seal.ring();
    let unit = rtdb_unit_contract::unit_name::UnitName::new(live.clone()).unwrap();
    writer.put_unit(&unit, &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"still reachable")).await.unwrap();
    first.publish().await.unwrap();
    second.publish().await.unwrap();
    let late = second.assign(&missing).await.unwrap().seal;
    let b = late.ring();
    tag.release_all().await.unwrap();
    for (epoch, projected, ring) in [(1, 3, a), (2, 5, b), (3, 3, a)] {
        let claimant = Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(epoch), projected: rtdb_storage_encoding::coord::Version(projected), expires: 1 };
        records.claim(DATABASE, claimant, Some(ring), missing.clone()).await.unwrap();
    }
    let writing = ObjectKey::new(format!("~objects/{}/writing", DATABASE.simple())).unwrap();
    let undecided = records.claim(DATABASE, Claimant::Rewrite(DATABASE), Some(b), writing).await.unwrap();
    let claims = records.claims(DATABASE).await.unwrap().remove(&missing).unwrap();
    let scopes = claim_lease_scopes(&claims);
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &missing).await.unwrap().close(&store).await.unwrap());
    let mut partial = RetirementBatch::new(DATABASE);
    partial.orphan(Release::Missing(&claims), &scopes);
    let retired = puncture_retired(&owner, partial).await.unwrap();
    assert!(retired.contains(&a));
    assert!(!retired.contains(&b));
    assert_eq!(records.claims(DATABASE).await.unwrap()[&missing].len(), 3);
    let before = records.retired_key_leases(DATABASE).await.unwrap();
    assert_eq!(before.entries.len(), 2);

    let opens = async |seal: rtdb_keys::names::UnitSeal| !store.keys().fresh(&missing, seal).await.unwrap()
        .is_punctured(rtdb_keys::keyrings::Leaf { object: u32::from(seal.object), page: 0 });
    assert!(opens(late).await, "its keyring has no name for it, and another upload may be the one without a name");

    records.release_claim_key(undecided.claim_key()).await.unwrap();
    cell.log.time.set(1_000_000);
    let mut retry = RetirementBatch::new(DATABASE);
    retry.orphan(Release::Missing(&claims), &scopes);
    assert!(!puncture_retired(&owner, retry).await.unwrap().contains(&b));
    assert!(!opens(late).await);
    assert!(second.publish().await.is_err(), "its slow publisher names it no more");
    assert!(store.read_for_recovery(&unit).await.is_ok(), "the keyring still opens what it names");
    assert!(!records.claims(DATABASE).await.unwrap().contains_key(&missing));
    let after = records.retired_key_leases(DATABASE).await.unwrap();
    assert_eq!(after.entries.iter().map(|e| e.scope).collect::<Vec<_>>(), [
        LeaseScope::OrphanProjected { projected: 3 }, LeaseScope::OrphanProjected { projected: 5 },
    ]);
    assert!(after.max_deadline() > before.max_deadline());
}

/// A send that outlived the retirement of its name leaves bytes that no key opens. A later sweep that lists them asks for the
/// retirement again.
#[tokio::test]
async fn bytes_that_arrive_after_the_retirement_go_with_the_next_one() {
    let (cell, store) = fixture();
    let object = ObjectKey::new(format!("~objects/{}/late", DATABASE.simple())).unwrap();
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &object).await.unwrap().close(&store).await.unwrap());
    let retirement = cell.erasure.object_retirement();
    retirement.retire(store.as_ref(), &object).await.unwrap();
    cell.raw.plant(&object, Bytes::from_static(b"late")).await;
    retirement.retire(store.as_ref(), &object).await.unwrap();
    assert!(!cell.raw.holds(&object).await);
}

#[tokio::test]
async fn failed_refresh_cannot_release_a_pending_claim_or_mark_a_failed_prepare_recorded() {
    use rtdb_reclaim_ledger::collection::CollectionKey;
    use super::{Claimant, LeaseScope, Release, RetirementBatch};

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let owner = cell.reclamation();
    let records = CollectionRecords::new(store.as_ref());
    let key = ObjectKey::new(format!("~objects/{}/pending", DATABASE.simple())).unwrap();
    records.claim(DATABASE, Claimant::Rewrite(CHILD), None, key.clone()).await.unwrap();
    let claims = records.claims(DATABASE).await.unwrap().remove(&key).unwrap();
    let mut batch = RetirementBatch::new(DATABASE);
    let scope = LeaseScope::Unbounded;
    batch.leases.prepare(&owner, &[scope, scope]).await.unwrap();
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &key).await.unwrap().close(&store).await.unwrap());
    let gone = cell.erasure.object_retirement().retire(store.as_ref(), &key).await.unwrap();
    batch.releases.push(Release::Deleted(gone, &claims));
    let row = CollectionKey::RetiredKeyLeases { database: DATABASE }.encode().unwrap();
    let (_, tag) = store.get_tagged(&row).await.unwrap().unwrap();
    let _ = store.replace(&row, &tag, Bytes::from_static(b"unreadable")).await.unwrap();
    assert!(puncture_retired(&owner, batch).await.is_err());
    assert!(records.claims(DATABASE).await.unwrap().contains_key(&key));
    let mut retry = RetirementBatch::new(DATABASE);
    assert!(retry.leases.prepare(&owner, &[scope]).await.is_err());
    assert!(retry.leases.recorded.is_empty());
}

#[test]
fn rooted_claims_borrow_contiguous_groups_and_keep_interleaved_owners_in_listing_order() {
    use super::{Claim, Claimant, RetirementBatch, Rooted, by_seal};
    use rtdb_keys::names::{LineageId, UnitSeal};
    use rtdb_storage_encoding::coord::WriterEpoch;
    use std::{borrow::Cow, collections::BTreeMap};

    let object = ObjectKey::new(format!("~objects/{}/rooted", CHILD.simple())).unwrap();
    let seal = UnitSeal { lineage: LineageId(CHILD.into_bytes()), keyring: [1; 16], object: 1 };
    let other = UnitSeal { keyring: [2; 16], ..seal };
    let seals = [(&object, seal)].into();
    let held = Rooted::assumed(object.clone());
    assert!(matches!(by_seal(None, &[]), (Cow::Borrowed([]), Cow::Borrowed([]))));
    for mask in 0..256_u64 {
        let claims: Vec<_> = (0..8_u64).map(|i| {
            let (who, ring) = if mask & (1 << i) == 0 {
                (Claimant::Rewrite(Uuid::from_u128(u128::from(i + 1))), Some(other.ring()))
            } else {
                let writer = Claimant::WriterEpoch { epoch: WriterEpoch(i + 1), projected: Version(i), expires: 5 };
                (writer, (i % 3 != 0).then_some(seal.ring()))
            };
            Claim::assumed(CHILD, who, ring, object.clone()).unwrap()
        }).collect();
        for stored in [None, Some(seal), Some(other)] {
            let (answered, beaten) = by_seal(stored, &claims);
            let (yes, no): (Vec<_>, Vec<_>) = claims.iter().cloned()
                .partition(|claim| claim.ring.is_none() || claim.ring == stored.map(|s| s.ring()));
            assert_eq!(answered.as_ref(), yes.as_slice());
            assert_eq!(beaten.as_ref(), no.as_slice());
        }
        let mut batch = RetirementBatch::new(CHILD);
        batch.beaten(Some(seal), &claims);
        if mask == 0b00001111 {
            assert!(std::ptr::eq(batch.releases[0].claims(), &claims[4..]));
        }
        drop(batch);
        let owners = BTreeMap::from([(object.clone(), claims)]);
        let (rooted, found, writers) = Reclamation::writer_claims(&held, &owners, &seals).unwrap();
        assert!(std::ptr::eq(rooted, &held));
        assert_eq!(found, Some(seal));
        let expected = owners[&object].iter().filter(|claim| matches!(claim.claimant, Claimant::WriterEpoch { .. }));
        assert!(writers.iter().eq(expected));
        if mask == 0b00111100 { assert!(std::ptr::eq(writers.as_ref(), &owners[&object][2..6])); }
    }
}

#[tokio::test]
async fn releasing_a_rooted_claim_covers_an_adopted_unit_on_its_sealing_keyring_so_liveness_keeps_it() {
    use rtdb_keys::names::LineageId;
    use rtdb_unit_store::publication::UploadTag;
    use rtdb_unit_contract::unit_name::UnitName;

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let unit = ObjectKey::new(format!("~objects/{}/deterministic-page", DATABASE.simple())).unwrap();
    let bytes = Bytes::from_static(b"deterministic-page-bytes");
    let lineage = LineageId(*DATABASE.as_bytes());

    let crashed = UploadTag::erase_job(Arc::clone(&store), DATABASE, 1);
    let (_, first) = store.as_ref().clone().confined_to(lineage).publication(crashed);
    let seal = first.put_unit(&UnitName::new(unit.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, bytes.clone()).await.unwrap()
        .sealed.expect("unit sealed").seal;
    let adopter = UploadTag::erase_job(Arc::clone(&store), DATABASE, 2);
    let (adopter_keys, second) = store.as_ref().clone().confined_to(lineage).publication(adopter);
    let adopted = second.put_unit(&UnitName::new(unit.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, bytes).await.unwrap();
    assert_eq!(adopted.sealed.expect("unit sealed").seal, seal);
    adopter_keys.publish().await.unwrap();
    let keyrings = store.keys();
    assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), Some(vec![unit.to_string()]));

    let collection = CollectionRecords::new(store.as_ref());
    let claims = collection.claims(DATABASE).await.unwrap().remove(&unit).expect("both uploads claimed the unit");
    assert_eq!(claims.len(), 2);
    let reclamation = cell.reclamation();
    reclamation.release_rooted(&collection, DATABASE, &[(&super::Rooted::assumed(unit.clone()), Some(seal), claims.as_slice())]).await.unwrap();
    assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), Some(vec![unit.to_string()]));
    let beaten = collection.claims(DATABASE).await.unwrap().remove(&unit).expect("the upload that lost the name may still arrive");
    assert_eq!(beaten.iter().map(|claim| claim.ring).collect::<Vec<_>>(), [Some(adopter_keys.ring().unwrap())]);

    let mut batch = super::RetirementBatch::new(DATABASE);
    batch.ring(seal.ring(), &[super::LeaseScope::Unbounded]);
    let retired = puncture_retired(&reclamation, batch).await.unwrap();
    assert!(collection.retired_key_leases(DATABASE).await.unwrap().entries.is_empty());
    assert!(!retired.contains(&seal.ring()), "the sealing keyring names a stored unit a root reaches");
    let mut batch = super::RetirementBatch::new(DATABASE);
    batch.beaten(Some(seal), &claims);
    assert!(puncture_retired(&reclamation, batch).await.unwrap().contains(&adopter_keys.ring().unwrap()));
    assert!(!collection.claims(DATABASE).await.unwrap().contains_key(&unit));
    assert!(store.read_for_recovery(&UnitName::new(unit.clone()).unwrap()).await.is_ok(), "the adopted unit still opens");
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
    collection.prepare_settlement(record_key, &record, vec![(object.clone(), seal)]).await.unwrap().unwrap();
    // An earlier pass removed the object and stopped before it settled the keyring.
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &object).await.unwrap().close(&store).await.unwrap());
    cell.erasure.object_retirement().retire(store.as_ref(), &object).await.unwrap();
    assert!(!cell.raw.holds(&object).await);

    recovery.refuse_writes.store(true, Ordering::SeqCst);
    assert!(keyrings.retire(seal.ring()).await.is_err());
    assert_eq!(keyrings.recorded_objects(seal.ring()).await.unwrap(), None);
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Behind);

    let reclamation = cell.reclamation();
    let error = reclamation.collect_db(DATABASE).await.unwrap_err();
    assert_eq!(error.code, rtdb_unit_contract::error::KEY_HOME_UNSETTLED);
    assert_eq!(collection.retirements(DATABASE).await.unwrap().len(), 1);
    let observed = collection.retirements(DATABASE).await.unwrap();
    let retained = collection.prepare_settlement(record_key, &observed[0].1, vec![]).await.unwrap().unwrap();
    assert_eq!(retained.seals(), &[(object, seal)]);

    recovery.refuse_writes.store(false, Ordering::SeqCst);
    assert_eq!(reclamation.collect_db(DATABASE).await.unwrap().pending, 0);
    assert_eq!(keyrings.settle(seal.ring()).await.unwrap(), KeyringRegions::Retired);
    assert!(collection.retirements(DATABASE).await.unwrap().is_empty());
}

#[tokio::test]
async fn collection_checks_for_children_without_listing_the_index() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let key = ObjectKey::new(format!("lineage/{}/children/invalid", DATABASE.simple())).unwrap();
    store.put(&key, Bytes::new()).await.unwrap();
    let reclamation = cell.reclamation();

    assert!(lineage::children(store, DATABASE).await.is_err());
    assert!(!reclamation.has_lineage_holds(DATABASE).await.unwrap());
    lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::Fork { at: 1, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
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
    cell.lose(CHILD, 0).await;
    let state = cell.log.log.state(DatabaseId::from_uuid(CHILD)).await.unwrap().unwrap();
    let reclamation = cell.reclamation();
    assert_eq!(reclamation.collect_after_head(CHILD, matches!(state, State::Lost { .. }), None).await.unwrap(), Collected::default());
    assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    assert!(cell.raw.holds(&object).await);
}

#[tokio::test]
async fn collection_of_a_checked_loss_waits_for_the_named_successor_to_root() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    cell.lose(CHILD, 0).await;

    let collection = CollectionRecords::new(store.as_ref());
    let object = ObjectKey::new(format!("~objects/{}/unreleased-loss", CHILD.simple())).unwrap();
    cell.raw.plant(&object, Bytes::new()).await;
    let retirement = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &retirement).await.unwrap();

    let reclamation = cell.reclamation();
    assert_eq!(reclamation.collect_db(CHILD).await.unwrap(), Collected { deleted: 0, pending: 1, revisit: None });
    assert!(!collection.has_final_retirement(CHILD).await.unwrap());
    assert!(!collection.is_disposed(CHILD).await.unwrap());
    assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    assert!(cell.raw.holds(&object).await);
}

#[tokio::test]
async fn pending_publication_cannot_discharge_a_retired_log_tail_after_restart() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let key = ObjectKey::new(format!("~objects/{}/tail", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &key, Bytes::from_static(b"tail")).await;
    let size = store.physical_size(&key).await.unwrap();
    let claim = records.claim(CHILD, Claimant::LogTail { position: 7, projected: rtdb_storage_encoding::coord::Version(0) }, None, key.clone()).await.unwrap();
    records.write_retirement(CHILD, &Retirement::from_keys(7, [1; 32], [key.clone()], []).unwrap()).await.unwrap();
    records.write_root_register(CHILD, 1, [], Some((7, [1; 32]))).await.unwrap();
    for epoch in [1, 2] {
        let pass = cell.reclamation();
        assert!(super::read_cut(&store, CHILD).await.unwrap().published.last().map(|root| root.0).is_none_or(|through| through < 7));
        assert_eq!(pass.collect_after_head(CHILD, false, None).await.unwrap(), Collected { deleted: 0, pending: 1, revisit: None });
        assert!(cell.raw.holds(&key).await);
        records.write_root_register(CHILD, epoch, [], None).await.unwrap();
    }
    let retry = cell.reclamation();
    assert_eq!(retry.audit(CHILD).await.unwrap().retained_candidate_bytes, Some(size));
    records.release_claim_key(claim.claim_key()).await.unwrap();
    assert_eq!(retry.collect_after_head(CHILD, false, None).await.unwrap(), Collected { deleted: 1, pending: 0, revisit: None });
    assert_eq!(retry.audit(CHILD).await.unwrap().retained_candidate_bytes, Some(0));
    assert!(!cell.raw.holds(&key).await);
}

/// 13 C02-3: a root object an erase overtook stays listed above every published root. A loss refuses that root and
/// replays the tail from the one below, so the listed object discharges no claim while the register stands.
#[tokio::test]
async fn a_listed_root_the_register_does_not_publish_discharges_no_log_tail() {
    use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, RootBasis, RootCut, RootRef, root_object};
    use rtdb_storage_encoding::coord::{Version, WriterEpoch};
    use rtdb_value::timestamp::Timestamp;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let root = RootRef {
        history: Default::default(),
        root_publish: rtdb_catalog::publish::RootPublish {
            frontier: Version(7), through: Lsn(7), root: [1; 32], chain: [0; 32], fold: [0; 32],
            t_through: Timestamp(1), reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        },
        through: Lsn(7), last_masking: Lsn(0), depth: 0, owed: Vec::new(),
    };
    let mut twin = root.clone();
    twin.depth += 1;
    let twin = ColdRoot::Root(twin);
    let cold = ColdRoot::Root(root);
    let installed = cell.log.root_after(CHILD, 7, rtdb_log::root_digest(&cold.encode().unwrap())).await;
    let bytes = ColdImage::of(&cold, RootBasis::Own(RootCut::installed(&installed))).unwrap().object().encode().unwrap();
    let object = root_object(CHILD, Lsn(7), 1, [1; 32], &bytes).unwrap();
    let key = object.key().clone();
    object.write(store.as_ref(), bytes).await.unwrap();
    let records = CollectionRecords::new(store.as_ref());

    let pass = cell.reclamation();
    records.write_root_register(CHILD, 1, [], Some((7, [1; 32]))).await.unwrap();
    let mut family = super::Reachability::of(&pass, CHILD).await.unwrap();
    assert!(matches!(pass.root_custody(&family, CHILD, &key).await.unwrap(), super::RootCustody::Held));
    assert!(matches!(super::covered_image(&store, CHILD, &family.root_set).await.unwrap(), Some(ColdRoot::Empty { .. })));
    records.write_root_register(CHILD, 1, [(4, [2; 32])], Some((7, [1; 32]))).await.unwrap();
    assert_eq!(super::read_cut(&store, CHILD).await.unwrap().published.last().map(|root| root.0), Some(4));
    assert_eq!(records.cover_boundary(CHILD, WriterEpoch(1), (7, [1; 32]), &installed).await.unwrap(), Some((7, [1; 32])));
    family.refresh(CHILD).await.unwrap();
    assert!(matches!(pass.root_custody(&family, CHILD, &key).await.unwrap(), super::RootCustody::Covered(_)));
    let competing = RootCut { digest: rtdb_log::root_digest(&twin.encode().unwrap()), ..RootCut::installed(&installed) };
    let bytes = ColdImage::of(&twin, RootBasis::Own(competing)).unwrap().object().encode().unwrap();
    let other = root_object(CHILD, Lsn(7), 2, [1; 32], &bytes).unwrap();
    let other_key = other.key().clone();
    other.write(store.as_ref(), bytes).await.unwrap();
    let register = records.read_root_register(CHILD).await.unwrap().unwrap();
    let directory = rtdb_fold_persisted::durable_roots::roots_prefix_key(CHILD).unwrap();
    let mut admitted = store.unsettled_admissions(&directory).await.unwrap();
    assert!(admitted.contains(&key) && admitted.contains(&other_key));
    admitted.extend([key.clone(), other_key.clone()]);
    let target = register.root_published().max();
    let inventory = super::RootInventory::reconcile(
        &store, CHILD, &register, target, admitted, [other_key.clone()].into_iter().collect(),
    ).await.unwrap();
    assert_eq!(inventory.selected().unwrap().0, &key);
    assert!(inventory.objects.windows(2).all(|pair| pair[0].0 < pair[1].0));
    assert_eq!(inventory.objects.iter().filter(|(k, _)| k == &other_key).count(), 1);
    let sibling_only = super::RootInventory::reconcile(
        &store, CHILD, &register, target, Vec::new(), [other_key.clone()].into_iter().collect(),
    ).await.unwrap();
    assert!(sibling_only.selected().is_none());
    assert!(matches!(pass.root_custody(&family, CHILD, &other_key).await.unwrap(), super::RootCustody::Held));
    assert_eq!(super::covered_image(&store, CHILD, &family.root_set).await.unwrap(), Some(cold));
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &key).await.unwrap().close(&store).await.unwrap());
    let uncertain = ObjectRetirement::new(Arc::new(rtdb_blob::RetirementHandle::new(
        Arc::new(LostEraseReply(Arc::clone(&cell.raw.0), true.into())), &StorageRoot::root(),
    ).unwrap()));
    assert!(uncertain.retire(&store, &key).await.is_err());
    let after = super::RootInventory::read(&store, CHILD, &register).await.unwrap();
    let paused = root_object(CHILD, Lsn(7), 3, [1; 32], b"paused").unwrap().key().clone();
    store.admit_object(&paused).await.unwrap();
    assert!(super::RootInventory::reconcile(
        &store, CHILD, &register, target, vec![paused.clone()], [paused.clone()].into_iter().collect(),
    ).await.is_err());
    let open = super::RootInventory::reconcile(
        &store, CHILD, &register, target, vec![paused.clone()], Default::default(),
    ).await.unwrap();
    assert_eq!(open.missing, [paused]);
    let stale = || [key.clone()].into_iter().collect();
    let interrupted = super::RootInventory::reconcile(
        &store, CHILD, &register, target, Vec::new(), stale(),
    ).await.unwrap();
    assert_eq!(interrupted.missing, [key.clone()]);
    assert!(interrupted.selected().is_none());
    assert!(after.missing.contains(&key));
    assert!(after.selected().is_none());
    assert_eq!(store.retirement_state(&key).await.unwrap(), RetirementState::Owed);
    assert_eq!(store.retirement_state(&other_key).await.unwrap(), RetirementState::Open);
    cell.erasure.object_retirement().retire(store.as_ref(), &key).await.unwrap();
    let paid = super::RootInventory::reconcile(
        &store, CHILD, &register, target, Vec::new(), stale(),
    ).await.unwrap();
    assert!(paid.missing.is_empty() && paid.selected().is_none());
    assert!(!store.unsettled_admissions(&directory).await.unwrap().contains(&key));
    assert!(super::covered_image(&store, CHILD, &family.root_set).await.is_err());
    // The published root has lost its only object. That object does not count as unneeded, and neither does its name.
    assert!(matches!(pass.root_custody(&family, CHILD, &key).await.unwrap(), super::RootCustody::Held));
    records.withdraw_root_register(CHILD).await.unwrap();
    family.refresh(CHILD).await.unwrap();
    assert!(matches!(pass.root_custody(&family, CHILD, &other_key).await.unwrap(), super::RootCustody::Unheld(_)));
    assert_eq!(super::read_cut(&store, CHILD).await.unwrap().published.last().map(|root| root.0), None, "a listed object cannot resurrect a withdrawn observation");
}

/// The two steps of a settlement on one name, without the reading that a pass makes between the probe and the close.
async fn reserve(
    settlement: &mut rtdb_reclaim_ledger::collection::RetirementSettlement<'_>, store: &UnitStore, probe: RetirementProbe,
) -> bool {
    settlement.reserve_objects(std::slice::from_ref(probe.object())).await.unwrap() && probe.close(store).await.unwrap()
}

#[test]
fn probes_borrow_ordered_seals_and_keep_the_last_header_in_walk_order() {
    use super::SealIndex;
    use rtdb_keys::names::{LineageId, UnitSeal};

    let key = |n| ObjectKey::new(format!("~objects/{}/{n:04}", CHILD.simple())).unwrap();
    let seal = |object| UnitSeal { lineage: LineageId(CHILD.into_bytes()), keyring: [1; 16], object };
    let mut seals: Vec<_> = (1..=128).map(|i| (key(i * 2), seal(i))).collect();
    let index = SealIndex::of(&seals);
    assert!(matches!(index, SealIndex::Ordered(_)));
    assert!(std::ptr::eq(index.get(&key(2)).unwrap(), &seals[0].1));
    assert!(SealIndex::of(&[]).get(&key(2)).is_none());
    for i in 0..=257 { assert_eq!(index.contains_key(&key(i)), i != 0 && i % 2 == 0); }
    drop(index);
    seals.reverse();
    seals.push((key(8), seal(500)));
    let index = SealIndex::of(&seals);
    assert!(matches!(index, SealIndex::ByName(_)));
    let expected: std::collections::BTreeMap<_, _> = seals.iter().cloned().collect();
    for i in 0..=257 { assert_eq!(index.get(&key(i)), expected.get(&key(i))); }
    assert!(std::ptr::eq(index.get(&key(8)).unwrap(), &seals.last().unwrap().1));
    let repeated = [(key(2), seal(1)), (key(2), seal(3))];
    assert_eq!(SealIndex::of(&repeated).get(&key(2)), Some(&seal(3)));
}

#[tokio::test]
async fn stale_collection_cannot_acknowledge_republished_retirement_or_lose_its_seals() {
    use rtdb_keys::names::{LineageId, UnitSeal};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(&store);
    let key = |n| ObjectKey::new(format!("~objects/{}/{n}", CHILD.simple())).unwrap();
    let seal = UnitSeal { lineage: LineageId(CHILD.into_bytes()), keyring: [3; 16], object: 1 };
    let first = Retirement::from_keys(9, [8; 32], [key(1), key(2)], []).unwrap();
    records.write_retirement(CHILD, &first).await.unwrap();
    let (address, observed) = records.retirements(CHILD).await.unwrap().pop().unwrap();
    let mut stale = records.prepare_settlement(&address, &observed, vec![(key(1), seal)]).await.unwrap().unwrap();
    let next = Retirement::from_keys(9, [8; 32], [key(3)], [key(2)]).unwrap();
    records.write_retirement(CHILD, &next).await.unwrap();
    assert!(!reserve(&mut stale, &store, RetirementProbe::begin(&store, &key(2)).await.unwrap()).await);
    assert!(!stale.finish().await.unwrap());
    assert!(records.prepare_settlement(&address, &observed, vec![]).await.unwrap().is_none());

    let restart = CollectionRecords::new(&store);
    restart.write_retirement(CHILD, &next).await.unwrap();
    let (_, merged) = restart.retirements(CHILD).await.unwrap().pop().unwrap();
    assert_eq!(merged.retired_keys(), [key(1), key(3)]);
    assert_eq!(merged.added_keys(), [key(2)]);
    let mut retry = restart.prepare_settlement(&address, &merged, vec![]).await.unwrap().unwrap();
    assert_eq!(retry.seals(), &[(key(1), seal)]);
    assert!(reserve(&mut retry, &store, RetirementProbe::begin(&store, &key(1)).await.unwrap()).await);
    // After authorization and before provider deletion: a competing addition
    // must lose even if the collector crashes and another process resumes.
    let rival = Retirement::from_keys(9, [8; 32], [], [key(1)]).unwrap();
    assert!(records.write_retirement(CHILD, &rival).await.is_err());
    let (_, resumed) = records.retirements(CHILD).await.unwrap().pop().unwrap();
    let mut retry = records.prepare_settlement(&address, &resumed, vec![]).await.unwrap().unwrap();
    assert!(reserve(&mut retry, &store, RetirementProbe::begin(&store, &key(1)).await.unwrap()).await);
    assert!(restart.write_retirement(CHILD, &rival).await.is_err());
    assert!(retry.finish().await.unwrap());
    assert!(restart.retirements(CHILD).await.unwrap().is_empty());
    // The old record is gone. A new register still cannot publish a missing addition.
    assert!(rival.prepare(CHILD).unwrap().unwrap().record_for_publication(&store).await.is_err());
}

#[tokio::test]
async fn swap_discard_cannot_close_a_competing_upload_or_another_sealing_ring() {
    use super::DiscardClaims;
    use rtdb_keys::names::{KeyringId, LineageId};
    use rtdb_unit_store::publication::{UploadTag, claims::Claimant};
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let key = ObjectKey::new(format!("~objects/{}/swap", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &key, Bytes::from_static(b"owned")).await;
    let tag = UploadTag::erase_job_leased(Arc::clone(&store), CHILD, 9, 100);
    let foreign = KeyringId { lineage: LineageId(CHILD.into_bytes()), keyring: [8; 16] };
    tag.tag(&key, foreign).await.unwrap();
    let pass = cell.reclamation();
    assert!(pass.reserve_swap_discard(CHILD, &DiscardClaims::of(&tag.claimed().unwrap())).await.is_err());
    tag.release_all().await.unwrap();
    let tag = UploadTag::erase_job_leased(Arc::clone(&store), CHILD, 9, 100);
    tag.tag(&key, store.seal_of(&key).await.unwrap().ring()).await.unwrap();
    tag.renew(200).await.unwrap();
    assert_eq!((tag.lease_expires(), tag.claimed().unwrap().len()), (200, 2));
    let records = CollectionRecords::new(&store);
    let other = records.claim(CHILD, Claimant::Rewrite(DATABASE), None, key.clone()).await.unwrap();
    assert!(pass.reserve_swap_discard(CHILD, &DiscardClaims::of(&tag.claimed().unwrap())).await.is_err());
    assert!(cell.raw.holds(&key).await);
    store.admit_object(&key).await.unwrap();
    records.release_claim_key(other.claim_key()).await.unwrap();
    let claims = records.claims(CHILD).await.unwrap();
    assert_eq!(claims[&key].len(), 2, "both ends are claimed and neither hides the other");
    let claim = claims[&key].iter().find(|claim| matches!(claim.claimant, Claimant::EraseJob { expires: 100, .. })).unwrap();
    assert!(!super::swap_claim_closed(claim, &Default::default()));
    assert!(!super::swap_claim_closed(claim, &[((CHILD, 9), 99)].into()));
    assert!(!super::swap_claim_closed(claim, &[((DATABASE, 9), 100)].into()));
    assert!(super::swap_claim_closed(claim, &[((CHILD, 9), 100)].into()));
    let stale = RetirementProbe::begin(&store, &key).await.unwrap();
    store.admit_object(&key).await.unwrap();
    assert!(!stale.close(&store).await.unwrap());
    pass.reserve_swap_discard(CHILD, &DiscardClaims::of(&tag.claimed().unwrap())).await.unwrap();
    assert!(store.admit_object(&key).await.is_err());
}

#[test]
fn discard_claim_index_requires_the_exact_object_database_lease_and_ring() {
    use super::{ClaimName, Claimant, DiscardClaims, SwapOwners};
    use rtdb_keys::names::{KeyringId, LineageId};

    let ring = |i| KeyringId { lineage: LineageId(CHILD.into_bytes()), keyring: [i; 16] };
    let object = |i| ObjectKey::new(format!("~objects/ab/{i:016x}")).unwrap();
    let job = |expires| Claimant::EraseJob { issuer: CHILD, position: 11, expires };
    let mut names: Vec<_> = (0..256).rev().map(|i| ClaimName {
        database: CHILD, object: object(i), claimant: job(10), ring: Some(ring(1)),
    }).collect();
    names.push(ClaimName { database: CHILD, object: object(90), claimant: job(20), ring: Some(ring(1)) });
    names.push(ClaimName { database: CHILD, object: object(90), claimant: job(20), ring: Some(ring(2)) });
    names.push(names[0].clone());
    let claims = DiscardClaims::of(&names);
    for db in [DATABASE, CHILD] {
        for expires in [10, 20, 30] {
            for ring in [None, Some(ring(1)), Some(ring(2))] {
                for i in [0, 89, 90, 91, 255, 256] {
                    let listed = ClaimName { database: db, claimant: job(expires), ring, object: object(i) };
                    let expected = names.iter().any(|name| name.database == db && name.claimant == job(expires)
                        && name.ring == ring && name.object == listed.object);
                    assert_eq!(claims.owns(&listed), expected);
                }
            }
        }
    }
    let selected = &names[256];
    let first = ClaimName { claimant: job(10), ..selected.clone() };
    let foreign = ClaimName { claimant: job(30), ..selected.clone() };
    let different_ring = &names[257];
    let summarize = |listed: &[&ClaimName]| {
        let mut owners = SwapOwners::Missing;
        for owner in listed { owners.note(&claims, owner); }
        Reclamation::swap_owners(selected, Some(&owners))
    };
    assert_eq!(Reclamation::swap_owners(selected, None), (false, false));
    assert_eq!(summarize(&[]), (false, false));
    assert_eq!(summarize(&[&first, selected, &first]), (true, true));
    assert_eq!(summarize(&[different_ring]), (true, false));
    for rival in [different_ring, &foreign] {
        assert_eq!(summarize(&[&first, selected, rival]), (true, false));
        assert_eq!(summarize(&[rival, &first, selected]), (true, false));
    }
}

#[tokio::test]
async fn discard_lists_owners_once_for_all_probes_and_other_rings_once_after_close() {
    use rtdb_keys::names::{KeyringId, LineageId};
    use rtdb_unit_contract::collection_kind::CollectionKind;
    use rtdb_unit_store::publication::{UploadTag, claims::Claimant};

    let counts = rtdb_blob::probe::Probe::new();
    let blob = MemoryBlobStore::new("discard-listings");
    let (opened, retirement) = blob.open_decorated(
        rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), |leaf| counts.decorate(leaf),
    ).unwrap();
    let keyrings = rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default())).unwrap();
    let (cell, store) = fixture_with_provider(keyrings, blob, opened, retirement);
    cell.create(CHILD).await;
    let ring = |i| KeyringId { lineage: LineageId(CHILD.into_bytes()), keyring: [i; 16] };
    let object = |i| ObjectKey::new(format!("~objects/{}/swap-{i}", CHILD.simple())).unwrap();
    let tag = UploadTag::erase_job_leased(Arc::clone(&store), CHILD, 9, 100);
    for i in 0..8 { tag.tag(&object(i), ring(i)).await.unwrap(); }
    tag.renew(200).await.unwrap();
    let records = CollectionRecords::new(&store);
    records.claim(CHILD, Claimant::Rewrite(DATABASE), Some(ring(5)), object(8)).await.unwrap();
    records.claim(CHILD, Claimant::Rewrite(DATABASE), Some(ring(9)), object(9)).await.unwrap();
    let directory = Raw::at(CollectionKind::Claim.of(CHILD).unwrap().key());
    let before = counts.lists_of(&directory);
    let claims = tag.claimed().unwrap();
    assert_eq!(claims.len(), 16);
    let reserved = cell.reclamation().reserve_swap_discard(CHILD, &super::DiscardClaims::of(&claims)).await.unwrap();
    assert_eq!(counts.lists_of(&directory) - before, 2);
    assert_eq!(reserved.0.len(), 8);
    for i in 0..8 {
        assert_eq!(reserved.claims_on(ring(i)), Some(super::RingClaims::read(i == 5, reserved.0.answered())));
    }
    assert_eq!(reserved.claims_on(ring(9)), None);
    assert_eq!(reserved.claims_on(ring(10)), None);
    let listed = records.claims(CHILD).await.unwrap();
    for i in 0..8 {
        assert!(store.name_is_closed(&object(i)).await.unwrap());
        assert_eq!(listed[&object(i)].len(), 2);
    }
    assert!(!store.name_is_closed(&object(8)).await.unwrap());
    assert_eq!(listed[&object(8)].len(), 1);
}

#[tokio::test]
async fn a_changed_admission_stops_the_discard_batch_at_its_own_probe() {
    use rtdb_keys::names::{KeyringId, LineageId};
    use rtdb_unit_store::publication::UploadTag;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let tag = UploadTag::erase_job_leased(Arc::clone(&store), CHILD, 9, 100);
    let ring = KeyringId { lineage: LineageId(CHILD.into_bytes()), keyring: [1; 16] };
    for i in 0..3 {
        tag.tag(&ObjectKey::new(format!("~objects/{}/swap-{i}", CHILD.simple())).unwrap(), ring).await.unwrap();
    }
    let claims = tag.claimed().unwrap();
    let mut probed = Vec::new();
    for claim in &claims {
        probed.push((claim, RetirementProbe::begin(&store, &claim.object).await.unwrap()));
    }
    store.admit_object(&claims[1].object).await.unwrap();
    let pass = cell.reclamation();
    let error = pass.reserve_swap_batch(CHILD, &super::DiscardClaims::of(&claims), &mut probed).await.unwrap_err();
    assert_eq!(error.code, rtdb_unit_store::retirement::OBJECT_HELD);
    assert!(store.name_is_closed(&claims[0].object).await.unwrap());
    assert!(!store.name_is_closed(&claims[1].object).await.unwrap());
    assert!(!store.name_is_closed(&claims[2].object).await.unwrap());
    assert_eq!(CollectionRecords::new(&store).claims(CHILD).await.unwrap().len(), 3);
}

#[tokio::test]
async fn one_lost_erase_reply_does_not_block_an_independent_closed_name() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let names = [1, 2, 3].map(|publisher| {
        rtdb_fold_persisted::durable_roots::root_object(CHILD, rtdb_storage_encoding::coord::Lsn(7), publisher, [1; 32], b"root")
            .unwrap().key().clone()
    });
    for key in &names {
        store.admit_object(key).await.unwrap();
    }
    for key in &names[..2] {
        assert!(RetirementProbe::begin(&store, key).await.unwrap().close(&store).await.unwrap());
    }
    let uncertain = ObjectRetirement::new(Arc::new(rtdb_blob::RetirementHandle::new(
        Arc::new(LostEraseReply(Arc::clone(&cell.raw.0), true.into())), &StorageRoot::root(),
    ).unwrap()));
    assert!(super::root_objects::resume_closed(&store, &uncertain, &names).await.is_err());
    let prefix = rtdb_fold_persisted::durable_roots::roots_prefix_key(CHILD).unwrap();
    let pending = store.unsettled_admissions(&prefix).await.unwrap();
    assert!(pending.contains(&names[0]));
    assert!(!pending.contains(&names[1]));
    assert!(pending.contains(&names[2]));
    assert_eq!(store.retirement_state(&names[2]).await.unwrap(), RetirementState::Open);
    // Reconstruct the collector without a root register or a descriptor.
    // The unpaid name survives. The interrupted upload remains admissible.
    let restart = cell.reclamation();
    restart.collect_db(CHILD).await.unwrap();
    let remaining = store.unsettled_admissions(&prefix).await.unwrap();
    assert!(!remaining.contains(&names[0]));
    assert!(remaining.contains(&names[2]));
    store.admit_object(&names[2]).await.unwrap();
    assert!(store.admit_object(&names[0]).await.is_err());
    let missing = rtdb_fold_persisted::durable_roots::root_object(CHILD, rtdb_storage_encoding::coord::Lsn(7), 4, [1; 32], b"root")
        .unwrap().key().clone();
    assert!(uncertain.resume_if_owed(&store, &missing).await.is_err());
    assert!(store.retirement_state(&missing).await.is_err());
    let replay = Arc::new(LostEraseReply(Arc::clone(&cell.raw.0), true.into()));
    let collector = ObjectRetirement::new(Arc::new(rtdb_blob::RetirementHandle::new(
        replay.clone(), &StorageRoot::root(),
    ).unwrap()));
    super::root_objects::resume_closed(&store, &collector, &names).await.unwrap();
    assert!(replay.1.load(std::sync::atomic::Ordering::SeqCst));
}

struct LostEraseReply(Arc<MemoryBlobStore>, std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl rtdb_blob::BlobRetirement for LostEraseReply {
    fn namespace(&self) -> &rtdb_blob::NamespaceId {
        rtdb_blob::BlobRetirement::namespace(self.0.as_ref())
    }

    async fn erase(&self, key: &ObjectKey) -> rtdb_unit_contract::Result<rtdb_blob::EraseOutcome> {
        let outcome = rtdb_blob::BlobRetirement::erase(self.0.as_ref(), key).await?;
        if self.1.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(rtdb_unit_contract::Error::Remote { key: key.to_string(), message: "lost erase reply".into() });
        }
        Ok(outcome)
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> rtdb_unit_contract::Result<rtdb_blob::DeleteOutcome> {
        rtdb_blob::BlobRetirement::delete_tagged(self.0.as_ref(), key, tag).await
    }
}

#[tokio::test]
async fn another_root_invalidates_the_probe_and_completion_never_reopens_a_name() {
    use rtdb_unit_store::publication::UploadTag;
    use rtdb_unit_contract::unit_name::UnitName;
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let key = ObjectKey::new(format!("~objects/{}/again", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &key, Bytes::from_static(b"first")).await;
    let records = CollectionRecords::new(&store);
    let first = Retirement::from_keys(7, [1; 32], [key.clone()], []).unwrap();
    records.write_retirement(CHILD, &first).await.unwrap();
    let (address, observed) = records.retirements(CHILD).await.unwrap().pop().unwrap();
    let seal = store.seal_of(&key).await.unwrap();
    let mut pass = records.prepare_settlement(&address, &observed, vec![(key.clone(), seal)]).await.unwrap().unwrap();
    let stale = RetirementProbe::begin(&store, &key).await.unwrap();
    let other = Retirement::from_keys(9, [2; 32], [], [key.clone()]).unwrap();
    other.clone().prepare(CHILD).unwrap().unwrap().record_for_publication(&store).await.unwrap();
    assert!(!reserve(&mut pass, &store, stale).await);
    assert!(cell.raw.holds(&key).await);

    let rival = RetirementProbe::begin(&store, &key).await.unwrap();
    assert!(reserve(&mut pass, &store, RetirementProbe::begin(&store, &key).await.unwrap()).await);
    assert!(!rival.close(&store).await.unwrap());
    assert!(other.prepare(CHILD).unwrap().unwrap().record_for_publication(&store).await.is_err());
    let provider = Arc::new(LostEraseReply(Arc::clone(&cell.raw.0), true.into()));
    let uncertain = ObjectRetirement::new(Arc::new(rtdb_blob::RetirementHandle::new(
        provider.clone(), &StorageRoot::root(),
    ).unwrap()));
    assert!(uncertain.retire(&store, &key).await.is_err());
    assert!(!cell.raw.holds(&key).await);
    assert_eq!(store.retirement_state(&key).await.unwrap(), RetirementState::Owed);
    assert!(!super::missing_birth_object_released(&store, &key).await.unwrap());
    drop(pass);

    let restart = CollectionRecords::new(&store);
    let pending = restart.retirements(CHILD).await.unwrap();
    let mut retry = restart.prepare_settlement(&address, &pending[0].1, vec![]).await.unwrap().unwrap();
    assert_eq!(retry.seals(), &[(key.clone(), seal)]);
    assert!(reserve(&mut retry, &store, RetirementProbe::begin(&store, &key).await.unwrap()).await);
    let lost = restart.prepare_settlement(&address, &pending[0].1, vec![]).await.unwrap().unwrap();
    let pass = cell.reclamation();
    pass.collect_db(CHILD).await.unwrap();
    assert!(!lost.finish().await.unwrap());
    assert!(restart.retirements(CHILD).await.unwrap().is_empty());
    assert_eq!(store.retirement_state(&key).await.unwrap(), RetirementState::Settled);
    assert!(super::missing_birth_object_released(&store, &key).await.unwrap());
    provider.1.store(true, std::sync::atomic::Ordering::SeqCst);
    uncertain.retire(&store, &key).await.unwrap();
    assert!(provider.1.load(std::sync::atomic::Ordering::SeqCst));
    assert!(store.admit_object(&key).await.is_err());
    let tag = UploadTag::erase_job(Arc::clone(&store), CHILD, 2);
    let (_, writer) = store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(*CHILD.as_bytes())).publication(tag);
    assert!(writer.put_unit(&UnitName::new(key.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"new")).await.is_err());
    assert!(!cell.raw.holds(&key).await);
}

/// Writes the object of a root at 7 that no register holds, as a writer that staged it and never published it leaves it.
async fn withdrawn_root(cell: &Fixture, store: &UnitStore) -> ObjectKey {
    use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, RootBasis, RootCut, RootRef, root_object};
    use rtdb_storage_encoding::coord::Version;
    use rtdb_value::timestamp::Timestamp;

    let root = ColdRoot::Root(RootRef {
        history: Default::default(),
        root_publish: rtdb_catalog::publish::RootPublish {
            frontier: Version(7), through: Lsn(7), root: [1; 32], chain: [0; 32], fold: [0; 32],
            t_through: Timestamp(1), reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
        },
        through: Lsn(7), last_masking: Lsn(0), depth: 0, owed: Vec::new(),
    });
    cell.log.write(CHILD, 7).await;
    let cut = RootCut { database: CHILD, through: Lsn(7), digest: rtdb_log::root_digest(&root.encode().unwrap()) };
    let bytes = ColdImage::of(&root, RootBasis::Own(cut)).unwrap().object().encode().unwrap();
    let object = root_object(CHILD, Lsn(7), 1, [1; 32], &bytes).unwrap();
    object.write(store, bytes).await.unwrap();
    object.key().clone()
}

/// A root that lost its files while its object stayed listed would open no database once a writer staged it again.
/// So no file it may name goes while the object remains, and the files are still found once it is gone. This root's
/// catalog was never written, so it could name any file. The writer suite covers a catalog that can be read.
#[tokio::test]
async fn no_file_goes_before_the_object_of_a_released_root() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let root = withdrawn_root(&cell, &store).await;
    let page = ObjectKey::new(format!("~objects/{}/page", CHILD.simple())).unwrap();
    let retired = ObjectKey::new(format!("~objects/{}/retired", CHILD.simple())).unwrap();
    for key in [&page, &retired] { cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"file")).await; }
    let records = CollectionRecords::new(store.as_ref());
    records.write_root_register(CHILD, 2, [], None).await.unwrap();
    records.write_retirement(CHILD, &Retirement::from_keys(1, [0; 32], [retired.clone()], []).unwrap()).await.unwrap();
    records.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: rtdb_storage_encoding::coord::Version(0), expires: 0 }, None, page.clone()).await.unwrap();
    let held = records.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: rtdb_storage_encoding::coord::Version(0), expires: 10_000_000 }, None, root.clone()).await.unwrap();

    let blocked = cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!(blocked.deleted, 0);
    assert!(blocked.pending > 0, "the pass is owed again");
    assert!(cell.raw.holds(&page).await && cell.raw.holds(&retired).await);

    // The lease of the claim ended, and a pass deleted the root object and stopped before it released the claim or deleted a
    // file. No upload can claim the closed name again.
    records.release_claim_key(held.claim_key()).await.unwrap();
    records.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: rtdb_storage_encoding::coord::Version(0), expires: 0 }, None, root.clone()).await.unwrap();
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &root).await.unwrap().close(&store).await.unwrap());
    cell.erasure.object_retirement().retire(store.as_ref(), &root).await.unwrap();
    let resumed = cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!(resumed.pending, 0);
    assert!(!cell.raw.holds(&page).await && !cell.raw.holds(&retired).await, "the files are found without the root");
    let claims = records.claims(CHILD).await.unwrap();
    assert!(!claims.contains_key(&page) && !claims.contains_key(&root));
}

/// The object opens and no register speaks against it. Only its closed name says that it arrived too late.
#[tokio::test]
async fn a_root_that_arrives_after_its_name_closed_is_taken_by_no_reader_and_goes_at_the_next_pass() {
    use rtdb_fold_persisted::durable_roots;

    let (cell, store) = fixture();
    // Without a birth root, every reader has only the late object to take.
    cell.create_log(CHILD).await;
    let root = withdrawn_root(&cell, &store).await;
    let bytes = cell.raw.stored(&root).await;
    assert!(durable_roots::newest_readable(&store, CHILD).await.unwrap().is_some());
    assert!(lineage::has_root(&store, CHILD).await.unwrap());
    assert!(rtdb_unit_store::retirement::RetirementProbe::begin(&store, &root).await.unwrap().close(&store).await.unwrap());
    cell.erasure.object_retirement().retire(store.as_ref(), &root).await.unwrap();
    cell.raw.plant(&root, bytes).await;

    assert_eq!(durable_roots::root_keys(&store, CHILD).await.unwrap(), vec![root.clone()]);
    assert!(durable_roots::newest_readable(&store, CHILD).await.unwrap().is_none());
    assert!(durable_roots::newest_object(&store, CHILD).await.unwrap().is_none());
    assert!(durable_roots::newest_replay_base(&store, CHILD, None).await.unwrap().undamaged().unwrap().is_none());
    assert!(durable_roots::root_images(&store, CHILD).await.unwrap().iter().all(|(_, image)| image.is_err()));
    assert!(!lineage::has_root(&store, CHILD).await.unwrap());

    let records = CollectionRecords::new(store.as_ref());
    records.write_root_register(CHILD, 1, [], None).await.unwrap();
    let register = records.read_root_register(CHILD).await.unwrap().unwrap();
    let inventory = super::RootInventory::read(&store, CHILD, &register).await.unwrap();
    assert!(inventory.objects.is_empty() && inventory.missing.is_empty() && inventory.damaged.is_empty(), "it takes part in no ranking");

    // A pass collects only a database that has a root.
    durable_roots::put_birth_root(&store, CHILD, &Fixture::cold(), None).await.unwrap();
    let file = ObjectKey::new(format!("~objects/{}/file", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &file, Bytes::from_static(b"file")).await;
    records.write_retirement(CHILD, &Retirement::from_keys(1, [0; 32], [file.clone()], []).unwrap()).await.unwrap();
    let pass = cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!((pass.deleted, pass.pending), (2, 0));
    assert!(!cell.raw.holds(&root).await && !cell.raw.holds(&file).await, "the late root holds no file back");
}

/// The name of a root object says which root it holds, so damage to the object of a released root stops neither the pass
/// nor its own deletion. One of a root that the register still holds is set apart: it is neither read as a root nor taken as
/// absent.
#[tokio::test]
async fn a_damaged_object_of_a_released_root_stops_no_pass() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let damaged = rtdb_fold_persisted::durable_roots::root_key(CHILD, rtdb_storage_encoding::coord::Lsn(9), 1, [6; 32], b"whole").unwrap();
    store.admit_object(&damaged).await.unwrap();
    store.put(&damaged, Bytes::from_static(b"damaged")).await.unwrap();
    let page = ObjectKey::new(format!("~objects/{}/page", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &page, Bytes::from_static(b"file")).await;
    let records = CollectionRecords::new(store.as_ref());
    records.write_root_register(CHILD, 2, [], None).await.unwrap();
    let register = records.read_root_register(CHILD).await.unwrap().unwrap();
    let inventory = super::RootInventory::read(&store, CHILD, &register).await.unwrap();
    assert!(inventory.objects.iter().all(|(key, _)| key != &damaged) && inventory.missing.contains(&damaged));
    for key in [&page, &damaged] {
        records.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: rtdb_storage_encoding::coord::Version(0), expires: 0 }, None, key.clone()).await.unwrap();
    }
    let collected = cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!((collected.deleted, collected.pending), (2, 0));
    assert!(!cell.raw.holds(&page).await);

    let held = rtdb_fold_persisted::durable_roots::root_key(CHILD, rtdb_storage_encoding::coord::Lsn(9), 2, [7; 32], b"whole").unwrap();
    store.admit_object(&held).await.unwrap();
    store.put(&held, Bytes::from_static(b"damaged")).await.unwrap();
    records.write_root_register(CHILD, 2, [], Some((9, [7; 32]))).await.unwrap();
    let register = records.read_root_register(CHILD).await.unwrap().unwrap();
    let inventory = super::RootInventory::read(&store, CHILD, &register).await.unwrap();
    assert!(inventory.damaged.iter().any(|(key, _)| key == &held) && !inventory.missing.contains(&held));
    assert!(inventory.selected().is_none() && inventory.objects.iter().all(|(key, _)| key != &held));
    assert!(inventory.unopened(CHILD, Some((9, [7; 32]))).is_some());

    records.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: rtdb_storage_encoding::coord::Version(0), expires: 0 }, None, held.clone()).await.unwrap();
    let pass = cell.reclamation();
    let stopped = pass.collect_after_head(CHILD, false, None).await.unwrap_err();
    assert_eq!(stopped.code, rtdb_unit_contract::error::MISSING_OBJECT, "nobody can read the catalog of the root, so any file could be one of its files");
    assert!(cell.raw.holds(&held).await, "the register still holds the root");
    records.write_root_register(CHILD, 2, [], None).await.unwrap();
    pass.collect_after_head(CHILD, false, None).await.unwrap();
    assert!(!cell.raw.holds(&held).await, "it goes by its name once the register released the root");
}

#[tokio::test]
async fn one_pass_deletes_a_released_root_and_then_its_files() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let root = withdrawn_root(&cell, &store).await;
    let page = ObjectKey::new(format!("~objects/{}/page", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &page, Bytes::from_static(b"file")).await;
    let records = CollectionRecords::new(store.as_ref());
    records.write_root_register(CHILD, 2, [], None).await.unwrap();
    for key in [&page, &root] {
        records.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: rtdb_storage_encoding::coord::Version(0), expires: 0 }, None, key.clone()).await.unwrap();
    }
    let collected = cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!((collected.deleted, collected.pending), (2, 0));
    assert!(matches!(store.head_fresh(&root).await, Err(rtdb_unit_contract::error::Error::MissingObject(_))));
    assert!(!cell.raw.holds(&page).await);
    assert!(records.claims(CHILD).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_staged_root_holds_its_upload_without_becoming_a_replay_owner() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(&store);
    let old = (4, [1; 32]);
    let staged = (8, [2; 32]);
    let winner = (8, [3; 32]);
    records.write_root_register(CHILD, 1, [old], [staged]).await.unwrap();
    let before = super::current_roots(&store, CHILD, false).await.unwrap().cut;
    assert_eq!(before.published, [old].into_iter().collect());
    assert!(before.live.contains(&(CHILD, staged.0, staged.1)));
    records.write_root_register(CHILD, 2, [winner], None).await.unwrap();
    let after = super::current_roots(&store, CHILD, false).await.unwrap().cut;
    assert_ne!(before, after);
    assert_eq!(after.live, [(CHILD, winner.0, winner.1)].into_iter().collect());
    assert_eq!(after.published, [winner].into_iter().collect());
    records.write_root_register(CHILD, 2, [winner], None).await.unwrap();
    let restarted = cell.reclamation();
    assert_eq!(super::Reachability::of(&restarted, CHILD).await.unwrap().root_set.into_value(), after);
}

#[tokio::test]
async fn an_unreadable_owner_at_the_same_position_blocks_an_aborted_retirement() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let key = ObjectKey::new(format!("~objects/{}/input", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &key, Bytes::from_static(b"input")).await;
    records.write_retirement(CHILD, &Retirement::from_keys(7, [1; 32], [key.clone()], []).unwrap()).await.unwrap();
    records.write_root_register(CHILD, 1, [(7, [2; 32])], None).await.unwrap();
    let pass = cell.reclamation();
    assert!(pass.collect_after_head(CHILD, false, None).await.is_err());
    assert!(cell.raw.holds(&key).await);
    assert_eq!(records.retirements(CHILD).await.unwrap().len(), 1);
    records.write_root_register(CHILD, 2, [], None).await.unwrap();
    let retry = cell.reclamation();
    assert_eq!(retry.collect_after_head(CHILD, false, None).await.unwrap(), Collected { deleted: 1, pending: 0, revisit: None });
}

#[tokio::test]
async fn retained_candidate_bytes_refuse_partial_totals() {
    use rtdb_reclaim_ledger::collection::{CollectionKey, RetiredObject};

    let (_, store) = fixture();
    let records = CollectionRecords::new(&store);
    let key = |i: u64| ObjectKey::new(format!("~objects/{}/{i}", CHILD.simple())).unwrap();
    for (at, range) in [(1, 0..192), (2, 128..257)] {
        let mut record = Retirement::from_keys(at, [1; 32], range.map(key), []).unwrap();
        record.added.insert(RetiredObject::from_key(key(256)).unwrap());
        records.write_retirement(CHILD, &record).await.unwrap();
    }
    let (count, retired) = Reclamation::audit_retirements(&records, CHILD).await.unwrap();
    assert_eq!(count, 2);
    assert_eq!(retired, Some((0..256).map(key).collect()));
    let duplicate = super::candidate_keys(retired.clone(), [key(255)]);
    assert_eq!(super::retained_candidate_bytes(&store, duplicate).await, Some(0));
    let extra = super::candidate_keys(retired, [key(256)]);
    assert_eq!(super::retained_candidate_bytes(&store, extra).await, None);

    for at in 3..=4 {
        records.write_retirement(CHILD, &Retirement::from_keys(at, [2; 32], [key(256)], []).unwrap()).await.unwrap();
    }
    assert_eq!(Reclamation::audit_retirements(&records, CHILD).await.unwrap(), (4, None));
    let bad = CollectionKey::Retirement { database: CHILD, identity: (5, [3; 32]) }.encode().unwrap();
    store.put(&bad, Bytes::from_static(b"bad retirement")).await.unwrap();
    assert_eq!(Reclamation::audit_retirements(&records, CHILD).await.unwrap_err().code, rtdb_reclaim_ledger::errors::RETIREMENT_RECORD);
}

#[test]
fn allocation_prefix_borrows_the_directory_of_nested_published_files_only() {
    let nested = ObjectKey::new("~objects/ø/sub/file").unwrap();
    let prefix = super::allocation_prefix(&nested).unwrap();
    assert_eq!(prefix, "~objects/ø");
    assert_eq!(prefix.as_ptr(), nested.as_str().as_ptr());
    for other in ["~objects/ø", "catalog/ø/sub/file", "~objects-other/ø/file"] {
        assert_eq!(super::allocation_prefix(&ObjectKey::new(other).unwrap()), None);
    }
}

#[tokio::test]
async fn a_collection_pass_deletes_unreached_retired_objects_over_fresh_evidence() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/unreached", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &object, Bytes::from_static(b"pending")).await;
    let record = Retirement::from_keys(1, [0; 32], [object.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();

    let collected = cell.reclamation().collect_db(CHILD).await.unwrap();
    assert_eq!(collected, Collected { deleted: 1, pending: 0, revisit: None });
    assert!(!cell.raw.holds(&object).await);
}

#[tokio::test]
async fn a_child_disposal_can_resume_after_removing_its_lineage_and_birth() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
    lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::Fork { at: 1, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
    birth_records::write_birth(store, CHILD, DATABASE).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();

    // Tombstone remains while lineage or birth records still reference the child.
    collection.forget_left_child(DATABASE, CHILD).await.unwrap();
    assert!(collection.is_disposed(CHILD).await.unwrap());

    lineage::forget_child(store, DATABASE, CHILD).await.unwrap();
    lineage::remove(store, CHILD).await.unwrap();
    birth_records::forget_birth(store, CHILD).await.unwrap();
    collection.forget_left_child(DATABASE, CHILD).await.unwrap();
    assert!(collection.is_disposed(CHILD).await.unwrap());
    cell.reclamation().forget_ended(CHILD).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
    assert!(collection.disposal_started(CHILD).await.unwrap());
}

#[tokio::test]
async fn a_disposal_that_cannot_destroy_the_key_series_refuses_and_forgets_nothing() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    collection.write_tombstone(CHILD, None, DisposalEnd::Unborn).await.unwrap();

    let refused = Reclamation::over(&cell.erasure, cell.keeper_time()).forget_ended(CHILD).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::DISPOSAL_WITHOUT_RETIREMENT);
    assert!(collection.is_disposed(CHILD).await.unwrap(), "the tombstone leads a later pass to the keys");

    cell.reclamation().forget_ended(CHILD).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
}

#[tokio::test]
async fn a_child_disposal_resumes_its_parents_sweep_after_the_loss_marker_goes() {
    let (cell, store) = fixture();
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    collection.write_tombstone(DATABASE, None, DisposalEnd::Unborn).await.unwrap();
    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();

    cell.reclamation().forget_ended(CHILD).await.unwrap();
    assert!(!collection.is_disposed(CHILD).await.unwrap());
    assert!(!collection.is_disposed(DATABASE).await.unwrap());
}

#[tokio::test]
async fn collection_does_not_open_an_unshared_siblings_catalog() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let sibling = Uuid::from_u128(8);
    let birth = rtdb_lineage::Birth::Fork { at: 1, as_of: None };
    lineage::record_child(store.as_ref(), DATABASE, CHILD, birth, None, rtdb_lineage::BornOn::default()).await.unwrap();
    lineage::record_child(store.as_ref(), DATABASE, sibling, birth, None, rtdb_lineage::BornOn::default()).await.unwrap();
    let corrupt = rtdb_fold_persisted::durable_roots::root_key(sibling, rtdb_storage_encoding::coord::Lsn(1), 1, [0; 32], b"fixture").unwrap();
    store.put(&corrupt, Bytes::from_static(b"bad root")).await.unwrap();

    let collection = CollectionRecords::new(store.as_ref());
    let upload = ObjectKey::new(format!("~objects/{}/isolated-retirement", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, DATABASE, &upload, Bytes::from_static(b"isolated")).await;
    let record = Retirement::from_keys(1, [0; 32], [upload.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();
    let result = cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();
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

/// A leaf's release asks the owner, never the birth catalog: a root of the owner names the object, or an open record of it
/// owes the removal. An object that the owner dropped without a record is answered by nobody.
#[tokio::test]
async fn an_owner_answers_by_its_roots_and_by_its_open_records() {
    use rtdb_catalog::page_names::database_id;
    use rtdb_fold_persisted::catalog::BoundedCatalog;
    use rtdb_storage_encoding::coord::Lsn;

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let pass = cell.reclamation();
    let family = super::Reachability::of(&pass, DATABASE).await.unwrap();
    let empty = BoundedCatalog::empty(database_id(DATABASE), Default::default(), store.clone(),
        cell.erasure.object_names(DATABASE).await.unwrap(), Arc::clone(&family.probes.cache));
    let first = empty.write_delta(&empty, Lsn(1)).unwrap();
    let (rooted, bytes) = first.objects().unwrap().pop().unwrap();
    cell.publish_unit(DATABASE, DATABASE, &rooted, bytes).await;
    let collection = CollectionRecords::new(store.as_ref());
    collection.write_root_register(DATABASE, 1, [(1, first.top)], None).await.unwrap();
    let dropped = ObjectKey::new(format!("~objects/{}/dropped-by-the-owner", DATABASE.simple())).unwrap();
    cell.publish_unit(DATABASE, DATABASE, &dropped, Bytes::from_static(b"dropped")).await;

    assert!(family.answered_by_owner(DATABASE, &[rooted.clone(), rooted.clone()]).await.unwrap());
    assert!(!family.answered_by_owner(DATABASE, &[rooted.clone(), dropped.clone()]).await.unwrap());
    let record = Retirement::from_keys(1, [0; 32], [dropped.clone()], []).unwrap();
    collection.write_retirement(DATABASE, &record).await.unwrap();
    assert!(family.answered_by_owner(DATABASE, &[rooted, dropped]).await.unwrap());
}

#[tokio::test]
async fn stray_audit_subtracts_the_first_cut_and_walks_only_new_roots_even_after_the_last_hit() {
    use rtdb_fold_persisted::catalog::BoundedCatalog;
    use std::collections::{BTreeMap, BTreeSet};

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let pass = cell.reclamation();
    let space = super::database_id(DATABASE);
    let cache = crate::storage::page_cache(cell.erasure.options());
    let empty = BoundedCatalog::empty(
        space, Default::default(), store.clone(), cell.erasure.object_names(DATABASE).await.unwrap(), Arc::clone(&cache),
    );
    let first = empty.write_delta(&empty, Lsn(1)).unwrap();
    let (page, bytes) = first.objects().unwrap().pop().unwrap();
    cell.publish_unit(DATABASE, DATABASE, &page, bytes).await;
    let stray = ObjectKey::new(format!("{}/stray", super::page_directory(space).unwrap())).unwrap();
    cell.raw.plant(&stray, Bytes::from_static(b"damaged")).await;
    let records = CollectionRecords::new(&store);
    records.write_root_register(DATABASE, 1, [(1, first.top)], None).await.unwrap();
    assert_eq!(pass.strays(DATABASE, BTreeSet::new()).await.unwrap(), (vec![stray.clone()], BTreeSet::new()));

    let missing = (DATABASE, 2, [8; 32]);
    let roots = BTreeSet::from([(DATABASE, 1, first.top), missing]);
    let mut names = BTreeMap::new();
    let mut candidates = BTreeSet::from([page.clone(), stray.clone()]);
    let walked = BTreeSet::from([missing]);
    assert!(pass.filter_unwalked_strays(&roots, &mut candidates, &walked, &cache, &mut names).await.is_empty());
    assert_eq!(candidates, BTreeSet::from([stray]));
    let mut one = BTreeSet::from([page]);
    let unreadable = pass.filter_unwalked_strays(&roots, &mut one, &BTreeSet::new(), &cache, &mut names).await;
    assert!(one.is_empty());
    assert_eq!(unreadable, BTreeSet::from([DATABASE]));
}

/// The pages of a birth catalog go while its reference stands. The walk of the birth then says that it could name anything,
/// so the collector asks the child. A current root that misses the same page refuses.
#[tokio::test]
async fn a_birth_catalog_without_its_page_is_a_gap_and_a_current_root_without_it_refuses() {
    use rtdb_catalog::page_names::database_id;
    use rtdb_fold_persisted::catalog::BoundedCatalog;
    use rtdb_storage_encoding::coord::Lsn;

    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let pass = cell.reclamation();
    let family = super::Reachability::of(&pass, DATABASE).await.unwrap();
    let empty = BoundedCatalog::empty(database_id(DATABASE), Default::default(), store.clone(),
        cell.erasure.object_names(DATABASE).await.unwrap(), Arc::clone(&family.probes.cache));
    let written = empty.write_delta(&empty, Lsn(1)).unwrap();
    let (page, bytes) = written.objects().unwrap().pop().unwrap();
    let root = (DATABASE, 1, written.top);
    let named = family.probes.birth_names(root, &page).await.unwrap();
    assert!(named.is_gapped() && named.may_hold());
    assert_eq!(family.probes.catalog_contains(root, &page).await.unwrap_err().code, rtdb_unit_contract::error::MISSING_OBJECT);

    // A removal that stopped between the puncture and the deletion leaves the page without its key.
    cell.publish_unit(DATABASE, DATABASE, &page, bytes).await;
    let seal = pass.seal_of(&page).await.unwrap().unwrap();
    cell.erasure.units().puncture_object(&page, seal).await.unwrap();
    let restarted = super::Reachability::of(&pass, DATABASE).await.unwrap();
    let named = restarted.probes.birth_names(root, &page).await.unwrap();
    assert!(named.is_gapped() && named.may_hold());
    assert_eq!(restarted.probes.catalog_contains(root, &page).await.unwrap_err().code, rtdb_unit_contract::error::UNIT_UNREADABLE);
}

#[tokio::test]
async fn leaf_custody_compacts_the_whole_walk_in_order_and_withholds_an_unreleased_absence() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let key = |n| ObjectKey::new(format!("~objects/{}/{n}", CHILD.simple())).unwrap();
    for n in 1..=3 { cell.publish_unit(CHILD, CHILD, &key(n), Bytes::from_static(b"bytes")).await; }
    assert!(RetirementProbe::begin(&store, &key(2)).await.unwrap().close(&store).await.unwrap());
    cell.erasure.object_retirement().retire(&store, &key(2)).await.unwrap();
    let first = Retirement::from_keys(1, [1; 32], [key(1), key(2)], []).unwrap();
    let last = FinalRetirement::from_keys(
        CHILD, DisposalEnd::DeclaredLoss, rtdb_reclaim_ledger::deadline::Deadline::from_micros(0), [key(1), key(3)],
    ).unwrap();
    let leaf = super::DisposedLeaf { incoming: None, records: vec![(key(5), first)], terminal: Some(last) };
    let pass = cell.reclamation();
    let objects = pass.leaf_objects(CHILD, &leaf).await.unwrap().whole().unwrap().objects;
    assert_eq!(objects, [key(1), key(2), key(1), key(3)]);
    let buffer = objects.as_ptr() as usize;
    let last_key = objects[3].as_str().as_ptr() as usize;
    let kept = pass.sort_leaf_objects(objects).await.unwrap().unwrap();
    assert_eq!(kept, [key(1), key(1), key(3)]);
    assert_eq!(kept.as_ptr() as usize, buffer);
    assert_eq!(kept[2].as_str().as_ptr() as usize, last_key);
    assert_eq!(pass.sort_leaf_objects(vec![key(2)]).await.unwrap(), Some(vec![]));
    store.admit_object(&key(4)).await.unwrap();
    assert_eq!(pass.sort_leaf_objects(vec![key(1), key(4)]).await.unwrap(), None);
}

#[tokio::test]
async fn certified_leaf_birth_release_withholds_until_disposed_and_leaf_is_clear() {
    let (cell, store) = fixture();
    let store_ref = store.as_ref();
    let collection = CollectionRecords::new(store_ref);
    let reclamation = cell.reclamation();
    let grandchild = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();
    let mut collected = Collected { pending: 1, ..Collected::default() };

    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "a database without an incoming birth reference never enters leaf birth release"
    );

    lineage::record_child(store_ref, DATABASE, CHILD, rtdb_lineage::Birth::Fork { at: 1, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
    lineage::reference_birth_root(store_ref, DATABASE, CHILD, 1, [4; 32]).await.unwrap();

    assert!(
        !reclamation.certified_leaf_birth_release(&mut family, CHILD, &mut collected).await.unwrap(),
        "an undisposed database never enters leaf birth release"
    );

    collection.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Unborn).await.unwrap();

    lineage::record_child(store_ref, CHILD, grandchild, rtdb_lineage::Birth::Fork { at: 2, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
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
    assert!(collection.has_registered_root(CHILD).await.unwrap());
}

#[test]
fn a_disposal_deletes_its_root_objects_before_the_files_they_name() {
    use rtdb_fold_persisted::durable_roots;

    let page = ObjectKey::new(format!("catalog/{}/page", CHILD.simple())).unwrap();
    let foreign = rtdb_fold_persisted::durable_roots::root_key(DATABASE, rtdb_storage_encoding::coord::Lsn(2), 1, [2; 32], b"foreign").unwrap();
    let root = |at: u64| rtdb_fold_persisted::durable_roots::root_key(CHILD, rtdb_storage_encoding::coord::Lsn(at), 1, [1; 32], b"root").unwrap();
    let (a, b) = (root(1), root(2));
    let mut keys = vec![&page, &a, &foreign, &b];
    super::roots_first(CHILD, &mut keys);
    assert_eq!(keys, [&a, &b, &page, &foreign]);

    let birth = durable_roots::birth_object_path(CHILD).unwrap();
    let directory = durable_roots::roots_prefix_key(CHILD).unwrap();
    let malformed = ObjectKey::new(format!("{directory}/other")).unwrap();
    let sibling = ObjectKey::new(format!("{directory}-copy/birth")).unwrap();
    for mut keys in [
        vec![], vec![&a], vec![&b, birth.key(), &a], vec![&page, &sibling, &directory, &malformed],
        vec![&sibling, &foreign, &b, &b, &page, &directory, birth.key(), &malformed, &a, &page],
    ] {
        let mut expected = keys.clone();
        expected.sort_by_key(|key| durable_roots::root_key_position(CHILD, key).is_none());
        let storage = keys.as_ptr();
        super::roots_first(CHILD, &mut keys);
        assert_eq!(keys, expected);
        assert_eq!(keys.as_ptr(), storage);
    }
}

#[tokio::test]
async fn sweeps_borrow_inventory_names_exclude_all_damaged_copies_and_keep_settlement_order() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let object = |name| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap();
    let (a, b, missing, damaged) = (object("a"), object("b"), object("missing"), object("damaged"));
    for key in [&a, &b, &damaged] { cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"bytes")).await; }
    let (first, second) = (store.seal_of(&a).await.unwrap(), store.seal_of(&b).await.unwrap());
    cell.raw.overwrite(&damaged, Bytes::from_static(b"damaged")).await;
    let pass = cell.reclamation();
    let patches = std::collections::BTreeSet::from([b.clone()]);
    let mut listed = vec![&damaged, &b, &missing, &a, &damaged, &b];
    let settlement: Vec<_> = listed.iter().copied().cloned().collect();
    assert_eq!(pass.seals_of(&settlement).await.unwrap(), [(b.clone(), second), (a.clone(), first), (b.clone(), second)]);
    let work = pass.begin_sweep(CHILD, &mut listed, &patches, false).await.unwrap();
    assert_eq!(listed, [&b, &missing, &a, &b]);
    assert!(work.kept);
    assert!(std::ptr::eq(work.patches, &patches));
    assert_eq!(work.seals.len(), 2);
    assert!(std::ptr::eq(*work.seals.get_key_value(&a).unwrap().0, &a));
    assert_eq!(work.seals.get(&b), Some(&second));
    assert_eq!(cell.incidents.count(rtdb_reclaim::physical::OBJECT_UNSETTLED_TOTAL), 1);
    let probes = Reclamation::probe_chunk(&store, &listed).await.unwrap();
    assert!(probes.iter().map(|(key, _)| *key).eq(listed));
}

#[tokio::test]
async fn a_fork_childs_objects_stay_claimed_until_it_publishes_its_own_roots() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let object = ObjectKey::new(format!("~objects/{}/fork-birth-object", CHILD.simple())).unwrap();
    cell.raw.plant(&object, Bytes::from_static(b"birth-object")).await;
    collection.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(0), projected: rtdb_storage_encoding::coord::Version(0), expires: 0 }, None, object.clone()).await.unwrap();

    let reclamation = cell.reclamation();
    assert_eq!(reclamation.collect_after_head(CHILD, false, None).await.unwrap(), Collected::default());
    assert!(cell.raw.holds(&object).await);
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    collection.write_root_register(CHILD, 1, [], None).await.unwrap();
    assert!(!collection.has_registered_root(CHILD).await.unwrap());
    assert_eq!(reclamation.collect_after_head(CHILD, false, None).await.unwrap(), Collected::default());
    assert!(cell.raw.holds(&object).await);
    assert!(collection.claims(CHILD).await.unwrap().contains_key(&object));

    collection.write_root_register(CHILD, 1, [(1, [7; 32])], None).await.unwrap();
    assert!(collection.has_registered_root(CHILD).await.unwrap());
}

#[tokio::test]
async fn a_retirement_of_a_foreign_database_or_object_is_refused() {
    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    cell.create(CHILD).await;
    let store_ref = store.as_ref();
    let foreign_root = rtdb_fold_persisted::durable_roots::root_key(DATABASE, rtdb_storage_encoding::coord::Lsn(1), 1, [0; 32], b"fixture").unwrap();
    store_ref.put(&foreign_root, Bytes::from_static(b"parent-root")).await.unwrap();

    let reclamation = cell.reclamation();
    let mut family = super::Reachability::of(&reclamation, CHILD).await.unwrap();

    let foreign_record = FinalRetirement::from_keys(DATABASE, DisposalEnd::DeclaredLoss, rtdb_reclaim_ledger::deadline::Deadline::from_micros(0), [foreign_root.clone()]).unwrap();
    let err = reclamation
        .settle_final_retirement(&mut family, CHILD, &foreign_record)
        .await
        .unwrap_err();
    assert_eq!(err.code.name, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign record must not delete any object");

    let walked = rtdb_blob::Walked::Whole(crate::passes::erasure::Replaced {
        objects: foreign_record.retired_keys(), ..Default::default()
    });
    let err = super::Retiring::of(
        CHILD, CHILD, None, &foreign_record.retired, Vec::new(), walked, &std::collections::BTreeSet::new(),
    ).err().unwrap();
    assert_eq!(err.code.name, "rtdb/collection-database");
    assert!(store_ref.head_fresh(&foreign_root).await.is_ok(), "foreign database object must not be deleted");
}

#[test]
fn owner_evidence_keeps_repeated_starts_and_the_last_recorded_seal() {
    use rtdb_keys::names::{LineageId, UnitSeal};

    let key = |n| ObjectKey::new(format!("~objects/{}/{n}", CHILD.simple())).unwrap();
    let sealed = |object| (key(2), UnitSeal { lineage: LineageId(CHILD.into_bytes()), keyring: [3; 16], object });
    let first = Retirement::from_keys(1, [1; 32], [key(1), key(2)], [key(4)]).unwrap().sealed_by([sealed(8)]);
    let next = Retirement::from_keys(2, [2; 32], [key(2), key(3)], []).unwrap().sealed_by([sealed(3), sealed(1)]);
    let original = first.retired.first().unwrap().key().as_str().as_ptr();
    let (keys, seals) = super::Reachability::retirement_evidence(vec![(key(5), first), (key(6), next)]);
    assert_eq!(keys, [key(1), key(2), key(2), key(3)]);
    assert_eq!(keys[0].as_str().as_ptr(), original);
    assert_eq!(seals, std::collections::BTreeMap::from([sealed(3)]));
}

#[test]
fn independent_names_keep_their_buffers_and_sealed_successors_still_go_first_on_retry() {
    use super::{Retiring, retirement_seals};
    use rtdb_keys::names::{LineageId, UnitSeal};

    let key = |n| ObjectKey::new(format!("~objects/{}/{n:04}", CHILD.simple())).unwrap();
    let sealed = |n| (key(n), UnitSeal { lineage: LineageId(CHILD.into_bytes()), keyring: [1; 16], object: n });
    let seals: Vec<_> = (0..256).step_by(2).map(sealed).collect();
    for mut keys in [(0..256).map(key).collect::<Vec<_>>(), (0..256).rev().map(key).collect()] {
        let expected = retirement_seals::settlement_order(keys.clone(), &seals, &[]);
        let buffer = keys.as_ptr();
        let first = keys[0].as_str().as_ptr();
        keys = Retiring::ordered_candidates(keys, &seals, &[]);
        assert_eq!(keys, expected);
        assert_eq!(keys.as_ptr(), buffer);
        assert_eq!(keys[0].as_str().as_ptr(), first);
    }
    for keys in [vec![], vec![key(2), key(3)], vec![key(2), key(2), key(3)], vec![key(3), key(2), key(3)]] {
        for seals in [vec![], vec![sealed(2)], vec![sealed(3), sealed(7), sealed(7)]] {
            for links in [vec![], vec![(key(2), key(3))], vec![(key(2), key(7)), (key(7), key(2))]] {
                let expected = retirement_seals::settlement_order(keys.clone(), &seals, &links);
                assert_eq!(Retiring::ordered_candidates(keys.clone(), &seals, &links), expected);
            }
        }
    }
}

#[tokio::test]
async fn missing_seal_probes_skip_exactly_the_unfollowed_names_in_any_order() {
    use crate::passes::erasure::Replaced;

    let (cell, store) = fixture();
    let key = |n| ObjectKey::new(format!("~objects/{}/{n:04}", CHILD.simple())).unwrap();
    let pass = cell.reclamation();
    let mut walk = Replaced {
        objects: (0..257).map(key).collect(), unfollowed: (0..257).rev().map(key).collect(), ..Default::default()
    };
    walk.unfollowed.push(key(0));
    let claims = std::collections::BTreeMap::new();
    assert!(!pass.lost_since(&walk, &[], &claims).await.unwrap());
    store.admit_object(&key(200)).await.unwrap();
    walk.unfollowed.retain(|name| name != &key(200));
    assert!(pass.lost_since(&walk, &[], &claims).await.unwrap());
    walk.unfollowed.sort();
    assert!(pass.lost_since(&walk, &[], &claims).await.unwrap());
    walk.unfollowed.push(key(200));
    walk.unfollowed.sort();
    assert!(!pass.lost_since(&walk, &[], &claims).await.unwrap());
}

#[test]
fn settlement_moves_the_recorded_prefix_and_keeps_gaps_links_and_addition_protection() {
    use super::{RetiredObject, Retiring};
    use crate::passes::erasure::Replaced;
    use rtdb_blob::Walked;
    use rtdb_keys::names::{LineageId, UnitSeal};

    let key = |n| ObjectKey::new(format!("~objects/{}/{n}", CHILD.simple())).unwrap();
    let record = Retirement::from_keys(9, [8; 32], [key(1), key(2)], [key(4)]).unwrap();
    let mut keys = vec![key(1), key(2), key(3), key(4)];
    let start = keys[0].as_str().as_ptr();
    let prefix = Retiring::take_recorded(&record.retired, &mut keys).unwrap();
    assert!(keys.is_empty());
    assert_eq!(prefix, record.retired_keys());
    assert_eq!(prefix[0].as_str().as_ptr(), start);
    for mut missing in [vec![key(1)], vec![key(2), key(1)], vec![key(1), key(3)]] {
        let err = Retiring::take_recorded(&record.retired, &mut missing).unwrap_err();
        assert_eq!(err.code, rtdb_gc::errors::UNCERTIFIED_COVERAGE);
    }

    let links = vec![(key(1), key(3)), (key(1), key(4))];
    let walked = Walked::Gapped(Replaced {
        objects: vec![key(1), key(2), key(3), key(4)], links: links.clone(), unfollowed: vec![key(3)], ..Default::default()
    }, rtdb_value::error::Anomaly::from_code(rtdb_gc::errors::UNCERTIFIED_COVERAGE, "missing replacement"));
    let seal = |object| UnitSeal { lineage: LineageId(CHILD.into_bytes()), keyring: [1; 16], object };
    let seals = vec![(key(3), seal(3)), (key(4), seal(4))];
    let added = record.added.iter().map(RetiredObject::key).collect();
    let retiring = Retiring::of(CHILD, CHILD, None, &record.retired, seals, walked, &added).unwrap();
    assert_eq!(retiring.objects, [key(3), key(1), key(2)]);
    assert!(!retiring.whole);
    assert_eq!(retiring.links, links);
    assert_eq!(retiring.unfollowed, [key(3)]);
}

/// A retired object that is gone answers for its replacements only where its removal is on record. Until then the record
/// that names it stays, and what the pass can name still goes.
#[tokio::test]
async fn a_retired_object_lost_without_a_removal_keeps_its_record_open() {
    use crate::passes::erasure::retirement_successors;
    use rtdb_unit_store::publication::claims::{ClaimName, Claimant};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(&store);
    let object = |name: &str| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap();
    let (lost, present) = (object("lost"), object("present"));
    for key in [&lost, &present] { cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"bytes")).await; }
    cell.raw.remove(&lost).await;

    let none = std::collections::BTreeMap::new();
    let unsealed = |_: &ObjectKey| None;
    let seeds = vec![lost.clone(), present.clone()];
    let original = seeds[0].as_str().as_ptr() as usize;
    let walked = retirement_successors(&store, &store, seeds, &none, &unsealed).await.unwrap();
    assert!(walked.is_gapped());
    assert_eq!(walked.seen().objects[0].as_str().as_ptr() as usize, original);
    assert_eq!(walked.seen().objects, vec![lost.clone(), present.clone()]);
    assert_eq!(walked.seen().unfollowed, vec![lost.clone()]);

    let record = Retirement::from_keys(1, [0; 32], [lost.clone(), present.clone()], []).unwrap();
    collection.write_retirement(CHILD, &record).await.unwrap();
    let pass = cell.reclamation();
    for _ in 0..2 {
        let collected = pass.collect_db(CHILD).await.unwrap();
        assert_eq!(collected.pending, 1, "the record cannot say what the lost object led to");
        assert!(!cell.raw.holds(&present).await);
        assert_eq!(store.retirement_state(&lost).await.unwrap(), RetirementState::Open);
        assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    }

    // An upload that no root named has no replacement, so its claim answers for it.
    let unsent = object("unsent");
    ClaimName { database: CHILD, claimant: Claimant::LogTail { position: 1, projected: rtdb_storage_encoding::coord::Version(0) }, ring: None, object: unsent.clone() }
        .publish(&store).await.unwrap();
    let claims = collection.claims(CHILD).await.unwrap();
    assert!(!retirement_successors(&store, &store, vec![unsent.clone()], &claims, &unsealed).await.unwrap().is_gapped());
    assert!(retirement_successors(&store, &store, vec![unsent], &none, &unsealed).await.unwrap().is_gapped());
}

/// The catalog records what a file is sealed under, so the file loses its key also where the store lost its bytes.
#[tokio::test]
async fn a_lost_file_whose_record_has_its_seal_loses_its_key_and_ends_its_record() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(&store);
    let lost = ObjectKey::new(format!("~objects/{}/lost", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &lost, Bytes::from_static(b"bytes")).await;
    let seal = store.seal_of(&lost).await.unwrap();
    let opens = async || match store.keys().primary_keyring(&lost, seal).await {
        Ok(keyring) => keyring.lost_pages(1).is_empty(),
        Err(rtdb_unit_contract::error::Error::KeyPunctured { .. } | rtdb_unit_contract::error::Error::UnitKeyMissing { .. }) => false,
        Err(error) => panic!("{error}"),
    };
    cell.raw.remove(&lost).await;
    assert!(opens().await, "a copy of the lost bytes still opens");

    let record = Retirement::from_keys(1, [0; 32], [lost.clone()], []).unwrap().sealed_by([(lost.clone(), seal)]);
    collection.write_retirement(CHILD, &record).await.unwrap();
    let collected = cell.reclamation().collect_db(CHILD).await.unwrap();
    assert_eq!(collected.pending, 0);
    assert!(!opens().await);
    assert_eq!(store.retirement_state(&lost).await.unwrap(), RetirementState::Settled);
    assert!(collection.retirements(CHILD).await.unwrap().is_empty());
}

#[tokio::test]
async fn records_that_name_one_object_settle_in_one_pass() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(&store);
    let object = |name: &str| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap();
    let (first, shared, second) = (object("first"), object("shared"), object("second"));
    for key in [&first, &shared, &second] { cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"bytes")).await; }
    collection.write_retirement(CHILD, &Retirement::from_keys(1, [0; 32], [first.clone(), shared.clone()], []).unwrap()).await.unwrap();
    collection.write_retirement(CHILD, &Retirement::from_keys(2, [1; 32], [shared.clone(), second.clone()], []).unwrap()).await.unwrap();

    let collected = cell.reclamation().collect_db(CHILD).await.unwrap();
    assert_eq!(collected.pending, 0);
    for key in [&first, &shared, &second] {
        assert!(!cell.raw.holds(key).await);
        assert_eq!(store.retirement_state(key).await.unwrap(), RetirementState::Settled);
    }
    assert!(collection.retirements(CHILD).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_damaged_retired_object_holds_only_its_own_record_until_its_bytes_are_restored() {
    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let collection = CollectionRecords::new(&store);
    let object = |name: &str| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap();
    let (damaged, beside, later) = (object("damaged"), object("beside"), object("later"));
    for key in [&damaged, &beside, &later] { cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"bytes")).await; }
    let stored = cell.raw.overwrite(&damaged, Bytes::from_static(b"damaged")).await;
    collection.write_retirement(CHILD, &Retirement::from_keys(1, [0; 32], [damaged.clone(), beside.clone()], []).unwrap()).await.unwrap();
    collection.write_retirement(CHILD, &Retirement::from_keys(2, [1; 32], [later.clone()], []).unwrap()).await.unwrap();

    let pass = cell.reclamation();
    let collected = pass.collect_db(CHILD).await.unwrap();
    assert_eq!((collected.deleted, collected.pending), (2, 1));
    assert!(!cell.raw.holds(&beside).await && !cell.raw.holds(&later).await);
    assert!(cell.raw.holds(&damaged).await, "nothing says which keyring entry to puncture");
    assert_eq!(store.retirement_state(&damaged).await.unwrap(), RetirementState::Open);
    assert_eq!(collection.retirements(CHILD).await.unwrap().len(), 1);
    assert_eq!(cell.incidents.count(rtdb_reclaim::physical::OBJECT_UNSETTLED_TOTAL), 1);

    cell.raw.overwrite(&damaged, stored).await;
    let collected = pass.collect_db(CHILD).await.unwrap();
    assert_eq!((collected.deleted, collected.pending), (2, 0), "the record settles both objects that it names, also the one that went before");
    assert!(!cell.raw.holds(&damaged).await);
    assert!(collection.retirements(CHILD).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_damaged_upload_whose_claim_ended_does_not_keep_the_others() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    records.write_root_register(CHILD, 2, [], None).await.unwrap();
    let object = |name: &str| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap();
    let (damaged, whole) = (object("damaged"), object("whole"));
    for key in [&damaged, &whole] {
        cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"file")).await;
        records.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: rtdb_storage_encoding::coord::Version(0), expires: 0 }, None, key.clone()).await.unwrap();
    }
    cell.raw.overwrite(&damaged, Bytes::from_static(b"damaged")).await;

    let collected = cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!((collected.deleted, collected.pending), (1, 1));
    assert!(cell.raw.holds(&damaged).await && !cell.raw.holds(&whole).await);
    assert_eq!(records.claims(CHILD).await.unwrap().into_keys().collect::<Vec<_>>(), [damaged]);
    assert_eq!(cell.incidents.count(rtdb_reclaim::physical::OBJECT_UNSETTLED_TOTAL), 1);
}

#[tokio::test]
async fn a_record_that_retires_an_object_it_also_adds_keeps_it_and_settles() {
    use rtdb_reclaim_ledger::collection::RetiredObject;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let store = store.as_ref();
    let collection = CollectionRecords::new(store);
    let readmitted = ObjectKey::new(format!("~objects/{}/readmitted", CHILD.simple())).unwrap();
    let dropped = ObjectKey::new(format!("~objects/{}/dropped", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &readmitted, Bytes::from_static(b"readmitted")).await;
    cell.publish_unit(CHILD, CHILD, &dropped, Bytes::from_static(b"dropped")).await;
    let object = |key: &ObjectKey| RetiredObject::from_key(key.clone()).unwrap();
    let record = Retirement::new(1, [0; 32], [object(&readmitted), object(&dropped)].into(), [object(&readmitted)].into());
    collection.write_retirement(CHILD, &record).await.unwrap();

    let collected = cell.reclamation().collect_db(CHILD).await.unwrap();
    assert_eq!(collected, Collected { deleted: 1, pending: 0, revisit: None }, "the dropped object goes and the record settles");
    assert!(cell.raw.holds(&readmitted).await, "the object the record also adds is kept");
    assert!(!cell.raw.holds(&dropped).await);
    assert!(collection.retirements(CHILD).await.unwrap().is_empty());
}

#[tokio::test]
async fn collection_refuses_a_stored_owner_reference_before_retiring_an_object() {
    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let collection = CollectionRecords::new(&store);
    let retired = ObjectKey::new(format!("~objects/{}/retired", DATABASE.simple())).unwrap();
    cell.publish_unit(DATABASE, DATABASE, &retired, Bytes::from_static(b"retired")).await;
    let record = Retirement::from_keys(1, [0; 32], [retired.clone()], []).unwrap();
    collection.write_retirement(DATABASE, &record).await.unwrap();

    let reference = ObjectKey::new(format!("lineage/{}/references/{}", DATABASE.simple(), CHILD.simple())).unwrap();
    assert!(matches!(store.create(&reference, Bytes::from_static(b"retired format")).await.unwrap(),
        rtdb_blob::CreateOutcome::Created(_)));

    let collected = cell.reclamation()
        .collect_db(DATABASE).await.unwrap_err();
    assert_eq!(collected.code, crate::errors::OWNER_REFERENCE);
    assert!(cell.raw.holds(&retired).await);
    assert!(store.get_tagged(&reference).await.unwrap().is_some());
    assert_eq!(collection.retirements(DATABASE).await.unwrap().len(), 1);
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
    let remaining = super::coverage::StoredGenerations::from_evidence(None, 3, &[(40, 60), (61, 90)]);
    assert_eq!(remaining.stored(), rtdb_reclaim::Coverage::Known);
    assert_eq!(remaining.through_end(90), rtdb_reclaim::Coverage::Unknown);
    assert_eq!(remaining.through_loss(Some(3), 90).coverage, rtdb_reclaim::Coverage::Known);
    assert_eq!(remaining.through_loss(Some(4), 90).coverage, rtdb_reclaim::Coverage::Unknown);
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[(40, 60), (70, 90)]).stored(), rtdb_reclaim::Coverage::Unknown);
    assert_eq!(super::coverage::StoredGenerations::from_evidence(None, 3, &[]).stored(), rtdb_reclaim::Coverage::Known, "nothing is stored");
}

#[test]
fn the_uncovered_ranges_of_a_drop_are_every_gap_through_its_end() {
    use super::coverage::StoredGenerations;
    let gapped = StoredGenerations::from_evidence(Some(4), 0, &[(7, 9), (12, 12)]);
    assert_eq!(gapped.uncovered(15, 15, None), Some(vec![(5, 6), (10, 11), (13, 15)]));
    assert_eq!(gapped.uncovered(15, 15, Some(13)), Some(vec![(5, 6), (10, 11)]), "the opened last segment is no gap");
    // `stored` starts at the first pack when no root is left; the end still sees the gap below it.
    assert_eq!(StoredGenerations::from_evidence(None, 3, &[(6, 9)]).uncovered(9, 9, None), Some(vec![(4, 5)]));
    assert_eq!(StoredGenerations::from_evidence(None, 0, &[]).uncovered(9, 9, None), Some(vec![(1, 9)]));
    assert_eq!(StoredGenerations::from_evidence(Some(9), 0, &[]).uncovered(9, 9, None), None, "nothing to excuse");
    assert_eq!(gapped.uncovered(11, 11, None), None, "evidence past the end contradicts it");
    assert_eq!(gapped.uncovered(11, 12, None), Some(vec![(5, 6), (10, 11)]), "the record of a restore that ended with the database");
    assert_eq!(gapped.uncovered(10, 11, None), None, "a restore stores one record");
    let below = StoredGenerations::from_evidence(None, 0, &[(1, 3), (9, 9)]);
    assert_eq!(below.uncovered(8, 9, None), Some(vec![(4, 8)]));
}

#[test]
fn a_held_tail_covers_only_its_opened_interval() {
    use super::coverage::StoredGenerations;
    use rtdb_reclaim::Coverage;
    let empty = StoredGenerations::from_evidence(None, 0, &[]);
    assert_eq!(empty.through_end(9), Coverage::Unknown);
    assert_eq!(empty.through_held_end(1, 9), Coverage::Known);
    assert_eq!(empty.through_held_end(2, 9), Coverage::Unknown);
    let compacted = StoredGenerations::from_evidence(None, 3, &[]);
    assert_eq!(compacted.through_held_end(4, 9), Coverage::Known);
    assert_eq!(compacted.through_held_end(5, 9), Coverage::Unknown);
    let prefix = StoredGenerations::from_evidence(None, 0, &[(1, 3)]);
    assert_eq!(prefix.through_held_end(4, 9), Coverage::Known);
    assert_eq!(prefix.through_held_end(5, 9), Coverage::Unknown);
    assert_eq!(StoredGenerations::from_evidence(None, 0, &[(2, 3)]).through_held_end(4, 9), Coverage::Unknown);
    assert_eq!(StoredGenerations::from_evidence(Some(10), 0, &[]).through_held_end(1, 9), Coverage::Unknown);
}

#[test]
fn the_archive_compacts_its_retired_prefix_and_preserves_a_gap_above_it() {
    use super::coverage::StoredGenerations;
    use rtdb_reclaim::Coverage;

    assert_eq!(StoredGenerations::from_evidence(Some(4), 8, &[(9, 12)]).through_end(12), Coverage::Known);
    assert_eq!(StoredGenerations::from_evidence(Some(4), 8, &[(10, 12)]).through_end(12), Coverage::Unknown);
}

#[tokio::test]
async fn a_disposed_loss_yields_a_series_grant_only_after_its_claim_is_swept() {
    use super::disposal_evidence::{Ending, verdict};
    use rtdb_reclaim::DisposalVerdict;
    use rtdb_unit_store::publication::claims::Claimant;
    use rtdb_storage_encoding::coord::SpaceId;

    let (cell, store) = fixture();
    let records = CollectionRecords::new(store.as_ref());
    let reclamation = cell.reclamation();
    records.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::DeclaredLoss).await.unwrap();
    let object = ObjectKey::new(format!("~objects/{}/tail", CHILD.simple())).unwrap();
    let claim = records.claim(CHILD, Claimant::LogTail { position: 7, projected: rtdb_storage_encoding::coord::Version(0) }, None, object).await.unwrap();

    assert_eq!(verdict(&reclamation, CHILD, Ending::Recorded).await.unwrap(), DisposalVerdict::Sweep);
    records.release_claim_key(claim.claim_key()).await.unwrap();
    let DisposalVerdict::Gone(grant) = verdict(&reclamation, CHILD, Ending::Recorded).await.unwrap() else {
        panic!("a swept loss must condemn its own generation series");
    };
    assert_eq!(grant.space(), SpaceId::catalog(CHILD.into()));
}

/// A database that a drop closed at `end`, which never stored a root.
fn dropped(database: Uuid, end: u64) -> EndedDatabase {
    EndedDatabase::checked(database, Some(&State::Closed { through: Lsn(end) }), DisposalEnd::Dropped { end }, Lsn(0), None).unwrap()
}

/// The loss of `db`, which `DATABASE` continues after `end` commits. A log of its own proves it, so the log of the fixture stands.
async fn loss_at(db: Uuid, end: u64) -> ContinuedLoss {
    let log = TestLog::new();
    log.log.birth(DatabaseId::from_uuid(db), Fixture::cold().digest()).await.unwrap();
    ContinuedLoss::new(&log.lose(db, end).await, DATABASE).unwrap()
}

#[tokio::test]
async fn loss_retirement_needs_a_rooted_successor_and_certified_durable_generations() {
    use super::disposal_evidence::{Ending, verdict};
    use rtdb_reclaim::{AwaitReason, DisposalVerdict};

    let (cell, store) = fixture();
    let reclamation = cell.reclamation();
    let loss = |lost| Ending::Loss { lost, successor_ended: None };
    let unrooted = loss_at(CHILD, 5).await;
    assert_eq!(verdict(&reclamation, CHILD, loss(unrooted)).await.unwrap(),
        DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { successor: DATABASE }));
    CollectionRecords::new(&store).write_root_register(DATABASE, 1, [], Some((1, [9; 32]))).await.unwrap();
    assert_eq!(verdict(&reclamation, CHILD, loss(unrooted)).await.unwrap(),
        DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { successor: DATABASE }));
    CollectionRecords::new(store.as_ref()).write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    assert_eq!(verdict(&reclamation, CHILD, loss(unrooted)).await.unwrap(),
        DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
    let empty = loss_at(CHILD, 0).await;
    let DisposalVerdict::Retire(plan) = verdict(&reclamation, CHILD, loss(empty)).await.unwrap() else {
        panic!("no volatile generation must be certified for a loss with a durable cut of zero");
    };
    assert!(plan.include_root_objects);
}

/// Unrun. A writer stored a root at 7 and the log lost its tail before it was registered. The root may hold the only copy of a
/// lost commit, so it stays until the cut of the loss is recorded, also where every keeper lost the tail. Then it goes.
#[tokio::test]
async fn a_root_past_the_end_of_a_loss_waits_for_the_cut_and_goes_with_the_rest() {
    use rtdb_unit_store::publication::claims::Claimant;
    use rtdb_storage_encoding::coord::{Version, WriterEpoch};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let root = withdrawn_root(&cell, &store).await;
    let page = ObjectKey::new(format!("~objects/{}/page", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &page, Bytes::from_static(b"page")).await;
    let records = CollectionRecords::new(store.as_ref());
    records.claim(CHILD, Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(0), expires: 5 }, None, page.clone()).await.unwrap();
    records.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    let lost = loss_at(CHILD, 0).await;
    let release = async || cell.reclamation().release_lost(lost).await.unwrap();

    assert!(release().await.pending > 0);
    // This database has no birth record, and its mark is closed all the same.
    assert!(cell.erasure.masking_marks().unwrap().closed(CHILD).await.unwrap().is_some());
    let written = records.final_retirement(CHILD).await.unwrap().expect("the root past the end blocks no release").retired_keys();
    assert!(written.contains(&root), "{written:?}");
    release().await;
    assert!(cell.raw.holds(&root).await && cell.raw.holds(&page).await, "nothing says yet what was lost");

    records.record_lost_cut(lost, Version(0)).await.unwrap();
    release().await;
    assert!(!cell.raw.holds(&root).await, "the root past the end goes too");
}

#[test]
fn a_root_past_the_checked_end_is_unknown() {
    assert_eq!(super::coverage::StoredGenerations::from_evidence(Some(9), 0, &[]).through_end(5), rtdb_reclaim::Coverage::Unknown);
}

/// A declared loss whose lost tail lies past everything it sealed completes its disposal: the checked loss
/// evidence certifies the generations above its durable point dead, so the orphan its lost tail named is deleted. A
/// drop of the same shape keeps waiting for its range to be archived. A record above the point where the successor starts names
/// the orphan, and it goes once the cut of the loss is recorded.
#[tokio::test]
async fn a_declared_loss_past_its_seals_disposes_its_dead_tail_while_a_drop_of_that_shape_waits() {
    use bytes::Bytes;
    use rtdb_unit_store::publication::claims::Claimant;

    const DROPPED: Uuid = Uuid::from_u128(0x423456789abcdef0123456789abcdef0);
    let (cell, store) = fixture();
    cell.create(DROPPED).await;
    let store_ref = store.as_ref();
    let collection = CollectionRecords::new(store_ref);
    collection.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    birth_records::write_birth(store_ref, CHILD, DROPPED).await.unwrap();
    lineage::record_child(store_ref, DROPPED, CHILD, rtdb_lineage::Birth::Fork { at: 0, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
    assert_eq!(disposal(store_ref, CHILD).await.unwrap(), Disposal::Absent);
    let tail = ObjectKey::new(format!("~objects/{}/lost-tail", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, DROPPED, &tail, Bytes::from_static(b"lost tail")).await;
    collection.claim(CHILD, Claimant::LogTail { position: 7, projected: rtdb_storage_encoding::coord::Version(0) }, None, tail.clone()).await.unwrap();

    let lost = loss_at(CHILD, 0).await;
    let release = async || { cell.reclamation().release_lost(lost).await.unwrap(); };
    release().await;
    assert!(cell.raw.holds(&tail).await, "no cut is recorded, and the End says nothing about what survived");
    collection.record_lost_cut(lost, Version(0)).await.unwrap();
    release().await;
    assert!(collection.is_disposed(CHILD).await.unwrap(), "the tombstone stays until the lost log is destroyed");
    assert!(collection.disposal_settled(CHILD).await.unwrap().is_none());
    assert!(!cell.raw.holds(&tail).await, "the dead tail's orphan is collected");

    let dropped = dropped(DROPPED, 7);
    assert_eq!(collector(&cell).dispose(&cell.key_retirement, dropped).await.unwrap_err().code.name, "rtdb.reclaim/uncertified-coverage");
    assert!(!collection.is_disposed(DROPPED).await.unwrap(), "the drop waits for its range to be archived");
}

/// A dropped database was born. Without its birth record nobody can name its family, so its fence instances and lineage key
/// would outlive a disposal that says it finished. It is kept and an operator is told, until the record is back. A disposal
/// that was admitted goes on, because its own sweep takes the record.
#[tokio::test]
async fn a_dropped_database_without_its_birth_record_is_kept_unless_its_disposal_was_admitted() {

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let dropped = dropped(CHILD, 7);
    let names_birth = async || match collector(&cell).dispose(&cell.key_retirement, dropped).await {
        Err(error) => error.message.as_deref().is_some_and(|message| message.contains("no birth record")),
        Ok(()) => false,
    };
    let alerts = || cell.incidents.count(rtdb_reclaim::physical::DISPOSAL_WAITS_TOTAL);

    birth_records::forget_birth(store.as_ref(), CHILD).await.unwrap();
    assert!(names_birth().await);
    assert_eq!(alerts(), 1);
    assert!(!records.disposal_admitted(CHILD).await.unwrap());
    birth_records::write_birth(store.as_ref(), CHILD, CHILD).await.unwrap();
    assert!(!names_birth().await);

    birth_records::forget_birth(store.as_ref(), CHILD).await.unwrap();
    records.write_tombstone(CHILD, None, DisposalEnd::Dropped { end: 7 }).await.unwrap();
    assert!(!names_birth().await);
}

/// A fork that ended at position zero of its own log never wrote. Its register still tells whether it was born, and a birth has a record.
#[tokio::test]
async fn a_fork_that_ended_unwritten_is_kept_without_its_birth_record_only_if_it_was_born() {

    for born in [true, false] {
        let (cell, store) = fixture();
        if born {
            lineage::record_child(store.as_ref(), DATABASE, CHILD, rtdb_lineage::Birth::Fork { at: 7, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
        }
        let state = State::Closed { through: Lsn(0) };
        let ended = EndedDatabase::checked(CHILD, Some(&state), DisposalEnd::UnsealedFork { end: 0 }, Lsn(0), None).unwrap();
        let judged = collector(&cell).dispose(&cell.key_retirement, ended).await;
        let names_birth = judged.is_err_and(|error| error.message.as_deref().is_some_and(|message| message.contains("no birth record")));
        assert_eq!(names_birth, born);
    }
}

/// The rewrite of a condemned file stays owed while its reader has no root and no recorded end.
#[tokio::test]
async fn a_reader_without_a_root_owes_its_rewrite_until_its_end_is_recorded() {
    for tombstone_stands in [true, false] {
        let (cell, store) = fixture();
        let owed = async || collector(&cell).rewrite_condemned_owed(DATABASE, 1, CHILD).await.unwrap();
        lineage::record_child(store.as_ref(), DATABASE, CHILD, rtdb_lineage::Birth::Fork { at: 0, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
        assert!(owed().await);
        let records = CollectionRecords::new(store.as_ref());
        if tombstone_stands {
            records.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::Dropped { end: 7 }).await.unwrap();
        } else {
            records.prepare_declared_loss_completion(CHILD, 1, rtdb_reclaim_ledger::deadline::Deadline::from_micros(20)).await.unwrap();
        }
        assert!(!owed().await);
    }
}

/// The final retirement of a lost database names every object that its log records claim. None of them goes before the cut of
/// the loss is recorded, and all of them go after it, also a replacement that only the keyring of another object names.
#[tokio::test]
async fn a_final_retirement_of_a_loss_waits_for_its_cut() {
    use rtdb_keys::keyrings::{NonEmptySuccessors, ObjectErasure, PageSuccessor, Successor};
    use rtdb_unit_store::publication::claims::Claimant;
    use rtdb_storage_encoding::coord::Version;

    const PARENT: Uuid = Uuid::from_u128(0x423456789abcdef0123456789abcdef0);
    let (cell, store) = fixture();
    cell.create(PARENT).await;
    let store = store.as_ref();
    let records = CollectionRecords::new(store);
    records.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    birth_records::write_birth(store, CHILD, PARENT).await.unwrap();
    lineage::record_child(store, PARENT, CHILD, rtdb_lineage::Birth::Fork { at: 1, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
    let [at_end, above, replaced, flushed_at_end, flushed_above] = ["at-end", "above", "replaced", "flushed-at-end", "flushed-above"]
        .map(|name| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap());
    let patch = ObjectKey::new(format!("data/test/patches/{}/{:016x}-p.pages", CHILD.simple(), 1)).unwrap();
    for key in [&at_end, &above, &replaced, &flushed_at_end, &flushed_above, &patch] { cell.publish_unit(CHILD, PARENT, key, Bytes::from_static(b"bytes")).await; }
    let named_at = async |key: &ObjectKey, position: u64| {
        records.claim(CHILD, Claimant::LogTail { position, projected: rtdb_storage_encoding::coord::Version(0) }, None, key.clone()).await.unwrap();
    };
    for (key, position) in [(&at_end, 1), (&above, 2), (&replaced, 1)] { named_at(key, position).await; }
    for (key, version) in [(&flushed_at_end, 101), (&flushed_above, 102)] {
        let upload = Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(1), projected: Version(version), expires: 5 };
        records.claim(CHILD, upload, None, key.clone()).await.unwrap();
    }
    let seal = store.seal_of(&replaced).await.unwrap();
    let successor = Successor { patch: patch.to_string(), page: 0, scope: *CHILD.as_bytes(), segment: 1 };
    let link = NonEmptySuccessors::one(PageSuccessor { page: 0, successor, over: Default::default() });
    store.keys().erase(seal.ring(), std::num::NonZeroU64::MIN, &[ObjectErasure::successors(replaced.clone(), seal, link, None)]).await.unwrap();

    let lost = loss_at(CHILD, 1).await;
    let release = async || { cell.reclamation().release_lost(lost).await.unwrap(); };
    // What a release records once its verdict allows it. The verdict needs a certified range, which this fork never stored.
    // A release closes the mark first.
    cell.erasure.masking_marks().unwrap().close(store, lost).await.unwrap();
    cell.reclamation().record_disposal(CHILD, DisposalEnd::DeclaredLoss, true).await.unwrap();
    release().await;
    let written = records.final_retirement(CHILD).await.unwrap().expect("the final retirement stays without a cut").retired_keys();
    assert!(written.contains(&at_end) && written.contains(&above) && !written.contains(&patch), "{written:?}");
    for key in [&at_end, &above, &replaced, &flushed_at_end, &flushed_above, &patch] { assert!(cell.raw.holds(key).await, "no cut is recorded yet: {key}"); }

    // Only the walk from `replaced` leads the final retirement to the patch.
    named_at(&patch, 2).await;
    // An imported database: its versions lie 100 above the positions of its log.
    let line = Version(101);
    records.record_lost_cut(lost, line).await.unwrap();
    assert!(records.record_lost_cut(lost, Version(0)).await.is_err(), "the lost log gives the end one version");
    records.record_lost_cut(lost, line).await.unwrap();
    let cut = records.lost_cut(CHILD).await.unwrap().unwrap();
    assert_eq!((cut.successor, cut.end_at, cut.end_version), (DATABASE, 1, Version(101)));
    for _ in 0..2 { release().await; }
    for key in [&at_end, &above, &replaced, &flushed_at_end, &flushed_above, &patch] { assert!(!cell.raw.holds(key).await, "the cut is recorded: {key}"); }
}

/// A loss that ended above everything a root or an archive certifies is not released, and no cut of it is recorded. Nothing that
/// a log record can name goes.
#[tokio::test]
async fn a_loss_above_what_is_certified_keeps_everything_and_records_no_cut() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let lost = cell.lose(CHILD, 5).await;
    assert_eq!(lost.end(), Lsn(5));
    let records = CollectionRecords::new(store.as_ref());
    records.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    let objects = [1, 5].map(|position| (position, ObjectKey::new(format!("~objects/{}/at-{position}", CHILD.simple())).unwrap()));
    for (position, object) in &objects {
        cell.publish_unit(CHILD, CHILD, object, Bytes::from_static(b"bytes")).await;
        records.claim(CHILD, Claimant::LogTail { position: *position, projected: rtdb_storage_encoding::coord::Version(0) }, None, object.clone()).await.unwrap();
    }

    for _ in 0..2 {
        let released = cell.reclamation().release_lost(lost).await;
        assert!(matches!(released, Err(super::LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::UncertifiedCoverage))));
        assert!(cell.reclamation().collect_db(CHILD).await.unwrap().pending > 0, "the pass stays owed");
        for (position, object) in &objects { assert!(cell.raw.holds(object).await, "position {position}"); }
    }
    assert!(!records.has_final_retirement(CHILD).await.unwrap() && !records.is_disposed(CHILD).await.unwrap());
    assert_eq!(records.lost_cut(CHILD).await.unwrap(), None);
}

/// Nothing else tells that a proof which does not verify lasts, so each pass that reads it does.
#[tokio::test]
async fn a_loss_whose_proof_does_not_verify_is_refused_and_told_by_each_pass() {
    let (cell, _store) = fixture();
    cell.create(CHILD).await;
    let pass = cell.reclamation();
    let alerts = || cell.incidents.count(rtdb_reclaim::physical::DISPOSAL_WAITS_TOTAL);
    assert_eq!(pass.read_loss(CHILD).await.unwrap(), None, "a database that is not lost waits for nothing");
    let lost = cell.lose(CHILD, 0).await;
    assert_eq!(pass.read_loss(CHILD).await.unwrap(), Some(lost));
    assert_eq!(alerts(), 0, "a loss that is proven tells nobody");

    let foreign = TestLog::new();
    foreign.log.birth(DatabaseId::from_uuid(DATABASE), Fixture::cold().digest()).await.unwrap();
    let proof = foreign.lose(DATABASE, 0).await.proof().clone();
    cell.standings.end(CHILD, End::Lost { successor: DATABASE, proof });
    for told in 1..=2 {
        assert!(pass.collect_db(CHILD).await.is_err());
        assert_eq!(alerts(), told);
    }
}

/// Whole passes over a lost database: the first releases it and records its cut, and a later one deletes what a lost record can
/// name. Nobody is asked.
#[tokio::test]
async fn the_first_pass_over_a_loss_records_its_cut_and_a_later_one_deletes_its_tail() {
    use rtdb_unit_store::publication::claims::Claimant;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    cell.lose(CHILD, 0).await;
    let records = CollectionRecords::new(store.as_ref());
    records.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    let object = ObjectKey::new(format!("~objects/{}/above", CHILD.simple())).unwrap();
    cell.publish_unit(CHILD, CHILD, &object, Bytes::from_static(b"bytes")).await;
    records.claim(CHILD, Claimant::LogTail { position: 1, projected: rtdb_storage_encoding::coord::Version(0) }, None, object.clone()).await.unwrap();

    let pass = async || cell.reclamation().collect_db(CHILD).await.unwrap();
    assert!(pass().await.pending > 0, "the pass stays owed");
    let cut = records.lost_cut(CHILD).await.unwrap().expect("the first pass records the cut");
    assert_eq!((cut.successor, cut.end_version), (DATABASE, rtdb_storage_encoding::coord::Version(0)));
    assert!(cut.pins_lost.pin_ids.is_empty() && cut.pins_lost.complete, "nobody had placed a pin");
    pass().await;
    assert!(!cell.raw.holds(&object).await);
    assert_eq!(records.lost_cut(CHILD).await.unwrap(), Some(cut), "the cut outlives what it is about");
    assert_eq!(cell.incidents.count(rtdb_reclaim::physical::DISPOSAL_WAITS_TOTAL), 0, "a loss waits for nobody");
}

/// The writer stops after it stored a file of a flush and before it claimed the file for the log. The keepers lose the tail,
/// and no root and no record names the file. It goes with its claim like everything else of the lost database.
#[tokio::test]
async fn a_file_of_a_flush_that_never_ended_goes_after_the_cut_is_recorded() {
    use rtdb_unit_store::publication::claims::Claimant;
    use rtdb_storage_encoding::coord::{Version, WriterEpoch};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let [flushed, unknown, rewritten] = ["flushed", "unknown", "rewritten"]
        .map(|name| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap());
    let upload = |projected| Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(projected), expires: 5 };
    let files = [(&flushed, upload(2)), (&unknown, upload(0)), (&rewritten, Claimant::Rewrite(Uuid::from_u128(9)))];
    for (key, claimant) in files {
        cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"lost rows")).await;
        records.claim(CHILD, claimant, None, key.clone()).await.unwrap();
    }
    cell.lose(CHILD, 0).await;
    records.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();

    let pass = async || cell.reclamation().collect_db(CHILD).await.unwrap();
    assert!(pass().await.pending > 0, "the pass stays owed");
    assert!(records.lost_cut(CHILD).await.unwrap().is_some());
    for _ in 0..2 { pass().await; }
    let left = records.claims(CHILD).await.unwrap();
    for (key, _) in files { assert!(!cell.raw.holds(key).await && !left.contains_key(key), "the cut is recorded: {key}"); }
}

/// A writer acknowledged a commit, cut a flush and stood still. Its log is lost, and the loss is declared and released. A
/// writer that wakes before the cut is recorded still stores its file, which goes with the rest. One that wakes after it is refused.
#[tokio::test]
async fn a_writer_that_wakes_before_the_cut_stores_its_file_and_one_that_wakes_after_it_is_refused() {
    use rtdb_unit_store::publication::claims::Claimant;
    use rtdb_storage_encoding::coord::{Version, WriterEpoch};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let lost = cell.lose(CHILD, 0).await;
    records.write_root_register(DATABASE, 1, [(1, [9; 32])], None).await.unwrap();
    cell.reclamation().release_lost(lost).await.unwrap();
    assert!(records.has_final_retirement(CHILD).await.unwrap(), "the loss is released");
    assert_eq!(records.lost_cut(CHILD).await.unwrap(), None);

    let [late, later] = ["late", "later"].map(|name| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap());
    let upload = Claimant::WriterEpoch { epoch: WriterEpoch(1), projected: Version(2), expires: 5 };
    records.claim(CHILD, upload, None, late.clone()).await.expect("a loss without its cut refuses no writer");
    cell.publish_unit(CHILD, CHILD, &late, Bytes::from_static(b"acknowledged rows")).await;

    for _ in 0..3 { cell.reclamation().collect_db(CHILD).await.unwrap(); }
    assert!(!cell.raw.holds(&late).await, "the cut is recorded");
    let refused = records.claim(CHILD, upload, None, later).await.unwrap_err();
    assert_eq!(refused.code, rtdb_unit_contract::errors::CLAIMS_CLOSED);
}

/// The claims of a lost database close once its cut is recorded. Every other ending closes them at once.
#[tokio::test]
async fn a_loss_closes_its_claims_once_its_cut_is_recorded() {
    use rtdb_unit_contract::writer_kind::WriterKind;
    use rtdb_unit_store::ending::require_open;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let lost = cell.lose(CHILD, 0).await;
    let open = async || require_open(store.as_ref(), CHILD, WriterKind::Epoch).await.is_ok();
    records.close_claims(CHILD, DisposalEnd::DeclaredLoss).await.unwrap();
    assert!(open().await, "no cut is recorded yet");
    records.record_lost_cut(lost, Version(0)).await.unwrap();
    records.close_claims(CHILD, DisposalEnd::DeclaredLoss).await.unwrap();
    assert!(!open().await);

    let (_cell, store) = fixture();
    let records = CollectionRecords::new(store.as_ref());
    records.close_claims(CHILD, DisposalEnd::Unborn).await.unwrap();
    assert!(require_open(store.as_ref(), CHILD, WriterKind::Epoch).await.is_err());
}

#[test]
fn collection_refuses_an_inventory_that_exceeds_its_workspace() {
    assert_eq!(super::admit_reach_entries(super::REACH_ENTRIES - 2, 2).unwrap(), super::REACH_ENTRIES);
    assert_eq!(
        super::admit_reach_entries(super::REACH_ENTRIES - 2, 3).unwrap_err().kind,
        rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted),
    );
}

#[tokio::test]
async fn an_unlisted_erase_still_needs_post_expiry_registration_and_target_closure_before_collection() {
    use crate::progress::{EraseProgress, EraseProgressRecords};
    use rtdb_keys::{keyrings::{LeafPuncture, ObjectErasure}, names::LineageId};
    use rtdb_unit_store::publication::UploadTag;
    use rtdb_unit_contract::unit_name::UnitName;
    use std::{num::NonZeroU64, sync::atomic::Ordering};

    let (keys, recovery) = keyrings_with_interruptible_recovery().await;
    let (cell, store) = fixture_with_keyrings(keys);
    cell.create(CHILD).await;
    let issuer = LineageId(*CHILD.as_bytes());
    let generation = NonZeroU64::new(10_000_000).unwrap();
    let claim = UploadTag::erase_job_leased(Arc::clone(&store), CHILD, 8, generation.get());
    let (uploads, writer) = store.as_ref().clone().confined_to(issuer).publication(claim);
    let object = ObjectKey::new(format!("~objects/{}/abandoned-swap", CHILD.simple())).unwrap();
    writer.put_unit(&UnitName::new(object.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"swap")).await.unwrap();
    uploads.publish().await.unwrap();
    let collect = cell.reclamation();
    let records = CollectionRecords::new(&store);
    cell.log.time.set(1_000_000);
    collect.collect_after_head(CHILD, false, None).await.unwrap();
    assert!(records.claims(CHILD).await.unwrap().contains_key(&object));

    let tag = UploadTag::erase_job(Arc::clone(&store), CHILD, 0);
    let (marks, marking) = store.as_ref().clone().confined_to(issuer).publication(tag);
    let target = ObjectKey::new(format!("~objects/{}/target", CHILD.simple())).unwrap();
    let seal = marks.assign(&target).await.unwrap().seal;
    EraseProgressRecords::new(&marking, cell.erasure.domain_name()).write(CHILD, 8, &EraseProgress::SwapIntent {
        pass: [1; 16], attempt: [2; 16], send_until: generation, rings: [seal.ring()].into(),
    }).await.unwrap();
    marks.publish().await.unwrap();
    recovery.refuse_writes.store(true, Ordering::SeqCst);
    cell.log.time.set(20_000_000);
    let unsettled = collect.collect_after_head(CHILD, false, None).await.unwrap_err();
    assert_eq!(unsettled.code, rtdb_unit_contract::error::KEY_HOME_UNSETTLED, "nobody knows that the recovery region closed the swap");
    assert!(records.claims(CHILD).await.unwrap().contains_key(&object));
    assert!(cell.raw.holds(&object).await);
    recovery.refuse_writes.store(false, Ordering::SeqCst);
    let restarted = cell.reclamation();
    restarted.collect_after_head(CHILD, false, None).await.unwrap();
    assert!(!records.claims(CHILD).await.unwrap().contains_key(&object));
    assert!(!cell.raw.holds(&object).await);
    let edit = ObjectErasure::puncture(target, seal, LeafPuncture::Whole);
    assert!(store.erase(seal.ring(), generation, &[edit]).await.is_err());
}

/// The database has published no root, so a lapsed upload can be the only copy of commits, whatever version it names. An
/// ended writer epoch changes nothing. A pass tells of it after a day.
#[tokio::test]
async fn an_ended_upload_that_no_root_covers_stays_and_is_told_after_a_day() {
    use rtdb_unit_store::publication::claims::Claimant;
    use rtdb_storage_encoding::coord::{Version, WriterEpoch};

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    cell.log.time.set(1_000_000);
    let collection = CollectionRecords::new(store.as_ref());
    collection.write_root_register(CHILD, 4, [], None).await.unwrap();
    let [lapsed, unnamed, earlier, bare] = ["lapsed", "unnamed", "earlier", "bare"]
        .map(|name| ObjectKey::new(format!("~objects/{}/{name}", CHILD.simple())).unwrap());
    // Only `bare` has no lease. Such an upload holds no row, and the end of its epoch frees it.
    for (key, epoch, projected, expires) in [(&lapsed, 4, 1, 5), (&unnamed, 4, 0, 5), (&earlier, 3, 1, 5), (&bare, 3, 0, 0)] {
        cell.publish_unit(CHILD, CHILD, key, Bytes::from_static(b"file")).await;
        let upload = Claimant::WriterEpoch { epoch: WriterEpoch(epoch), projected: Version(projected), expires };
        collection.claim(CHILD, upload, None, key.clone()).await.unwrap();
    }
    let alerts = || cell.incidents.count(rtdb_reclaim::physical::UPLOAD_UNROOTED_TOTAL);
    let pass = async || cell.reclamation().collect_after_head(CHILD, false, None).await.unwrap();

    let first = pass().await;
    assert_eq!((first.deleted, alerts()), (1, 0));
    assert!(!cell.raw.holds(&bare).await);
    assert!(first.revisit.is_some(), "a pass looks again when the day is over");
    cell.log.time.set(90_000_000_000);
    assert_eq!((pass().await.deleted, alerts()), (0, 1), "one incident for each pass");
    for key in [&lapsed, &unnamed, &earlier] {
        assert!(cell.raw.holds(key).await && collection.claims(CHILD).await.unwrap().contains_key(key), "{key}");
    }
}

#[tokio::test]
async fn collect_orphans_samples_witness_before_listing_claims_so_concurrent_publish_is_kept() {
    use std::sync::{OnceLock, atomic::{AtomicBool, Ordering}};
    use rtdb_blob::{
        BlobStore, Tag, TaggedObject, namespace::NamespaceId,
        object::{
            AbortOutcome, BlobMeta, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome,
            ExpectedObject, ForkReply, ForkUploadId, ForkUploadToken, ListContinuation, ListPage,
            ReplaceOutcome, StagePayload, UploadToken,
        },
    };
    use rtdb_unit_contract::error::Result as BlobResult;
    use rtdb_unit_store::publication::claims::Claimant;

    struct AfterClaimsList {
        inner: Arc<dyn BlobStore>,
        claims_prefix: String,
        armed: Arc<AtomicBool>,
        fired: Arc<AtomicBool>,
        store: Arc<OnceLock<Arc<UnitStore>>>,
        time: ProvenTime,
        published: ObjectKey,
    }

    #[async_trait::async_trait]
    impl BlobStore for AfterClaimsList {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        fn certifies_tagged_absence(&self) -> bool { self.inner.certifies_tagged_absence() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> BlobResult<TaggedObject> { self.inner.get_if_changed(key, known, ctx).await }
        async fn list_page(
            &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
        ) -> BlobResult<ListPage> {
            let page = self.inner.list_page(prefix, continuation, limit, ctx).await?;
            if continuation.is_none()
                && prefix.is_some_and(|key| key.as_str().contains(&self.claims_prefix))
                && self.armed.swap(false, Ordering::SeqCst)
            {
                // Simulate a writer handing off custody to `LogTail` (committing a `Publish`) right after
                // the collector's claim listing completes, followed by the upload lease lapsing past `expires`.
                let store = self.store.get().expect("unit store initialized");
                CollectionRecords::new(store.as_ref())
                    .claim(CHILD, Claimant::LogTail { position: 7, projected: rtdb_storage_encoding::coord::Version(0) }, None, self.published.clone())
                    .await
                    .unwrap();
                self.time.set(20_000_000);
                self.fired.store(true, Ordering::SeqCst);
            }
            Ok(page)
        }
        async fn list_children(&self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext) -> BlobResult<ChildPage> { self.inner.list_children(prefix, request, ctx).await }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> BlobResult<AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
        async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> BlobResult<ForkUploadToken> { self.inner.allocate_fork(key, id, size).await }
        async fn transfer_fork(&self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject) -> BlobResult<ForkReply<CreateOutcome>> { self.inner.transfer_fork(token, payload, expected).await }
        async fn cancel_fork(&self, token: &ForkUploadToken) -> BlobResult<ForkReply<rtdb_blob::ForkCancellation, ()>> { self.inner.cancel_fork(token).await }
        async fn completed_fork(&self, token: &ForkUploadToken, expected: ExpectedObject) -> BlobResult<ForkReply<Option<BlobMeta>>> { self.inner.completed_fork(token, expected).await }
    }

    let lease = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
    let keyrings = rtdb_keys::memory::memory_keyrings(lease).unwrap();
    let log = TestLog::new();
    log.time.set(1_000_000);

    let published = ObjectKey::new(format!("~objects/{}/committed-publish", CHILD.simple())).unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicBool::new(false));
    let store_slot = Arc::new(OnceLock::new());
    let claims_prefix = rtdb_unit_contract::collection_kind::CollectionKind::Claim.of(CHILD).unwrap().to_string();

    let blob = MemoryBlobStore::new("ns-collection-race");
    let (opened, retirement) = blob.open_decorated(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root(), {
        let armed = Arc::clone(&armed);
        let fired = Arc::clone(&fired);
        let store_slot = Arc::clone(&store_slot);
        let time = log.time.clone();
        let published = published.clone();
        move |inner| {
            Arc::new(AfterClaimsList {
                inner,
                claims_prefix: claims_prefix.clone(),
                armed: Arc::clone(&armed),
                fired: Arc::clone(&fired),
                store: Arc::clone(&store_slot),
                time: time.clone(),
                published: published.clone(),
            }) as Arc<dyn BlobStore>
        }
    }).unwrap();
    let (keys, key_retirement) = rtdb_keys::memory::LocalKeyService::new(rtdb_effects::system::entropy()).with_retirement();
    let lineage_secrets: Arc<dyn rtdb_keys::lineage::LineageSecrets> = Arc::new(rtdb_keys::memory::FixedLineageSecret);
    let (units, spaces) = UnitStore::open_provider(&std::env::temp_dir(), opened, Arc::clone(&keyrings), PlaintextTier::Off).unwrap();
    let store = Arc::new(units.clone());
    assert!(store_slot.set(Arc::clone(&store)).is_ok());
    let families = rtdb_unit_store::birth_records::StorageKeys::new(Arc::clone(&store), Arc::clone(keyrings.lineages().unwrap()));
    let options = crate::ErasureOptions {
        cache_bytes: 1 << 20,
        memory: rtdb_budget::memory::MemoryBudget::new(64 << 20),
        buffer_bytes: 1 << 20,
        monotonic: rtdb_effects::system::monotonic(),
        wall: rtdb_effects::manual::SharedWall::over(Arc::new(AtomicI64::new(10))),
        disposal_pace: Duration::from_secs(60),
        lineage_secrets,
        erase_audit_pages: 1024,
    };
    let incidents = Arc::new(rtdb_observe::recording::IncidentRecorder::default());
    let standings = Arc::new(MemoryStandings::default());
    let erasure = crate::ErasureStorage::new(
        StorageDomain::new("test").unwrap(),
        Arc::clone(&store),
        keys,
        options,
        families,
        units,
        rtdb_store::register::RegisterStore::new(spaces.registers),
        Arc::clone(&incidents) as Arc<dyn rtdb_observe::IncidentSink>,
        Arc::new(NoopParkedFloor),
        ObjectRetirement::new(Arc::new(retirement)),
        Arc::clone(&standings) as Arc<dyn rtdb_writer_retention::standing::Standings>,
    );
    let cell = Fixture { log, standings, store: Arc::clone(&store), raw: Raw(blob), incidents, erasure, key_retirement };

    cell.create(CHILD).await;
    let collection = CollectionRecords::new(store.as_ref());
    collection.write_root_register(CHILD, 4, [], None).await.unwrap();
    cell.publish_unit(CHILD, CHILD, &published, Bytes::from_static(b"committed")).await;
    // Lease expires at 10_000_000 while current witness is 1_000_000.
    collection.claim(CHILD, Claimant::WriterEpoch { epoch: rtdb_storage_encoding::coord::WriterEpoch(4), projected: rtdb_storage_encoding::coord::Version(1), expires: 10_000_000 }, None, published.clone()).await.unwrap();

    armed.store(true, Ordering::SeqCst);
    let reclamation = cell.reclamation();
    let first = reclamation.collect_after_head(CHILD, false, None).await.unwrap();
    assert!(fired.load(Ordering::SeqCst), "the claim listing hook must have run");
    assert_eq!(first.deleted, 0, "witness sampled before listing keeps the concurrently published object");
    assert!(cell.raw.holds(&published).await, "concurrently published object must not be deleted on pass 1");

    // A subsequent pass sees the post-expiry clock (20_000_000) AND the LogTail claim, so the object stays protected.
    let second = reclamation.collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!(second.deleted, 0);
    assert!(cell.raw.holds(&published).await, "LogTail claim must keep the published object on later passes");
}

#[test]
fn catalog_candidates_shrink_on_reach_and_disappear_on_incomplete_walks() {
    use super::catalog_candidates::{protect, unaccounted};
    use std::collections::BTreeSet;

    let key = |n: u8| ObjectKey::new(format!("catalog/a/{n}")).unwrap();
    let listed = vec![key(3), key(1), key(1), key(2)];
    let accounted = BTreeSet::from([key(2), key(4)]);
    let mut keys = unaccounted(listed, &accounted);
    assert_eq!(keys, BTreeSet::from([key(1), key(3)]));
    for n in [5, 1, 1] { assert_eq!(protect(&mut keys, Ok::<_, ()>(&key(n))), Ok(true)); }
    assert_eq!(keys, BTreeSet::from([key(3)]));
    let mut complete = keys.clone();
    assert_eq!(protect(&mut complete, Ok::<_, ()>(&key(3))), Ok(false));
    assert!(complete.is_empty());
    assert_eq!(protect(&mut keys, Err(17)), Err(17));
    assert!(keys.is_empty());
}

#[tokio::test]
async fn catalog_and_allocation_audits_filter_reached_names_on_both_sides_of_a_page_boundary() {
    use std::collections::BTreeSet;

    let (cell, store) = fixture();
    let prefix = super::page_directory(super::database_id(CHILD)).unwrap();
    let page = |n: usize| ObjectKey::new(format!("{prefix}/{n:016x}")).unwrap();
    let limit = rtdb_blob::DEFAULT_LIST_PAGE_LIMIT;
    let mut reached = BTreeSet::new();
    for n in 0..limit + 3 {
        let key = page(n);
        cell.raw.plant(&key, Bytes::from_static(b"page")).await;
        reached.insert(key);
    }
    let listed = super::inventory_names(&store, &prefix).await.unwrap();
    assert_eq!(listed.len(), reached.len());
    assert_eq!(listed.into_iter().collect::<BTreeSet<_>>(), reached);
    for n in [limit - 1, limit + 1] { reached.remove(&page(n)); }
    let file = ObjectKey::new("~objects/ab/file").unwrap();
    cell.raw.plant(&file, Bytes::from_static(b"file")).await;
    let prefixes = BTreeSet::from([prefix.to_string(), super::allocation_prefix(&file).unwrap().to_owned()]);
    let candidates = Reclamation::list_audit_candidates(&store, prefixes, &reached).await.unwrap();
    assert_eq!(candidates, BTreeSet::from([page(limit - 1), page(limit + 1), file]));
}

#[tokio::test]
async fn catalog_claim_walk_keeps_only_the_pages_asked_for_and_rechecks_after_probing() {
    use rtdb_unit_contract::collection_kind::CollectionKind;
    use std::collections::BTreeSet;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let prefix = super::page_directory(super::database_id(CHILD)).unwrap();
    let page = |n: u64| ObjectKey::new(format!("{prefix}/{n:016x}")).unwrap();
    let many = (1..=64).map(page).collect::<Vec<_>>();
    records.claim_log_tail(CHILD, Lsn(1), &many).await.unwrap();
    records.claim_log_tail(CHILD, Lsn(2), &[page(5)]).await.unwrap();
    let mut listed = [65, 5, 65, 1, 0, 5].map(page);
    let first = Reclamation::claimed_pages(&records, CHILD, &mut listed, |key| key).await.unwrap();
    assert_eq!(first.into_value(), BTreeSet::from([page(1), page(5)]));
    assert!(listed.is_sorted());

    let mut probed = Vec::new();
    for key in [page(0), page(65)] {
        let probe = RetirementProbe::begin(store.as_ref(), &key).await.unwrap();
        probed.push((key, probe));
    }
    records.claim_log_tail(CHILD, Lsn(3), &[page(65)]).await.unwrap();
    let at = rtdb_blob::Observed::now();
    let second = Reclamation::claimed_pages(&records, CHILD, &mut probed, |entry| &entry.0).await.unwrap();
    assert!(second.since().follows(at));
    assert_eq!(second.into_value(), BTreeSet::from([page(65)]));
    assert!(probed.iter().all(|(key, probe)| probe.object() == key));
    let malformed = CollectionKind::Claim.of(CHILD).unwrap().object("zz/-/x").unwrap();
    store.put(&malformed, Bytes::from_static(&[1])).await.unwrap();
    let error = Reclamation::claimed_pages(&records, CHILD, &mut [page(1)], |key| key).await.unwrap_err();
    assert_eq!(error.code, rtdb_reclaim_ledger::errors::COLLECTION_KEY);
}

#[tokio::test]
async fn catalog_accounting_subtracts_every_source_and_refuses_a_bad_record_after_the_last_hit() {
    use rtdb_reclaim_ledger::collection::CollectionKey;
    use std::collections::BTreeSet;

    let (cell, store) = fixture();
    cell.create(CHILD).await;
    let records = CollectionRecords::new(store.as_ref());
    let owner = cell.reclamation();
    let prefix = super::page_directory(super::database_id(CHILD)).unwrap();
    let page = |n: u64| ObjectKey::new(format!("{prefix}/{n:016x}")).unwrap();
    records.claim_log_tail(CHILD, Lsn(1), &[page(1)]).await.unwrap();
    for (at, retired, added) in [(1, 2, 3), (2, 3, 4)] {
        let record = Retirement::from_keys(at, [1; 32], [page(retired)], [page(added)]).unwrap();
        records.write_retirement(CHILD, &record).await.unwrap();
    }
    let terminal = FinalRetirement::from_keys(
        CHILD, DisposalEnd::DeclaredLoss, rtdb_reclaim_ledger::deadline::Deadline::from_micros(0), [page(4), page(5)],
    ).unwrap();
    records.write_final_retirement(&terminal).await.unwrap();
    let mut candidates = (1..=6).map(page).collect();
    owner.accounted_objects(CHILD, &mut candidates).await.unwrap();
    assert_eq!(candidates, BTreeSet::from([page(6)]));
    let listed = [1, 6, 5, 2, 6, 3, 4].map(page);
    assert_eq!(owner.unaccounted_pages(CHILD, listed.into()).await.unwrap(), BTreeSet::from([page(6)]));
    for n in 1..=6 { cell.raw.plant(&page(n), Bytes::from_static(b"page")).await; }
    assert_eq!(owner.strays(CHILD, BTreeSet::new()).await.unwrap(), (vec![page(6)], BTreeSet::new()));

    let damaged = CollectionKey::Retirement { database: CHILD, identity: (3, [0; 32]) }.encode().unwrap();
    store.put(&damaged, Bytes::from_static(b"bad retirement")).await.unwrap();
    let error = owner.unaccounted_pages(CHILD, vec![page(2)]).await.unwrap_err();
    assert_eq!(error.code, rtdb_reclaim_ledger::errors::RETIREMENT_RECORD);
    assert_eq!(owner.accounted_objects(CHILD, &mut candidates).await.unwrap_err().code, error.code);
    assert_eq!(owner.strays(CHILD, BTreeSet::new()).await.unwrap(), (Vec::new(), BTreeSet::from([CHILD])));
}

#[tokio::test]
async fn late_completed_retired_keyring_catalog_page_is_swept_and_recorded() {
    use rtdb_keys::names::LineageId;

    let (keyrings, _recovery) = keyrings_with_interruptible_recovery().await;
    let (cell, store) = fixture_with_keyrings(Arc::clone(&keyrings));
    cell.create(CHILD).await;
    let db_hex: String = rtdb_catalog::page_names::database_id(CHILD).0.iter()
        .map(|byte| format!("{byte:02x}")).collect();
    let dead_page = ObjectKey::new(format!("catalog/{db_hex}/late-page")).unwrap();
    let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&store), CHILD, 1);
    let (keys, writer) = store.as_ref().clone().confined_to(LineageId(*CHILD.as_bytes())).publication(tag.clone());
    writer.put_unit(&rtdb_unit_contract::unit_name::UnitName::new(dead_page.clone()).unwrap(), &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(b"late-page")).await.unwrap();
    let ring = keys.ring().unwrap();
    keys.publish().await.unwrap();
    tag.release_all().await.unwrap();
    keyrings.retire(ring).await.unwrap();
    assert!(cell.raw.holds(&dead_page).await);

    let reclamation = cell.reclamation();
    let collected = reclamation.collect_after_head(CHILD, false, None).await.unwrap();
    assert_eq!(collected.deleted, 1);
    assert!(!cell.raw.holds(&dead_page).await, "dead late-completed ciphertext catalog page must be swept");
    assert!(!CollectionRecords::new(store.as_ref()).retired_key_leases(CHILD).await.unwrap().entries.is_empty());
}

#[tokio::test]
async fn an_absent_child_without_a_receipt_keeps_its_disposal_hold() {
    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let store_ref = store.as_ref();
    lineage::hold_disposing_child(store_ref, DATABASE, CHILD).await.unwrap();
    assert!(lineage::disposing_children(store_ref, DATABASE).await.unwrap().contains(&CHILD));
    assert_eq!(lineage::descendants(store_ref, DATABASE).await.unwrap(), [CHILD]);

    let reclamation = cell.reclamation();
    reclamation.collect_after_head(DATABASE, false, None).await.unwrap();
    assert!(lineage::disposing_children(store_ref, DATABASE).await.unwrap().contains(&CHILD));
}

#[tokio::test]
async fn parent_retries_prepared_children_past_a_held_prefix_and_survives_lost_release() {
    let (cell, store) = fixture();
    cell.create(DATABASE).await;
    let store = store.as_ref();
    let records = CollectionRecords::new(store);
    let later = Uuid::from_u128(u128::MAX);
    for child in [CHILD, later] {
        lineage::hold_disposing_child(store, DATABASE, child).await.unwrap();
        records.prepare_declared_loss_completion(child, 7, rtdb_reclaim_ledger::deadline::Deadline::from_micros(20)).await.unwrap();
    }
    records.write_tombstone(CHILD, Some(DATABASE), DisposalEnd::DeclaredLoss).await.unwrap();
    let reclamation = cell.reclamation();
    for _ in 0..2 {
        let collected = reclamation.collect_after_head(DATABASE, false, None).await.unwrap();
        assert!(collected.pending > 0);
        assert!(records.disposal_settled(CHILD).await.unwrap().is_none());
        assert_eq!(records.disposal_settled(later).await.unwrap().unwrap().end, 7);
        assert_eq!(lineage::disposing_children(store, DATABASE).await.unwrap(), [CHILD].into());
    }
    records.forget_tombstones(records.tombstones(CHILD).await.unwrap()).await.unwrap();
    assert!(records.finish_disposal(CHILD, cell.erasure.object_retirement()).await.unwrap().is_some());
    reclamation.collect_after_head(DATABASE, false, None).await.unwrap();
    assert!(lineage::disposing_children(store, DATABASE).await.unwrap().is_empty());
    assert_eq!(lineage::descendants(store, DATABASE).await.unwrap(), [CHILD, later]);
    let scope = crate::passes::erasure::erase_scope(&cell.erasure, DATABASE).await.unwrap();
    assert_eq!(scope.into_iter().collect::<std::collections::BTreeSet<_>>(), [DATABASE, CHILD, later].into());
}

mod erase_retirement {
    use super::*;
    use crate::progress::{EraseProgress, EraseProgressRecords};
    use rtdb_domain::erase_retirement::{EnabledRetirement, Windows};
    use rtdb_erase_ledger::{
        erase_ledger::{self, EraseLedger, MaskingMarks, OwedEntry},
        purge_archive::ArchivedPurge,
        retirement,
    };
    use rtdb_fold_core::erasure::EraseInflight;
    use rtdb_erase_ledger::purge::{
        DurableSettlement, MemberDischarge, PurgeEvidence, StoreSurface, SurfaceLine, SurfaceState,
    };
    use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut};
    use rtdb_value::timestamp::Timestamp;
    use std::collections::BTreeSet;

    const DOMAIN: &str = "test";
    const ERASED: Timestamp = Timestamp(10);
    const ERASE_BY: Timestamp = Timestamp(200_000_000);
    const EXPIRED: i64 = 120_000_011;
    const SCOPE: [Uuid; 2] = [DATABASE, CHILD];

    fn retirement_fixture() -> (Fixture, EraseLedger, Arc<UnitStore>) {
        retirement_over(fixture())
    }

    fn retirement_over((mut cell, store): (Fixture, Arc<UnitStore>)) -> (Fixture, EraseLedger, Arc<UnitStore>) {
        let registers = rtdb_store::register::RegisterStore::in_memory();
        let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
        let marks = MaskingMarks::new(registers, DOMAIN.into(), clock);
        let enabled = EnabledRetirement::for_test(
            Windows { witness: Duration::from_secs(120), decision: Duration::from_secs(10), skew: Duration::from_secs(1) },
        );
        cell.erasure = cell.erasure.with_masking_marks(Some(marks.clone())).with_retirement_windows(Some(enabled));
        let ledger = EraseLedger::new(Arc::clone(&store), store.as_ref().clone(), DOMAIN.into(), DATABASE, Some(marks));
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&store), DATABASE, 1);
        let (_, writer) = store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        (cell, ledger, writer)
    }

    async fn end_images(cell: &Fixture, member: Uuid, end: u64) {
        CollectionRecords::new(&cell.store).write_final_retirement(
            &FinalRetirement::from_keys(member, DisposalEnd::Dropped { end }, rtdb_reclaim_ledger::deadline::Deadline::from_micros(0), []).unwrap(),
        ).await.unwrap();
    }

    async fn settle_disposal(cell: &Fixture, member: Uuid, end: u64) {
        let records = CollectionRecords::new(&cell.store);
        records.prepare_declared_loss_completion(member, end, rtdb_reclaim_ledger::deadline::Deadline::from_micros(20)).await.unwrap();
        assert_eq!(records.finish_disposal(member, cell.erasure.object_retirement()).await.unwrap().unwrap().end, end);
    }

    async fn publish_erase(ledger: &EraseLedger, writer: &UnitStore, position: u64, units: &[[u8; 32]]) {
        ledger.write_with_kept_totals(writer, OwedEntry {
            after: None, erase_ordinals: Default::default(),
            position, t_e: ERASED, erase_by: ERASE_BY, erased: &[], versions: &[], places: &BTreeSet::new(), units, resolves: &[], rows_owed: false, part_of: None,
            scope: SCOPE.to_vec(), inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
        }, BTreeSet::new()).await.unwrap();
        ledger.publish_and_mark(position, None, rtdb_erase_ledger::erase_ledger::Issued { time: ERASED, ordinals: &BTreeSet::new(), units, resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE }).await.unwrap();
    }

    async fn receipt(cell: &Fixture, position: u64, child_settled: bool) -> ArchivedPurge {
        let (entry, subjects) = erase_ledger::subjects(&cell.store, DOMAIN, DATABASE, position).await.unwrap();
        let issuer = DatabaseId::from_uuid(DATABASE);
        let child = DatabaseId::from_uuid(CHILD);
        let mut members = std::collections::BTreeMap::from([(issuer, MemberDischarge::CoveredThrough(position))]);
        if child_settled {
            members.insert(child, MemberDischarge::ClearAt(position));
        }
        let erased = TimedCut { basis: Cut::new(issuer.0, position), system_time: entry.t_e };
        let databases: Vec<_> = members.keys().copied().collect();
        ArchivedPurge {
            recovery_bucket: entry.recovery_bucket.clone(), erase_ordinals: entry.erase_ordinals.clone(), erased,
            observed: Timestamp(30), target: Timestamp(90), erase_by: entry.erase_by,
            evidence: PurgeEvidence {
                surfaces: StoreSurface::BASE.into_iter().chain(entry.recovery_bucket.as_ref().map(|_| StoreSurface::Replica)).map(|surface| if surface == StoreSurface::Log {
                    rtdb_erase_ledger::purge::destroyed_log_line(erased, [5; 32], [4; 32], &databases, Timestamp(25))
                } else { SurfaceLine {
                    surface, state: match surface {
                        StoreSurface::Objects | StoreSurface::Backups | StoreSurface::Replica => SurfaceState::Punctured,
                        _ => SurfaceState::Deleted,
                    }, deleted: 0, punctured: u64::from(surface == StoreSurface::Objects || surface == StoreSurface::Replica),
                    digest: [3; 32], settled: Some(Timestamp(25)),
                } }).collect(),
                key_posture: [4; 32], databases, audit: [5; 32],
                kept_totals: Default::default(), log_holds: Vec::new(), lost_regions: Vec::new(), erasure_assurance: None, retired: None,
                family_mask_digest: Some(erase_ledger::family_mask_digest(DATABASE, &entry.units, &subjects)),
                durable_settlement: Some(DurableSettlement { members, key_shredded_positions: [position].into() }),
            },
        }
    }

    async fn observed_receipt(cell: &Fixture, position: u64) -> ArchivedPurge {
        let historical = receipt(cell, position, true).await;
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, position);
        let (keys, writer) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        let records = EraseProgressRecords::new(&writer, DOMAIN);
        let original = EraseProgressRecords::new(&cell.store, DOMAIN).evidence(DATABASE, position).await.unwrap().keyrings_digest();
        for fact in [
            EraseProgress::Covered { db: DATABASE.into_bytes(), through: position },
            EraseProgress::Searched { through: position },
            EraseProgress::Settled {
                at_micros: 25, family_mask_digest: historical.evidence.family_mask_digest, answers: BTreeSet::new(),
            },
            EraseProgress::FramesDestroyed { db: DATABASE.into_bytes(), through: position, at_micros: 30 },
            EraseProgress::ImagesRetired { db: DATABASE.into_bytes(), through: position, inventory: [8; 32], keyrings: original, lower: 25, at_micros: 26 },
        ] {
            records.write(DATABASE, position, &fact).await.unwrap();
        }
        keys.publish().await.unwrap();
        historical
    }

    async fn record_child_clear(cell: &Fixture, position: u64, lower: i64) {
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, position);
        let (keys, writer) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        let records = EraseProgressRecords::new(&writer, DOMAIN);
        let digest = EraseProgressRecords::new(&cell.store, DOMAIN).evidence(DATABASE, position).await.unwrap().keyrings_digest();
        for fact in [
            EraseProgress::Covered { db: CHILD.into_bytes(), through: 1 },
            EraseProgress::RewriteClaimed {
                pass: [6; 16], owners: BTreeSet::new(), clear: [CHILD.into_bytes()].into(),
                retired: BTreeSet::new(), staged: BTreeSet::new(),
            },
            EraseProgress::Swept { pass: [6; 16], patched: 0, punctured: 0, sketch_pages: 0, index_sections: 0, lost: false },
            EraseProgress::FramesDestroyed { db: CHILD.into_bytes(), through: 1, at_micros: 30 },
            EraseProgress::ImagesRetired { db: CHILD.into_bytes(), through: 1, inventory: [9; 32], keyrings: digest, lower, at_micros: lower + 1 },
        ] {
            records.write(DATABASE, position, &fact).await.unwrap();
        }
        keys.publish().await.unwrap();
    }

    /// Records what the erase job found, as a pass does.
    async fn record_found(cell: &Fixture, position: u64, facts: &[EraseProgress]) {
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, position);
        let (keys, writer) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        for fact in facts { EraseProgressRecords::new(&writer, DOMAIN).write(DATABASE, position, fact).await.unwrap(); }
        keys.publish().await.unwrap();
    }

    #[tokio::test]
    async fn no_receipt_is_published_over_a_failed_audit_until_a_later_audit_passes() {
        use crate::settlement::ErasureRecords;
        use crate::purge::ErasureState;

        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        ledger.write(&writer, OwedEntry {
            after: None, erase_ordinals: Default::default(), position: 8, t_e: ERASED, erase_by: ERASE_BY,
            erased: &[], versions: &[], places: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![DATABASE],
            inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
        }).await.unwrap();
        ledger.publish_and_mark(8, None, rtdb_erase_ledger::erase_ledger::Issued { time: ERASED, ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE }).await.unwrap();
        let mask = observed_receipt(&cell, 8).await.evidence.family_mask_digest;
        let records = ErasureRecords::new(&cell.store, DOMAIN, DATABASE, cell.erasure.masking_marks());
        let committed = records.committed(8).await.unwrap().unwrap();
        let erased = Cut::new(DATABASE.into_bytes(), 8);
        let live = async || records.state(erased, &committed, |_| 0).await.unwrap();
        let failed = |pass| EraseProgress::AuditFailed { pass, family_mask_digest: mask.unwrap() };
        let passed = |answers: BTreeSet<[u8; 16]>| EraseProgress::Settled { at_micros: 27, family_mask_digest: mask, answers };

        // The audit of a later pass fails between the reading of the settlement and the publication.
        let settled = live().await;
        assert!(matches!(settled, ErasureState::Purged { .. }));
        let answer = records.archive_settled(8, &committed, 0, settled, async {
            record_found(&cell, 8, &[failed([2; 16])]).await;
            Ok(())
        }).await.unwrap();
        assert!(matches!(answer, ErasureState::Pending { .. }), "the newest audit failed");
        assert_eq!(records.published(&committed).await.unwrap(), None);
        assert!(matches!(live().await, ErasureState::Pending { .. }));
        let collector = crate::Collector::over(&cell.erasure, cell.keeper_time());
        assert_eq!(collector.resume_archive(DATABASE, 8, 0).await.unwrap(), crate::ArchiveVisit::Pending);

        // The passing audit of a pass that began before the failure answers nothing.
        record_found(&cell, 8, &[passed([[3; 16]].into())]).await;
        assert!(matches!(live().await, ErasureState::Pending { .. }));
        record_found(&cell, 8, &[passed([[2; 16], [4; 16]].into())]).await;
        assert_eq!(collector.resume_archive(DATABASE, 8, 1).await.unwrap(), crate::ArchiveVisit::Pending, "the old proposal stays withdrawn");
        let answer = records.archive_settled(8, &committed, 0, live().await, async { Ok(()) }).await.unwrap();
        assert!(matches!(answer, ErasureState::Purged { .. }));

        // From now on the answer stays. The ledger entry stays as well, until an audit has passed again.
        record_found(&cell, 8, &[failed([5; 16])]).await;
        assert_eq!(records.published(&committed).await.unwrap(), Some(answer));
        assert_eq!(collector.resume_archive(DATABASE, 8, 2).await.unwrap(), crate::ArchiveVisit::Pending);
        cell.log.time.set(EXPIRED);
        assert_eq!(cell.reclamation().retire_erases(DATABASE).await.unwrap().pending, 1);
    }

    /// Every review of the issuer's erase passed for the fork, so its roots are past its resolution. The files that hold the rows
    /// which the fork wrote itself are rewritten by the pass of the resolution's own entry, which has not run.
    #[tokio::test]
    async fn an_erase_is_purged_only_once_the_resolution_of_each_fork_settled() {
        use crate::settlement::ErasureRecords;
        use crate::purge::ErasureState;

        let (cell, ledger, writer) = retirement_fixture();
        let store = &cell.store;
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        birth_records::write_birth(store, CHILD, DATABASE).await.unwrap();
        lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        publish_erase(&ledger, &writer, 8, &[[1; 32]]).await;
        let _ = observed_receipt(&cell, 8).await;
        record_child_clear(&cell, 8, 25).await;
        let records = ErasureRecords::new(store, DOMAIN, DATABASE, cell.erasure.masking_marks());
        let committed = records.committed(8).await.unwrap().unwrap();
        let state = async || records.state(Cut::new(DATABASE.into_bytes(), 8), &committed, |_| 0).await.unwrap();
        let ErasureState::Purged { observed: before, .. } = state().await else { panic!("a fork that shares the erase resolves nothing") };

        let resolves = [(DATABASE.into_bytes(), 8)];
        let own = EraseLedger::new(Arc::clone(store), store.as_ref().clone(), DOMAIN.into(), CHILD, cell.erasure.masking_marks().cloned());
        own.write(&writer, OwedEntry {
            after: None, erase_ordinals: Default::default(), position: 5, t_e: ERASED,
            erase_by: ERASE_BY, erased: &[], versions: &[], places: &BTreeSet::new(), units: &[[1; 32]], resolves: &resolves,
            rows_owed: false, part_of: None, scope: vec![CHILD], inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
        }).await.unwrap();
        assert!(matches!(state().await, ErasureState::Pending { .. }), "the entry is not acknowledged");
        own.publish_and_mark(5, None, rtdb_erase_ledger::erase_ledger::Issued {
            time: ERASED, ordinals: &BTreeSet::new(), units: &[[1; 32]],
            resolves: &resolves, rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE,
        }).await.unwrap();
        assert!(matches!(state().await, ErasureState::Pending { .. }), "the pass of the entry has not run");

        let (_, subjects) = erase_ledger::subjects(store, DOMAIN, CHILD, 5).await.unwrap();
        let mask = erase_ledger::family_mask_digest(CHILD, &[[1; 32]], &subjects);
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(store), CHILD, 5);
        let (keys, found) = store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        let keyrings = EraseProgressRecords::new(store, DOMAIN).evidence(CHILD, 5).await.unwrap().keyrings_digest();
        let late = before.0 + 40;
        for fact in [
            EraseProgress::Covered { db: CHILD.into_bytes(), through: 5 },
            EraseProgress::Settled { at_micros: late, family_mask_digest: Some(mask), answers: BTreeSet::new() },
            EraseProgress::FramesDestroyed { db: CHILD.into_bytes(), through: 5, at_micros: late },
            EraseProgress::ImagesRetired { db: CHILD.into_bytes(), through: 5, inventory: [8; 32], keyrings, lower: late, at_micros: late + 1 },
        ] {
            EraseProgressRecords::new(&found, DOMAIN).write(CHILD, 5, &fact).await.unwrap();
        }
        keys.publish().await.unwrap();
        assert!(matches!(state().await, ErasureState::Pending { .. }), "no root at or past the entry was searched by unit");
        EraseProgressRecords::new(&found, DOMAIN).write(CHILD, 5, &EraseProgress::Searched { through: 5 }).await.unwrap();
        keys.publish().await.unwrap();
        let ErasureState::Purged { observed, .. } = state().await else { panic!("every entry that names its rows settled") };
        assert_eq!(observed, Timestamp(late + 1), "the receipt is dated by the last of them");
    }

    #[tokio::test]
    async fn a_late_fork_that_nothing_proves_and_that_lives_keeps_the_selector() {
        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        publish_erase(&ledger, &writer, 8, &[[1; 32]]).await;
        let archive = cell.erasure.purge_archive().unwrap();
        let entry = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap();
        archive.prepare(DATABASE, 8, &entry, observed_receipt(&cell, 8).await, 0).await.unwrap();
        archive.publish(DATABASE, 8, &entry).await.unwrap();
        record_child_clear(&cell, 8, 25).await;
        lineage::record_child(&cell.store, DATABASE, Uuid::from_u128(110), rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        cell.log.time.set(EXPIRED);
        assert_eq!(cell.reclamation().retire_erases(DATABASE).await.unwrap().pending, 1);
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());
    }

    /// Unrun. The fork is still listed in the family after its settled end.
    #[tokio::test]
    async fn a_fork_that_joined_after_the_receipt_holds_the_record_until_it_ends_and_no_longer() {
        use rtdb_erase_ledger::settled::{Settled, frontier};

        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        lineage::record_child(&cell.store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        publish_erase(&ledger, &writer, 8, &[[1; 32]]).await;
        let plain = cell.erasure.clone().with_retirement_windows(None);
        let archive = plain.purge_archive().unwrap();
        let entry = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap();
        archive.prepare(DATABASE, 8, &entry, observed_receipt(&cell, 8).await, 0).await.unwrap();
        archive.publish(DATABASE, 8, &entry).await.unwrap();
        record_child_clear(&cell, 8, 25).await;
        end_images(&cell, DATABASE, 8).await;
        settle_disposal(&cell, CHILD, 1).await;
        let late = Uuid::from_u128(110);
        lineage::record_child(&cell.store, DATABASE, late, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        cell.log.time.set(EXPIRED);
        let reviewed = async || {
            Reclamation::over(&plain, cell.keeper_time()).retire_erases(DATABASE).await.unwrap();
            frontier(&cell.store, DOMAIN, DATABASE).await.unwrap()
        };
        assert_eq!(reviewed().await, None, "nothing proves its birth");
        settle_disposal(&cell, late, 1).await;
        assert!(crate::passes::erasure::erase_scope(&plain, DATABASE).await.unwrap().contains(&late));
        assert_eq!(reviewed().await, Some(Settled { through: 8, entries: 1 }));
    }

    /// The review of a fork below a fork reads the entry of the issuer, its own resolution and that of the fork between.
    #[tokio::test]
    async fn the_entries_that_name_a_members_rows_include_the_resolution_of_the_fork_between() {
        let (cell, ledger, writer) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        let leaf = Uuid::from_u128(110);
        lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_child(store, CHILD, leaf, rtdb_lineage::Birth::fork(2, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        publish_erase(&ledger, &writer, 8, &[[1; 32]]).await;
        let entry = erase_ledger::entry(store, DOMAIN, DATABASE, 8).await.unwrap();
        let naming = async |member| crate::Collector::over(&cell.erasure, cell.keeper_time())
            .naming_entries(member, DATABASE, 8, &entry).await.unwrap();
        let resolve = async |member: Uuid, position| {
            EraseLedger::new(Arc::clone(&cell.store), store.clone(), DOMAIN.into(), member, cell.erasure.masking_marks().cloned()).write(&writer, OwedEntry {
                erase_ordinals: Default::default(), position, t_e: ERASED, erase_by: ERASE_BY, erased: &[], versions: &[],
                places: &BTreeSet::new(), units: &[], after: None, resolves: &[(DATABASE.into_bytes(), 8)], rows_owed: false, part_of: None, scope: vec![member],
                inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
            }).await.unwrap();
        };

        assert_eq!(naming(DATABASE).await, Some(vec![(DATABASE, 8)]));
        assert_eq!(naming(leaf).await, None, "a member that has not resolved the erase takes every row as ended");
        resolve(leaf, 5).await;
        assert_eq!(naming(leaf).await, Some(vec![(DATABASE, 8), (leaf, 5)]));
        resolve(CHILD, 3).await;
        assert_eq!(naming(leaf).await, Some(vec![(DATABASE, 8), (leaf, 5), (CHILD, 3)]));
        assert_eq!(naming(CHILD).await, Some(vec![(DATABASE, 8), (CHILD, 3)]), "nothing below a member names its rows");
    }

    /// An erase that left its rows to later entries has them all named only once the last one stands, for the issuer and for a
    /// member, and the parts of a member's own resolution count too.
    #[tokio::test]
    async fn the_entries_that_name_the_rows_of_an_erase_in_parts_are_known_only_with_the_last() {
        let (cell, _, writer) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        let erase = (DATABASE.into_bytes(), 8);
        let write = async |member: Uuid, position, units: &[[u8; 32]], resolves: &[([u8; 16], u64)], rows_owed, part_of| {
            EraseLedger::new(Arc::clone(&cell.store), store.clone(), DOMAIN.into(), member, cell.erasure.masking_marks().cloned()).write(&writer, OwedEntry {
                erase_ordinals: Default::default(), position, t_e: ERASED, erase_by: ERASE_BY, erased: &[], versions: &[],
                places: &BTreeSet::new(), units, after: None, resolves, rows_owed, part_of, scope: vec![member],
                inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
            }).await.unwrap();
            // The next entry of a ledger is written only once the mark accounts for this one.
            EraseLedger::new(Arc::clone(&cell.store), store.clone(), DOMAIN.into(), member, cell.erasure.masking_marks().cloned())
                .publish_and_mark(position, None, rtdb_erase_ledger::erase_ledger::Issued {
                    time: ERASED, ordinals: &BTreeSet::new(), units, resolves, rows_owed,
                    part_of, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE,
                }).await.unwrap();
        };
        write(DATABASE, 8, &[[1; 32]], &[], true, None).await;
        let entry = erase_ledger::entry(store, DOMAIN, DATABASE, 8).await.unwrap();
        let naming = async |member| crate::Collector::over(&cell.erasure, cell.keeper_time())
            .naming_entries(member, DATABASE, 8, &entry).await.unwrap();
        assert_eq!(naming(DATABASE).await, None);
        write(DATABASE, 9, &[], &[], false, Some(erase)).await;
        write(CHILD, 4, &[], &[], false, Some(erase)).await;
        write(CHILD, 5, &[[1; 32]], &[erase], false, None).await;
        assert_eq!((naming(DATABASE).await, naming(CHILD).await), (None, None), "the issuer still owes rows");
        write(DATABASE, 10, &[[1; 32]], &[erase], false, None).await;
        assert_eq!(naming(DATABASE).await, Some(vec![(DATABASE, 8), (DATABASE, 9), (DATABASE, 10)]));
        assert_eq!(naming(CHILD).await, Some(vec![(DATABASE, 8), (DATABASE, 9), (DATABASE, 10), (CHILD, 4), (CHILD, 5)]));
    }

    /// A birth attempt outlived its fork edge. Its parent is dropped and swept, and then it asks for the link. The parent's
    /// masking mark still names the erase, so a fork without the entry could not be read, and one that missed an older
    /// entry would show the erased row.
    #[tokio::test]
    async fn a_fork_is_linked_before_the_sweep_and_keeps_the_ledger_or_after_it_and_is_refused() {
        for early in [true, false] {
            let (cell, ledger, _) = retirement_fixture();
            let store = cell.store.as_ref();
            birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
            for position in [4, 8] {
                let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, position);
                let (keys, writer) = store.clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
                publish_erase(&ledger, &writer, position, &[[1; 32]]).await;
                keys.publish().await.unwrap();
            }
            let link = || lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default());
            if early { link().await.unwrap(); }

            // Both erases have their last word, so only a reader keeps the ledger.
            for position in [4, 8] { give_up_proof(&cell, DATABASE, position).await; }
            CollectionRecords::new(store).write_tombstone(DATABASE, None, DisposalEnd::Dropped { end: 9 }).await.unwrap();
            let reclamation = cell.reclamation();
            let mut family = super::super::Reachability::of(&reclamation, DATABASE).await.unwrap();
            let swept = reclamation.sweep_disposed(&mut family, DATABASE).await.unwrap();
            let left = erase_ledger::stored_positions(store, DOMAIN, DATABASE).await.unwrap();
            if early {
                assert!(!swept.gone);
                assert_eq!(left, [4, 8], "the linked fork still reads both erases");
            } else {
                assert_eq!(left, Vec::<u64>::new());
                // The attempt took its reference before the sweep. This fixture stores no catalog page for one to name.
                lineage::reference_birth_root(store, DATABASE, CHILD, 1, [7; 32]).await.unwrap();
                let refused = link().await.unwrap_err();
                assert_eq!(refused.code, rtdb_unit_contract::errors::LINEAGE_UNLINKED);
                assert!(!lineage::has_child(store, DATABASE, CHILD).await.unwrap());
                assert!(lineage::refuse_birth(store, DATABASE, CHILD).await.unwrap(), "nothing keeps the parent's catalog for it");
            }
        }
    }

    async fn erase_at(cell: &Fixture, ledger: &EraseLedger, issuer: Uuid, position: u64) {
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), issuer, position);
        let (keys, writer) = cell.store.as_ref().clone()
            .confined_to(rtdb_keys::names::LineageId(issuer.into_bytes())).publication(tag.clone());
        publish_erase(ledger, &writer, position, &[[position as u8; 32]]).await;
        keys.publish().await.unwrap();
        tag.release_all().await.unwrap();
    }

    /// Stores that the erase at `position` can not be proved, so that the disposal of its issuer waits for it no longer.
    async fn give_up_proof(cell: &Fixture, issuer: Uuid, position: u64) {
        let records = crate::settlement::ErasureRecords::new(&cell.store, DOMAIN, issuer, cell.erasure.masking_marks());
        let committed = records.committed(position).await.unwrap().unwrap();
        records.record_unproven(&committed, [rtdb_erase_ledger::purge::MissingLine::Audit].into(), 0).await.unwrap();
    }

    async fn lose_entry(cell: &Fixture, issuer: Uuid, position: u64) {
        cell.raw.remove(&ObjectKey::new(format!("data/{DOMAIN}/erase-ledger/{}/{position:016x}", issuer.simple())).unwrap()).await;
    }

    fn ledger_shorts(cell: &Fixture) -> usize { cell.incidents.count(rtdb_reclaim::physical::LEDGER_SHORT_TOTAL) }

    /// The entry of the erase at 4 is gone from a live database, so nothing names that erase. A patch that its job claimed was
    /// then taken as finished and deleted. Now it stays, every other object still goes, and each pass says so.
    #[tokio::test]
    async fn a_live_ledger_that_lost_an_entry_keeps_what_its_erase_jobs_claimed_and_says_so_in_every_pass() {
        use rtdb_unit_store::publication::claims::Claimant;

        let (cell, ledger, _) = retirement_fixture();
        cell.create(DATABASE).await;
        for position in [4, 8] { erase_at(&cell, &ledger, DATABASE, position).await; }
        let records = CollectionRecords::new(&cell.store);
        let object = |name: &str| ObjectKey::new(format!("~objects/{}/{name}", DATABASE.simple())).unwrap();
        let claim = async |name: &str, issuer, position| {
            let key = object(name);
            cell.publish_unit(DATABASE, DATABASE, &key, Bytes::from_static(b"patch")).await;
            records.claim(DATABASE, Claimant::EraseJob { issuer, position, expires: 0 }, None, key.clone()).await.unwrap();
            key
        };
        let collect = async || {
            cell.reclamation().collect_after_head(DATABASE, false, None).await.unwrap()
        };
        let patch = claim("patch", DATABASE, 4).await;
        let first = claim("first", CHILD, 1).await;
        collect().await;
        assert!(cell.raw.holds(&patch).await, "its erase is active");
        assert!(!cell.raw.holds(&first).await, "the ledger of its issuer names no erase");
        assert_eq!(ledger_shorts(&cell), 0);

        lose_entry(&cell, DATABASE, 4).await;
        let second = claim("second", CHILD, 1).await;
        for _ in 0..2 {
            let before = ledger_shorts(&cell);
            collect().await;
            assert!(cell.raw.holds(&patch).await, "nothing says that its erase finished");
            assert!(ledger_shorts(&cell) > before);
        }
        assert!(!cell.raw.holds(&second).await, "the gap holds nothing else");

        // Nothing is claimed any more, and the pass over the live database still finds the gap.
        records.release_claims(DATABASE, &records.claims(DATABASE).await.unwrap()[&patch]).await.unwrap();
        let before = ledger_shorts(&cell);
        let refused = cell.reclamation().collect_db(DATABASE).await.unwrap_err();
        assert_eq!(refused.code, rtdb_erase_ledger::errors::ERASE_LEDGER, "the retirement of erases refuses it too");
        assert!(ledger_shorts(&cell) > before);
    }

    /// The writer that found the loss may be gone. Each pass names the erase and the living descendants, also after a later
    /// erase was entered, and asks for the next pass. It ends when a writer found the entry again.
    #[tokio::test]
    async fn a_silent_ledger_is_told_in_every_pass_until_its_entry_is_back() {
        use rtdb_unit_store::lineage::lost_mark::{LostMark, Outcome};

        let (cell, ledger, _) = retirement_fixture();
        cell.create(DATABASE).await;
        let store = cell.store.as_ref();
        let [living, disposed] = [111, 112].map(Uuid::from_u128);
        for child in [living, disposed] {
            lineage::record_child(store, DATABASE, child, rtdb_lineage::Birth::fork(9, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        }
        CollectionRecords::new(store).write_tombstone(disposed, None, DisposalEnd::Dropped { end: 9 }).await.unwrap();
        let told = || cell.incidents.count(rtdb_reclaim::physical::LEDGER_SILENT_TOTAL);
        let pass = async || cell.reclamation().collect_db(DATABASE).await.unwrap();
        pass().await;
        assert_eq!(told(), 0);

        let lost = silent_at(4);
        lost.record(store).await.unwrap();
        for seen in 1..=2 {
            assert!(pass().await.revisit.is_some(), "the next pass is asked for");
            assert_eq!(told(), seen);
        }
        assert_eq!(CollectionRecords::new(store).living_descendants(DATABASE).await.unwrap(), [living]);

        erase_at(&cell, &ledger, DATABASE, 8).await;
        assert!(cell.erasure.raise_silent_ledger(DATABASE).await.unwrap(), "the descendants still miss the older erase");
        LostMark { newest_entry: Some(4), outcome: Outcome::Restored { erase: Some(4) }, ..lost }.record(store).await.unwrap();
        assert!(!cell.erasure.raise_silent_ledger(DATABASE).await.unwrap());
        assert_eq!(told(), 3);
    }

    fn silent_at(erase: u64) -> rtdb_unit_store::lineage::lost_mark::LostMark {
        rtdb_unit_store::lineage::lost_mark::LostMark {
            database: DATABASE, writer_epoch: 1, told_through: 7, owed: None, newest_entry: None, retired: None, silent: Some(erase),
            outcome: rtdb_unit_store::lineage::lost_mark::Outcome::Undecided,
        }
    }

    /// The disposal of the database deletes its ledger, and no descendant is left that could show a row of it.
    #[tokio::test]
    async fn a_silent_ledger_is_told_until_the_sweep_of_a_disposal_may_have_begun() {
        let (cell, _, _) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        silent_at(4).record(store).await.unwrap();
        CollectionRecords::new(store).write_tombstone(DATABASE, None, DisposalEnd::Dropped { end: 9 }).await.unwrap();
        lineage::close_to_readers(store, DATABASE).await.unwrap();
        assert!(cell.erasure.raise_silent_ledger(DATABASE).await.unwrap(), "a linked fork still reads the ledger");
        assert!(lineage::forget_child(store, DATABASE, CHILD).await.unwrap());
        assert!(!cell.erasure.raise_silent_ledger(DATABASE).await.unwrap());
        assert_eq!(cell.incidents.count(rtdb_reclaim::physical::LEDGER_SILENT_TOTAL), 1);
    }

    #[tokio::test]
    async fn a_silent_ledger_is_told_also_where_its_descendants_cannot_be_listed() {
        use rtdb_unit_store::passthrough::{Passthrough, Register};

        let (cell, _, _) = retirement_fixture();
        let store = cell.store.as_ref();
        lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        silent_at(4).record(store).await.unwrap();
        let page = Passthrough::register_entry(Register::Lineage, &format!("{}/history/head", CHILD.simple())).unwrap();
        store.create(page.key(), Bytes::from_static(b"no page of edges")).await.unwrap();
        assert!(CollectionRecords::new(store).living_descendants(DATABASE).await.is_err());
        assert!(cell.erasure.raise_silent_ledger(DATABASE).await.unwrap());
        assert_eq!(cell.incidents.count(rtdb_reclaim::physical::LEDGER_SILENT_TOTAL), 1);
    }

    /// A missing entry is a loss until a disposal sweep may have deleted it. Neither the closed register nor the admission
    /// says that alone: relatives read the ledger of a database closed to readers, and a loss is admitted while forks live.
    #[tokio::test]
    async fn a_missing_entry_is_a_loss_until_the_sweep_of_a_disposal_may_have_begun() {
        for admitted_first in [true, false] {
            let (cell, ledger, _) = retirement_fixture();
            let store = cell.store.as_ref();
            birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
            for position in [4, 8] { erase_at(&cell, &ledger, DATABASE, position).await; }
            lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
            let short = async || cell.erasure.active_erases(DATABASE).await.unwrap().short.is_some();
            assert!(!short().await);
            lose_entry(&cell, DATABASE, 4).await;
            assert!(short().await);

            let admit = async || CollectionRecords::new(store).write_tombstone(DATABASE, None, DisposalEnd::Dropped { end: 9 }).await.unwrap();
            if admitted_first { admit().await; }
            assert!(short().await, "a linked fork still reads the ledger");
            lineage::close_to_readers(store, DATABASE).await.unwrap();
            assert!(short().await, "a closed database keeps the readers that it has");
            assert!(lineage::forget_child(store, DATABASE, CHILD).await.unwrap());
            if !admitted_first {
                assert!(short().await, "no disposal was admitted, so none has deleted anything");
                admit().await;
            }
            let raised = ledger_shorts(&cell);
            assert!(!short().await, "the sweep may have deleted the entry");
            assert_eq!(ledger_shorts(&cell), raised);
        }
    }

    /// An erase job stops before its first upload and wakes after its database was swept. Nobody lists its writes any more, so
    /// each is refused. While a fork is linked, the same job still stores what that fork reads.
    #[tokio::test]
    async fn an_erase_job_that_wakes_after_the_sweep_of_its_database_stores_nothing() {
        use rtdb_unit_contract::errors::CLAIMS_CLOSED;
        use rtdb_unit_store::publication::{UploadTag, claims::Claimant};
        use crate::progress::{EraseProgress, EraseProgressRecords};

        for linked in [true, false] {
            let (cell, ledger, _) = retirement_fixture();
            let store = cell.store.as_ref();
            birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
            erase_at(&cell, &ledger, DATABASE, 4).await;
            if linked { lineage::record_child(store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap(); }
            let records = CollectionRecords::new(store);
            records.write_tombstone(DATABASE, None, DisposalEnd::Dropped { end: 9 }).await.unwrap();
            give_up_proof(&cell, DATABASE, 4).await;
            let reclamation = cell.reclamation();
            let mut family = super::super::Reachability::of(&reclamation, DATABASE).await.unwrap();
            let swept = reclamation.sweep_disposed(&mut family, DATABASE).await.unwrap();
            assert!(!linked || !swept.gone);

            let patch = ObjectKey::new(format!("~objects/{}/late-patch", DATABASE.simple())).unwrap();
            let job = Claimant::EraseJob { issuer: DATABASE, position: 4, expires: 0 };
            let claimed = records.claim(DATABASE, job, None, patch).await.map(drop).map_err(|refused| refused.code);
            let tag = UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 4);
            let (_keys, writer) = store.clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
            let recorded = EraseProgressRecords::new(&writer, DOMAIN)
                .write(DATABASE, 4, &EraseProgress::Landed { landing: "late".to_owned() }).await.map_err(|refused| refused.code);
            let marked = erase_ledger::record_punctured(&writer, DOMAIN, DATABASE, 4).await.map_err(|refused| refused.code);
            let expected = if linked { Ok(()) } else { Err(CLAIMS_CLOSED) };
            assert_eq!([claimed, recorded, marked], [expected.clone(), expected.clone(), expected], "linked: {linked}");
        }
    }

    /// The issuer ended before a pass covered it, so its erase can never be proved. The ledger goes only once a record says which
    /// line has no proof, and a relative reads that record afterwards. Until the cut of the loss is recorded, or while
    /// the lost region that the family came from is not stated destroyed, the erase stays pending, however late it is.
    #[tokio::test]
    async fn the_ledger_of_an_ended_issuer_goes_only_after_the_last_word_on_its_erase() {
        use crate::settlement::{ErasureRecords, KeptErase};
        use crate::purge::ErasureState;
        use rtdb_erase_ledger::purge::MissingLine;

        for (held, imported) in [(false, false), (true, false), (false, true)] {
            let (cell, ledger, writer) = retirement_fixture();
            let store = cell.store.as_ref();
            if imported {
                let lost = rtdb_recovery_proof::replaced::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(17), Timestamp(17)).unwrap();
                let region = rtdb_recovery_proof::replaced::ReplacedRegions::default().followed_by(lost).unwrap();
                birth_records::inherit_birth(store, DATABASE, Uuid::from_u128(0xf0), &region).await.unwrap();
            } else {
                birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
            }
            ledger.write(&writer, OwedEntry {
                after: None, erase_ordinals: [0].into(), position: 4, t_e: ERASED, erase_by: ERASE_BY,
                erased: &[], versions: &[], places: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![DATABASE],
                inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
            }).await.unwrap();
            ledger.publish_and_mark(4, None, rtdb_erase_ledger::erase_ledger::Issued { time: ERASED, ordinals: &[0].into(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE }).await.unwrap();
            let ending = if held { DisposalEnd::DeclaredLoss } else { DisposalEnd::Unborn };
            CollectionRecords::new(store).write_tombstone(DATABASE, None, ending).await.unwrap();
            cell.log.time.set(ERASE_BY.0 + 1);

            let reclamation = cell.reclamation();
            let mut family = super::super::Reachability::of(&reclamation, DATABASE).await.unwrap();
            for _ in 0..3 { reclamation.sweep_disposed(&mut family, DATABASE).await.unwrap(); }
            let left = erase_ledger::stored_positions(store, DOMAIN, DATABASE).await.unwrap();
            let kept = ErasureRecords::new(&cell.store, DOMAIN, DATABASE, cell.erasure.masking_marks()).kept(4).await.unwrap().unwrap();
            if held || imported {
                assert_eq!(left, [4], "no deadline ends the wait for a cut, or for a region that nobody stated destroyed");
                assert!(matches!(kept, KeptErase::Entry(_)));
                continue;
            }
            assert_eq!(left, Vec::<u64>::new());
            let KeptErase::Unproven(last) = kept else { panic!("neither pending nor purged") };
            assert_eq!(last.erase_ordinals, [0].into());
            let ErasureState::Unproven { erased, erase_by, missing, .. } = last.state else { panic!("the record says so") };
            assert_eq!((erased.basis.position(), erase_by), (4, ERASE_BY));
            assert!(missing.contains(&MissingLine::Files { database: DatabaseId::from_uuid(DATABASE) }), "{missing:?}");
        }
    }

    /// Unrun. The erase settled and nobody asked for its status before the database ended. The disposal publishes the receipt itself,
    /// before the ledger goes.
    #[tokio::test]
    async fn a_disposal_publishes_the_receipt_that_nobody_asked_for() {
        use crate::settlement::{ErasureRecords, KeptErase};
        use crate::purge::ErasureState;

        let (cell, ledger, writer) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        ledger.write(&writer, OwedEntry {
            after: None, erase_ordinals: [0].into(), position: 8, t_e: ERASED, erase_by: ERASE_BY,
            erased: &[], versions: &[], places: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![DATABASE],
            inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
        }).await.unwrap();
        ledger.publish_and_mark(8, None, rtdb_erase_ledger::erase_ledger::Issued { time: ERASED, ordinals: &[0].into(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE }).await.unwrap();
        let _ = observed_receipt(&cell, 8).await;
        let records = ErasureRecords::new(&cell.store, DOMAIN, DATABASE, cell.erasure.masking_marks());
        assert!(matches!(records.kept(8).await.unwrap(), Some(KeptErase::Entry(_))), "nobody asked, so no receipt stands");

        CollectionRecords::new(store).write_tombstone(DATABASE, None, DisposalEnd::Unborn).await.unwrap();
        let reclamation = cell.reclamation();
        let mut family = super::super::Reachability::of(&reclamation, DATABASE).await.unwrap();
        for _ in 0..3 { reclamation.sweep_disposed(&mut family, DATABASE).await.unwrap(); }
        assert_eq!(erase_ledger::stored_positions(store, DOMAIN, DATABASE).await.unwrap(), Vec::<u64>::new());
        let Some(KeptErase::Receipt(last)) = records.kept(8).await.unwrap() else { panic!("the receipt outlives the ledger") };
        assert_eq!(last.erase_ordinals, [0].into());
        assert!(matches!(last.state, ErasureState::Purged { erased, .. } if erased.basis.position() == 8));
    }

    /// A relative publishes a root over files of an older mask after the last word on an erase of its ended ancestor. Whoever asks
    /// is told so, until the relative is gone. A root that it owes between the judgement and the word keeps the erase waiting.
    #[tokio::test]
    async fn a_root_that_a_relative_owes_after_the_last_word_is_told_beside_it() {
        use crate::settlement::{ErasureRecords, KeptErase};
        use rtdb_erase_ledger::purge_archive::GaveUp;
        use crate::purge::ErasureState;
        use rtdb_erase_ledger::purge::MissingLine;

        let (cell, ledger, _) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        erase_at(&cell, &ledger, DATABASE, 4).await;
        let records = ErasureRecords::new(&cell.store, DOMAIN, DATABASE, cell.erasure.masking_marks());
        let may_remain = async || match records.kept(4).await.unwrap().unwrap() {
            KeptErase::Unproven(last) => match last.state {
                ErasureState::Unproven { may_remain, .. } => may_remain.into_keys().collect::<Vec<_>>(),
                _ => panic!("the record says so"),
            },
            _ => panic!("neither pending nor purged"),
        };
        let committed = records.committed(4).await.unwrap().unwrap();
        let missing = || BTreeSet::from([MissingLine::Audit]);

        let judged = records.debts(&committed).await.unwrap();
        cell.erasure.owe_root(DATABASE, CHILD, (6, [6; 32]), None).await.unwrap();
        assert_eq!(records.record_unproven(&committed, missing(), judged).await.unwrap(), Some(GaveUp::OwedSince));
        assert!(!records.has_last_word(4).await.unwrap());

        let judged = records.debts(&committed).await.unwrap();
        assert_eq!(records.record_unproven(&committed, missing(), judged).await.unwrap(), Some(GaveUp::GivenUp));
        assert!(may_remain().await.is_empty(), "the word was judged with that root");
        cell.erasure.owe_root(DATABASE, CHILD, (9, [9; 32]), None).await.unwrap();
        assert_eq!(may_remain().await, [DatabaseId::from_uuid(CHILD)]);

        record_found(&cell, 4, &[EraseProgress::RootsJudged { db: CHILD.into_bytes(), roots: [(6, [6; 32]), (9, [9; 32])].into(), at_micros: 27 }]).await;
        assert!(may_remain().await.is_empty(), "an audit found the roots clean");
    }

    /// Unrun. A pass gave the receipt up and stopped before it stored the record. The next pass finds that and stores the record.
    /// A root that a relative owes since keeps the erase pending until an audit judged it.
    #[tokio::test]
    async fn a_pass_that_stopped_after_it_gave_a_receipt_up_is_followed_by_the_record() {
        use crate::settlement::{ErasureRecords, KeptErase};
        use rtdb_erase_ledger::purge_archive::GaveUp;
        use crate::purge::ErasureState;

        for owed_since in [false, true] {
            let (cell, ledger, writer) = retirement_fixture();
            let store = cell.store.as_ref();
            birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
            ledger.write(&writer, OwedEntry {
                after: None, erase_ordinals: [0].into(), position: 4, t_e: ERASED, erase_by: ERASE_BY,
                erased: &[], versions: &[], places: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![DATABASE],
                inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
            }).await.unwrap();
            ledger.publish_and_mark(4, None, rtdb_erase_ledger::erase_ledger::Issued { time: ERASED, ordinals: &[0].into(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE }).await.unwrap();
            CollectionRecords::new(store).write_tombstone(DATABASE, None, DisposalEnd::Unborn).await.unwrap();
            cell.log.time.set(ERASE_BY.0 + 1);

            assert_eq!(cell.erasure.purge_archive().unwrap().give_up(DATABASE, 4, 0).await.unwrap(), GaveUp::GivenUp);
            let records = ErasureRecords::new(&cell.store, DOMAIN, DATABASE, cell.erasure.masking_marks());
            assert!(!records.has_last_word(4).await.unwrap(), "the pass stopped here");
            if owed_since { cell.erasure.owe_root(DATABASE, CHILD, (6, [6; 32]), None).await.unwrap(); }

            let reclamation = cell.reclamation();
            let mut family = super::super::Reachability::of(&reclamation, DATABASE).await.unwrap();
            for _ in 0..3 { reclamation.sweep_disposed(&mut family, DATABASE).await.unwrap(); }
            if owed_since {
                assert_eq!(erase_ledger::stored_positions(store, DOMAIN, DATABASE).await.unwrap(), [4]);
                assert!(!records.has_last_word(4).await.unwrap(), "the relative can hold what the erase covers");
                record_found(&cell, 4, &[EraseProgress::RootsJudged { db: CHILD.into_bytes(), roots: [(6, [6; 32])].into(), at_micros: 27 }]).await;
                for _ in 0..3 { reclamation.sweep_disposed(&mut family, DATABASE).await.unwrap(); }
            }
            assert_eq!(erase_ledger::stored_positions(store, DOMAIN, DATABASE).await.unwrap(), Vec::<u64>::new());
            let Some(KeptErase::Unproven(last)) = records.kept(4).await.unwrap() else { panic!("neither pending nor purged") };
            let ErasureState::Unproven { may_remain, .. } = last.state else { panic!("the record says so") };
            assert!(may_remain.is_empty());
        }
    }

    /// The sweep stopped after the first entry. The next pass finds a shorter ledger under the mark, and it goes on.
    #[tokio::test]
    async fn a_disposal_that_stopped_inside_the_ledger_finishes_without_an_incident() {
        let (cell, ledger, _) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        for position in [4, 8] { erase_at(&cell, &ledger, DATABASE, position).await; }
        CollectionRecords::new(store).write_tombstone(DATABASE, None, DisposalEnd::Dropped { end: 9 }).await.unwrap();
        for position in [4, 8] { give_up_proof(&cell, DATABASE, position).await; }
        assert!(lineage::close_to_children(store, DATABASE).await.unwrap());
        lose_entry(&cell, DATABASE, 4).await;

        let active = cell.erasure.active_erases(DATABASE).await.unwrap();
        assert_eq!((active.listed.to_vec(), active.short.is_none()), (vec![8], true));
        let reclamation = cell.reclamation();
        let mut family = super::super::Reachability::of(&reclamation, DATABASE).await.unwrap();
        for _ in 0..2 { reclamation.sweep_disposed(&mut family, DATABASE).await.unwrap(); }
        assert_eq!(erase_ledger::stored_positions(store, DOMAIN, DATABASE).await.unwrap(), Vec::<u64>::new());

        // The id is spent before the admission is forgotten, and the mark still counts two entries.
        assert!(lineage::spend(store, DATABASE).await.unwrap());
        let records = CollectionRecords::new(store);
        records.forget_tombstones(records.tombstones(DATABASE).await.unwrap()).await.unwrap();
        assert!(!records.disposal_admitted(DATABASE).await.unwrap());
        assert!(cell.erasure.active_erases(DATABASE).await.unwrap().short.is_none());
        assert_eq!(ledger_shorts(&cell), 0);
    }

    /// A fork from before the loss reads the erases of the successor. The only entry is gone, so the ledger lists none, and
    /// the disposal of the successor would have ended the link of the fork.
    #[tokio::test]
    async fn a_lost_entry_beside_a_loss_keeps_the_dropped_successor() {
        let (cell, _, _) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        let fork = Uuid::from_u128(110);
        lineage::record_child(store, DATABASE, fork, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_loss(store, DATABASE, CHILD, 2, None, rtdb_lineage::BornOn::default()).await.unwrap();
        let ledger = EraseLedger::new(Arc::clone(&cell.store), store.clone(), DOMAIN.into(), CHILD, cell.erasure.masking_marks().cloned());
        let reclamation = cell.reclamation();
        assert!(!reclamation.owes_beside_loss(CHILD).await.unwrap());
        erase_at(&cell, &ledger, CHILD, 8).await;
        assert!(reclamation.owes_beside_loss(CHILD).await.unwrap());
        assert_eq!(ledger_shorts(&cell), 0);
        lose_entry(&cell, CHILD, 8).await;
        assert!(reclamation.owes_beside_loss(CHILD).await.unwrap());
        assert_eq!(ledger_shorts(&cell), 1);
    }

    /// Unrun. The mark of the successor is gone and its entry stands. The wait ends with the fork.
    #[tokio::test]
    async fn a_lost_mark_beside_a_loss_keeps_the_dropped_successor_until_the_fork_ends() {
        let (cell, _, _) = retirement_fixture();
        let store = cell.store.as_ref();
        birth_records::write_birth(store, DATABASE, DATABASE).await.unwrap();
        let fork = Uuid::from_u128(110);
        lineage::record_child(store, DATABASE, fork, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_loss(store, DATABASE, CHILD, 2, None, rtdb_lineage::BornOn::default()).await.unwrap();
        // Its mark stands in registers that this cell does not find any more.
        let gone = MaskingMarks::new(rtdb_store::register::RegisterStore::in_memory(), DOMAIN.into(),
            Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
        let ledger = EraseLedger::new(Arc::clone(&cell.store), store.clone(), DOMAIN.into(), CHILD, Some(gone));
        erase_at(&cell, &ledger, CHILD, 8).await;

        let reclamation = cell.reclamation();
        assert!(reclamation.owes_beside_loss(CHILD).await.unwrap());
        assert_eq!(ledger_shorts(&cell), 1);
        lineage::forget_child(store, DATABASE, fork).await.unwrap();
        assert!(!reclamation.owes_beside_loss(CHILD).await.unwrap(), "nobody reads it beside the loss");
    }

    /// Unrun. No disposal is admitted while the mark can still rise. A database that was never born has none.
    #[tokio::test]
    async fn no_disposal_is_admitted_over_a_mark_that_the_end_left_open() {
        let (cell, _, _) = retirement_fixture();
        let records = CollectionRecords::new(cell.store.as_ref());
        for ending in [DisposalEnd::Dropped { end: 9 }, DisposalEnd::UnsealedFork { end: 9 }, DisposalEnd::DeclaredLoss] {
            let refused = cell.reclamation().record_disposal(CHILD, ending, true).await.unwrap_err();
            assert_eq!(refused.code, rtdb_gc::errors::UNCERTIFIED_COVERAGE, "{ending:?}");
            assert!(!records.has_final_retirement(CHILD).await.unwrap(), "{ending:?}");
        }
        cell.reclamation().record_disposal(CHILD, DisposalEnd::Unborn, true).await.unwrap();
    }

    /// Unrun. Without the policy that forgets, the same review raises the record and removes nothing.
    #[tokio::test]
    async fn the_ledger_is_settled_through_the_reviewed_erase_and_keeps_its_entry() {
        use rtdb_erase_ledger::settled::{Settled, frontier};

        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        lineage::record_child(&cell.store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        publish_erase(&ledger, &writer, 8, &[[1; 32]]).await;
        let plain = cell.erasure.clone().with_retirement_windows(None);
        let review = async || Reclamation::over(&plain, cell.keeper_time()).retire_erases(DATABASE).await.unwrap();
        cell.log.time.set(EXPIRED);
        assert_eq!(review().await, Collected::default());
        assert_eq!(frontier(&cell.store, DOMAIN, DATABASE).await.unwrap(), None, "no receipt is archived");

        let archive = plain.purge_archive().unwrap();
        let entry = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap();
        archive.prepare(DATABASE, 8, &entry, observed_receipt(&cell, 8).await, 0).await.unwrap();
        archive.publish(DATABASE, 8, &entry).await.unwrap();
        record_child_clear(&cell, 8, 25).await;
        end_images(&cell, DATABASE, 8).await;
        assert_eq!(review().await, Collected::default());
        assert_eq!(frontier(&cell.store, DOMAIN, DATABASE).await.unwrap(), None, "nobody can say what the fork keeps");

        settle_disposal(&cell, CHILD, 1).await;
        assert_eq!(review().await, Collected::default());
        assert_eq!(frontier(&cell.store, DOMAIN, DATABASE).await.unwrap(), Some(Settled { through: 8, entries: 1 }));
        assert_eq!(erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap().units, entry.units);
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_missing_entry_needs_the_issuers_own_settled_disposal() {
        let (cell, _, _) = retirement_fixture();
        let log = cell.keeper_time();
        let collector = crate::Collector::over(&cell.erasure, cell.keeper_time());
        let records = CollectionRecords::new(&cell.store);
        let deadline = rtdb_reclaim_ledger::deadline::Deadline::from_micros(20);
        cell.log.time.set(EXPIRED);
        records.prepare_declared_loss_completion(CHILD, 7, deadline).await.unwrap();
        assert!(records.finish_disposal(CHILD, cell.erasure.object_retirement()).await.unwrap().is_some());
        assert!(collector.review_frames(&*log, CHILD, DATABASE, 4).await.is_err());
        let until = rtdb_reclaim_ledger::deadline::Deadline::from_micros(EXPIRED * 2);
        records.prepare_declared_loss_completion(DATABASE, 7, until).await.unwrap();
        assert!(collector.review_images(CHILD, DATABASE, 4).await.is_err());
        assert!(records.finish_disposal(DATABASE, cell.erasure.object_retirement()).await.unwrap().is_some());
        assert!(collector.review_frames(&*log, CHILD, DATABASE, 4).await.is_err());
        cell.log.time.set(EXPIRED * 3);
        assert_eq!(collector.review_frames(&*log, CHILD, DATABASE, 4).await.unwrap(), crate::Standing::Settled);
        assert_eq!(collector.review_images(CHILD, DATABASE, 4).await.unwrap(), crate::Standing::Settled);
    }

    #[tokio::test]
    async fn a_listed_erase_without_an_issuer_root_waits_for_exact_disposal_and_lease() {
        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        publish_erase(&ledger, &writer, 4, &[[1; 32]]).await;
        let records = CollectionRecords::new(&cell.store);
        let run = || crate::Collector::over(&cell.erasure, cell.keeper_time());
        cell.log.time.set(EXPIRED);
        assert!(run().run_erasures(DATABASE).await.is_err());
        let until = rtdb_reclaim_ledger::deadline::Deadline::from_micros(EXPIRED * 2);
        records.prepare_declared_loss_completion(DATABASE, 7, until).await.unwrap();
        assert!(run().run_erasures(DATABASE).await.is_err());
        assert!(records.finish_disposal(DATABASE, cell.erasure.object_retirement()).await.unwrap().is_some());
        assert!(run().run_erasures(DATABASE).await.is_err());
        cell.log.time.set(EXPIRED * 3);
        assert!(run().run_erasures(DATABASE).await.unwrap().is_empty());
    }

    /// The receipt of the disposal takes the birth record. A create attempt that was stopped can write it again, and the
    /// family has a key then.
    #[tokio::test]
    async fn the_settled_disposal_of_an_issuer_with_a_birth_record_ends_the_root_that_its_erase_waits_for() {
        let (cell, ledger, writer) = retirement_fixture();
        for position in [4, 8] { publish_erase(&ledger, &writer, position, &[[1; 32]]).await; }
        record_found(&cell, 8, &[EraseProgress::RootOwed { db: DATABASE.into_bytes(), at: 6, root: [6; 32] }]).await;
        let evidence = async |position: u64| EraseProgressRecords::new(&cell.store, DOMAIN).evidence(DATABASE, position).await.unwrap();
        let run = || crate::Collector::over(&cell.erasure, cell.keeper_time());
        assert!(evidence(8).await.owes_a_root());

        let records = CollectionRecords::new(&cell.store);
        records.prepare_declared_loss_completion(DATABASE, 9, rtdb_reclaim_ledger::deadline::Deadline::from_micros(EXPIRED)).await.unwrap();
        let leases = records.finish_disposal(DATABASE, cell.erasure.object_retirement()).await.unwrap().unwrap().lease_deadline;
        cell.log.time.set(leases.as_micros() + 1);
        assert!(run().run_erasures(DATABASE).await.unwrap().is_empty());
        assert!(evidence(8).await.disposed.is_empty(), "no family is left to seal a record for");

        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        let early = run().run_erasures(DATABASE).await.unwrap_err();
        assert_eq!(early.code, rtdb_log::errors::LOG_UNAVAILABLE, "a write of the cut-off writer can still land: {early:?}");
        assert!(evidence(8).await.owes_a_root());

        cell.log.time.set(leases.after_late_writes().unwrap().as_micros() + 1);
        assert!(run().run_erasures(DATABASE).await.unwrap().is_empty());
        let settled = evidence(8).await;
        assert!(!settled.owes_a_root());
        assert_eq!(settled.disposed, [(DATABASE.into_bytes(), 9)].into());
        assert!(evidence(4).await.disposed.is_empty(), "an erase that waits for no root needs no record");
    }

    /// `ReplacedRegionIsOutstanding`. Control: the same evidence purges the erase of a family founded here.
    #[tokio::test]
    async fn an_erase_of_an_imported_family_names_each_lost_region_until_it_is_stated_destroyed() {
        use rtdb_recovery_proof::replaced::{CertifiedControl, DestroyedRegion, SignedDestroyedRegion};
        use crate::settlement::ErasureRecords;
        use crate::purge::ErasureState;

        for imported in [false, true] {
            let (cell, ledger, writer) = retirement_over(fixture_with_keyrings(keyrings_that_state_local_files().await));
            if imported {
                let mut regions = rtdb_recovery_proof::replaced::ReplacedRegions::default();
                for (loss, region, since) in [(0xe1, "east", 17), (0xe2, "west", 19)] {
                    let lost = rtdb_recovery_proof::replaced::ReplacedRegion::new(&format!("{region}-cell"), Uuid::from_u128(loss), region, Timestamp(since), Timestamp(since)).unwrap();
                    regions = regions.followed_by(lost).unwrap();
                }
                birth_records::inherit_birth(&cell.store, DATABASE, Uuid::from_u128(0xf0), &regions).await.unwrap();
            } else {
                birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
            }
            ledger.write(&writer, OwedEntry {
                after: None, erase_ordinals: Default::default(), position: 8, t_e: ERASED, erase_by: ERASE_BY,
                erased: &[], versions: &[], places: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, scope: vec![DATABASE],
                inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
            }).await.unwrap();
            ledger.publish_and_mark(8, None, rtdb_erase_ledger::erase_ledger::Issued { time: ERASED, ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE }).await.unwrap();
            let records = ErasureRecords::new(&cell.store, DOMAIN, DATABASE, cell.erasure.masking_marks());
            let committed = records.committed(8).await.unwrap().unwrap();
            let erased = Cut::new(DATABASE.into_bytes(), 8);
            let owed = records.state(erased, &committed, |_| 0).await.unwrap();
            let ErasureState::Pending { replica_unavailable_regions, .. } = owed else { panic!("nothing is destroyed yet") };
            assert!(replica_unavailable_regions.is_empty(), "the region is named only once this storage domain owes nothing");

            let _ = observed_receipt(&cell, 8).await;
            let state = records.state(erased, &committed, |_| 0).await.unwrap();
            assert_eq!(records.purge_landed(8).await.unwrap(), !imported);
            if !imported {
                assert!(matches!(state, ErasureState::Purged { .. }));
                assert_eq!(records.published(&committed).await.unwrap(), None, "a settled erase is not told purged before its receipt is published");
                let told = records.archive_settled(8, &committed, 0, state, async { Ok(()) }).await.unwrap();
                let ErasureState::Purged { evidence, .. } = &told else { panic!("the receipt is published") };
                let stated = cell.store.keys().lineages().unwrap().erasure_assurance().await.unwrap();
                assert!(stated.is_some() && evidence.erasure_assurance == stated, "the receipt says what its key custody assures");
                // A member that a late pass adds owes its own destruction, so the live settlement goes back. The answer does not.
                let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 8);
                let (keys, marking) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
                EraseProgressRecords::new(&marking, DOMAIN)
                    .write(DATABASE, 8, &EraseProgress::Covered { db: CHILD.into_bytes(), through: 4 }).await.unwrap();
                keys.publish().await.unwrap();
                let live = records.state(erased, &committed, |_| 0).await.unwrap();
                assert!(matches!(live, ErasureState::Pending { .. }));
                assert_eq!(records.published(&committed).await.unwrap(), Some(told));
                continue;
            }
            assert_eq!(records.archive_settled(8, &committed, 0, state.clone(), async { panic!("a pending erase has no receipt") }).await.unwrap(), state);
            let ErasureState::Pending { replica_unavailable_regions, .. } = state else { panic!("the lost region holds its copies") };
            assert_eq!(replica_unavailable_regions, std::collections::BTreeMap::from([("east".to_owned(), Timestamp(17)), ("west".to_owned(), Timestamp(19))]));

            // The issuer's follow-up stays armed for the regions, and its incident names them. A drop names them as well.
            let collector = crate::Collector::over(&cell.erasure, cell.keeper_time());
            let crate::Standing::Owed { held, erase_by, .. } = collector.review_lost_regions(DATABASE, 8).await.unwrap() else {
                panic!("two regions are outstanding")
            };
            assert_eq!((held.iter().map(|lost| lost.cell()).collect::<Vec<_>>(), erase_by), (vec!["east-cell", "west-cell"], ERASE_BY));
            collector.name_lost_regions(DATABASE).await.unwrap();
            collector.name_lost_regions(CHILD).await.unwrap();

            // An erase that the image of a lost issuer brought waits for the same regions, and only for them.
            let lost_issuer = Uuid::from_u128(0xf0);
            let brought = rtdb_erase_ledger::carried::CarriedErase {
                position: 5, t_e: ERASED, erase_by: ERASE_BY, erase_ordinals: [0].into(),
            };
            cell.erasure.masking_marks().unwrap().carried().record(lost_issuer, &brought).await.unwrap();
            let of_lost = ErasureRecords::new(&cell.store, DOMAIN, lost_issuer, cell.erasure.masking_marks());
            assert!(of_lost.carried(6, DATABASE).await.unwrap().is_none());
            let ErasureState::Pending { replica_unavailable_regions, .. } = of_lost.carried(5, DATABASE).await.unwrap().unwrap().state else { panic!("two regions are outstanding") };
            assert_eq!(replica_unavailable_regions.len(), 2);

            // One statement ends the wait for one region. The receipt is dated by the last one and names both.
            let destroyed = async |region: &str, loss, at| {
                let statement = SignedDestroyedRegion {
                    destroyed: DestroyedRegion {
                        source_cell: format!("{region}-cell"), loss: Uuid::from_u128(loss), replacement_cell: "here".into(), statement: "Closed.".into(),
                        carried_from: None,
                    },
                    signature: vec![1],
                    control: CertifiedControl { trust_revision: std::num::NonZeroU64::MIN, certificate_chain: Vec::new(), spki: Vec::new() },
                };
                birth_records::record_region_destruction(&cell.store, DATABASE, statement, Timestamp(at)).await.unwrap();
                records.state(erased, &committed, |_| 0).await.unwrap()
            };
            let ErasureState::Pending { replica_unavailable_regions, .. } = destroyed("east", 0xe1, 900).await else { panic!("west remains") };
            assert_eq!(replica_unavailable_regions, std::collections::BTreeMap::from([("west".to_owned(), Timestamp(19))]));
            assert!(matches!(of_lost.carried(5, DATABASE).await.unwrap().unwrap().state, ErasureState::Pending { .. }), "west remains");
            let ErasureState::Purged { observed, evidence, .. } = destroyed("west", 0xe2, 901).await else { panic!("nothing remains") };
            assert_eq!(observed, Timestamp(901));
            assert_eq!(evidence.lost_regions.iter().map(|lost| (lost.cell.as_str(), lost.recorded_at)).collect::<Vec<_>>(),
                [("east-cell", Timestamp(900)), ("west-cell", Timestamp(901))]);
            let ErasureState::Purged { observed, evidence: of_statements, .. } = of_lost.carried(5, DATABASE).await.unwrap().unwrap().state else { panic!("both are stated") };
            assert_eq!(observed, Timestamp(901).max(ERASED));
            assert_eq!(of_statements.lost_regions, evidence.lost_regions);
            assert!(of_statements.well_formed());
            assert!(records.purge_landed(8).await.unwrap());
            assert_eq!(collector.review_lost_regions(DATABASE, 8).await.unwrap(), crate::Standing::Settled);
        }
    }

    #[tokio::test]
    async fn live_status_needs_the_committed_child_and_reports_the_captured_backup_count() {
        use crate::settlement::ErasureRecords;
        use crate::purge::ErasureState;

        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        lineage::record_child(&cell.store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::hold_disposing_child(&cell.store, DATABASE, CHILD).await.unwrap();
        lineage::forget_child(&cell.store, DATABASE, CHILD).await.unwrap();
        lineage::remove(&cell.store, CHILD).await.unwrap();
        lineage::release_disposing_child(&cell.store, DATABASE, CHILD).await.unwrap();
        let scope = std::iter::once(DATABASE).chain(lineage::descendants(&cell.store, DATABASE).await.unwrap()).collect();
        ledger.write(&writer, OwedEntry {
            after: None, erase_ordinals: Default::default(), position: 8, t_e: ERASED, erase_by: ERASE_BY,
            erased: &[], versions: &[], places: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, scope,
            inflight: EraseInflight::recorded(EraseInflight::MIN).unwrap(),
        }).await.unwrap();
        ledger.publish_and_mark(8, None, rtdb_erase_ledger::erase_ledger::Issued { time: ERASED, ordinals: &BTreeSet::new(), units: &[], resolves: &[], rows_owed: false, part_of: None, rows: rtdb_erase_ledger::erase_ledger::Rows::NONE }).await.unwrap();
        let _ = observed_receipt(&cell, 8).await;
        let records = ErasureRecords::new(&cell.store, DOMAIN, DATABASE, cell.erasure.masking_marks());
        let committed = records.committed(8).await.unwrap().unwrap();
        assert_eq!(committed.entry().scope(), SCOPE);
        let erased = Cut::new(DATABASE.into_bytes(), 8);
        assert!(records.state(Cut::new(CHILD.into_bytes(), 8), &committed, |_| 0).await.is_err());
        assert!(records.state(Cut::new(DATABASE.into_bytes(), 9), &committed, |_| 0).await.is_err());
        assert!(matches!(records.state(erased, &committed, |_| 0).await.unwrap(), ErasureState::Pending { .. }));
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 8);
        let (keys, marking) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        let progress = EraseProgressRecords::new(&marking, DOMAIN);
        progress.write(DATABASE, 8, &EraseProgress::RewriteClaimed {
            pass: [7; 16], owners: BTreeSet::new(), clear: [DATABASE.into_bytes()].into(),
            retired: [CHILD.into_bytes()].into(), staged: BTreeSet::new(),
        }).await.unwrap();
        progress.write(DATABASE, 8, &EraseProgress::Covered { db: CHILD.into_bytes(), through: 4 }).await.unwrap();
        // The child was dropped before its writer could log the puncture.
        erase_ledger::record_punctured(&marking, DOMAIN, DATABASE, 8).await.unwrap();
        erase_ledger::record_logged_puncture(&marking, DOMAIN, DATABASE, 8, erase_ledger::LoggingDatabase(DATABASE)).await.unwrap();
        keys.publish().await.unwrap();
        assert!(!records.purge_landed(8).await.unwrap());
        let partial = records.state(erased, &committed, |_| 3).await.unwrap();
        assert!(matches!(partial, ErasureState::Pending { .. }));
        assert_eq!(records.archive_settled(8, &committed, 0, partial.clone(), async {
            panic!("a covered child without disposal cannot arm publication")
        }).await.unwrap(), partial);
        let restart = || cell.reclamation();
        assert_eq!(restart().retire_erases(DATABASE).await.unwrap().pending, 1);
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());
        progress.write(DATABASE, 8, &EraseProgress::Disposed { db: CHILD.into_bytes(), end: 4 }).await.unwrap();
        keys.publish().await.unwrap();
        let unsettled = records.state(erased, &committed, |_| 3).await.unwrap();
        assert!(matches!(unsettled, ErasureState::Pending { .. }), "until its disposal settles, the log of the child owes the record of the puncture");
        settle_disposal(&cell, CHILD, 4).await;
        let state = records.state(erased, &committed, |time| { assert_eq!(time, ERASED); 3 }).await.unwrap();
        let ErasureState::Purged { evidence, .. } = &state else { panic!("settled child") };
        let settlement = evidence.durable_settlement.as_ref().unwrap();
        assert_eq!(settlement.members[&DatabaseId::from_uuid(CHILD)], MemberDischarge::Disposed { at: 8, end: 4 });
        assert_eq!(settlement.key_shredded_positions, [8].into());
        let backup = evidence.surfaces.iter().find(|line| line.surface == StoreSurface::Backups).unwrap();
        assert_eq!((backup.deleted, backup.state, backup.settled), (3, SurfaceState::Punctured, Some(Timestamp(26))));
        assert!(records.purge_landed(8).await.unwrap());

        // Cancel after prepare. A proposal alone cannot authorize selector removal.
        let archive = cell.erasure.purge_archive().unwrap();
        let (invite, delivery) = tokio::sync::oneshot::channel();
        let (issuer, position) = tokio::select! {
            result = records.archive_settled(8, &committed, 0, state.clone(), async move {
                invite.send((DATABASE, 8)).unwrap();
                std::future::pending().await
            }) => panic!("publication escaped the arm cut: {result:?}"),
            delivered = delivery => delivered.unwrap(),
        };
        assert!(archive.read(DATABASE, 8).await.unwrap().is_none());
        cell.log.time.set(EXPIRED);
        assert_eq!(restart().retire_erases(DATABASE).await.unwrap().pending, 1);
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());
        assert_eq!(records.committed(8).await.unwrap().unwrap().entry().scope(), SCOPE);

        let collector = crate::Collector::over(&cell.erasure, cell.keeper_time());
        assert_eq!(collector.resume_archive(issuer, position, 0).await.unwrap(), crate::ArchiveVisit::Reviewed);
        let published = archive.read(DATABASE, 8).await.unwrap().unwrap();
        assert_eq!(&published.evidence, evidence);
        assert_eq!(restart().retire_erases(DATABASE).await.unwrap().pending, 1);
        end_images(&cell, DATABASE, 8).await;
        assert_eq!(restart().retire_erases(DATABASE).await.unwrap().deleted, 1);
        assert_eq!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().unwrap().through, 8);
        assert_eq!(collector.resume_archive(DATABASE, 8, 1).await.unwrap(), crate::ArchiveVisit::Done);
        assert_eq!(archive.read(DATABASE, 8).await.unwrap(), Some(published));
        let ErasureState::Purged { evidence: mut retained, .. } = records.retired(8).await.unwrap().unwrap().state
            else { panic!("lost historical discharge") };
        assert_eq!(retained.retired.take().unwrap().floor, 9);
        assert_eq!(&retained, evidence);
        assert!(lineage::descendants(&cell.store, DATABASE).await.unwrap().contains(&CHILD));
    }

    #[tokio::test]
    async fn a_published_receipt_cannot_borrow_coverage_from_a_different_job() {
        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        for position in [8, 12] {
            publish_erase(&ledger, &writer, position, &[[1; 32]]).await;
        }
        let mut historical = observed_receipt(&cell, 8).await;
        let settlement = historical.evidence.durable_settlement.as_mut().unwrap();
        settlement.members.insert(DatabaseId::from_uuid(CHILD), MemberDischarge::Disposed { at: 12, end: 4 });
        settlement.key_shredded_positions.insert(12);
        let archive = cell.erasure.purge_archive().unwrap();
        let entry = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap();
        archive.prepare(DATABASE, 8, &entry, historical, 0).await.unwrap();
        archive.publish(DATABASE, 8, &entry).await.unwrap();
        cell.log.time.set(EXPIRED);
        let reclamation = cell.reclamation();
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().pending, 1);
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());

        let _ = observed_receipt(&cell, 12).await;
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().pending, 1);
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 12);
        let (keys, marking) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        let records = EraseProgressRecords::new(&marking, DOMAIN);
        records.write(DATABASE, 12, &EraseProgress::Covered { db: CHILD.into_bytes(), through: 4 }).await.unwrap();
        records.write(DATABASE, 12, &EraseProgress::Disposed { db: CHILD.into_bytes(), end: 4 }).await.unwrap();
        keys.publish().await.unwrap();
        end_images(&cell, DATABASE, 8).await;
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().pending, 1);
        settle_disposal(&cell, CHILD, 4).await;
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().deleted, 1);
        assert_eq!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().unwrap().through, 8);
    }

    #[tokio::test]
    async fn early_archive_fire_and_late_registration_resume_without_retirement_or_a_live_head() {
        use crate::{ArchiveVisit, Collector};
        use rtdb_keys::{keyrings::PublicationKeys, names::LineageId};
        use std::num::NonZeroU64;

        let (keyrings, recovery) = keyrings_with_interruptible_recovery().await;
        let (cell, ledger, writer) = retirement_over(fixture_with_keyrings(keyrings.clone()));
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        publish_erase(&ledger, &writer, 4, &[[1; 32]]).await;
        publish_erase(&ledger, &writer, 8, &[[2; 32]]).await;
        let historical = observed_receipt(&cell, 8).await;
        let plain = cell.erasure.clone().with_retirement_windows(None);
        let restart = || Collector::over(&plain, cell.keeper_time());
        let archive = plain.purge_archive().unwrap();
        assert_eq!(Reclamation::over(&plain, cell.keeper_time()).retire_erases(DATABASE).await.unwrap().pending, 0);
        let committed = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap();
        archive.prepare(DATABASE, 8, &committed, historical.clone(), 0).await.unwrap();
        assert!(archive.read(DATABASE, 8).await.unwrap().is_none());
        cell.log.time.set(EXPIRED);
        assert_eq!(restart().resume_archive(DATABASE, 8, 0).await.unwrap(), ArchiveVisit::Reviewed);
        assert_eq!(archive.publish(DATABASE, 8, &committed).await.unwrap(), Some(historical.clone()));
        assert_eq!(cell.reclamation().retire_erases(DATABASE).await.unwrap().pending, 1);

        let (issuer, position) = (DATABASE, 8);
        let keys = Arc::new(PublicationKeys::new(Arc::clone(cell.store.keys()), LineageId(DATABASE.into_bytes())));
        let sealing = cell.store.sealing(Arc::clone(&keys),
            rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 8));
        let object = ObjectKey::new(format!("~objects/{}/late", DATABASE.simple())).unwrap();
        let seal = keys.assign(&object).await.unwrap().seal;
        let records = EraseProgressRecords::new(&sealing, DOMAIN);
        let progress = EraseProgressRecords::new(&cell.store, DOMAIN);
        let intent = EraseProgress::SwapIntent {
            pass: [1; 16], attempt: [2; 16], send_until: NonZeroU64::new(900_000_000).unwrap(), rings: [seal.ring()].into(),
        };
        records.write(issuer, position, &intent).await.unwrap();
        keys.publish().await.unwrap();
        // Position four cannot rewrite without a root. The unread archive at eight
        // still closes its newly registered ring before any exact invitation runs.
        assert!(restart().run_erasures(issuer).await.is_err());
        let closed = progress.evidence(issuer, position).await.unwrap();
        assert_eq!(closed.attempts.len(), 1);
        assert!(!closed.images_retired(DATABASE));
        let until = closed.recovery_in_step[&closed.keyrings_digest()];
        cell.log.time.set(until + 1);
        assert_eq!(restart().resume_archive(issuer, position, 0).await.unwrap(), ArchiveVisit::Pending);
        CollectionRecords::new(&cell.store).write_final_retirement(
            &FinalRetirement::from_keys(DATABASE, DisposalEnd::Dropped { end: position }, rtdb_reclaim_ledger::deadline::Deadline::from_micros(0), []).unwrap(),
        ).await.unwrap();
        for _ in 0..2 {
            assert_eq!(restart().resume_archive(issuer, position, 0).await.unwrap(), ArchiveVisit::Reviewed);
        }
        let current = progress.evidence(issuer, position).await.unwrap();
        assert!(current.images_retired(DATABASE));
        assert_eq!(current.attempts, closed.attempts);
        recovery.refuse_writes.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(keyrings.puncture_object(&object, seal).await.is_err());
        let unsettled = restart().resume_archive(issuer, position, 1).await.unwrap_err();
        assert_eq!(unsettled.code, rtdb_unit_contract::error::KEY_HOME_UNSETTLED, "nobody knows that the recovery region holds the puncture");
        recovery.refuse_writes.store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(restart().resume_archive(issuer, position, 2).await.unwrap(), ArchiveVisit::Reviewed);
        let repaired = progress.evidence(issuer, position).await.unwrap();
        assert_eq!(repaired.recovery_in_step, closed.recovery_in_step);
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), issuer, position);
        let (late_keys, late) = cell.store.as_ref().clone().confined_to(LineageId(issuer.into_bytes())).publication(tag);
        assert!(closed.settle_keyrings(&cell.store, 3).await.unwrap());
        let sample = cell.keeper_time().observe().await.unwrap();
        let latest = rtdb_reclaim_ledger::deadline::Deadline::after_key_lease(sample).unwrap().as_micros();
        assert!(latest > until + 1);
        EraseProgressRecords::new(&late, DOMAIN).write(issuer, position,
            &EraseProgress::RecoveryInStep { keyrings: repaired.keyrings_digest(), lease_until: latest }).await.unwrap();
        late_keys.publish().await.unwrap();
        assert_eq!(restart().resume_archive(issuer, position, 4).await.unwrap(), ArchiveVisit::Pending);
        let extended = progress.evidence(issuer, position).await.unwrap();
        assert_eq!(extended.recovery_in_step[&repaired.keyrings_digest()], latest);
        assert!(!extended.images_retired(issuer));
        cell.log.time.set(latest + 1);
        assert_eq!(restart().resume_archive(issuer, position, 6).await.unwrap(), ArchiveVisit::Reviewed);
        assert_eq!(archive.read(issuer, position).await.unwrap(), Some(historical));
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn an_interrupted_claim_can_still_reach_a_second_member_and_a_second_recovery_copy() {
        use crate::{ArchiveVisit, Collector, DestroyFrames, EraseFollowUpDues, RewriteCondemned};
        use rtdb_keys::{keyrings::PublicationKeys, names::LineageId};

        #[derive(Default)]
        struct Arms(Mutex<Vec<Uuid>>);

        #[async_trait::async_trait]
        impl EraseFollowUpDues for Arms {
            async fn arm_rewrite(&self, _: RewriteCondemned) -> rtdb_value::error::Result<()> {
                panic!("unexpected rewrite")
            }

            async fn arm_frames(&self, work: DestroyFrames) -> rtdb_value::error::Result<()> {
                self.0.lock().unwrap().push(work.member);
                if work.member == Uuid::from_u128(77) { return std::future::pending().await; }
                Ok(())
            }
        }

        let (keyrings, recovery) = keyrings_with_interruptible_recovery().await;
        let (cell, ledger, writer) = retirement_over(fixture_with_keyrings(keyrings));
        let arms = Arc::new(Arms::default());
        let restart = || Collector::over(&cell.erasure, cell.keeper_time()).with_follow_ups(arms.clone());
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        lineage::record_child(&cell.store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        publish_erase(&ledger, &writer, 8, &[[1; 32]]).await;
        let historical = observed_receipt(&cell, 8).await;
        let archive = cell.erasure.purge_archive().unwrap();
        let committed = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap();
        archive.prepare(DATABASE, 8, &committed, historical, 0).await.unwrap();
        cell.log.time.set(EXPIRED);
        assert_eq!(restart().resume_archive(DATABASE, 8, 1).await.unwrap(), ArchiveVisit::Reviewed);

        let lineage = LineageId(DATABASE.into_bytes());
        let mut rings = BTreeSet::new();
        for n in 0..2 {
            let keys = PublicationKeys::new(Arc::clone(cell.store.keys()), lineage);
            let name = ObjectKey::new(format!("~objects/{}/late-{n}", DATABASE.simple())).unwrap();
            rings.insert(keys.assign(&name).await.unwrap().seal.ring());
            keys.publish().await.unwrap();
        }
        let paths: Vec<_> = rings.iter().map(|ring| format!("keys/test/keyrings/{}/{}",
            DATABASE.simple(), Uuid::from_bytes(ring.keyring).simple())).collect();
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 8);
        let (keys, marking) = cell.store.as_ref().clone().confined_to(lineage).publication(tag);
        let records = EraseProgressRecords::new(&marking, DOMAIN);
        records.write(DATABASE, 8, &EraseProgress::Covered { db: CHILD.into_bytes(), through: 9 }).await.unwrap();
        records.write(DATABASE, 8, &EraseProgress::SwapIntent {
            pass: [1; 16], attempt: [2; 16], send_until: std::num::NonZeroU64::new(900_000_000).unwrap(), rings,
        }).await.unwrap();
        keys.publish().await.unwrap();
        let slow = Uuid::from_u128(77);
        lineage::record_loss(&cell.store, CHILD, slow, 9, None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_loss(&cell.store, slow, Uuid::from_u128(88), 10, None, rtdb_lineage::BornOn::default()).await.unwrap();
        let before = recovery.get(&paths[1]).await.unwrap().unwrap().0;
        *recovery.paused.lock().unwrap() = Some(paths[0].clone());
        let visit = restart();
        let sibling = async {
            recovery.blocked.notified().await;
            while recovery.get(&paths[1]).await.unwrap().unwrap().0 == before || arms.0.lock().unwrap().len() < 2 {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            result = visit.resume_archive(DATABASE, 8, 6) => panic!("stalled visit returned {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), sibling) => result.unwrap(),
        }
        assert_eq!(*arms.0.lock().unwrap(), [slow, CHILD]);
        let progress = EraseProgressRecords::new(&cell.store, DOMAIN);
        assert!(!progress.evidence(DATABASE, 8).await.unwrap().recovery_settled());
        *recovery.paused.lock().unwrap() = None;
        assert_eq!(restart().resume_archive(DATABASE, 8, 8).await.unwrap(), ArchiveVisit::Pending);
        let reopened = progress.evidence(DATABASE, 8).await.unwrap();
        assert!(reopened.recovery_settled());
        assert!(!reopened.reader_leases_expired(EXPIRED));
        assert!(!reopened.frames_destroyed(slow));
        assert!(!reopened.images_retired(CHILD));
    }

    #[tokio::test]
    async fn a_second_loss_after_review_adds_a_predecessor_without_new_erase_progress() {
        use crate::{ArchiveVisit, Collector, DestroyFrames, EraseFollowUpDues, RewriteCondemned};

        #[derive(Default)]
        struct Frames {
            offers: Mutex<Vec<DestroyFrames>>,
            stalled: tokio::sync::Notify,
            release: tokio::sync::Notify,
        }

        #[async_trait::async_trait]
        impl EraseFollowUpDues for Frames {
            async fn arm_rewrite(&self, _: RewriteCondemned) -> rtdb_value::error::Result<()> {
                panic!("an archive never authorizes another rewrite")
            }

            async fn arm_frames(&self, work: DestroyFrames) -> rtdb_value::error::Result<()> {
                self.offers.lock().unwrap().push(work);
                if work.member == Uuid::from_u128(77) {
                    self.stalled.notify_one();
                    self.release.notified().await;
                }
                Ok(())
            }
        }

        let (cell, ledger, writer) = retirement_fixture();
        let storage = cell.erasure.clone().with_retirement_windows(None);
        let frames = Arc::new(Frames::default());
        let restart = || Collector::over(&storage, cell.keeper_time()).with_follow_ups(frames.clone());
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        publish_erase(&ledger, &writer, 8, &[[1; 32]]).await;
        let archive = storage.purge_archive().unwrap();
        let committed = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, 8).await.unwrap();
        archive.prepare(DATABASE, 8, &committed, observed_receipt(&cell, 8).await, 0).await.unwrap();
        lineage::record_loss(&cell.store, DATABASE, CHILD, 8, None, rtdb_lineage::BornOn::default()).await.unwrap();
        cell.log.time.set(EXPIRED);
        assert_eq!(restart().resume_archive(DATABASE, 8, 0).await.unwrap(), ArchiveVisit::Reviewed);
        assert!(frames.offers.lock().unwrap().is_empty());

        lineage::record_loss(&cell.store, CHILD, Uuid::from_u128(77), 9, None, rtdb_lineage::BornOn::default()).await.unwrap();
        assert_eq!(restart().resume_archive(DATABASE, 8, 0).await.unwrap(), ArchiveVisit::Pending);
        assert_eq!(*frames.offers.lock().unwrap(), [DestroyFrames { issuer: DATABASE, position: 8, member: CHILD, due: Timestamp(0) }]);
        let slow = Uuid::from_u128(77);
        lineage::record_loss(&cell.store, slow, Uuid::from_u128(88), 10, None, rtdb_lineage::BornOn::default()).await.unwrap();
        for turn in [2, 4] {
            let visit = restart();
            tokio::select! {
                result = visit.resume_archive(DATABASE, 8, turn) => panic!("stalled visit returned {result:?}"),
                () = frames.stalled.notified() => {}
            }
            assert_eq!(frames.offers.lock().unwrap().last().unwrap().member, CHILD);
        }
        assert_eq!(frames.offers.lock().unwrap().iter().map(|offer| offer.member).collect::<Vec<_>>(),
            [CHILD, slow, CHILD, slow, CHILD]);
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 8);
        let (keys, marking) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        let records = EraseProgressRecords::new(&marking, DOMAIN);
        let added = Uuid::from_u128(88);
        let visit = restart();
        let change = async {
            frames.stalled.notified().await;
            records.write(DATABASE, 8, &EraseProgress::Disposed { db: CHILD.into_bytes(), end: 9 }).await.unwrap();
            records.write(DATABASE, 8, &EraseProgress::Disposed { db: slow.into_bytes(), end: 10 }).await.unwrap();
            keys.publish().await.unwrap();
            lineage::record_loss(&cell.store, added, Uuid::from_u128(99), 11, None, rtdb_lineage::BornOn::default()).await.unwrap();
            frames.release.notify_one();
        };
        let (answer, ()) = bijection_effects::join2(visit.resume_archive(DATABASE, 8, 6), change).await;
        assert_eq!(answer.unwrap(), ArchiveVisit::Pending);
        assert_eq!(restart().resume_archive(DATABASE, 8, 7).await.unwrap(), ArchiveVisit::Pending);
        assert_eq!(frames.offers.lock().unwrap().last().unwrap().member, added);
        let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, 8);
        let (keys, marking) = cell.store.as_ref().clone().confined_to(rtdb_keys::names::LineageId(DATABASE.into_bytes())).publication(tag);
        EraseProgressRecords::new(&marking, DOMAIN).write(DATABASE, 8,
            &EraseProgress::Disposed { db: added.into_bytes(), end: 11 }).await.unwrap();
        keys.publish().await.unwrap();
        assert_eq!(restart().resume_archive(DATABASE, 8, 8).await.unwrap(), ArchiveVisit::Reviewed);
    }

    #[tokio::test]
    async fn archive_racing_a_registered_swap_restarts_closure_and_image_review_before_removal() {
        use rtdb_keys::{keyrings::{LeafPuncture, ObjectErasure, PublicationKeys}, names::LineageId};
        use std::num::NonZeroU64;

        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        let position = 8;
        publish_erase(&ledger, &writer, position, &[[1; 32]]).await;
        let historical = observed_receipt(&cell, position).await;
        let archive = cell.erasure.purge_archive().unwrap();
        let progress = EraseProgressRecords::new(&cell.store, DOMAIN);
        let lineage = LineageId(DATABASE.into_bytes());
        let keys = Arc::new(PublicationKeys::new(Arc::clone(cell.store.keys()), lineage));
        let sealing = cell.store.sealing(Arc::clone(&keys),
            rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&cell.store), DATABASE, position));
        let records = EraseProgressRecords::new(&sealing, DOMAIN);
        let object = ObjectKey::new(format!("~objects/{}/paused", DATABASE.simple())).unwrap();
        let seal = keys.assign(&object).await.unwrap().seal;
        let generation = NonZeroU64::new(900_000_000).unwrap();
        assert!(progress.evidence(DATABASE, position).await.unwrap().images_retired(DATABASE));
        records.write(DATABASE, position, &EraseProgress::SwapIntent {
            pass: [1; 16], attempt: [2; 16], send_until: generation, rings: [seal.ring()].into(),
        }).await.unwrap();
        records.write(DATABASE, position, &EraseProgress::Swept {
            pass: [1; 16], patched: 0, punctured: 0, sketch_pages: 0, index_sections: 0, lost: false,
        }).await.unwrap();
        keys.publish().await.unwrap();
        assert!(archive.read(DATABASE, position).await.unwrap().is_none());
        let committed = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, position).await.unwrap();
        archive.prepare(DATABASE, position, &committed, historical.clone(), 0).await.unwrap();
        archive.publish(DATABASE, position, &committed).await.unwrap();
        cell.log.time.set(EXPIRED);
        let restart = || cell.reclamation();
        assert_eq!(restart().retire_erases(DATABASE).await.unwrap().pending, 1);
        let edits = [ObjectErasure::puncture(object, seal, LeafPuncture::Whole)];
        assert!(cell.store.erase(seal.ring(), generation, &edits).await.is_err());
        let closed = progress.evidence(DATABASE, position).await.unwrap();
        let until = closed.recovery_in_step[&closed.keyrings_digest()];
        assert!(until > EXPIRED);
        assert!(!closed.images_retired(DATABASE));
        cell.log.time.set(until + 1);
        assert_eq!(restart().retire_erases(DATABASE).await.unwrap().pending, 1);
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());
        CollectionRecords::new(&cell.store).write_final_retirement(
            &FinalRetirement::from_keys(DATABASE, DisposalEnd::Dropped { end: position }, rtdb_reclaim_ledger::deadline::Deadline::from_micros(0), []).unwrap(),
        ).await.unwrap();
        record_child_clear(&cell, position, until + 1).await;
        settle_disposal(&cell, CHILD, 1).await;
        assert_eq!(restart().retire_erases(DATABASE).await.unwrap().deleted, 1);
        assert_eq!(crate::Collector::over(&cell.erasure, cell.keeper_time())
            .resume_archive(DATABASE, position, 0).await.unwrap(), crate::ArchiveVisit::Done);
        assert!(progress.evidence(DATABASE, position).await.unwrap().images_retired(DATABASE));
        assert_eq!(archive.read(DATABASE, position).await.unwrap(), Some(historical));
    }

    #[tokio::test]
    async fn settled_erase_retires_at_keeper_time_with_a_cold_fork() {
        let (cell, ledger, writer) = retirement_fixture();
        birth_records::write_birth(&cell.store, DATABASE, DATABASE).await.unwrap();
        lineage::record_child(&cell.store, DATABASE, CHILD, rtdb_lineage::Birth::Fork { at: 1, as_of: None }, None, rtdb_lineage::BornOn::default()).await.unwrap();
        cell.create_log(CHILD).await;
        assert!(matches!(cell.log.log.state(DatabaseId::from_uuid(CHILD)).await.unwrap(), Some(State::Parked { .. })));
        assert!(CollectionRecords::new(&cell.store).read_root_register(CHILD).await.unwrap().is_none());

        let position = 8;
        publish_erase(&ledger, &writer, position, &[[1; 32]]).await;
        let reclamation = cell.reclamation();
        let archive = cell.erasure.purge_archive().unwrap();
        cell.log.time.set(EXPIRED - 1);
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().pending, 1);
        let settled = observed_receipt(&cell, position).await;
        let committed = erase_ledger::entry(&cell.store, DOMAIN, DATABASE, position).await.unwrap();
        archive.prepare(DATABASE, position, &committed, settled.clone(), 0).await.unwrap();
        archive.publish(DATABASE, position, &committed).await.unwrap();
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().pending, 1);
        assert!(retirement::frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().is_none());

        cell.log.time.set(EXPIRED);
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().pending, 1);
        record_child_clear(&cell, position, 25).await;
        end_images(&cell, DATABASE, position).await;
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().pending, 1);
        end_images(&cell, CHILD, 1).await;
        assert_eq!(reclamation.retire_erases(DATABASE).await.unwrap().deleted, 1);
        let frontier = retirement::admission_frontier(&cell.store, DOMAIN, DATABASE).await.unwrap().unwrap();
        assert_eq!(frontier.record.through, position);
        assert_eq!(frontier.record.floor, position + 1);
        let late = Uuid::from_u128(110);
        let refused = lineage::record_child(&cell.store, DATABASE, late, rtdb_lineage::Birth::fork(position, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap_err();
        assert_eq!(refused.code.kind, rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::EraseRetired));
        assert!(!lineage::has_child(&cell.store, DATABASE, late).await.unwrap());
        lineage::record_child(&cell.store, DATABASE, CHILD, rtdb_lineage::Birth::fork(1, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        lineage::record_child(&cell.store, CHILD, Uuid::from_u128(111), rtdb_lineage::Birth::fork(2, None, None), None, rtdb_lineage::BornOn::default()).await.unwrap();
        assert_eq!(frontier.retired_through, Some(Timestamp(EXPIRED)));
        assert_eq!(archive.read(DATABASE, position).await.unwrap(), Some(settled));
        assert_eq!(erase_ledger::written_entry(&cell.store, DOMAIN, DATABASE, position).await.unwrap_err().code,
            rtdb_erase_ledger::errors::ERASE_RETIRED);
    }

}

#[test]
fn a_disposal_that_fails_on_damaged_bytes_names_the_object_and_an_outage_names_none() {
    use crate::passes::erasure::ErasureIncident;
    use rtdb_value::error::Anomaly;

    let database = Uuid::from_u128(7);
    let object = ObjectKey::new("catalog/page").unwrap();
    let damaged = Anomaly::from(rtdb_unit_contract::error::Error::CorruptUnit { key: object.to_string(), reason: "torn".into() });
    assert_eq!(super::damage_told(database, &damaged), Some(ErasureIncident::ObjectUnsettled { database, object }));

    let unnamed = Anomaly::from_code(rtdb_unit_contract::error::CORRUPT_UNIT, "torn");
    assert!(matches!(super::damage_told(database, &unnamed), Some(ErasureIncident::DisposalWaits { .. })));

    let away = Anomaly::from(rtdb_unit_contract::error::Error::ReadQueueFull);
    assert_eq!(super::damage_told(database, &away), None);
}

#[test]
fn refusal_or_regression_is_not_evidence_of_loss() {
    use rtdb_erase_ledger::failed_read::FailedRead;
    use rtdb_log::errors;
    for code in [
        errors::LOG_REGRESSED, errors::REFUSED_FAULT, errors::REFUSED_NOT_FOUND, errors::REFUSED_UNAVAILABLE,
        errors::REFUSED_BUSY, errors::REFUSED_CONFLICT, errors::REFUSED_INCORRECT,
    ] {
        assert_eq!(FailedRead::of(&rtdb_value::error::Anomaly::from_code(code, "read")), FailedRead::NotKnown);
    }
}
