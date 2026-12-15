use std::sync::atomic::{AtomicI64, Ordering};

use rtdb_effects::manual::SharedWall;

use super::{
    authority::{CommittedEvidence, KeyHomeRecoveryKeys, RecoveryKeys, WitnessRecoveryAuthority},
    memory::{MemoryWitnessTable, WriteFault},
    *,
};
use crate::family_head::recovery::{
    ClosureReplay, CommittedRecoveryState, Exposure, Generation, RecoveryAuthority, RecoveryExposure, RegionalKey,
    Tenure, activation_for_test,
    cell::{JournalWriterAuthority, ShippedDatabaseCut, WriterAuthority, publish_cell_cut, verify_latest_cell_cut},
};
use crate::{DataKey, StorageDomain, family_head::FamilyHeader};

const SERVING: &str = "eu-west-1";
const RECOVERY: &str = "eu-west-2";
const THIRD: &str = "eu-central-1";
const CELL: &str = "source";

fn admitted(loss: RegionLoss) -> AdmittedLoss {
    AdmittedLoss { loss, reader_expires_at: Timestamp(500) }
}

struct Clock(Arc<AtomicI64>);

impl Clock {
    fn at(micros: i64) -> Self {
        Self(Arc::new(AtomicI64::new(micros)))
    }

    fn set(&self, micros: i64) {
        self.0.store(micros, Ordering::SeqCst);
    }
}

fn witness(table: &Arc<MemoryWitnessTable>, region: &str, clock: &Clock) -> Arc<RecoveryWitness> {
    Arc::new(RecoveryWitness::new(
        table.replica(region),
        WitnessTime::new(SharedWall::over(Arc::clone(&clock.0)), Duration::ZERO),
    ))
}

fn window() -> Window {
    Window { width_micros: NonZeroU64::new(100).unwrap(), window_micros: NonZeroU64::new(1_000).unwrap() }
}

fn bucket(database: u128) -> Bucket {
    let database = Uuid::from_u128(database);
    let generation = |number| Generation { database, number };
    Bucket {
        domain: "domain".into(),
        database,
        founder: Uuid::from_u128(7),
        class: "standard".into(),
        epoch: NonZeroU64::MIN,
        start: Timestamp(100),
        expires_at: Timestamp(1_100),
        regional_keys: [
            RegionalKey { region: SERVING.into(), generation: generation(1) },
            RegionalKey { region: RECOVERY.into(), generation: generation(2) },
        ],
        escrow: generation(3),
    }
}

fn family() -> FamilyAddress {
    FamilyAddress { domain: StorageDomain::new("domain").unwrap(), founder: Uuid::from_u128(7) }
}

fn cut(database: u128, position: u64) -> DatabaseCut {
    DatabaseCut {
        bucket: bucket(database),
        writer_epoch: NonZeroU64::new(4).unwrap(),
        covered_position: position,
        covered_version: position,
        covered_time: Timestamp(150),
        certificate_locator: format!("recovery/source/cut/{database}/{position}/certificate"),
        certificate_digest: [u8::try_from(position).unwrap(); 32],
    }
}

fn loss(replacement_cell: &str) -> RegionLoss {
    RegionLoss {
        operation: Uuid::from_u128(12),
        source_cell: CELL.into(),
        replacement_cell: replacement_cell.into(),
        partner_region: RECOVERY.into(),
        manifest_digest: [17; 32],
        expected_writer_generation: NonZeroU64::new(4).unwrap(),
    }
}

async fn enrolled(table: &Arc<MemoryWitnessTable>, clock: &Clock) -> Arc<RecoveryWitness> {
    let serving = witness(table, SERVING, clock);
    serving.enroll_cell(CELL, Uuid::from_u128(1), NonZeroU64::new(4).unwrap()).await.unwrap();
    serving.register_bucket(CELL, &bucket(1), window(), 0).await.unwrap();
    serving
}

async fn publish(witness: &RecoveryWitness, barrier: u64, position: u64) -> [u8; 32] {
    let barrier = NonZeroU64::new(barrier).unwrap();
    let shipped = cut(1, position);
    witness.reserve_barrier(&CellBarrier {
        cell: CELL.into(),
        source_region: SERVING.into(),
        partner_region: RECOVERY.into(),
        prefix: "recovery/source/cut".into(),
        barrier,
        databases: vec![BarrierDatabase::from(&shipped)],
    }).await.unwrap();
    let certificate = publish_cell_cut(&activation_for_test(), CELL, barrier, vec![ShippedDatabaseCut(shipped)], witness)
        .await
        .unwrap();
    certificate.manifest.digest().unwrap()
}

#[tokio::test]
async fn a_lost_writer_fence_has_one_winner_across_a_cross_region_write_conflict() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let recovery = witness(&table, RECOVERY, &clock);
    let declared = admitted(loss("replacement"));
    serving.admit_loss(&declared).await.unwrap();
    assert!(recovery.admit_loss(&admitted(loss("elsewhere"))).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));

    let active = Arc::new(activation_for_test());
    let from_serving = JournalWriterAuthority::new(Arc::clone(&active), serving.clone());
    let from_recovery = JournalWriterAuthority::new(Arc::clone(&active), recovery.clone());
    table.fault_next_put(SERVING, WriteFault::ReplicatedWriteConflict);
    table.fault_next_put(RECOVERY, WriteFault::AppliedReplyLost);
    assert!(from_serving.fence(&declared).await.unwrap_err().prior_use_unknown());
    let fence = from_recovery.fence(&declared).await.unwrap();
    assert_eq!(fence.generation.get(), 5);

    assert_eq!(from_serving.fence(&declared).await.unwrap(), fence);
    assert_eq!(from_recovery.fence(&declared).await.unwrap(), fence);
    assert!(from_recovery.fence(&admitted(loss("elsewhere"))).await.is_err());
    let skipped = WriterFence { generation: NonZeroU64::new(6).unwrap(), ..fence.clone() };
    assert!(recovery.compare_and_retire(&skipped).await.is_err());
    for replica in [&serving, &recovery] {
        let generation = replica.read_generation(CELL).await.unwrap();
        assert!(matches!(&generation, WriterGeneration::Retired(settled) if *settled == fence));
        assert!(generation.admit(NonZeroU64::new(4).unwrap()).is_err());
        assert!(generation.admit(fence.generation).is_err());
    }
}

#[tokio::test]
async fn stale_witness_reads_are_refused_rather_than_served() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let first = publish(&serving, 1, 10).await;
    let (old, _) = serving.latest(CELL).await.unwrap().unwrap();
    let second = publish(&serving, 2, 20).await;
    assert_ne!(first, second);
    let (current, view) = serving.latest(CELL).await.unwrap().unwrap();
    assert!(verify_latest_cell_cut(&current, CELL, &view).is_ok());
    assert!(verify_latest_cell_cut(&old, CELL, &view).is_err());
    assert!(serving.publish(&old.manifest, first).await.is_err());

    serving.record_publication(&family(), &cut(1, 20)).await.unwrap();
    assert!(serving.record_publication(&family(), &cut(1, 10)).await.is_err());
    clock.set(1_100);
    assert!(serving.newest_eligible(&family(), Uuid::from_u128(1), NonZeroU64::new(4).unwrap()).await.unwrap().is_none());
    assert!(serving.live_bucket(CELL, &bucket(1)).await.unwrap_err().is(&Kind::NotFound(NotFoundKind::KeyExpired)));

    table.lose(RECOVERY);
    table.lose(THIRD);
    assert!(serving.latest(CELL).await.is_err());
    assert!(serving.read_generation(CELL).await.is_err());
    assert!(FamilyWitnessRead::read_index(serving.as_ref(), &family()).await.is_err());
}

struct NoKeys;

#[async_trait]
impl RecoveryKeys for NoKeys {
    async fn open(&self, _: &Bucket, _: Generation) -> Result<DataKey> {
        Err(fault("No key home in this test"))
    }

    async fn source_lineage(&self, _: &Bucket) -> Result<keyhome::Key32> {
        Ok(keyhome::Key32::new([6; 32]))
    }
}

#[async_trait]
impl CommittedEvidence for NoKeys {
    async fn tenure(&self, _: &Bucket, _: NonZeroU64) -> Result<Tenure> {
        Err(fault("No tenure in this test"))
    }

    async fn committed_state(&self, _: &FamilyHeader) -> Result<CommittedRecoveryState> {
        Err(fault("No family state in this test"))
    }

    async fn closure_interval(&self, _: IssuerMark, _: IssuerMark) -> Result<Vec<ClosureReplay>> {
        Err(fault("No closures in this test"))
    }
}

#[tokio::test]
async fn a_replayed_exposure_registers_one_replacement_birth_per_loss_and_source() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let declared = admitted(loss("replacement"));
    serving.admit_loss(&declared).await.unwrap();
    let fence = JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone()).fence(&declared).await.unwrap();
    let first = HeadIdentity { revision: 1, digest: [1; 32] };
    serving.compare_and_advance(&family(), None, first).await.unwrap();

    let recovery = witness(&table, RECOVERY, &clock);
    let authority = WitnessRecoveryAuthority::new(
        recovery.clone(), CELL.into(), RECOVERY.into(), Arc::new(NoKeys), Arc::new(NoKeys),
    );
    let certified = cut(1, 10);
    let region = certified.bucket.regional_keys[1].clone();
    let exposure = |replacement: u128, observed_family| RecoveryExposure {
        cut: &certified, region: &region, fence: &fence, observed_family, replacement: Uuid::from_u128(replacement),
    };
    table.fault_next_put(RECOVERY, WriteFault::AppliedReplyLost);
    assert_eq!(authority.register_exposure(exposure(40, first)).await.unwrap(), Exposure::Registered);
    assert_eq!(authority.register_exposure(exposure(40, first)).await.unwrap(), Exposure::Registered);
    assert!(authority.register_exposure(exposure(41, first)).await.is_err());

    let second = HeadIdentity { revision: 2, digest: [2; 32] };
    recovery.compare_and_advance(&family(), Some(first), second).await.unwrap();
    assert_eq!(authority.register_exposure(exposure(40, first)).await.unwrap(), Exposure::HeadChanged);
    assert_eq!(authority.register_exposure(exposure(40, second)).await.unwrap(), Exposure::Registered);

    clock.set(500);
    assert!(authority.register_exposure(exposure(40, second)).await.unwrap_err().is(&Kind::NotFound(NotFoundKind::KeyExpired)));
}

#[tokio::test]
async fn a_lost_region_leaves_coverage_fence_and_family_reads_and_writes_in_the_two_survivors() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let digest = publish(&serving, 1, 10).await;
    serving.advance_floor(CELL, &bucket(1), 5).await.unwrap();
    let declared = admitted(loss("replacement"));
    serving.admit_loss(&declared).await.unwrap();
    let fence = JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone()).fence(&declared).await.unwrap();
    let head = HeadIdentity { revision: 1, digest: [1; 32] };
    serving.compare_and_advance(&family(), None, head).await.unwrap();

    table.lose(SERVING);
    assert!(serving.latest(CELL).await.is_err());
    let recovery = witness(&table, RECOVERY, &clock);
    let (certificate, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert_eq!(view.latest, Some(digest));
    assert_eq!(view.fence, Some(fence));
    assert_eq!(certificate.successors.len(), 3);
    assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_ok());
    assert_eq!(FamilyWitnessRead::read_index(recovery.as_ref(), &family()).await.unwrap(), Some(head));
    assert_eq!(recovery.committed_at(&family(), 1).await.unwrap(), head);

    recovery.advance_floor(CELL, &bucket(1), 8).await.unwrap();
    let (certificate, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_ok());
    assert_eq!(view.live_buckets[0].restorable_floor, 8);
}

#[tokio::test]
async fn family_successors_commit_once_per_revision_and_reads_probe_past_the_tip_hint() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = witness(&table, SERVING, &clock);
    let recovery = witness(&table, RECOVERY, &clock);
    let first = HeadIdentity { revision: 1, digest: [1; 32] };
    let rival = HeadIdentity { revision: 1, digest: [9; 32] };
    table.fault_next_put(SERVING, WriteFault::AppliedReplyLost);
    serving.compare_and_advance(&family(), None, first).await.unwrap();
    assert!(recovery.compare_and_advance(&family(), None, rival).await.is_err());
    assert_eq!(recovery.committed_at(&family(), 1).await.unwrap(), first);

    let second = HeadIdentity { revision: 2, digest: [2; 32] };
    let key = WitnessKey::family_revision(&family(), 2);
    let record = encode(&FamilyRevisionRecord { identity: second, predecessor: Some(first) }).unwrap();
    assert_eq!(table.replica(THIRD).put(&key, None, &record).await.unwrap(), Put::Applied);
    assert_eq!(FamilyWitnessRead::read_index(recovery.as_ref(), &family()).await.unwrap(), Some(second));
    assert!(serving.compare_and_advance(&family(), Some(rival), HeadIdentity { revision: 2, digest: [3; 32] }).await.is_err());
}

#[tokio::test]
async fn the_fence_admits_controls_loss_decision_once_and_refuses_another_reader_grant() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let declared = admitted(loss("replacement"));
    let authority = JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone());
    let longer = AdmittedLoss { reader_expires_at: Timestamp(600), ..declared.clone() };

    table.fault_next_put(SERVING, WriteFault::AppliedReplyLost);
    let fence = authority.fence(&declared).await.unwrap();
    assert_eq!(fence.reader_expires_at, declared.reader_expires_at);
    assert_eq!(authority.fence(&declared).await.unwrap(), fence);
    assert!(authority.fence(&longer).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));

    let fresh = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let source = enrolled(&fresh, &clock).await;
    clock.set(500);
    let expired = JournalWriterAuthority::new(Arc::new(activation_for_test()), source.clone());
    assert!(expired.fence(&declared).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
    assert!(matches!(source.read_generation(CELL).await.unwrap(), WriterGeneration::Serving { admitted_loss: None, .. }));
}

async fn recovery_keys(region: &str) -> (KeyHomeRecoveryKeys, Arc<crate::BucketKeyService>, Arc<crate::keyrings::LineageSecrets>) {
    let generations = Arc::new(crate::BucketKeyService::memory(StorageDomain::new("domain").unwrap()).await.unwrap());
    let home = Arc::new(crate::keyrings::PublicationKeyHome::open(
        "domain", Arc::new(keyhome::MemoryKeyBucket::new("a")), Arc::new(keyhome::MemoryKeyBucket::new("b")),
    ).await.unwrap());
    let lineages = Arc::new(crate::keyrings::LineageSecrets::new(home, Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([5; 32])))));
    let keys = KeyHomeRecoveryKeys::new(region.into(), Arc::clone(&generations), Arc::clone(&lineages)).unwrap();
    (keys, generations, lineages)
}

#[tokio::test]
async fn recovery_keys_derive_one_bucket_key_per_regional_generation_and_never_the_escrow() {
    use crate::{KeyService, names::KeyName};
    let (keys, generations, _) = recovery_keys(RECOVERY).await;
    let certified = bucket(1);
    let regional = certified.regional_keys[1].generation;
    let name = KeyName {
        space: rtdb_value::coord::SpaceId::catalog(rtdb_value::coord::DatabaseId(regional.database.into_bytes())),
        generation: regional.number,
    };
    assert!(keys.open(&certified, regional).await.is_err(), "an absent generation derives nothing");
    generations.create(name).await.unwrap();
    let first = keys.open(&certified, regional).await.unwrap();
    assert_eq!(*keys.open(&certified, regional).await.unwrap(), *first);

    let other = certified.regional_keys[0].generation;
    generations.create(KeyName { generation: other.number, ..name }).await.unwrap();
    assert_ne!(*keys.open(&certified, other).await.unwrap(), *first, "each region's copy has its own generation key");
    generations.create(KeyName { generation: certified.escrow.number, ..name }).await.unwrap();
    assert!(keys.open(&certified, certified.escrow).await.unwrap_err().code == crate::errors::KEY_HOME_FAULT,
        "the escrow generation never opens as a regional bucket key");
    let longer = Bucket { expires_at: Timestamp(2_100), ..certified.clone() };
    assert_ne!(*keys.open(&longer, regional).await.unwrap(), *first, "the key binds the exact bucket");
    let foreign = Bucket { domain: "other".into(), ..certified };
    assert!(keys.open(&foreign, regional).await.is_err());
}

#[tokio::test]
async fn the_source_lineage_opens_only_behind_a_settled_fence_on_a_live_bucket() {
    let (keys, _, lineages) = recovery_keys(RECOVERY).await;
    let founder = crate::names::LineageId(bucket(1).founder.into_bytes());
    lineages.create(founder).await.unwrap();
    assert_eq!(keys.source_lineage(&bucket(1)).await.unwrap(), lineages.key(founder).await.unwrap());

    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let authority = WitnessRecoveryAuthority::new(serving.clone(), CELL.into(), RECOVERY.into(), Arc::new(keys), Arc::new(NoKeys));
    assert!(authority.source_lineage(&bucket(1)).await.is_err(), "a serving source never hands out its lineage");

    let declared = admitted(loss("replacement"));
    JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone()).fence(&declared).await.unwrap();
    assert_eq!(authority.source_lineage(&bucket(1)).await.unwrap(), lineages.key(founder).await.unwrap());
    clock.set(500);
    assert!(authority.source_lineage(&bucket(1)).await.is_err(), "an expired reader grant opens nothing");
}
