use rtdb_value::error::public;
use std::sync::atomic::{AtomicI64, Ordering};

use rtdb_effects::manual::SharedWall;

use super::{
    authority::{CommittedEvidence, RecoveryKeys, ReplicaRecoveryKeys, WitnessRecoveryAuthority},
    memory::{MemoryWitnessTable, WriteFault},
    *,
};
use crate::family_head::recovery::{
    ClosureReplay, CommittedRecoveryState, Exposure, RecoveryAuthority, RecoveryExposure, Tenure, activation_for_test,
    buckets::DestroyedBucket,
    cell::{JournalWriterAuthority, ShippedDatabaseCut, WriterAuthority, keeper_rounds::round_at, publish_cell_cut},
};
use rtdb_recovery_proof::{Generation, RegionalKey, verified::{verify_fenced_database_cut, verify_latest_cell_cut}};
use rtdb_keys::DataKey;
use crate::family_head::FamilyHeader;
use rtdb_domain::storage_domain::StorageDomain;

const SERVING: &str = "eu-west-1";
const RECOVERY: &str = "eu-west-2";
const THIRD: &str = "eu-central-1";
const CELL: &str = "source";

fn admitted(loss: RegionLoss) -> AdmittedLoss {
    AdmittedLoss { loss, reader_expires_at: Timestamp(500) }
}

/// The loss of a Cell whose newest certified cut, at log position 10, this publishes.
async fn declared_loss(source: &RecoveryWitness) -> AdmittedLoss {
    let manifest_digest = publish(source, 1, 10).await;
    admitted(RegionLoss { manifest_digest, ..loss("replacement") })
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
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket: bucket(database),
        writer_epoch: NonZeroU64::new(4).unwrap(),
        covered_position: position,
        covered_version: position,
        covered_time: Timestamp(150),
        bucket_time: Timestamp(150),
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
    serving.register_bucket(CELL, &bucket(1), window(), Version(0)).await.unwrap();
    serving
}

#[tokio::test]
async fn changing_class_cannot_duplicate_close_or_revive_the_same_physical_keys() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let witness = enrolled(&table, &Clock::at(150)).await;
    let original = bucket(1);
    let alias = Bucket { class: "other".into(), ..original.clone() };
    assert!(witness.register_bucket(CELL, &alias, window(), Version(0)).await.is_err());
    assert!(witness.close_bucket(CELL, &DestroyedBucket::for_test(alias.clone())).await.is_err());
    witness.close_bucket(CELL, &DestroyedBucket::for_test(original.clone())).await.unwrap();
    witness.close_bucket(CELL, &DestroyedBucket::for_test(original.clone())).await.unwrap();
    assert!(witness.register_bucket(CELL, &alias, window(), Version(0)).await.is_err());
}

async fn publish(witness: &RecoveryWitness, barrier: u64, position: u64) -> [u8; 32] {
    let (barrier, shipped) = reserve(witness, barrier, position).await;
    let certificate = publish_cell_cut(&activation_for_test(), CELL, barrier, vec![shipped], witness).await.unwrap();
    certificate.manifest.digest().unwrap()
}

async fn reserve(witness: &RecoveryWitness, barrier: u64, position: u64) -> (NonZeroU64, ShippedDatabaseCut) {
    let barrier = NonZeroU64::new(barrier).unwrap();
    let shipped = DatabaseCut {
        certificate_locator: format!("recovery/source/{:020}/one/certificate", barrier.get()),
        ..cut(1, position)
    };
    witness.reserve_barrier(&CellBarrier {
        cell: CELL.into(),
        source_region: SERVING.into(),
        partner_region: RECOVERY.into(),
        prefix: "recovery/source".into(),
        barrier,
        census: Timestamp(150),
        databases: vec![BarrierDatabase::from(&shipped)],
        parked: Default::default(),
        unread: Default::default(),
    }).await.unwrap();
    (barrier, ShippedDatabaseCut::for_test(shipped))
}

#[tokio::test]
async fn a_cell_with_more_databases_than_one_item_holds_keeps_its_coverage() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = witness(&table, SERVING, &clock);
    serving.enroll_cell(CELL, Uuid::from_u128(1), NonZeroU64::new(4).unwrap()).await.unwrap();
    let cuts: Vec<_> = (1..=1_000).map(|database| DatabaseCut {
        certificate_locator: format!("recovery/source/park/{database}/certificate"), ..cut(database, 10)
    }).collect();
    for cut in &cuts {
        serving.register_bucket(CELL, &cut.bucket, window(), Version(0)).await.unwrap();
    }
    let barrier = |parked: &[DatabaseCut]| CellBarrier {
        cell: CELL.into(),
        source_region: SERVING.into(),
        partner_region: RECOVERY.into(),
        prefix: "recovery/source".into(),
        barrier: NonZeroU64::MIN,
        census: Timestamp(150),
        databases: parked.iter().map(BarrierDatabase::from).collect(),
        parked: parked.iter().map(|cut| (cut.bucket.database, cut.clone())).collect(),
        unread: Default::default(),
    };
    assert!(encode(&BarrierRecord::from(&barrier(&cuts))).unwrap().len() > MAX_RECORD_BYTES, "the census needs more than one item");
    serving.reserve_barrier(&barrier(&cuts)).await.unwrap();
    serving.reserve_barrier(&barrier(&cuts)).await.unwrap();
    let other: Vec<_> = cuts.iter().map(|cut| DatabaseCut { certificate_digest: [9; 32], ..cut.clone() }).collect();
    assert!(serving.reserve_barrier(&barrier(&other)).await.is_err(), "one barrier has one census, whatever its size");
    let shipped = cuts.iter().cloned().map(ShippedDatabaseCut::for_test).collect();
    publish_cell_cut(&activation_for_test(), CELL, NonZeroU64::MIN, shipped, serving.as_ref()).await.unwrap();

    let recovery = witness(&table, RECOVERY, &clock);
    let (certificate, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert_eq!(certificate.manifest.databases, cuts);
    assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_ok());

    // One closed bucket ends the cut of its own database alone.
    let closed = &cuts[499].bucket;
    serving.close_bucket(CELL, &DestroyedBucket::for_test(closed.clone())).await.unwrap();
    let (certificate, view) = recovery.latest(CELL).await.unwrap().unwrap();
    let coverage = verify_latest_cell_cut(&certificate, CELL, &view).unwrap();
    assert!(coverage.cut().database(closed.database).unwrap_err().is(&Kind::NotFound(NotFoundKind::KeyExpired)));
    assert_eq!(coverage.cut().living().count(), cuts.len() - 1);
}

#[tokio::test]
async fn a_pass_that_misses_a_database_keeps_its_cut_and_cannot_drop_it() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    serving.register_bucket(CELL, &bucket(2), window(), Version(0)).await.unwrap();
    let [damaged, unborn] = [2, 3].map(Uuid::from_u128);
    let pass = async |barrier: u64, certified: &[(u128, u64)], unread: &[Uuid]| {
        let cuts: Vec<_> = certified.iter().map(|(database, position)| DatabaseCut {
            certificate_locator: format!("recovery/source/{barrier:020}/{database}/certificate"), ..cut(*database, *position)
        }).collect();
        let barrier = NonZeroU64::new(barrier).unwrap();
        serving.reserve_barrier(&CellBarrier {
            cell: CELL.into(), source_region: SERVING.into(), partner_region: RECOVERY.into(), prefix: "recovery/source".into(),
            barrier, census: Timestamp(i64::try_from(barrier.get()).unwrap()), databases: cuts.iter().map(BarrierDatabase::from).collect(), parked: Default::default(),
            unread: unread.iter().copied().collect(),
        }).await.unwrap();
        let shipped = cuts.into_iter().map(ShippedDatabaseCut::for_test).collect();
        publish_cell_cut(&activation_for_test(), CELL, barrier, shipped, serving.as_ref()).await
    };
    let first = pass(1, &[(1, 10), (2, 10)], &[]).await.unwrap();
    let whole = first.manifest;
    let digest = whole.digest().unwrap();
    let mut wrong = digest;
    wrong[0] ^= 1;
    assert!(serving.publish(&whole, wrong).await.is_err());
    assert_eq!(serving.publish(&whole, digest).await.unwrap(), first.before);
    pass(2, &[], &[Uuid::from_u128(1), damaged]).await.unwrap_err();
    assert_eq!(serving.newest(CELL).await.unwrap().unwrap(), whole, "a pass that certified nothing moves nothing");

    for barrier in [3, 4] {
        let point = pass(barrier, &[(1, 10 + barrier)], &[damaged, unborn]).await.unwrap().manifest;
        assert_eq!(point.databases[0].covered_position, 10 + barrier);
        assert_eq!(point.databases[1], whole.databases[1], "the missed database keeps its cut over any number of passes");
        assert_eq!(point.behind, [(damaged, Some(Timestamp(1))), (unborn, None)].into());

        let mut dropped = CellManifest { barrier: NonZeroU64::new(barrier + 10).unwrap(), ..point.clone() };
        dropped.databases.pop();
        dropped.behind.insert(damaged, None);
        let mut reservation = serving.barrier(CELL, point.barrier).await.unwrap();
        reservation.barrier = dropped.barrier;
        dropped.databases[0].certificate_locator = format!("recovery/source/{:020}/1/certificate", dropped.barrier);
        serving.reserve_barrier(&reservation).await.unwrap();
        assert!(serving.publish(&dropped, dropped.digest().unwrap()).await.is_err(), "a coordinator cannot leave out a cut that stands");
        assert_eq!(serving.newest(CELL).await.unwrap().unwrap(), point);
    }

    // A tenant raises the floor of its own database above the cut. The others stay restorable.
    serving.advance_floor(CELL, &bucket(2), Version(11)).await.unwrap();
    let (certificate, view) = serving.latest(CELL).await.unwrap().unwrap();
    let coverage = verify_latest_cell_cut(&certificate, CELL, &view).unwrap();
    assert!(coverage.cut().database(damaged).unwrap_err().has_detail(public::CUT_RETIRED));
    assert_eq!(coverage.cut().database(Uuid::from_u128(1)).unwrap().covered_position, 14);
}

#[tokio::test]
async fn a_host_clock_that_runs_fast_holds_no_other_process_back() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let fast = witness(&table, SERVING, &Clock::at(5_000));
    fast.enroll_cell(CELL, Uuid::from_u128(1), NonZeroU64::new(4).unwrap()).await.unwrap();
    fast.register_bucket(CELL, &bucket(1), window(), Version(0)).await.unwrap();
    assert_eq!(fast.next_barrier(CELL).await.unwrap().get(), 1);

    let exact = witness(&table, RECOVERY, &Clock::at(150));
    let barrier = exact.next_barrier(CELL).await.unwrap().get();
    assert_eq!(barrier, 2, "no clock numbers a barrier");
    publish(&exact, barrier, 10).await;
    assert_eq!(fast.next_barrier(CELL).await.unwrap().get(), 3);
    let (certificate, view) = exact.latest(CELL).await.unwrap().unwrap();
    assert_eq!(view.now, Timestamp(150));
    assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_ok());
    let (certificate, view) = fast.latest(CELL).await.unwrap().unwrap();
    assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_err(), "the fast clock refuses its own process alone");
}

#[tokio::test]
async fn closed_buckets_leave_nothing_behind_on_their_page() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let serving = enrolled(&table, &Clock::at(150)).await;
    let mut next = bucket(1);
    for epoch in 2..=50 {
        serving.close_bucket(CELL, &DestroyedBucket::for_test(next.clone())).await.unwrap();
        assert!(serving.register_bucket(CELL, &next, window(), Version(0)).await.is_err(), "a closed bucket never comes back");
        let database = next.database;
        let number = |below: u64| Generation { database, number: 3 * epoch - below };
        next = Bucket {
            epoch: NonZeroU64::new(epoch).unwrap(),
            start: Timestamp(next.start.0 + 100),
            expires_at: Timestamp(next.expires_at.0 + 100),
            regional_keys: [
                RegionalKey { region: SERVING.into(), generation: number(2) },
                RegionalKey { region: RECOVERY.into(), generation: number(1) },
            ],
            escrow: number(0),
            ..next
        };
        serving.register_bucket(CELL, &next, window(), Version(0)).await.unwrap();
        assert_eq!(serving.read_page(CELL, bucket_page(database)).await.unwrap().live.len(), 1);
    }
}

#[tokio::test]
async fn two_barriers_publish_the_same_exact_park_certificate_and_refuse_it_after_bucket_expiry() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let source = enrolled(&table, &clock).await;
    let park = ParkBinding { database: Uuid::from_u128(1), segment: 22, root: [4; 32], through: 10 };
    let cut = DatabaseCut {
        certificate_locator: "recovery/source/park/one/certificate".into(),
        covered_time: Timestamp(90),
        ..cut(1, 10)
    };
    let first = HeadIdentity { revision: 1, digest: [1; 32] };
    source.compare_and_advance(&family(), None, first).await.unwrap();
    source.record_parked(CELL, &park, ShippedDatabaseCut::under(cut.clone(), first)).await.unwrap();
    let observed = source.parked_cut(CELL, &park).await.unwrap().unwrap();
    assert_eq!(observed, cut);
    assert!(source.parked_cut(CELL, &ParkBinding { segment: 23, ..park }).await.unwrap().is_none());

    let barrier = |id| CellBarrier {
        cell: CELL.into(),
        source_region: SERVING.into(),
        partner_region: RECOVERY.into(),
        prefix: "recovery/source".into(),
        barrier: NonZeroU64::new(id).unwrap(),
        census: Timestamp(150),
        databases: vec![BarrierDatabase::from(&observed)],
        parked: [(observed.bucket.database, observed.clone())].into(),
        unread: Default::default(),
    };
    for id in [1, 2] {
        let reservation = barrier(id);
        source.reserve_barrier(&reservation).await.unwrap();
        let certificate = publish_cell_cut(
            &activation_for_test(), CELL, reservation.barrier, vec![ShippedDatabaseCut::for_test(cut.clone())], source.as_ref(),
        ).await.unwrap();
        assert_eq!(certificate.manifest.databases, [cut.clone()]);
        let view = source.view(CELL, &[cut.bucket.database]).await.unwrap();
        assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_ok());
    }
    clock.set(cut.bucket.expires_at.0);
    let reservation = barrier(3);
    source.reserve_barrier(&reservation).await.unwrap();
    assert!(publish_cell_cut(
        &activation_for_test(), CELL, reservation.barrier, vec![ShippedDatabaseCut::for_test(cut)], source.as_ref(),
    ).await.is_err());
}

#[tokio::test]
async fn a_parked_image_is_reused_only_under_the_family_head_that_it_names() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let source = enrolled(&table, &Clock::at(150)).await;
    let park = ParkBinding { database: Uuid::from_u128(1), segment: 22, root: [4; 32], through: 10 };
    let [first, second] = [1, 2].map(|revision| HeadIdentity { revision, digest: [u8::try_from(revision).unwrap(); 32] });
    source.compare_and_advance(&family(), None, first).await.unwrap();
    source.record_parked(CELL, &park, ShippedDatabaseCut::under(cut(1, 10), first)).await.unwrap();
    assert_eq!(source.parked_cut(CELL, &park).await.unwrap(), Some(cut(1, 10)));

    source.compare_and_advance(&family(), Some(first), second).await.unwrap();
    assert_eq!(source.parked_cut(CELL, &park).await.unwrap(), None);

    let again = DatabaseCut { certificate_digest: [9; 32], ..cut(1, 10) };
    source.record_parked(CELL, &park, ShippedDatabaseCut::under(again.clone(), second)).await.unwrap();
    assert_eq!(source.parked_cut(CELL, &park).await.unwrap(), Some(again.clone()));
    assert!(source.record_parked(CELL, &park, ShippedDatabaseCut::under(cut(1, 10), first)).await.is_err());
    assert_eq!(source.parked_cut(CELL, &park).await.unwrap(), Some(again));
}

#[tokio::test]
async fn a_lost_writer_fence_has_one_winner_across_a_cross_region_write_conflict() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let recovery = witness(&table, RECOVERY, &clock);
    let declared = declared_loss(&serving).await;
    serving.admit_loss(&declared).await.unwrap();
    assert!(recovery.admit_loss(&admitted(loss("elsewhere"))).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));

    let active = Arc::new(activation_for_test());
    let from_serving = JournalWriterAuthority::new(Arc::clone(&active), serving.clone());
    let from_recovery = JournalWriterAuthority::new(Arc::clone(&active), recovery.clone());
    table.fault_next_put(SERVING, WriteFault::ReplicatedWriteConflict);
    table.fault_next_put(RECOVERY, WriteFault::AppliedReplyLost);
    assert!(from_serving.fence(&declared).await.unwrap_err().prior_use_unknown());
    let grant = from_recovery.fence(&declared).await.unwrap();
    assert_eq!(grant.fence.generation.get(), 5);

    assert_eq!(from_serving.fence(&declared).await.unwrap(), grant);
    assert_eq!(from_recovery.fence(&declared).await.unwrap(), grant);
    assert!(from_recovery.fence(&admitted(loss("elsewhere"))).await.is_err());
    let skipped = ReaderGrant {
        fence: WriterFence { generation: NonZeroU64::new(6).unwrap(), ..grant.fence.clone() }, ..grant.clone()
    };
    assert!(recovery.compare_and_retire(&skipped).await.is_err());
    for replica in [&serving, &recovery] {
        let generation = replica.read_generation(CELL).await.unwrap();
        assert!(matches!(&generation, WriterGeneration::Retired(settled) if *settled == grant));
        assert!(generation.admit(NonZeroU64::new(4).unwrap()).is_err());
        assert!(generation.admit(grant.fence.generation).is_err());
    }
}

#[tokio::test]
async fn a_loss_names_the_newest_cut_and_no_later_one_is_published_over_it() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let source = enrolled(&table, &clock).await;
    let partner = witness(&table, RECOVERY, &clock);
    assert!(partner.admit_loss(&admitted(loss("replacement"))).await.is_err(), "a Cell without a cut has nothing to bring back");
    let outdated = declared_loss(&source).await;
    let newest = publish(&source, 2, 11).await;
    assert!(partner.admit_loss(&outdated).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Conflict)));
    assert!(matches!(source.read_generation(CELL).await.unwrap(), WriterGeneration::Serving { admitted_loss: None, .. }));

    let declared = admitted(RegionLoss { manifest_digest: newest, ..loss("replacement") });
    partner.admit_loss(&declared).await.unwrap();
    // The source is cut off from Control only, and its next pass comes between the admission and the fence.
    let (reserved, later) = reserve(&source, 3, 12).await;
    let refused = publish_cell_cut(&activation_for_test(), CELL, reserved, vec![later], source.as_ref()).await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)));
    let grant = JournalWriterAuthority::new(Arc::new(activation_for_test()), partner.clone()).fence(&declared).await.unwrap();
    let (certificate, view) = partner.latest(CELL).await.unwrap().unwrap();
    let selected = verify_fenced_database_cut(&certificate, CELL, newest, bucket(1).database, &view).unwrap();
    assert_eq!((selected.grant(), selected.database().covered_position), (&grant, 11));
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
    let first = cut(2, 20);
    let next = Bucket {
        epoch: NonZeroU64::new(2).unwrap(), start: Timestamp(200), expires_at: Timestamp(1_200), ..first.bucket.clone()
    };
    let rotated = DatabaseCut { bucket: next, bucket_time: Timestamp(200), ..first.clone() };
    assert_eq!(serving.record_publication(&family(), &first).await.unwrap().get(), 1);
    assert_eq!(serving.record_publication(&family(), &rotated).await.unwrap().get(), 2, "the same commit in a later bucket");
    assert_eq!(serving.record_publication(&family(), &rotated).await.unwrap().get(), 2);
    assert!(serving.record_publication(&family(), &first).await.is_err(), "an earlier expiry never comes back");
    clock.set(1_100);
    let newest = async |now| serving.newest_eligible(&family(), Uuid::from_u128(1), NonZeroU64::new(4).unwrap(), now).await;
    let expiry = bucket(1).expires_at.0;
    assert!(newest(round_at(expiry - 1)).await.unwrap().is_some(), "a host clock past the expiry rules out no publication");
    assert!(newest(round_at(expiry)).await.unwrap().is_none());
    let straddling = logkeeper_law::quorum_online_bounds(
        &[expiry], 0, 0, logkeeper_law::ClockBounds { max_behind_us: 10, max_ahead_us: 10, max_rate_ppm: 0 },
    ).unwrap();
    assert!(matches!(newest(straddling).await, Err(CertificateReadRefusal::Unavailable(_))));
    assert!(matches!(serving.live_bucket(CELL, &bucket(1)).await,
        Err(error) if error.is(&Kind::NotFound(NotFoundKind::KeyExpired))));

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

    async fn source_lineage(&self, _: &Bucket) -> Result<rtdb_keys::keyrings::LineageKey> {
        use rtdb_effects::deterministic::{Seed, SeededEntropy};
        let key = bijection_effects::Entropy::draw_key(&SeededEntropy::new(Seed(6))).unwrap();
        Ok(rtdb_keys::keyrings::LineageKey::new(Uuid::from_u128(9), key))
    }
}

#[async_trait]
impl CommittedEvidence for NoKeys {
    async fn tenure(&self, _: &Bucket, _: NonZeroU64, _: u64) -> Result<Tenure> {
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
    let declared = declared_loss(&serving).await;
    serving.admit_loss(&declared).await.unwrap();
    let fence = JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone()).fence(&declared).await.unwrap().fence;
    let first = HeadIdentity { revision: 1, digest: [1; 32] };
    serving.compare_and_advance(&family(), None, first).await.unwrap();

    let recovery = witness(&table, RECOVERY, &clock);
    let authority = WitnessRecoveryAuthority::new(
        recovery.clone(), CELL.into(), RECOVERY.into(), Arc::new(NoKeys), Arc::new(NoKeys),
    );
    let certified = cut(1, 10);
    let region = certified.bucket.regional_keys[1].clone();
    let at = Arc::new(AtomicI64::new(150));
    let exposure = |replacement: u128, observed_family| RecoveryExposure {
        cut: &certified, region: &region, fence: &fence, observed_family, replacement: Uuid::from_u128(replacement),
        now: round_at(at.load(Ordering::SeqCst)),
    };
    // The spent id was not fenced, so the name stays.
    let exposed = async || recovery.give_up_exposure(CELL, fence.loss.operation, certified.bucket.database, Uuid::from_u128(40), false)
        .await.unwrap();
    table.fault_next_put(RECOVERY, WriteFault::AppliedReplyLost);
    assert_eq!(authority.register_exposure(exposure(40, first)).await.unwrap(), Exposure::Registered);
    assert_eq!(exposed().await, Some(Uuid::from_u128(40)));
    assert_eq!(authority.register_exposure(exposure(40, first)).await.unwrap(), Exposure::Registered);
    assert!(authority.register_exposure(exposure(41, first)).await.is_err());

    let second = HeadIdentity { revision: 2, digest: [2; 32] };
    recovery.compare_and_advance(&family(), Some(first), second).await.unwrap();
    assert_eq!(authority.register_exposure(exposure(40, first)).await.unwrap(), Exposure::HeadChanged);
    let retry = ExposureRecord {
        cut: certified.clone(), region: region.region.clone(), fence: fence.clone(),
        observed_family: second, replacement: Uuid::from_u128(40),
    };
    let mut other_fence = fence.clone();
    other_fence.generation = NonZeroU64::new(fence.generation.get() + 1).unwrap();
    for changed in [
        ExposureRecord { cut: cut(1, 11), ..retry.clone() },
        ExposureRecord { region: THIRD.into(), ..retry.clone() },
        ExposureRecord { fence: other_fence, ..retry },
    ] {
        assert!(recovery.register_exposure_record(changed).await.is_err());
    }
    assert_eq!(authority.register_exposure(exposure(40, second)).await.unwrap(), Exposure::Registered);

    // A delayed attempt passed the tip read before the newer registration.
    for observed_family in [first, HeadIdentity { revision: second.revision, digest: [3; 32] }] {
        assert!(recovery.register_exposure_record(ExposureRecord {
            cut: certified.clone(), region: region.region.clone(), fence: fence.clone(),
            observed_family, replacement: Uuid::from_u128(40),
        }).await.is_err());
    }
    assert_eq!(authority.register_exposure(exposure(40, second)).await.unwrap(), Exposure::Registered);

    clock.set(100);
    at.store(500, Ordering::SeqCst);
    assert!(
        authority.register_exposure(exposure(40, second)).await.unwrap_err().is(&Kind::NotFound(NotFoundKind::KeyExpired)),
        "the keeper round decides, whatever the witness's host clock reads",
    );
    serving.admit_loss(&AdmittedLoss { reader_expires_at: Timestamp(900), ..declared }).await.unwrap();
    assert_eq!(
        authority.register_exposure(exposure(40, second)).await.unwrap(), Exposure::Registered,
        "a renewed grant admits the reader again, under the fence that the exposure already names",
    );

    // Only a replacement that was never born gives its name up. It never gets it back, and another one takes its place.
    let give_up = async |replacement: u128, fenced| {
        recovery.give_up_exposure(CELL, fence.loss.operation, certified.bucket.database, Uuid::from_u128(replacement), fenced).await.unwrap()
    };
    assert_eq!(give_up(41, true).await, Some(Uuid::from_u128(40)));
    assert_eq!(give_up(40, false).await, Some(Uuid::from_u128(40)));
    for _ in 0..2 { assert_eq!(give_up(40, true).await, None); }
    assert!(authority.register_exposure(exposure(40, second)).await.is_err());
    assert_eq!(authority.register_exposure(exposure(41, second)).await.unwrap(), Exposure::Registered);
    assert_eq!(give_up(41, true).await, None);
    assert!(authority.register_exposure(exposure(40, second)).await.is_err(), "the first one stays given up");
}

#[tokio::test]
async fn a_lost_region_leaves_coverage_fence_and_family_reads_and_writes_in_the_two_survivors() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let declared = declared_loss(&serving).await;
    let digest = declared.loss.manifest_digest;
    serving.advance_floor(CELL, &bucket(1), Version(5)).await.unwrap();
    serving.admit_loss(&declared).await.unwrap();
    let grant = JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone()).fence(&declared).await.unwrap();
    let head = HeadIdentity { revision: 1, digest: [1; 32] };
    serving.compare_and_advance(&family(), None, head).await.unwrap();

    table.lose(SERVING);
    assert!(serving.latest(CELL).await.is_err());
    let recovery = witness(&table, RECOVERY, &clock);
    let (certificate, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert_eq!(view.latest, Some(digest));
    assert_eq!(view.writer, WriterGeneration::Retired(grant));
    assert_eq!(certificate.successors.len(), 2, "the admission and the fence");
    assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_ok());
    assert_eq!(FamilyWitnessRead::read_index(recovery.as_ref(), &family()).await.unwrap(), Some(head));
    assert_eq!(recovery.committed_at(&family(), 1).await.unwrap(), head);

    recovery.advance_floor(CELL, &bucket(1), Version(8)).await.unwrap();
    let (certificate, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert!(verify_latest_cell_cut(&certificate, CELL, &view).is_ok());
    assert_eq!(view.live_buckets[0].restorable_floor, Version(8));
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
    let declared = declared_loss(&serving).await;
    let authority = JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone());
    let longer = AdmittedLoss { reader_expires_at: Timestamp(600), ..declared.clone() };

    table.fault_next_put(SERVING, WriteFault::AppliedReplyLost);
    let grant = authority.fence(&declared).await.unwrap();
    assert_eq!(grant.expires_at, declared.reader_expires_at);
    assert_eq!(authority.fence(&declared).await.unwrap(), grant);
    clock.set(500);
    table.fault_next_put(SERVING, WriteFault::AppliedReplyLost);
    let renewed = authority.fence(&longer).await.unwrap();
    assert_eq!(renewed, ReaderGrant { expires_at: longer.reader_expires_at, ..grant.clone() }, "a grant that ended comes back");
    let (certificate, view) = serving.latest(CELL).await.unwrap().unwrap();
    let cut = verify_latest_cell_cut(&certificate, CELL, &view).unwrap();
    assert_eq!(grant.fence.verify(cut.cut(), &view).unwrap(), &renewed, "what named the fence before the renewal still stands");
    clock.set(150);

    let fresh = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let source = enrolled(&fresh, &clock).await;
    let declared = declared_loss(&source).await;
    clock.set(500);
    let expired = JournalWriterAuthority::new(Arc::new(activation_for_test()), source.clone());
    assert!(expired.fence(&declared).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
    assert!(matches!(source.read_generation(CELL).await.unwrap(), WriterGeneration::Serving { admitted_loss: None, .. }));
}

#[tokio::test]
async fn the_recovery_view_carries_the_serving_generation_and_its_admitted_loss() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let declared = declared_loss(&serving).await;
    let recovery = witness(&table, RECOVERY, &clock);
    let generation = NonZeroU64::new(4).unwrap();

    let (_, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert_eq!(view.writer, WriterGeneration::Serving { generation, admitted_loss: None });
    assert_eq!(view.fence(), None);
    recovery.admit_loss(&declared).await.unwrap();
    let (_, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert_eq!(view.writer, WriterGeneration::Serving { generation, admitted_loss: Some(declared.clone()) });

    let grant = JournalWriterAuthority::new(Arc::new(activation_for_test()), recovery.clone()).fence(&declared).await.unwrap();
    let (_, view) = recovery.latest(CELL).await.unwrap().unwrap();
    assert_eq!(view.grant(), Some(&grant));
}

#[tokio::test]
async fn a_loss_renews_its_reader_grant_only_later_and_also_after_the_fence() {
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let source = enrolled(&table, &clock).await;
    let generation = NonZeroU64::new(4).unwrap();
    let declared = declared_loss(&source).await;
    let renewed = AdmittedLoss { reader_expires_at: Timestamp(900), ..declared.clone() };
    source.admit_loss(&declared).await.unwrap();

    clock.set(500);
    let authority = JournalWriterAuthority::new(Arc::new(activation_for_test()), source.clone());
    assert!(authority.fence(&declared).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)), "the grant expired unfenced");
    table.fault_next_put(SERVING, WriteFault::AppliedReplyLost);
    source.admit_loss(&renewed).await.unwrap();
    source.admit_loss(&renewed).await.unwrap();
    source.admit_loss(&declared).await.unwrap();
    assert_eq!(
        source.read_generation(CELL).await.unwrap(),
        WriterGeneration::Serving { generation, admitted_loss: Some(renewed.clone()) },
        "an earlier grant never lowers the renewed one",
    );
    let elsewhere = AdmittedLoss { reader_expires_at: Timestamp(950), ..admitted(loss("elsewhere")) };
    assert!(source.admit_loss(&elsewhere).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
    let earlier = AdmittedLoss { reader_expires_at: Timestamp(700), ..declared.clone() };
    source.admit_loss(&earlier).await.unwrap();
    assert!(authority.fence(&earlier).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)), "only the recorded grant fences");

    let grant = authority.fence(&renewed).await.unwrap();
    assert_eq!((grant.fence.generation.get(), grant.expires_at), (5, Timestamp(900)));
    let later = AdmittedLoss { reader_expires_at: Timestamp(1_000), ..declared.clone() };
    source.admit_loss(&later).await.unwrap();
    source.admit_loss(&renewed).await.unwrap();
    assert!(source.admit_loss(&AdmittedLoss { reader_expires_at: Timestamp(2_000), ..elsewhere }).await.is_err());
    let longer = ReaderGrant { expires_at: Timestamp(1_000), ..grant };
    assert_eq!(source.read_generation(CELL).await.unwrap(), WriterGeneration::Retired(longer));
}

mod tenures {
    use {logkeeper_contract::{
    BatchSeal, Checkpoint, CheckpointEvidence, ClusterId, FenceCertificate, Generation, HeadVersion, KeeperId, LOG_FORMAT, LogId,
    LogRef, Lsn, Member, NO_ROOT, NodeId, ScopeId, Signer as SegmentSigner, Zone, chain_base,
}, logkeeper_proto::{Predecessor, SegmentGenesis, SegmentRef}};
    use logkeeper_testkit::{TestIdentities, bind_writer, group_in, older_header, unbound_writer};
    use rtdb_crypto::{Signer as _, SigningKey, signed::{Signable as _, Signed}};

    use super::*;
    use crate::family_head::recovery::witness::{authority::WriterTenures, tenure::{PoolSignerKeys, PoolTenures, TenureStatement}};

    const EPOCH: NonZeroU64 = NonZeroU64::new(4).unwrap();
    const SEGMENT_KEY: [u8; 32] = [5; 32];

    fn pool_key(seed: u8) -> SigningKey { SigningKey::from_ed25519_seed(&[seed; 32]) }

    fn keys(present: &SigningKey, former: &[&SigningKey]) -> PoolSignerKeys {
        PoolSignerKeys::new(present.public_key().clone(), former.iter().map(|key| key.public_key().clone()))
    }

    fn member(k: u128) -> Member {
        Member {
            keeper: KeeperId(k), zone: Zone::new(["a", "b", "c"][(k - 1) as usize]).unwrap(),
            store: logkeeper_contract::StoreIncarnation::volatile(KeeperId(k)),
        }
    }

    /// A segment of `bucket(database)`'s database from position 11.
    fn segment(database: u128) -> SegmentRef {
        let log_ref = LogRef {
            cluster: ClusterId::new(CELL).unwrap(),
            owner: group_in(ScopeId::new("domain").unwrap(), "pool"),
            log: LogId(database),
        };
        let members: Vec<Member> = (1..=3).map(member).collect();
        SegmentRef::new(bind_writer(SegmentGenesis {
            format: LOG_FORMAT,
            admission: 0, quiet_ms: 0,
            log_ref: log_ref.clone(),
            writer: [1; 32],
            writer_node: NodeId(2),
            writer_binding: unbound_writer(),
            segment_key: SegmentSigner::from_seed(&SEGMENT_KEY).public_key(),
            base: Lsn(11),
            predecessor: Predecessor::Checkpoint(Box::new(Checkpoint {
                log_ref: log_ref.clone(),
                through: Lsn(10),
                chain: [3; 32],
                opaque_root_digest: [7; 32],
                evidence: CheckpointEvidence::Sealed {
                    genesis: older_header(log_ref, 1, members.clone()),
                    fence_certificate: FenceCertificate { replies: Vec::new() },
                    tip: None,
                },
            })),
            members,
            nonce: 42,
            last_allowed: Lsn(100),
        }))
    }

    /// The writer's checkpoint at the end of the first batch of `segment`, whose seal says that `commit` is committed.
    fn checkpoint(segment: &SegmentRef, through: u64, commit: u64) -> Checkpoint {
        let chain = [9; 32];
        Checkpoint {
            log_ref: segment.genesis.log_ref.clone(),
            through: Lsn(through),
            chain,
            opaque_root_digest: NO_ROOT,
            evidence: CheckpointEvidence::Committed {
                genesis: segment.genesis.header(),
                batch_seal: BatchSeal::sign_batch(
                    &SegmentSigner::from_seed(&SEGMENT_KEY), segment.id, Lsn(through), Lsn(10), chain_base(segment.id), chain, [6; 32],
                    Lsn(commit),
                ),
            },
        }
    }

    fn generation(segment: &SegmentRef) -> Generation { Generation::at(HeadVersion(EPOCH.get()), segment.id) }

    fn stated(database: u128, through: u64) -> TenureStatement {
        let segment = segment(database);
        TenureStatement::verified(&checkpoint(&segment, through, through), &generation(&segment), EPOCH, &TestIdentities::new()).unwrap()
    }

    #[test]
    fn a_tenure_is_stated_only_from_a_verified_committed_checkpoint_of_the_same_hold() {
        let ids = TestIdentities::new();
        let (ours, other) = (segment(1), segment(2));
        let state = |checkpoint: &Checkpoint, generation: &Generation| TenureStatement::verified(checkpoint, generation, EPOCH, &ids);
        let committed = checkpoint(&ours, 20, 20);
        assert!(state(&committed, &generation(&ours)).is_ok());
        assert!(state(&committed, &generation(&other)).is_err());
        assert!(state(&checkpoint(&ours, 20, 19), &generation(&ours)).is_err(), "the batch is signed and not committed");
        let forged = Checkpoint { chain: [8; 32], ..committed.clone() };
        assert!(state(&forged, &generation(&ours)).is_err());
        let sealed = Checkpoint {
            evidence: CheckpointEvidence::Sealed {
                genesis: ours.genesis.header(), fence_certificate: FenceCertificate { replies: Vec::new() }, tip: None,
            },
            ..committed
        };
        assert!(state(&sealed, &generation(&ours)).is_err());
    }

    #[test]
    fn a_tenure_statement_has_one_encoding() {
        let statement = stated(1, 20);
        let bytes = statement.encode_cbor();
        assert_eq!(TenureStatement::decode_cbor(&bytes), Some(statement));
        assert_eq!(TenureStatement::decode_cbor(&[&bytes[..], &[0]].concat()), None);
        assert_eq!(TenureStatement::decode_cbor(&bytes[..bytes.len() - 1]), None);
    }

    #[tokio::test]
    async fn a_recorded_tenure_opens_the_pools_key_in_the_recovery_region() {
        let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
        let clock = Clock::at(150);
        let pool = pool_key(4);
        let source = PoolTenures::new(witness(&table, SERVING, &clock), keys(&pool, &[]));

        source.record(&stated(1, 20), 11, &pool).await.unwrap();
        source.record(&stated(1, 20), 20, &pool).await.unwrap();
        assert!(source.record(&stated(1, 20), 10, &pool).await.is_err(), "the cut is below the hold");
        assert!(source.record(&stated(1, 20), 21, &pool).await.is_err(), "nothing shows the cut committed");
        assert!(source.record(&stated(1, 20), 15, &pool_key(6)).await.is_err(), "no reader would accept the key");
        source.record(&stated(1, 20), 15, &pool).await.unwrap();
        source.record(&stated(1, 30), 15, &pool).await.unwrap();

        // The serving region is lost: the recovery region's replica of the witness alone answers.
        table.lose(SERVING);
        let partner = PoolTenures::new(witness(&table, RECOVERY, &clock), keys(&pool, &[]));
        let tenure = partner.tenure(&bucket(1), EPOCH, 15).await.unwrap();
        assert_eq!((tenure.start, tenure.end, tenure.epoch, tenure.database), (11, 21, EPOCH, bucket(1).database));
        assert_eq!(tenure.signers, [pool.public_key().clone()]);

        assert!(partner.signer(&bucket(1), EPOCH, 15).await.is_err(), "a tenure reader lends no signer");
        assert!(partner.tenure(&bucket(1), EPOCH, 16).await.is_err(), "no tenure is recorded for another cut");
        assert!(partner.tenure(&bucket(2), EPOCH, 15).await.is_err(), "nor for another database");
        assert!(partner.tenure(&bucket(1), NonZeroU64::new(5).unwrap(), 15).await.is_err(), "nor for another epoch");
        assert!(PoolTenures::new(witness(&table, RECOVERY, &clock), keys(&pool_key(6), &[])).tenure(&bucket(1), EPOCH, 15).await.is_err());
    }

    #[tokio::test]
    async fn a_former_key_is_accepted_beside_the_present_one_until_it_is_left_out() {
        let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
        let clock = Clock::at(150);
        let (former, present) = (pool_key(4), pool_key(6));
        let tenures = |keys| PoolTenures::new(witness(&table, SERVING, &clock), keys);
        tenures(keys(&former, &[])).record(&stated(1, 20), 15, &former).await.unwrap();
        tenures(keys(&present, &[&former])).record(&stated(1, 25), 15, &present).await.unwrap();

        let both = tenures(keys(&present, &[&former])).tenure(&bucket(1), EPOCH, 15).await.unwrap();
        assert_eq!((both.start, both.end), (11, 21));
        assert_eq!(both.signers, [former.public_key().clone(), present.public_key().clone()]);
        let retired = tenures(keys(&present, &[])).tenure(&bucket(1), EPOCH, 15).await.unwrap();
        assert_eq!((retired.end, retired.signers), (26, vec![present.public_key().clone()]));
    }

    #[tokio::test]
    async fn a_statement_about_another_database_proves_nothing_at_this_ones_cut() {
        let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
        let clock = Clock::at(150);
        let pool = pool_key(4);
        let foreign = Signed::sign(&stated(2, 20), &pool).unwrap().into_bytes();
        witness(&table, SERVING, &clock)
            .record_tenure("domain", bucket(1).database, EPOCH, 15, &foreign, |_| None).await.unwrap();
        assert!(PoolTenures::new(witness(&table, SERVING, &clock), keys(&pool, &[])).tenure(&bucket(1), EPOCH, 15).await.is_err());
    }
}

/// The serving and recovery regions' media of one storage domain.
fn regional_media() -> (rtdb_keys::Medium, rtdb_keys::Medium) {
    let (serving_key, recovery_key) = rtdb_keys::bucket::MemoryKeystore::pair("memory/domain", SERVING, RECOVERY, rtdb_effects::system::entropy()).unwrap();
    (
        rtdb_keys::Medium { bucket: Arc::new(rtdb_keys::bucket::MemoryBucket::new(SERVING)), keystore: Arc::new(serving_key) },
        rtdb_keys::Medium { bucket: Arc::new(rtdb_keys::bucket::MemoryBucket::new(RECOVERY)), keystore: Arc::new(recovery_key) },
    )
}

/// Recovery keys opened from the recovery region's media alone (its generation bucket and key replica, and the key
/// home's replica bucket), beside the serving domain's two-region generation service and lineage keys that wrote them.
async fn recovery_keys(region: &str) -> (ReplicaRecoveryKeys, Arc<rtdb_keys::BucketKeyService>, Arc<rtdb_keys::keyrings::LineageSecrets>) {
    let domain = StorageDomain::new("domain").unwrap();
    let (serving, recovery) = regional_media();
    let generations = Arc::new(rtdb_keys::BucketKeyService::open(domain.clone(), serving, recovery.clone(), &rtdb_effects::system::effects()).await.unwrap());
    let replica = Arc::new(keyhome::MemoryKeyBucket::new("b"));
    let kms: Arc<dyn keyhome::Kms> = rtdb_keys::memory::memory_kms(&rtdb_keys::DataKey::new([5; 32]), rtdb_effects::system::entropy());
    let home = Arc::new(rtdb_keys::keyrings::PublicationKeyHome::open(
        "domain", Arc::new(keyhome::MemoryKeyBucket::new("a")), replica.clone(),
        keyhome::KeyRuntime::host(),
    ).await.unwrap());
    let lineages = Arc::new(rtdb_keys::keyrings::LineageSecrets::new(home, Arc::clone(&kms)));
    let keys = ReplicaRecoveryKeys::open(region.into(), domain, recovery, replica, kms, &rtdb_effects::system::effects()).unwrap();
    (keys, generations, lineages)
}

#[tokio::test]
async fn recovery_keys_open_from_the_recovery_region_alone() {
    use rtdb_keys::KeyService;
    let (keys, generations, _) = recovery_keys(RECOVERY).await;
    assert_eq!(keys.region(), RECOVERY);
    let certified = bucket(1);
    let regional = certified.regional_keys[1].generation;
    let name = crate::family_head::recovery::buckets::generation_name(regional);
    generations.create(name).await.unwrap();
    // The serving region's media take no part: the same key derives from the recovery bucket and key replica alone.
    let binding = canonical(b"rtdb.recovery-bucket-key/v1", &certified).unwrap();
    let served = generations.derived_key(name, b"rtdb.recovery-bucket-key/v1", &binding).await.unwrap();
    assert_eq!(*keys.open(&certified, regional).await.unwrap(), *served);
}

#[tokio::test]
async fn recovery_keys_derive_one_bucket_key_per_regional_generation_and_never_the_escrow() {
    use rtdb_keys::{KeyService, names::KeyName};
    let (keys, generations, _) = recovery_keys(RECOVERY).await;
    let certified = bucket(1);
    let regional = certified.regional_keys[1].generation;
    let name = crate::family_head::recovery::buckets::generation_name(regional);
    assert!(keys.open(&certified, regional).await.is_err(), "an absent generation derives nothing");
    generations.create(name).await.unwrap();
    let first = keys.open(&certified, regional).await.unwrap();
    assert_eq!(*keys.open(&certified, regional).await.unwrap(), *first);

    let other = certified.regional_keys[0].generation;
    generations.create(KeyName { generation: other.number, ..name }).await.unwrap();
    assert_ne!(*keys.open(&certified, other).await.unwrap(), *first, "each region's copy has its own generation key");
    generations.create(KeyName { generation: certified.escrow.number, ..name }).await.unwrap();
    assert!(keys.open(&certified, certified.escrow).await.unwrap_err().code == rtdb_keys::errors::KEY_HOME_FAULT,
        "the escrow generation never opens as a regional bucket key");
    let longer = Bucket { expires_at: Timestamp(2_100), ..certified.clone() };
    assert_ne!(*keys.open(&longer, regional).await.unwrap(), *first, "the key binds the exact bucket");
    let foreign = Bucket { domain: "other".into(), ..certified };
    assert!(keys.open(&foreign, regional).await.is_err());
}

#[tokio::test]
async fn the_source_lineage_opens_only_behind_a_settled_fence_on_a_live_bucket() {
    let (keys, _, lineages) = recovery_keys(RECOVERY).await;
    let founder = rtdb_keys::names::LineageId(bucket(1).founder.into_bytes());
    lineages.create(founder).await.unwrap();
    assert_eq!(keys.source_lineage(&bucket(1)).await.unwrap(), lineages.opened_for_recovery(bucket(1).founder).await.unwrap());

    let table = MemoryWitnessTable::new([SERVING, RECOVERY, THIRD]);
    let clock = Clock::at(150);
    let serving = enrolled(&table, &clock).await;
    let authority = WitnessRecoveryAuthority::new(
        serving.clone(), CELL.into(), RECOVERY.into(), Arc::new(keys), Arc::new(NoKeys),
    );
    assert!(authority.source_lineage(&bucket(1), round_at(150)).await.is_err(), "a serving source never hands out its lineage");

    let declared = declared_loss(&serving).await;
    JournalWriterAuthority::new(Arc::new(activation_for_test()), serving.clone()).fence(&declared).await.unwrap();
    assert_eq!(authority.source_lineage(&bucket(1), round_at(150)).await.unwrap(), lineages.opened_for_recovery(bucket(1).founder).await.unwrap());
    assert!(authority.source_lineage(&bucket(1), round_at(500)).await.is_err(), "an expired reader grant opens nothing");
}

#[test]
fn tenure_needs_the_entire_database_id_in_its_own_domain() {
    use super::record_step::tenure_named;
    let database = (1u128 << 100) | 9;
    assert!(tenure_named(true, database, database));
    assert!(!tenure_named(false, database, database));
    assert!(!tenure_named(true, database, 9));
}
