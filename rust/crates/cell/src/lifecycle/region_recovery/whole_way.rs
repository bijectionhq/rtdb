//! The whole way of a lost region: the passes of a source Cell, the declared loss, the import and the first write.
//!
//! Every object on the way is the production one. The test itself reserves the barrier, seats the writers and carries a
//! request from the coordinator to the holder, since those need the routes of a running Cell.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64, sync::atomic::{AtomicI64, AtomicUsize, Ordering}, time::Duration};

use rtdb_storage_encoding::coord::{Cut, Lsn, TimedCut};
use parking_lot::Mutex;
use crate::dues::due_store::DueStore;
use rtdb_cell_registers::records::NamedRecord;
use rtdb_effects::manual::SharedWall;
use rtdb_fold_persisted::{head::HeadState, persisted::{ReadKey, prefetch}};
use rtdb_format::event::StoredOperation;
use rtdb_history::lineage::BirthStatement;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_dr_recovery::{
    family_head::{FamilyAddress, recovery::{activation_for_test, buckets::{BucketGenerations, BucketSchedule}, cell::{JournalWriterAuthority, keeper_rounds::KeeperAt}, custody::RegionalCustody, family_state::{FamilyHeads, RegionalFamilyMaterial, RegionalMedium}, witness::{RecoveryWitness, WitnessTime, authority::{MaterialEvidence, WitnessRecoveryAuthority}, memory::MemoryWitnessTable, tenure::{PoolSignerKeys, PoolTenures}}}},
    memory::regional_key_home,
};
use rtdb_recovery_proof::{Bucket, Window, cell::{BarrierDatabase, CellBarrier, DatabaseCut}};
use rtdb_keys::{memory::register_bucket, names::LineageId};
use rtdb_cell_registers::{pool_logs::ScopedLog, standing::Standing};
use rtdb_store::register::{CasOutcome, Cell, Db, Pool};
use rtdb_crypto::evidence::PoolSigner;
use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window as WriteWindow};
use {
    rtdb_storage_encoding::coord::{Version, WriterEpoch},
    rtdb_value::error::ConflictKind,
    rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value},
    rtdb_domain::retry_identity::RetryIdentity,
};
use rtdb_writer::{DatabaseOpener, WriterHandle};

use super::{
    partner::*, root::{ImportedRoots, tests::{Databases, own_log}}, shipping::*, source::*, *,
};
use crate::test_support::hosted_cell::HostedCell;

const SERVING: &str = "eu-west-1";
const RECOVERY: &str = "eu-west-2";
const SOURCE_CELL: &str = "source";
const PARTNER_CELL: &str = "cell";
/// The storage domain of the logs of a [`HostedCell`].
const DOMAIN: &str = "domain";
const CLASS: &str = "standard";
const PERIOD: Duration = Duration::from_micros(10);
/// How long a pass of the test waits for its images.
const WITHIN: Duration = Duration::from_secs(60);
const DATABASES: [Uuid; 2] = [Uuid::from_u128(61), Uuid::from_u128(62)];
const REPLACEMENTS: [Uuid; 2] = [Uuid::from_u128(71), Uuid::from_u128(72)];

/// The seats of the source Cell's writers.
struct Seats {
    stated: Arc<StatedTenures>,
    held: Mutex<BTreeMap<Uuid, Arc<WriterHandle>>>,
}

#[async_trait]
impl LendTenure for Seats {
    async fn lend(&self, database: Uuid, epoch: NonZeroU64, through: u64) -> Result<LentTenure> {
        let held = self.held.lock().get(&database).cloned();
        let writer = held.ok_or_else(|| Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "No seat is held"))?;
        let (generation, packet) = writer.committed_tenure(WriterEpoch(epoch.get()), Lsn(through)).await?;
        let (_, signer) = self.stated.state(&packet, through).await?;
        Ok(LentTenure { generation, signer })
    }
}

struct PoolKey(Arc<PoolSigner>);

impl HeldPoolSigner for PoolKey {
    fn held(&self) -> Result<Arc<PoolSigner>> { Ok(self.0.clone()) }
}

/// Reserves the committed cut of every database, at the barrier that the test's clock numbers.
struct Barriers {
    storage: DatabaseOpener,
    logs: ScopedLog,
    witness: Arc<RecoveryWitness>,
    clock: Arc<AtomicI64>,
}

#[async_trait]
impl BarrierReservation for Barriers {
    async fn reserve(&self, cell: &str) -> Result<NonZeroU64> {
        let mut databases = Vec::new();
        for database in DATABASES {
            let at = super::exporter(&self.storage).committed_cut(self.logs.log.as_ref(), database).await?;
            databases.push(BarrierDatabase {
                database, writer_epoch: NonZeroU64::new(at.writer_epoch.0).unwrap(), position: at.position.0,
                recorded_time: at.recorded_time,
            });
        }
        let barrier = NonZeroU64::new(self.clock.load(Ordering::SeqCst).unsigned_abs()).unwrap();
        self.witness.reserve_barrier(&CellBarrier {
            cell: cell.to_owned(), source_region: SERVING.into(), partner_region: RECOVERY.into(),
            prefix: "recovery/source".into(), barrier, census: Timestamp(self.clock.load(Ordering::SeqCst)), databases, parked: Default::default(), unread: Default::default(),
        }).await?;
        Ok(barrier)
    }

    async fn accepted(&self, cell: &str, cuts: &[DatabaseCut]) -> Result<std::collections::BTreeSet<Uuid>> {
        let databases: Vec<_> = cuts.iter().map(|cut| cut.bucket.database).collect();
        let view = self.witness.view(cell, &databases).await?;
        Ok(cuts.iter().filter(|cut| view.live_buckets.iter().any(|live| cut.check_live(live, view.now).is_ok()))
            .map(|cut| cut.bucket.database).collect())
    }

    async fn unlisted(
        &self, _: &str, _: &std::collections::BTreeSet<Uuid>,
    ) -> Result<std::collections::BTreeSet<Uuid>> { unreachable!("every pass publishes") }
}

/// Counts the images that it was asked for.
struct Holder(HeldImages, Arc<AtomicUsize>);

#[async_trait]
impl ImageHolders for Holder {
    async fn ship(&self, shipment: &HeldShipment) -> Result<DatabaseCut> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.ship(shipment).await
    }
    async fn refresh_park(&self, _: Db, _: u64) -> Result<()> { unreachable!("no database is parked") }
}

/// The test opens each replacement itself, so no request of it asks the witness.
struct Unwatched;

impl rtdb_domain::write_fence::CellWriteFence for Unwatched {
    fn check(&self, _: &CellName) -> futures::future::BoxFuture<'_, std::result::Result<(), rtdb_domain::write_fence::WriteRefusal>> {
        unreachable!("the test opens no writer through the node")
    }
    fn region(&self) -> Option<rtdb_domain::region_answer::RegionAnswer> { None }
    fn coverage(&self, _: Uuid) -> Option<rtdb_domain::write_fence::RegionCoverage> { None }
}

/// What the recovery region alone still holds.
struct Surviving {
    witness: Arc<RecoveryWitness>,
    medium: RegionalMedium,
    authority: Arc<WitnessRecoveryAuthority>,
}

struct Objects(RegionalMedium);

#[async_trait]
impl RecoveryRead for Objects {
    async fn get(&self, locator: &str) -> Result<Vec<u8>> { self.0.require(locator).await }
}

#[async_trait]
impl RegionalSource for Surviving {
    async fn open(&self, cut: RegionalSourceCut<'_>) -> Result<RegionalOpening> {
        let family = FamilyAddress { domain: StorageDomain::new(cut.domain)?, founder: cut.founder };
        let material = Arc::new(RegionalFamilyMaterial::new(self.medium.clone()));
        Ok(RegionalOpening {
            family: RegionalFamilyRead::new(family, self.witness.clone(), material),
            authority: self.authority.clone(),
            read: Box::new(Objects(self.medium.clone())),
        })
    }
}

fn docs() -> TableRef { TableRef::new("public", "docs") }

pub(super) fn put(id: i64) -> GuardedWrite {
    GuardedWrite {
        key: RetryIdentity::perpetual([u8::try_from(id).unwrap(); 16]).unwrap(), require: vec![],
        window: WriteWindow::default(), requires: vec![], guards: vec![],
        then: Effects::rows(vec![RowEffect::Put {
            table: docs(),
            rows: vec![Row {
                id: EntityId::Integer(id), valid: None,
                cells: [("note".into(), TxCell::Value(Value::Utf8(format!("row {id}"))))].into(),
            }],
            if_absent: false,
        }]),
        otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None,
        anchor: Default::default(),
    }
}

type Rows = Vec<(Vec<u8>, Vec<(Timestamp, StoredOperation)>)>;

/// Every row of the table, each with every version of it.
async fn rows(cell: &HostedCell, writer: &WriterHandle) -> Rows {
    let head = writer.applied_head().await.unwrap();
    rows_at(cell, &head, head.cut()).await
}

async fn rows_at(cell: &HostedCell, head: &HeadState, cut: TimedCut) -> Rows {
    let range = ReadKey::Range { table: docs(), lo: Vec::new(), hi: Vec::new() };
    let mut admission = rtdb_catalog::Admission::read(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
    let read = prefetch(head, &cell.buffers, &BTreeSet::from([range]), cut, &mut admission).await.unwrap();
    read.range(&docs(), &[], &[]).unwrap().iter().map(|(key, versions)| {
        (key.clone(), versions.iter().map(|version| (version.system_from, version.operation.clone())).collect())
    }).collect()
}

#[tokio::test]
async fn after_the_loss_of_a_region_exactly_the_newest_cut_of_each_database_comes_back_and_takes_writes() {
    let clock = Arc::new(AtomicI64::new(10));
    let hosted = || {
        let clock = clock.clone();
        HostedCell::new(Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))))
    };
    let table = MemoryWitnessTable::new([SERVING, RECOVERY, "eu-central-1"]);
    let witness_in = |region: &str| Arc::new(RecoveryWitness::new(
        table.replica(region), WitnessTime::new(SharedWall::over(clock.clone()), Duration::ZERO),
    ));
    let medium_in = |region: &str| RegionalMedium::new(region.into(), register_bucket(region)).unwrap();
    let (serving, recovery) = (medium_in(SERVING), medium_in(RECOVERY));
    let keys = regional_key_home(DOMAIN, SERVING, RECOVERY).await.unwrap();
    let domain = StorageDomain::new(DOMAIN).unwrap();
    let active = Arc::new(activation_for_test());

    let source = hosted();
    let witness = witness_in(SERVING);
    witness.enroll_cell(SOURCE_CELL, Uuid::from_u128(9), NonZeroU64::MIN).await.unwrap();
    let schedule = BucketSchedule::new(
        domain.clone(), CLASS.into(),
        Window { width_micros: NonZeroU64::new(100_000).unwrap(), window_micros: NonZeroU64::new(1_000_000).unwrap() },
        [SERVING.into(), RECOVERY.into()],
    ).unwrap();
    let generations = BucketGenerations::new(domain.clone(), keys.retirement.clone());
    let records = DueStore::in_memory().control_records();
    let signer = Arc::new(PoolSigner::new(1, &[7; 32]));
    let pool_keys = PoolSignerKeys::new(signer.slot().key().clone(), []);
    let tenures = Arc::new(PoolTenures::new(witness.clone(), pool_keys.clone()));
    let logs = own_log(&source);
    let stated = Arc::new(StatedTenures::new(tenures.clone(), Arc::new(PoolKey(signer)), logs.clone()));
    let seats = Arc::new(Seats { stated: stated.clone(), held: Mutex::default() });
    let write = async |id: i64| for database in DATABASES {
        let writer = seats.held.lock().get(&database).cloned().unwrap();
        writer.transact(put(id)).await.unwrap();
    };
    for database in DATABASES {
        source.create(database).await;
        let named = NamedRecord::at_birth(None, Some(BirthStatement::new([0x5a; 32]).unwrap()));
        assert!(matches!(records.create_named(&Cell::new(SOURCE_CELL), Db(database), &named).await.unwrap(), CasOutcome::Applied(_)));
        assert!(matches!(records.create_standing(&Cell::new(SOURCE_CELL), Db(database), &Standing::at_birth()).await.unwrap(), CasOutcome::Applied(_)));
        keys.lineages.create(LineageId(database.into_bytes())).await.unwrap();
        let bucket = schedule.covering(database, database, Timestamp(10)).unwrap();
        generations.create(&bucket).await.unwrap();
        witness.register_bucket(SOURCE_CELL, &bucket, schedule.window(), Version(0)).await.unwrap();
        let writer = Arc::new(source.writer(database, 1).await);
        seats.held.lock().insert(database, writer);
    }

    let material = Arc::new(RegionalFamilyMaterial::new(serving.clone()));
    let heads = Arc::new(FamilyHeads::new(
        witness.clone(), material.clone(), Arc::new(RegionalFamilyMaterial::new(recovery.clone())),
    ).unwrap());
    let authority = Arc::new(WitnessRecoveryAuthority::new(
        witness.clone(), SOURCE_CELL.into(), SERVING.into(), Arc::new(keys.serving),
        Arc::new(MaterialEvidence::new(tenures, material)),
    ));
    let custody = Arc::new(RegionalCustody::new(serving, recovery.clone()).unwrap());
    let databases = Databases::of(&source);
    let binding = WitnessCaptureBinding::new(
        witness.clone(), heads, seats.clone(), databases.clone(), domain, CLASS.into(), Arc::new(KeeperAt(clock.clone())),
    ).unwrap();
    let held = HeldImages::new(
        active.clone(), SOURCE_CELL.into(), Pool::new("recovery"), "recovery/source/park".into(), PERIOD,
        HeldImagePorts {
            entropy: rtdb_effects::system::entropy(), journal: witness.clone(),
            source: WriterImageSource::new(Cell::new(SOURCE_CELL), logs.clone(), databases, records, binding),
            stated, custody: custody.clone(), authority: authority.clone(),
        },
    ).unwrap();
    let asked = Arc::new(AtomicUsize::new(0));
    let shipper = ImageShipper::new(active.clone(), SOURCE_CELL.into(), PERIOD, ShipperPorts {
        monotonic: rtdb_effects::system::monotonic(),
        barriers: Arc::new(Barriers { storage: source.storage().clone(), logs, witness: witness.clone(), clock: clock.clone() }),
        journal: witness.clone(), publications: witness.clone(),
        holders: Arc::new(Holder(held, asked.clone())), families: witness.clone(), custody, authority,
    }).unwrap();

    let mut pins = BTreeMap::new();
    let mut history = BTreeMap::new();
    write(1).await;
    for database in DATABASES {
        let writer = seats.held.lock().get(&database).cloned().unwrap();
        let first = writer.applied_head().await.unwrap().cut();
        history.insert(database, vec![(first, rows(&source, &writer).await)]);
        let base = writer.pin_time("base", first.system_time, Timestamp(800_000)).await.unwrap();
        pins.insert(database, BTreeMap::from([("base".to_owned(), base)]));
        writer.retained_root(None).await.unwrap();
    }
    let older = shipper.ship_once(WITHIN).await.unwrap().manifest;

    clock.store(20, Ordering::SeqCst);
    write(2).await;
    for database in DATABASES {
        let writer = seats.held.lock().get(&database).cloned().unwrap();
        let second = writer.applied_head().await.unwrap().cut();
        history.get_mut(&database).unwrap().push((second, rows(&source, &writer).await));
        let suffix = writer.pin_time("suffix", second.system_time, Timestamp(850_000)).await.unwrap();
        pins.get_mut(&database).unwrap().insert("suffix".to_owned(), suffix);
    }
    let whole = shipper.ship_once(WITHIN).await.unwrap().manifest;
    assert!(whole.behind.is_empty());
    let mut expected = Vec::new();
    for database in DATABASES {
        let writer = seats.held.lock().get(&database).cloned().unwrap();
        expected.push(rows(&source, &writer).await);
    }
    assert!(expected.iter().all(|rows| rows.len() == 2));

    // A pass without a commit since the last one makes no image, and its point holds each database at its own later census.
    clock.store(25, Ordering::SeqCst);
    let images = asked.load(Ordering::SeqCst);
    let idle = shipper.ship_once(WITHIN).await.unwrap().manifest;
    assert_eq!(asked.load(Ordering::SeqCst), images);
    assert_eq!((&idle.databases, idle.census), (&whole.databases, Timestamp(25)));
    assert!(idle.behind.is_empty());

    // The next pass misses one database, which keeps its cut. The other one goes on.
    clock.store(30, Ordering::SeqCst);
    write(3).await;
    let gone = seats.held.lock().remove(&DATABASES[1]).unwrap();
    let newest = shipper.ship_once(WITHIN).await.unwrap().manifest;
    assert_eq!(newest.behind, [(DATABASES[1], Some(idle.census))].into());
    assert_eq!(newest.databases[1], whole.databases[1]);
    let writer = seats.held.lock().get(&DATABASES[0]).cloned().unwrap();
    expected[0] = rows(&source, &writer).await;
    drop(writer);
    assert_eq!(expected.iter().map(Vec::len).collect::<Vec<_>>(), [3, 2]);
    let partner_witness = witness_in(RECOVERY);
    let latest = async || partner_witness.latest(SOURCE_CELL).await.unwrap().unwrap().0.manifest;
    assert_eq!(latest().await, newest);

    let declared = |manifest_digest: [u8; 32]| AdmittedLoss {
        loss: RegionLoss {
            operation: Uuid::from_u128(12), source_cell: SOURCE_CELL.into(), replacement_cell: PARTNER_CELL.into(),
            partner_region: RECOVERY.into(), manifest_digest, expected_writer_generation: NonZeroU64::MIN,
        },
        reader_expires_at: Timestamp(900_000),
    };
    let writers = JournalWriterAuthority::new(active.clone(), partner_witness.clone());
    let outdated = writers.fence(&declared(whole.digest().unwrap())).await.unwrap_err();
    assert!(outdated.is(&Kind::Conflict(ConflictKind::Conflict)));
    let fence = writers.fence(&declared(newest.digest().unwrap())).await.unwrap().fence;

    // The source still runs and could ship every database again. Its later point must not replace the named one.
    clock.store(40, Ordering::SeqCst);
    seats.held.lock().insert(DATABASES[1], gone);
    assert!(shipper.ship_once(WITHIN).await.is_err());
    assert_eq!(latest().await, newest);

    // The region is lost: from here on only the recovery region's media and the other two witness replicas answer.
    table.lose(SERVING);
    drop((shipper, seats, source, witness, generations, keys.retirement, keys.lineages));

    let partner = hosted();
    let surviving = Surviving {
        witness: partner_witness.clone(),
        authority: Arc::new(WitnessRecoveryAuthority::new(
            partner_witness.clone(), SOURCE_CELL.into(), RECOVERY.into(), Arc::new(keys.recovery),
            Arc::new(MaterialEvidence::new(
                Arc::new(PoolTenures::new(partner_witness.clone(), pool_keys)),
                Arc::new(RegionalFamilyMaterial::new(recovery.clone())),
            )),
        )),
        medium: recovery,
    };
    let name = CellName::try_from(PARTNER_CELL.to_owned()).unwrap();
    let roots = ImportedRoots::new(
        Cell::new(PARTNER_CELL), Databases::of(&partner), own_log(&partner), DueStore::in_memory(), "node-1".into(),
    );
    let families = rtdb_unit_store::birth_records::StorageKeys::new(partner.store().clone(), partner.storage().units().keys().lineages().unwrap().clone());
    let node = PartnerRecovery::new(PartnerRecoveryPorts {
        active, cell: name.clone(), region: RECOVERY.into(), clock: Arc::new(KeeperAt(clock.clone())),
        view: partner_witness.clone(), source: Arc::new(surviving),
        plane: ReplacementPlane::new(name, partner.store().clone(), families, Arc::new(roots), Arc::new(KeeperAt(clock.clone()))),
        fence: Arc::new(Unwatched),
    });
    let (certificate, view) = partner_witness.latest(SOURCE_CELL).await.unwrap().unwrap();
    assert_eq!(certificate.manifest.digest().unwrap(), fence.loss.manifest_digest);
    let point = verify_cell_cut(&certificate, SOURCE_CELL, &view).unwrap();
    for ((source, replacement), expected) in DATABASES.into_iter().zip(REPLACEMENTS).zip(expected) {
        let born = node.bear(&PartnerBirthRequest { fence: fence.clone(), source, replacement }).await.unwrap();
        let cut = newest.databases.iter().find(|cut| cut.bucket.database == source).unwrap();
        assert_eq!((born.version, born.time), (cut.covered_version, cut.covered_time));
        assert_eq!(born.database_certificate_digest, cut.certificate_digest);

        // The signed birth names the point and the cut, and none but the newest one passes.
        let told = |cut: &DatabaseCut| ImportIntent {
            fence: fence.clone(), source, replacement, covered_position: cut.covered_position,
            covered_version: cut.covered_version, database_certificate_digest: cut.certificate_digest,
        }.bind_birth(born.committed_birth_digest);
        assert_eq!(told(cut).fence.loss.manifest_digest, newest.digest().unwrap());
        told(cut).check(&point).unwrap();
        let before = older.databases.iter().find(|cut| cut.bucket.database == source).unwrap();
        assert!(told(before).check(&point).is_err());

        let writer = partner.writer(replacement, 1).await;
        let check = async |handle: &WriterHandle| {
            let head = handle.applied_head().await.unwrap();
            assert_eq!(rows_at(&partner, &head, head.cut()).await, expected);
            let restored = head.meta.pins().map(|(name, pin)| (name.clone(), pin)).collect::<BTreeMap<_, _>>();
            assert_eq!(restored, pins[&source]);
            for (original, versions) in &history[&source] {
                let basis = Cut::new(replacement.into_bytes(), original.basis.position());
                let at = TimedCut { basis, system_time: original.system_time };
                assert_eq!(&rows_at(&partner, &head, at).await, versions);
            }
        };
        check(&writer).await;
        writer.retained_root(None).await.unwrap();
        check(&partner.reader(replacement).await).await;
        let receipt = writer.transact(put(4)).await.unwrap();
        assert!(receipt.basis.version().0 > cut.covered_version);
        assert_eq!(rows(&partner, &writer).await.len(), expected.len() + 1);
    }
}
