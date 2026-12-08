use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::ledger::masking_mark::{MaskingMark, MaskingMarkRegisters};
use rtdb_fold_persisted::placed_roots::ColdImage;
use rtdb_store::{Condition, ObjectStore};
use crate::records::{ForkDisposition, ForkName, NamedRecord, ParkedSeal, QuarantineRecord, QuarantineStatus};
use rtdb_store::directory::registers::terminal::TerminalRegisters;
use rtdb_store::memory::MemoryStore;
use crate::test_support::{log_cell::LogCell, placed::TestCell};
use rtdb_unit_store::crypt::lineage;
use rtdb_writer::{DomainStorage, WriterHandle};
use uuid::Uuid;

use super::*;
use crate::records::NameRecord;
use crate::lifecycle_retries::{RetryId, RetryRecord, RetryTimer};
use crate::due_queue::DueMarker;

struct TestDatabases(DomainStorage);

#[async_trait::async_trait]
impl WriterDatabases for TestDatabases {
    async fn writer_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.0.writer_database(db.uuid()).await }
    async fn reader_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.0.reader_database(db.uuid()).await }
    async fn newest_root(&self, db: DatabaseId) -> Result<Option<ColdImage>> { self.0.newest_root(db.uuid()).await }
    fn storage(&self) -> &DomainStorage { &self.0 }
}

async fn keys(store: &MemoryStore) -> BTreeSet<String> {
    store.list(None).await.unwrap().into_iter().map(|object| object.key.to_string()).collect()
}

#[tokio::test]
async fn disposal_drains_each_database_register_after_the_last_reader_releases() {
    let cell_fixture = TestCell::new(Arc::new(|| Timestamp(0)));
    let scope = LogCell::scope();
    let cell = Cell::new(scope.cell.as_str());
    let pool = Pool::new(scope.pool.as_str());
    let former = Pool::new("former");
    let store = Arc::new(MemoryStore::default());
    let registers = Registers::new(store.clone());
    let shared = registers.shared();
    let objects = shared.objects();
    let fixture_logs = cell_fixture.logs();
    let log = PoolLog::new(Arc::new(fixture_logs.handle(1)), fixture_logs.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, scope);
    let storage = cell_fixture.storage().clone().with_reclaim_registers(shared.clone());
    let domain = storage.domain().as_str().to_owned();
    let db = Db(Uuid::from_u128(1));
    let child = Uuid::from_u128(2);
    let neighbour = Db(Uuid::from_u128(3));
    let name = "orders";
    let operation = Uuid::from_u128(4);
    let retry = RetryTimer { pool: pool.clone(), at: 20, id: RetryId::new("user", &[1]) };
    let current_route = registers.control_records().route_key_str(&cell, name).unwrap().into_string();
    let former_name = registers.control_records().name_key(&former, name).unwrap().into_string();
    let local_name = registers.control_records().name_key(&pool, name).unwrap().into_string();
    let retry_key = retry.id.record_key(&pool).unwrap();
    let quarantine = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };

    cell_fixture.create(db.0).await;
    lineage::open_edge(storage.store().as_ref(), db.0, child, 0, None).await.unwrap();
    registers.control_records().claim_route_for(&cell, name, &pool, Some(db), true).await.unwrap();
    let named_key = registers.control_records().named_key(&cell, db).unwrap().into_string();
    registers.control_records().create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
    MaskingMarkRegisters::new(shared.objects()).advance_masking_mark(&domain, db, MaskingMark { erase: Some(1) }).await.unwrap();
    let parked_seal_key = registers.control_records().parked_seal_key(&cell, db).unwrap().into_string();
    registers.control_records().keep_parked_seal(&cell, db, &ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] }).await.unwrap();
    registers.control_records().record_quarantine(&cell, db, &quarantine).await.unwrap();
    registers.control_records().record_quarantine(&cell, neighbour, &quarantine).await.unwrap();
    for key in [
        registers.control_records().suspension_key(&cell, db).unwrap().into_string(),
        TerminalRegisters::terminal_seal_key(&cell, db).unwrap(),
        TerminalRegisters::terminal_key(&cell, db).unwrap(),
    ] {
        objects.put_if(&key, vec![1_u8], Condition::Absent).await.unwrap();
    }
    for location in [&former, &pool] {
        registers.control_records().index_name(&cell, db, location, name).await.unwrap();
        registers.control_records().put_name(location, name, None, &NameRecord::bound(db)).await.unwrap();
        registers.control_records().put_fork_disposition(location, db, None, &ForkDisposition::Attached {
            binding: ForkName { name: name.into(), principals: BTreeSet::from(["user".into()]) }, writer_epoch: 1,
        }).await.unwrap();
        let marker = DueMarker::of_db(location.clone(), 50, DueKind::Sweep, db);
        registers.timers().arm(&marker, "node").await.unwrap();
    }
    let old_name = registers.control_records().name(&former, name).await.unwrap().unwrap();
    registers.control_records().put_name(&former, name, Some(&old_name), &NameRecord::Moved { db, pool: pool.clone() }).await.unwrap();
    registers.timers().arm(&retry.marker(), "node").await.unwrap();
    crate::lifecycle_retries::put_retry_record(&registers, &pool, &retry.id, None, &RetryRecord {
        request: "create".into(), planned: Some(db), outcome: None, expires_at: retry.at, fork: None,
    }).await.unwrap();

    let drop = crate::records::DropRecord { unreadable_by_micros: 10, origin: Default::default() };
    let drop_key = registers.control_records().drop_key(&pool, db).unwrap().into_string();
    registers.control_records().record_drop(&pool, db, &drop).await.unwrap();
    fixture_logs.log().lock().unwrap().set_time(crate::timers::drop_deadline_retained_through(&drop) + 60_000_000);
    let ended = fixture_logs.end(db.0).await.unwrap();
    let runner = DisposalRunner::new(rtdb_effects::system::wall(), cell.clone(), pool.clone(), registers.clone(), log.clone(), Arc::new(TestDatabases(storage.clone())));
    assert!(runner.dispose_until(ended).await.unwrap().is_some());
    let mut before = keys(&store).await;
    assert!(before.contains(&current_route));
    let retire = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    assert!(!registers.timers().armed(&retire).await.unwrap());
    assert_eq!(before, keys(&store).await);

    lineage::close_edge(storage.store().as_ref(), db.0, child).await.unwrap();
    let observed = crate::lifecycle_retries::retry_record(&registers, &pool, &retry.id).await.unwrap();
    assert!(crate::lifecycle_retries::expire_retry_record(&registers, &retry, observed).await.unwrap());
    registers.timers().clear(&retry.marker()).await.unwrap();
    assert_eq!(runner.dispose_until(ended).await.unwrap(), None);
    before.extend(keys(&store).await);
    let restarted = Registers::new(store.clone());
    let work = restarted.timers().due(&pool, &retire.prefix(), 0, 10).await.unwrap().pop().unwrap();
    assert_eq!(work.marker, retire);
    restarted.fire_register_disposal(&cell, &pool, &retire.key()).await.unwrap();
    restarted.timers().settle(&work).await.unwrap();
    let after = keys(&store).await;
    assert!(registers.control_records().quarantine(&cell, neighbour).await.unwrap().is_some());
    assert!(matches!(log.database(db.0).head().await.unwrap().value, Head::End { .. }));
    assert!(before.contains(&former_name) && !after.contains(&former_name));
    assert!(before.contains(&local_name) && !after.contains(&local_name));
    assert!(before.contains(&current_route) && !after.contains(&current_route));
    assert!(before.contains(&drop_key) && !after.contains(&drop_key));
    assert!(before.contains(&parked_seal_key) && !after.contains(&parked_seal_key));
    assert!(before.contains(&named_key) && !after.contains(&named_key));

    let db_str = db.to_string();
    let has_family = |set: &BTreeSet<String>, family: crate::records::ControlFamily, needle: &str| {
        let marker = format!("/rtdb-cell/{}/", family.declaration().family());
        set.iter().any(|key| key.contains(&marker) && key.contains(needle))
    };
    for family in crate::records::ControlFamily::ALL {
        match family {
            crate::records::ControlFamily::Route => {
                assert!(before.contains(&current_route) && !after.contains(&current_route));
            }
            crate::records::ControlFamily::Name => {
                assert!(before.contains(&former_name) && !after.contains(&former_name));
                assert!(before.contains(&local_name) && !after.contains(&local_name));
            }
            crate::records::ControlFamily::LifecycleRetry => {
                assert!(before.contains(&retry_key) && !after.contains(&retry_key));
            }
            crate::records::ControlFamily::NameBinding
            | crate::records::ControlFamily::DropEvidence
            | crate::records::ControlFamily::ForkDisposition
            | crate::records::ControlFamily::ParkedSeal
            | crate::records::ControlFamily::NameIndex
            | crate::records::ControlFamily::Quarantine
            | crate::records::ControlFamily::Suspension => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                assert!(!has_family(&after, family, &db_str), "disposal left {family:?}");
            }
            crate::records::ControlFamily::DueTimeIndex => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                assert!(!has_family(&after, family, &db_str) && !has_family(&after, family, &retry.marker().id), "disposal left {family:?}");
            }
            crate::records::ControlFamily::DueItemState => {
                assert!(has_family(&before, family, &db_str), "fixture did not produce {family:?}");
                assert!(!has_family(&after, family, &db_str) && !has_family(&after, family, &retry.marker().id), "disposal left {family:?}");
            }
            crate::records::ControlFamily::TerminalSealEvidence
            | crate::records::ControlFamily::QuarantineEvidence
            | crate::records::ControlFamily::Member
            | crate::records::ControlFamily::MembershipSnapshot
            | crate::records::ControlFamily::DueReport
            | crate::records::ControlFamily::DueShards
            | crate::records::ControlFamily::RowDeadlinePages
            | crate::records::ControlFamily::SourceWatch
            | crate::records::ControlFamily::Receipt
            | crate::records::ControlFamily::ReceiptWatermark
            | crate::records::ControlFamily::PoolDomain
            | crate::records::ControlFamily::CensusFence
            | crate::records::ControlFamily::GrantRoots => {}
        }
    }
    for legacy in ["terminal/", "terminal-seal/", "masking-mark/"] {
        assert!(before.iter().any(|key| key.starts_with(legacy) && key.contains(&db_str)), "fixture did not produce {legacy}");
        assert!(!after.iter().any(|key| key.starts_with(legacy) && key.contains(&db_str)), "disposal left {legacy}");
    }
}

mod drop_record_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use logkeeper_contract::{BoxFuture, CellId, Clock, NodeId, NoRoots, PoolId, ReadResult, Refusal, Scope, Witnessed as KeeperWitnessed};
    use logkeeper_testkit::MemoryLog;
    use rtdb_log::{CellLimits, DatabaseLog, KeeperTime};
    use rtdb_store::register::{Db, Pool};
    use rtdb_store::memory::MemoryStore;

    use crate::agent::disposal::{DISPOSAL_RETRY_MS, collect_drop_record};
    use crate::control::RETRY_FOR;
    use crate::records::DropRecord;
    use crate::due_queue::DueKind;
    use crate::registers::Registers;

    struct UnreachableClock;

    impl Clock for UnreachableClock {
        fn witness<'a>(&'a self, _scope: &'a Scope, _challenge: [u8; 32]) -> BoxFuture<'a, ReadResult<KeeperWitnessed>> {
            Box::pin(async { Err(Refusal::Unreachable) })
        }
        fn bounded_time<'a>(&'a self, _scope: &'a Scope) -> BoxFuture<'a, ReadResult<KeeperWitnessed>> {
            Box::pin(async { Err(Refusal::Unreachable) })
        }
    }

    #[tokio::test]
    async fn a_drop_record_waits_for_the_witnessed_deadline_plus_the_retry_window() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { unreadable_by_micros: 10_000, origin: Default::default() };
        let drops = registers.control_records();
        drops.record_drop(&pool, db, &record).await.unwrap();

        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("p").unwrap() };
        let verifier = world.lock().unwrap().identities();
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots)));
        let log = DatabaseLog::open(handle, verifier, CellLimits::TEST_DEFAULT, &scope, db.0);
        let keeper_time = KeeperTime::new(&log);
        let mut unreachable_log = log;
        unreachable_log.clock = Arc::new(UnreachableClock);
        let unavailable = KeeperTime::new(&unreachable_log);

        let retain_through = record.unreadable_by_micros + i64::try_from(RETRY_FOR.as_micros()).unwrap();
        let next = retain_through / 1_000 + 1;
        assert_eq!(collect_drop_record(&registers, &pool, db, next - 1, &unavailable).await.unwrap(), Some(next));
        assert!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.is_err());
        world.lock().unwrap().set_time(retain_through);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(),
            Some(next + DISPOSAL_RETRY_MS));
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), Some(record));
        let retire = crate::due_queue::DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        assert!(!registers.timers().armed(&retire).await.unwrap());

        world.lock().unwrap().set_time(retain_through + 1);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(), None);
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), None);
        assert!(registers.timers().armed(&retire).await.unwrap());
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.unwrap(), None);
    }

    #[tokio::test]
    async fn drop_expiry_marker_matches_collection_deadline_and_rebuilds_from_the_durable_shard_index() {
        let store = Arc::new(MemoryStore::default());
        let registers = Registers::new(store.clone());
        let pool = Pool::new("p");
        let other_pool = Pool::new("other");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { unreadable_by_micros: 10_000, origin: Default::default() };
        registers.control_records().record_drop(&pool, db, &record).await.unwrap();
        let expiry = crate::timers::drop_expiry_marker(&pool, db, &record);
        registers.timers().arm(&expiry, "node").await.unwrap();

        let world = MemoryLog::world(Duration::from_millis(100));
        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("p").unwrap() };
        let verifier = world.lock().unwrap().identities();
        let handle = Arc::new(MemoryLog::handle(&world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots)));
        let mut unreachable_log = DatabaseLog::open(handle, verifier, CellLimits::TEST_DEFAULT, &scope, db.0);
        unreachable_log.clock = Arc::new(UnreachableClock);
        let unavailable = KeeperTime::new(&unreachable_log);

        let next = collect_drop_record(&registers, &pool, db, expiry.at - 1, &unavailable).await.unwrap();
        assert_eq!(next, Some(expiry.at));
        assert_eq!(expiry.at, 10 + crate::lifecycle::millis(RETRY_FOR) + 1);

        let restarted = Registers::new(store);
        let rebuilt = restarted.timers().rebuild(&pool, &expiry.prefix()).await.unwrap();
        assert_eq!(rebuilt.into_iter().map(|work| work.marker).collect::<Vec<_>>(), vec![expiry.clone()]);
        assert_eq!(restarted.timers().markers_of(&pool, &db.to_string()).await.unwrap(), vec![expiry]);
        assert!(restarted.timers().markers_of(&other_pool, &db.to_string()).await.unwrap().is_empty());
    }
}
