use std::sync::Arc;

use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_unit_store::lineage;
use rtdb_writer::{DatabaseOpener, WriterHandle};
use uuid::Uuid;

use super::*;
use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

#[tokio::test]
async fn only_a_fork_that_wrote_nothing_and_has_no_root_can_skip_coverage() {
    use rtdb_lineage::{Birth, BornOn};
    let [parent, child, loss] = [1, 2, 3].map(Uuid::from_u128);
    let store = rtdb_unit_store::memory::units();
    assert!(!unwritten_fork(&store, Db(child), 0).await.unwrap());
    lineage::record_loss(&store, parent, loss, 8, None, BornOn::default()).await.unwrap();
    assert!(!unwritten_fork(&store, Db(loss), 0).await.unwrap());
    lineage::record_child(&store, parent, child, Birth::Fork { at: 8, as_of: None }, None, BornOn::default()).await.unwrap();
    assert!(unwritten_fork(&store, Db(child), 0).await.unwrap());
    assert!(!unwritten_fork(&store, Db(child), 1).await.unwrap());
    assert!(!unwritten_fork(&store, Db(child), 8).await.unwrap(), "the cut in the log of the parent is no position of the child");
    rtdb_reclaim_ledger::collection::CollectionRecords::new(&store)
        .write_root_register(child, 1, [(8, [9; 32])], None).await.unwrap();
    assert!(!unwritten_fork(&store, Db(child), 0).await.unwrap());
}

struct TestDatabases {
    opener: DatabaseOpener,
    collection: Arc<rtdb_erasure::DomainCollection>,
    jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
}

impl TestDatabases {
    fn of(cell: &HostedCell) -> Self {
        Self { opener: cell.storage().clone(), collection: Arc::clone(cell.collection()), jobs: Arc::clone(cell.logs().jobs()) }
    }
}

#[async_trait::async_trait]
impl WriterDatabases for TestDatabases {
    async fn reader_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db.uuid()).await }
    fn opener(&self) -> &DatabaseOpener { &self.opener }
    fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.collection }
    fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
}

#[tokio::test]
async fn register_disposal_removes_every_terminal_evidence_of_its_database_alone() {
    use rtdb_cell_records::records::ControlFamily;
    use rtdb_cell_registers::records::TerminalSealEvidenceRecord;
    use rtdb_storage_encoding::coord::Version;

    let registers = DueStore::in_memory();
    let records = registers.control_records();
    let (cell, pool, node) = (Cell::new("c"), Pool::new("p"), NodeId::new("n"));
    bind_pools(&records, &[&pool]).await;
    let (db, neighbour) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
    let evidence = |database: Db| TerminalSealEvidenceRecord {
        database, successor: Uuid::from_u128(3), cut_version: Version(5), cut_time_micros: None, capture_digest: [4; 32],
        sealed_batch: None, retain_for: 0, retain_until_micros: None,
    };
    for predecessor in 1..=REGISTER_DISPOSAL_PAGE_SIZE as u64 + 2 {
        let key = records.terminal_evidence_key(&cell, db, predecessor).unwrap();
        records.terminal_evidence().create(&key, &evidence(db)).await.unwrap().applied().unwrap();
    }
    let kept = records.terminal_evidence_key(&cell, neighbour, 1).unwrap();
    records.terminal_evidence().create(&kept, &evidence(neighbour)).await.unwrap().applied().unwrap();
    drop_standing(&records, &cell, db).await;
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "node").await.unwrap();
    let key = claimed(&registers, &marker, &node).await.marker.key();
    let requester = DisposalRequester { pool: &pool, node: &node };
    let prefix = ControlFamily::TerminalSealEvidence.prefix(cell.as_str(), &[&db.to_string()]).unwrap();
    for _ in 0..2 {
        RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, 0, &key).await.unwrap();
        assert!(records.terminal_evidence().list_all(&prefix).await.unwrap().is_empty());
        assert!(records.terminal_evidence().read(&kept).await.unwrap().is_some());
    }
}

/// The standing outlives the registers of its database, so whoever asks late still reads the end.
#[tokio::test]
async fn the_end_of_a_database_reads_the_same_after_its_registers_are_disposed() {
    use crate::lifecycle::pool_heads::PoolHeads;
    use rtdb_cell_registers::records::NamedRecord;
    use rtdb_history::lineage::BirthStatement;

    let registers = DueStore::in_memory();
    let records = registers.control_records();
    let fixture = HostedCell::reclaiming_in(Arc::new(|| Timestamp(0)), registers.directory().shared().clone());
    let log = fixture.logs().observer_pool();
    let (cell, pool, node) = (CellLogs::cell(), Pool::new(log.scope.pool.name.as_str()), NodeId::new("n"));
    bind_pools(&records, &[&pool]).await;
    let db = Db(Uuid::from_u128(1));
    fixture.create(db.0).await;
    fixture.logs().end(db.0).await.unwrap();
    let statement = BirthStatement::new([0x5a; 32]).unwrap();
    records.create_named(&cell, db, &NamedRecord::new("orders", statement)).await.unwrap();

    let heads = PoolHeads::new(cell.clone(), pool.clone(), log, registers.control_records());
    let version = heads.read(db).await.unwrap().unwrap().version();
    let answers = async || (heads.read(db).await.unwrap().unwrap().standing, heads.selected_drop(db, version).await.unwrap());
    let before = answers().await;
    assert!(matches!(&before.0, Standing::Ended(TerminalDecision::Dropped { .. })));

    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "node").await.unwrap();
    let key = claimed(&registers, &marker, &node).await.marker.key();
    let requester = DisposalRequester { pool: &pool, node: &node };
    let mut recorded = None;
    for now in [81, 82] {
        RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, now, &key).await.unwrap();
        assert!(records.named(&cell, db).await.unwrap().is_none());
        assert_eq!(answers().await, before);
        let ended = records.ended(&cell, db).await.unwrap().expect("the end is recorded");
        assert_eq!(ended.at.as_ref().and_then(|at| at.unreadable_by_micros), Some(10));
        assert_eq!(*recorded.get_or_insert_with(|| ended.clone()), ended, "a repeat finds the end recorded");
    }
}

/// The attempt that armed the unbound timer can still write the birth root, after the disposal swept it.
#[tokio::test]
async fn a_disposal_that_clears_an_unbound_timer_arms_the_late_birth_timer_first() {
    let registers = DueStore::in_memory();
    let fixture = HostedCell::reclaiming_in(Arc::new(|| Timestamp(0)), registers.directory().shared().clone());
    let (cell, logs) = (CellLogs::cell(), fixture.logs());
    let log = logs.observer_pool();
    let pool = Pool::new(log.scope.pool.name.as_str());
    let records = registers.control_records();
    let runner = DisposalRunner::new(
        rtdb_effects::system::wall(), cell.clone(), pool.clone(), registers.clone(), log, Arc::new(TestDatabases::of(&fixture)),
    );
    let drop = crate::test_support::cell_logs::unordered_drop();
    logs.set_time(crate::maintenance::due_runner::drop_deadline_retained_through(&drop) + 60_000_000);
    let timers = registers.timers();
    for (id, attempted) in [(1, true), (2, false)] {
        let db = Db(Uuid::from_u128(id));
        fixture.create(db.0).await;
        if attempted {
            timers.arm_named(&DueMarker::of_db(pool.clone(), 50, DueKind::Unbound, db), "node", Some("50000")).await.unwrap();
        }
        records.record_drop(&pool, db, &drop).await.unwrap();
        logs.end(db.0).await.unwrap();
        let ending = Disposable::of(db, &records.read_standing(&cell, db).await.unwrap().unwrap().value).unwrap().expect("a drop is disposed");
        // A repeat finds no unbound timer and arms nothing more.
        for _ in 0..2 { runner.dispose(&ending).await.unwrap(); }
        let left = timers.markers_of(&pool, &db.to_string()).await.unwrap();
        assert!(left.iter().all(|marker| marker.kind != DueKind::Unbound));
        assert_eq!(left.iter().filter(|marker| marker.kind == DueKind::LateBirth).count(), usize::from(attempted));
    }
}

mod drop_record_tests {
    use rtdb_domain::time::{TimeOracle, TimeWindow};
    use rtdb_store::register::{Db, Pool, RegisterStore};

    use crate::disposal::{DISPOSAL_RETRY_MS, collect_drop_record};
    use rtdb_cell_registers::timing::RETRY_FOR;
    use rtdb_cell_registers::records::DropRecord;
    use crate::maintenance::due_queue::DueKind;
    use crate::maintenance::due_store::DueStore;

    struct Clock(Option<i64>);

    impl TimeOracle for Clock {
        fn time_window(&self) -> futures::future::BoxFuture<'_, rtdb_value::error::Result<TimeWindow>> {
            Box::pin(async {
                self.0.and_then(|us| TimeWindow::from_readings(us, us, 0, 0))
                    .ok_or_else(|| rtdb_log::StorageRefusal::Transient.anomaly())
            })
        }
    }

    #[tokio::test]
    async fn a_drop_record_waits_for_the_witnessed_deadline_plus_the_retry_window() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("p");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: 10_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
        let drops = registers.control_records();
        drops.record_drop(&pool, db, &record).await.unwrap();

        let unavailable = Clock(None);

        let retain_through = record.unreadable_by_micros + i64::try_from(RETRY_FOR.as_micros()).unwrap();
        let next = retain_through / 1_000 + 1;
        assert_eq!(collect_drop_record(&registers, &pool, db, next - 1, &unavailable).await.unwrap(), Some(next));
        assert!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.is_err());
        let keeper_time = Clock(Some(retain_through));
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(),
            Some(next + DISPOSAL_RETRY_MS));
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), Some(record));
        let retire = crate::maintenance::due_queue::DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        assert!(!registers.timers().armed(&retire).await.unwrap());

        let keeper_time = Clock(Some(retain_through + 1));
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(), None);
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), None);
        assert!(registers.timers().armed(&retire).await.unwrap());
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.unwrap(), None);
    }

    #[tokio::test]
    async fn an_expiry_marker_matches_the_collection_deadline_and_rebuilds_from_the_durable_shard_index() {
        let space = RegisterStore::in_memory().space().clone();
        let registers = DueStore::new(space.clone());
        let pool = Pool::new("p");
        let other_pool = Pool::new("other");
        let db = Db(uuid::Uuid::from_u128(1));
        let record = DropRecord { admitted_at_micros: None, unreadable_by_micros: 10_000, counters: Default::default(), origin: Default::default(), basis: rtdb_cell_registers::records::DropBasis::Unbound };
        registers.control_records().record_drop(&pool, db, &record).await.unwrap();
        let expiry = crate::maintenance::due_queue::DueMarker::of_db(pool.clone(), crate::maintenance::due_runner::drop_expiry_at(&record), DueKind::Dispose, db);
        registers.timers().arm(&expiry, "node").await.unwrap();

        let unavailable = Clock(None);

        let next = collect_drop_record(&registers, &pool, db, expiry.at - 1, &unavailable).await.unwrap();
        assert_eq!(next, Some(expiry.at));
        assert_eq!(expiry.at, 10 + rtdb_cell_registers::timing::millis(RETRY_FOR) + 1);

        let restarted = DueStore::new(space);
        let rebuilt = restarted.timers().due(&pool, &expiry.prefix(), expiry.at, 8).await.unwrap();
        assert_eq!(rebuilt.into_iter().map(|work| work.marker).collect::<Vec<_>>(), vec![expiry.clone()]);
        assert_eq!(restarted.timers().markers_of(&pool, &db.to_string()).await.unwrap(), vec![expiry]);
        assert!(restarted.timers().markers_of(&other_pool, &db.to_string()).await.unwrap().is_empty());
    }
}
