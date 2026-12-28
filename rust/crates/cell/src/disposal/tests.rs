use std::{collections::BTreeSet, sync::Arc};

use rtdb_erase_ledger::masking_mark::MaskingMarkRegisters;
use rtdb_cell_registers::records::{LossRecord, LossStage, NamedRecord, ParkedSeal, QuarantineRecord, QuarantineStatus, SurvivingCut};
use rtdb_log::terminal_register::TerminalRegisters;
use rtdb_store::register::RegisterStore;
use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};
use rtdb_unit_store::lineage;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_writer::{DatabaseOpener, WriterHandle};
use uuid::Uuid;

use super::*;
use rtdb_cell_registers::records::NameRecord;
use crate::maintenance::due_queue::DueMarker;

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
    async fn writer_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.writer_database(db.uuid()).await }
    async fn reader_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db.uuid()).await }
    fn opener(&self) -> &DatabaseOpener { &self.opener }
    fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.collection }
    fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
}

/// Heads read from one pool's log, as the keepers hold them.
struct LogHeads(PoolLog);

#[async_trait::async_trait]
impl DatabaseHeads for LogHeads {
    async fn head(&self, _pool: &Pool, db: Db) -> Result<Option<ObservedHead>> {
        match self.0.database(db.0).head().await {
            Ok(head) => Ok(Some(ObservedHead::Head { head, drop: None })),
            Err(refusal) if is_retired_unborn(&refusal) => Ok(Some(ObservedHead::RetiredUnborn)),
            Err(Cause::NotFound) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }
}

struct FinalHead(Versioned<Head>);

#[async_trait::async_trait]
impl DatabaseHeads for FinalHead {
    async fn head(&self, _pool: &Pool, _db: Db) -> Result<Option<ObservedHead>> { Ok(Some(ObservedHead::Head { head: self.0.clone(), drop: None })) }
}

#[tokio::test]
async fn register_disposal_collects_only_unselected_terminal_evidence() {
    use rtdb_cell_records::records::ControlFamily;
    use rtdb_cell_registers::records::{TerminalSealEvidenceRecord};
    use rtdb_log::terminal_register::{ScopedTerminalRecord, TerminalDecision, TerminalRecord, TerminalRegisters, fixture_decisions};
    use rtdb_storage_encoding::coord::TerminalCut;

    let registers = DueStore::in_memory();
    let records = registers.control_records();
    let cell = Cell::new("c");
    let pool = Pool::new("p");
    bind_pools(&records, &[&pool]).await;
    let node = NodeId::new("n");
    let db = Db(Uuid::from_u128(1));
    let neighbour = Db(Uuid::from_u128(2));
    let successor = Db(Uuid::from_u128(3));
    let cut = TerminalCut { position: 5, time_micros: None };
    let decision = TerminalDecision::successor(successor, cut, [4; 32]);
    let evidence = TerminalSealEvidenceRecord {
        database: db, successor: successor.0, cut_version: rtdb_storage_encoding::coord::Version(cut.position), cut_time_micros: cut.time_micros,
        capture_digest: [4; 32], sealed_batch: None,
        retain_for: 0, retain_until_micros: None,
    };
    let selected = REGISTER_DISPOSAL_PAGE_SIZE as u64 + 2;
    for predecessor in 1..=selected {
        let key = records.terminal_evidence_key(&cell, db, predecessor).unwrap();
        records.terminal_evidence().create(&key, &evidence).await.unwrap();
    }
    let neighbour_key = records.terminal_evidence_key(&cell, neighbour, 1).unwrap();
    records.terminal_evidence().create(&neighbour_key, &TerminalSealEvidenceRecord { database: neighbour, ..evidence.clone() }).await.unwrap();
    let head = FinalHead(test_head(&pool, selected + 1, closed_end(decision.memo().unwrap().encode().into_bytes())));
    let terminal_key = TerminalRegisters::terminal_key(&cell, db).unwrap();
    let fixture = ScopedTerminalRecord {
        pool: pool.clone(), name: "orders".into(), record: TerminalRecord::Dropped(decision), retain_until: None,
    };
    assert!(matches!(fixture_decisions(registers.directory().shared()).create(&terminal_key, &fixture).await.unwrap(), rtdb_store::register::CasOutcome::Applied(_)));
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "node").await.unwrap();
    let claim = claimed(&registers, &marker, &node).await;
    let requester = DisposalRequester { pool: &pool, node: &node };
    let prefix = ControlFamily::TerminalSealEvidence.prefix(cell.as_str(), &[&db.to_string()]).unwrap();
    let key = claim.marker.key();
    for _ in 0..2 {
        RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &head, 0, &key).await.unwrap();
        let remaining = records.terminal_evidence().list_all(&prefix).await.unwrap();
        assert_eq!(remaining, vec![records.terminal_evidence_key(&cell, db, selected).unwrap().into_string()]);
        assert_eq!(records.read_terminal_evidence(&cell, db, selected + 1).await.unwrap(), evidence);
        assert!(records.terminal_evidence().read(&neighbour_key).await.unwrap().is_some());
    }
}

/// Puts evidence where a node keeps it, in the registers of the cell.
async fn keep_beside_heads(
    store: &RegisterStore, address: &rtdb_domain::placement::DbRef, kind: rtdb_log::EvidenceKind, body: bytes::Bytes,
) -> rtdb_log::EvidenceDigest {
    use bijection_object_store::Objects as _;
    use rtdb_log::scoped_head::{ScopedHeadRegisters, sidecar_key};
    let kept = Arc::new(logkeeper_testkit::MemoryRegisters::new());
    let digest = ScopedHeadRegisters::new(kept.clone()).keep_evidence(address, kind, body).await.unwrap();
    let key = sidecar_key(address, &format!("evidence/{}", rtdb_storage_encoding::ordered_hex::hex_bytes(digest.bytes())));
    let (object, _) = kept.get(&key).await.unwrap().unwrap();
    let space = store.space();
    space.create(&rtdb_blob::ObjectKey::new(key).unwrap().strip_prefix(space.prefix()).unwrap(), object).await.unwrap();
    digest
}

/// The registers of a node as it reads them: the heads of Logkeeper, and the cell's own registers beside them.
struct NodeObjects {
    heads: Arc<dyn bijection_object_store::Objects>,
    beside: BesideHeads,
}

impl bijection_object_store::Objects for NodeObjects {
    fn get<'a>(
        &'a self, key: &'a str,
    ) -> logkeeper_proto::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, bijection_object_store::Tag)>, bijection_object_store::RegisterError>> {
        let beside = key.strip_prefix(self.beside.0.prefix().as_str()).is_some_and(|below| below.starts_with('/'));
        if beside { bijection_object_store::Objects::get(&self.beside, key) } else { self.heads.get(key) }
    }

    fn put_if<'a>(
        &'a self, key: &'a str, bytes: bytes::Bytes, condition: bijection_object_store::Condition,
    ) -> logkeeper_proto::BoxFuture<'a, std::result::Result<bijection_object_store::Tag, bijection_object_store::RegisterError>> {
        bijection_object_store::Objects::put_if(&self.beside, key, bytes, condition)
    }
}

struct OneLog(PoolLog);

#[async_trait::async_trait]
impl rtdb_cell_registers::pool_logs::PoolLogs for OneLog {
    async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
}

#[tokio::test]
async fn an_ended_head_keeps_its_evidence_through_the_disposal_and_answers_the_same_after_it() {
    use crate::lifecycle::pool_heads::PoolHeads;
    use rtdb_cell_registers::standing::Standing;
    use rtdb_log::{EvidenceKind, scoped_head::{HeadCensus, ScopedHeadRegisters}};

    let (cell, pool, node) = (Cell::new("cell"), Pool::new("pool"), NodeId::new("n"));
    let store = RegisterStore::in_memory();
    let registers = DueStore::new(store.space().clone());
    let records = registers.control_records();
    bind_pools(&records, &[&pool]).await;
    let fixture = HostedCell::new(Arc::new(|| Timestamp(0))).with_scoped_heads();
    let (logs, db) = (fixture.logs(), Db(Uuid::from_u128(1)));
    fixture.create(db.0).await;
    logs.end(db.0).await.unwrap();
    records.create_named(&cell, db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    let address = CellLogs::scope().db(db.0);
    let bucket = rtdb_keys::memory::register_bucket("heads");
    let slot = logkeeper_proto::locator::head_key(&log_address::log_ref(&address));
    bucket.put_if(&slot, logs.head_bytes(db.0).await, bijection_object_store::Condition::Absent).await.unwrap();
    let heads = HeadRegisters::new(cell.clone(), Arc::new(HeadCensus::new(bucket.clone())), registers.control_records());
    let marker = DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
    registers.timers().arm(&marker, "node").await.unwrap();
    let key = claimed(&registers, &marker, &node).await.marker.key();
    let requester = DisposalRequester { pool: &pool, node: &node };

    let unread = RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &heads, 80, &key).await
        .expect_err("nothing says what the End was decided on");
    assert_eq!(unread.code, rtdb_log::errors::EVIDENCE_MISSING);
    assert!(records.named(&cell, db).await.unwrap().is_some());
    assert!(records.ended(&cell, db).await.unwrap().is_none());

    let log = logs.observer(db.0);
    let head = log.head().await.unwrap();
    let end = keep_beside_heads(&store, &address, EvidenceKind::Terminal, log.terminal_evidence(&head).await.unwrap()).await;
    keep_beside_heads(&store, &address, EvidenceKind::FenceSeal, bytes::Bytes::from_static(b"fence")).await;
    let evidence = |set: BTreeSet<String>| set.into_iter().filter(|key| key.contains("/evidence/")).collect::<Vec<_>>();
    assert_eq!(evidence(keys(&store).await).len(), 2);

    let node_objects = NodeObjects { heads: bucket, beside: BesideHeads(store.space().clone()) };
    let own = logs.observer_pool().with_scoped_heads(Arc::new(ScopedHeadRegisters::new(Arc::new(node_objects))));
    let read = PoolHeads::new(cell.clone(), pool.clone(), own.clone(), Arc::new(OneLog(own)), registers.control_records());
    let before = (read.read(db).await.unwrap().unwrap().standing, read.selected_drop(db, head.version.0).await.unwrap());
    assert!(matches!(&before.0, Standing::Ended(rtdb_cell_registers::standing::TerminalDecision::Dropped { .. })));

    RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &heads, 81, &key).await.unwrap();
    let left = evidence(keys(&store).await);
    assert!(matches!(&left[..], [only] if only.ends_with(&rtdb_storage_encoding::ordered_hex::hex_bytes(end.bytes()))), "{left:?}");
    let answers = async || (read.read(db).await.unwrap().unwrap().standing, read.selected_drop(db, head.version.0).await.unwrap());
    assert_eq!(answers().await, before);
    let recorded = records.ended(&cell, db).await.unwrap();
    assert_eq!(recorded.as_ref().and_then(|ended| ended.at).and_then(|at| at.unreadable_by_micros), Some(10));

    RegisterDisposer(&registers).fire_register_disposal(&cell, &requester, &EveryOwner, &heads, 82, &key).await
        .expect("a repeat finds the end recorded");
    assert_eq!(records.ended(&cell, db).await.unwrap(), recorded);
    assert_eq!(evidence(keys(&store).await), left);
    assert_eq!(answers().await, before);
}

async fn keys(store: &RegisterStore) -> BTreeSet<String> {
    store.list_all("").await.unwrap().into_iter().collect()
}

/// The attempt that armed the unbound timer can still write the birth root, after the disposal swept it.
#[tokio::test]
async fn a_disposal_that_clears_an_unbound_timer_arms_the_late_birth_timer_first() {
    let scope = CellLogs::scope();
    let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
    let registers = DueStore::new(RegisterStore::in_memory().space().clone());
    let cell_fixture = HostedCell::reclaiming_in(Arc::new(|| Timestamp(0)), registers.directory().shared().clone()).with_scoped_heads();
    let logs = cell_fixture.logs();
    let log = logs.observer_pool();
    let runner = DisposalRunner::new(rtdb_effects::system::wall(), cell, pool.clone(), registers.clone(), log, Arc::new(TestDatabases::of(&cell_fixture)));
    let timers = registers.timers();
    for (id, attempted) in [(1, true), (2, false)] {
        let db = Db(Uuid::from_u128(id));
        cell_fixture.create(db.0).await;
        if attempted {
            timers.arm_named(&DueMarker::of_db(pool.clone(), 50, DueKind::Unbound, db), "node", Some("50000")).await.unwrap();
        }
        let drop = crate::test_support::cell_logs::unordered_drop();
        registers.control_records().record_drop(&pool, db, &drop).await.unwrap();
        logs.set_time(crate::maintenance::due_runner::drop_deadline_retained_through(&drop) + 60_000_000);
        let ended = logs.end(db.0).await.unwrap();
        // A repeat finds no unbound timer and arms nothing more.
        for _ in 0..2 { runner.dispose_until(ended).await.unwrap(); }
        let left = timers.markers_of(&pool, &db.to_string()).await.unwrap();
        assert!(left.iter().all(|marker| marker.kind != DueKind::Unbound));
        assert_eq!(left.iter().filter(|marker| marker.kind == DueKind::LateBirth).count(), usize::from(attempted));
    }
}

mod drop_record_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use {logkeeper_proto::{BoxFuture, Clock, ReadResult, Cause, Witnessed as KeeperWitnessed}, logkeeper_contract::GroupRef};
    use rtdb_log::{CellLimits, DatabaseLog, KeeperTime, memory::KeeperCell};
    use rtdb_store::register::{Db, Pool, RegisterStore};

    use crate::disposal::{DISPOSAL_RETRY_MS, collect_drop_record};
    use rtdb_cell_registers::timing::RETRY_FOR;
    use rtdb_cell_registers::records::DropRecord;
    use crate::maintenance::due_queue::DueKind;
    use crate::maintenance::due_store::DueStore;

    struct UnreachableClock;

    impl Clock for UnreachableClock {
        fn witness<'a>(&'a self, _group: &'a GroupRef) -> BoxFuture<'a, ReadResult<KeeperWitnessed>> {
            Box::pin(async { Err(Cause::Unreachable) })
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

        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let handle = Arc::new(keepers.handle(1));
        let log = DatabaseLog::open(handle, keepers.verifier(), CellLimits::TEST_DEFAULT, &keepers.scope(), db.0);
        let keeper_time = KeeperTime::new(&log);
        let mut unreachable_log = log;
        unreachable_log.set_fixture_clock(Arc::new(UnreachableClock));
        let unavailable = KeeperTime::new(&unreachable_log);

        let retain_through = record.unreadable_by_micros + i64::try_from(RETRY_FOR.as_micros()).unwrap();
        let next = retain_through / 1_000 + 1;
        assert_eq!(collect_drop_record(&registers, &pool, db, next - 1, &unavailable).await.unwrap(), Some(next));
        assert!(collect_drop_record(&registers, &pool, db, next, &unavailable).await.is_err());
        keepers.set_time(retain_through);
        assert_eq!(collect_drop_record(&registers, &pool, db, next, &keeper_time).await.unwrap(),
            Some(next + DISPOSAL_RETRY_MS));
        assert_eq!(drops.dropped(&pool, db).await.unwrap(), Some(record));
        let retire = crate::maintenance::due_queue::DueMarker::of_db(pool.clone(), 0, DueKind::RegisterDisposal, db);
        assert!(!registers.timers().armed(&retire).await.unwrap());

        keepers.set_time(retain_through + 1);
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

        let keepers = KeeperCell::new(Duration::from_millis(100), Arc::new(logkeeper_testkit::MemorySegmentKeys::new())).unwrap();
        let handle = Arc::new(keepers.handle(1));
        let mut unreachable_log = DatabaseLog::open(handle, keepers.verifier(), CellLimits::TEST_DEFAULT, &keepers.scope(), db.0);
        unreachable_log.set_fixture_clock(Arc::new(UnreachableClock));
        let unavailable = KeeperTime::new(&unreachable_log);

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
