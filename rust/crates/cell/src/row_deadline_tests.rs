use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::Duration};

use crate::head_access::SealedChangesReader;
use bytes::Bytes;
use logkeeper::{Condition, LogConfig, RegisterError, Objects, Tag};
use logkeeper_contract::{BoxFuture, GroupId, Head, Lsn, NodeId};
use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
use {
    rtdb_domain::placement::Scope,
    rtdb_log::{deadline::{RowDeadlineHead, RowDeadlineRoots}, keeper::{LogTier, Placement}, log_address, memory::named as named_scope,
        succession::{SplitChild, Successor}, terminal::LogEnding},
    rtdb_history::row_deadline::{Edit, Slots},
};
use rtdb_value::id::TableRef;
use uuid::Uuid;

use rtdb_budget::memory::MemoryBudget;
use rtdb_history::row_deadline::{RowAddress, RowRange};
use rtdb_log::PoolLog;
use rtdb_row_deadlines::{DeadlineStore, EventTimer, RowDeadlineIndex, RowDeadlineTimer};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::Result;

use rtdb_cell_due::due_queue::DueMarker;
use rtdb_cell_due::pacing::pacing_millis;
use rtdb_cell_due::due_runner::row_deadlines::*;
use rtdb_cell_due::due_store::DueStore;

use rtdb_cell_due::fired_dues::{FiredDue, FiredSelection, FiredTables};
use rtdb_cell_records::feed_keys::BirthFeedKeys;
use rtdb_blob::{
    BlobMeta, CreateOutcome, ListContinuation, ListPage, NamespaceId, ObjectKey, ReadContext, ReplaceOutcome, StagePayload,
    Tag as BlobTag, UploadToken, error::Result as StoreResult,
};

/// A head that selects the move for the given number of reads, and then no longer.
struct FinishedAfter(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl rtdb_cell_due::selected_move::MoveHead for FinishedAfter {
    async fn selects(&self) -> Result<bool> {
        Ok(self.0.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok())
    }
}

struct FireStore {
    inner: logkeeper::MemoryRegisters,
    fail_publication: Arc<AtomicBool>,
    fail_adoption: Option<(GroupId, Arc<AtomicBool>)>,
}

type RegisterResult<T> = std::result::Result<T, RegisterError>;

impl Objects for FireStore {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, RegisterResult<Option<(Bytes, Tag)>>> {
        self.inner.get(key)
    }
    fn put_if<'a>(&'a self, key: &'a str, value: Bytes, condition: Condition) -> BoxFuture<'a, RegisterResult<Tag>> {
        if (key.starts_with(logkeeper::locator::HEAD_ROOT) && self.fail_publication.load(Ordering::SeqCst))
            || self.fail_adoption.as_ref().is_some_and(|(destination, fail)| {
                fail.load(Ordering::SeqCst) && rtdb_log::scoped_head::decode_head_record(&value)
                    .is_some_and(|record| record.log_ref.owner == *destination)
            })
        {
            return Box::pin(async { Err(RegisterError::Ambiguous) });
        }
        self.inner.put_if(key, value, condition)
    }
}

#[test]
fn row_deadline_work_charges_the_shared_runtime_budget() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    det.block_on(async {
        let pool = Pool::new("pool");
        let cell = named_scope("cell", "pool").cell;
        let scope = named_scope("cell", pool.as_str());
        let registers = DueStore::in_memory();
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(log_address::cluster(&cell)).unwrap();
        let tier = LogTier::new(
            rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell), log_address::group_id(&scope.pool)), Placement::Static(keepers.members())),
            Arc::new(logkeeper::MemoryRegisters::new()), cell, scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()),
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope)
            .with_scoped_heads(tier.scoped_heads());
        let db = Db(Uuid::from_u128(1));
        let log = logs.database(db.0);
        let created = log.create(Bytes::from_static(b"root")).await.unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db);
        let timer = RowDeadlineTimer {
            target: rtdb_row_deadlines::DueTarget::Unsharded,
            table: TableRef::new("app", "jobs"), row_key: b"one".to_vec(),
            role: "ready".into(), event_id: Uuid::from_u128(2), at_micros: 0,
        };
        let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
        let mut slots = Slots::default();
        slots.edit(&timer.role, Edit::Set { at_micros: 0 }, || timer.event_id).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        let head = log.compare_row_deadline_roots(created, roots).await.unwrap();
        let due = named(db, &timer).await;
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &named(db, &timer).await);

        let reservation = memory.reserve(memory.limit_bytes()).unwrap();
        let blocked = rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED;
        let owed = OwedAtBirth { roots, expiring_rows: false, index_stages: Vec::new() };
        let loss = rtdb_history::succession::Succession::Loss;
        assert_eq!(arm_newborn(&registers, &pool, &log, loss, &owed, "test", &memory).await.unwrap_err().code, blocked);
        assert_eq!(reconcile_restored(&registers, &pool, &log, &StoredCopies::default(), roots, "test", &memory).await.unwrap_err().code, blocked);
        assert_eq!(fire_due(&registers, &logs, &pool, db, &due, &memory).await.unwrap_err().code, blocked);
        assert!(registers.timers().marker_name(&marker).await.unwrap().is_none());
        assert_eq!(log.head().await.unwrap(), head);

        drop(reservation);
        arm_newborn(&registers, &pool, &log, loss, &owed, "test", &memory).await.unwrap();
        assert!(registers.timers().marker_name(&marker).await.unwrap().is_some());
        assert!(fire_due(&registers, &logs, &pool, db, &due, &memory).await.unwrap());
        let RowDeadlineHead::Open(fired) = RowDeadlineHead::from_head(&log.head().await.unwrap()).unwrap()
            else { panic!("expected an open head"); };
        let stored = StoredCopies::list(&registers, &pool, db).await.unwrap();
        reconcile_restored(&registers, &pool, &log, &stored, fired, "test", &memory).await.unwrap();
        assert!(registers.timers().marker_name(&marker).await.unwrap().is_none());
        assert_eq!(index.slots(fired, &row).await.unwrap().get(&timer.role).unwrap().schedule().event_id, timer.event_id);
    });
}

#[test]
fn a_cold_timer_owner_reads_the_fired_index_and_split_retires_the_remaining_armed_slot() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let monotonic = Arc::clone(det.effects().monotonic());
    det.block_on(async move {
    let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let pool = Pool::new("pool");
    let Scope { cell: cell_id, pool: pool_id } = named_scope("cell", pool.as_str());
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(log_address::cluster(&cell_id)).unwrap();
    let db = Db(Uuid::from_u128(7));
    let fail_publication = Arc::new(AtomicBool::new(false));
    let raw = Arc::new(FireStore {
        inner: logkeeper::MemoryRegisters::new(),
        fail_publication: fail_publication.clone(),
        fail_adoption: None,
    });
    let keys = Arc::new(MemorySegmentKeys::new());
    let fresh_owner = || {
        let registers = DueStore::new(objects.clone());
        let tier = LogTier::new(
            rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&pool_id)), Placement::Static(keepers.members())),
            raw.clone(), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), keys.clone(),
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let log = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
            .with_scoped_heads(tier.scoped_heads());
        (registers, log)
    };
    let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
    let timer = |role: &str, id| RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded,
        table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros: 0, event_id: Uuid::from_u128(id),
    };
    let ready = timer("ready", 8);
    let armed = timer("armed", 9);
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &named(db, &ready).await);
    let other_marker = DueMarker::of_row_deadline(pool.clone(), db, &named(db, &armed).await);
    assert_ne!(marker.subject(), other_marker.subject());
    assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
    {
        let (registers, logs) = fresh_owner();
        let log = logs.database(db.0);
        let created = log.create(Bytes::from_static(b"root")).await.unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db);
        let mut slots = Slots::default();
        slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
        slots.edit(&armed.role, Edit::Set { at_micros: 0 }, || armed.event_id).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
        log.compare_row_deadline_roots(created, roots).await.unwrap();
        arm(&registers, &Cell::new("cell"), &pool, db, &ready, "test").await.unwrap();
        arm(&registers, &Cell::new("cell"), &pool, db, &armed, "test").await.unwrap();
        fail_publication.store(true, Ordering::SeqCst);
        assert!(fire(&registers, &logs, &marker).await.is_err());
        assert!(matches!(log.head().await.unwrap().value, Head::Sealed { .. }));
    }

    fail_publication.store(false, Ordering::SeqCst);
    let (registers, logs) = fresh_owner();
    let log = logs.database(db.0);
    assert!(matches!(log.head().await.unwrap().value, Head::Sealed { .. }));
    assert!(fire(&registers, &logs, &marker).await.unwrap());
    let head = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db);
    let mut pending = Vec::new();
    index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |row| { pending.push(row); Ok(true) }).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].slot.armed.event_id, ready.event_id);
    assert!(fire(&registers, &logs, &marker).await.unwrap());
    assert_eq!(log.head().await.unwrap(), head);

    let child = |id, filter| SplitChild { successor: Successor { pool: logs.scope.pool.clone(), db: Uuid::from_u128(id) }, filter };
    log.seal_terminal_at(head.version, LogEnding::Split {
        expected_end: Lsn(0), children: vec![child(10, [4; 32]), child(11, [5; 32])],
    }, Lsn(0), Bytes::from(serde_json::json!({"predecessor": head.version.0}).to_string())).await.unwrap();
    let sealed = log.head().await.unwrap();
    assert!(fire(&registers, &logs, &other_marker).await.unwrap());
    assert_eq!(log.head().await.unwrap(), sealed);
    let RowDeadlineHead::Frozen { through, fired } = RowDeadlineHead::from_head(&sealed).unwrap() else { panic!("expected a terminal head"); };
    assert_eq!(through, Lsn(0));
    let mut frozen = Vec::new();
    index.visit_fired(fired, RowRange { table: None, start: b"", end: None }, None, |row| { frozen.push(row); Ok(true) }).await.unwrap();
    assert_eq!(frozen, pending);
    });
}

#[test]
fn a_refused_home_table_shapes_no_fired_deadline_page_or_token() {
    use crate::head_access::{FiredDueGate, HeadAccess};

    struct SinglePool(PoolLog);
    #[async_trait::async_trait]
    impl crate::PoolLogs for SinglePool {
        async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
    }

    /// A caller whose authority does not reach the table `ranges_b`.
    struct Refuses;
    #[async_trait::async_trait]
    impl FiredDueGate for Refuses {
        async fn admits(&mut self, due: &FiredDue) -> Result<bool> { Ok(due.timer.table.table != "ranges_b") }
        async fn admits_database(&mut self, _: Db) -> Result<bool> { Ok(true) }
    }

    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let monotonic = Arc::clone(det.effects().monotonic());
    let runs = det.block_on(async move {
        let mut runs = Vec::new();
        for with_refused_table in [false, true] {
            let objects = rtdb_store::register::RegisterStore::in_memory().space().clone();
            let pool = Pool::new("pool");
            let Scope { cell: cell_id, pool: pool_id } = named_scope("cell", pool.as_str());
            let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(log_address::cluster(&cell_id)).unwrap();
            let registers = DueStore::new(objects.clone());
            let raw = Arc::new(FireStore {
                inner: logkeeper::MemoryRegisters::new(),
                fail_publication: Arc::new(AtomicBool::new(false)),
                fail_adoption: None,
            });
            let tier = LogTier::new(
                rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&pool_id)), Placement::Static(keepers.members())),
                raw.clone(), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
                keepers.identities(), Arc::new(MemorySegmentKeys::new()),
                rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
            ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
            let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
                .with_scoped_heads(tier.scoped_heads());

            let home = Db(Uuid::from_u128(7));
            let mut rows = vec![
                ("ranges_a", "a", 1), ("ranges_a", "b", 2),
                ("ranges_c", "c", 3), ("ranges_c", "d", 4), ("ranges_c", "e", 5), ("ranges_c", "f", 6),
            ];
            if with_refused_table {
                rows.extend([("ranges_b", "s1", 7), ("ranges_b", "s2", 8)]);
            }
            let log = logs.database(home.0);
            let created = log.create(Bytes::from_static(b"root")).await.unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", home);
            let mut staged = BTreeMap::new();
            let mut dues = Vec::new();
            for (table, key, event) in rows {
                let timer = RowDeadlineTimer {
                    target: rtdb_cell_due::due::DueTarget::Unsharded,
                    table: TableRef::new("app", table), row_key: key.as_bytes().to_vec(), role: "ready".into(),
                    at_micros: 0, event_id: Uuid::from_u128(event),
                };
                let mut slots = Slots::default();
                slots.edit("ready", Edit::Set { at_micros: 0 }, || timer.event_id).unwrap();
                staged.insert(RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() }, slots);
                dues.push(named(home, &timer).await);
            }
            let roots = index.stage_rows(RowDeadlineRoots::default(), staged).await.unwrap();
            log.compare_row_deadline_roots(created, roots).await.unwrap();
            for due in &dues {
                assert!(fire_due(&registers, &logs, &pool, home, due, &memory).await.unwrap());
            }

            let heads = HeadAccess::new(registers.clone(), Arc::new(SinglePool(logs.clone())), None, Cell::new(cell_id.as_str()));
            let family = TableRef::new("app", "ranges_");
            let selection = FiredSelection { table: FiredTables::Prefix(&family), purpose: "ready", row_key_prefix: b"" };
            let (mut listed, mut tokens, mut resume) = (Vec::new(), Vec::new(), None);
            loop {
                let page = heads.fired_row_deadlines(pool.as_str(), &selection, resume.as_ref(), 2, Refuses).await.unwrap();
                listed.extend(page.dues.into_iter().map(|due| due.row.row.row_key));
                tokens.push(page.resume.as_ref().map(|position| position.name().to_owned()));
                match page.resume { Some(next) => resume = Some(next), None => break }
            }
            runs.push((listed, tokens));
        }
        runs
    });
    let expected: BTreeSet<Vec<u8>> = [b"a", b"b", b"c", b"d", b"e", b"f"].iter().map(|key| key.to_vec()).collect();
    assert_eq!(runs[0].0.len(), expected.len());
    assert_eq!(runs[0].0.iter().cloned().collect::<BTreeSet<_>>(), expected);
    assert_eq!(runs[1].0, runs[0].0, "a caller refused ranges_b sees none of its slots");
    assert_eq!(runs[0].1, runs[1].1, "its tokens are those of a pool that holds no ranges_b slot");
}

#[test]
fn a_pool_move_preserves_pending_dues_and_only_the_destination_fires_the_armed_event() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    let monotonic = Arc::clone(effects.monotonic());
    let wall = Arc::clone(effects.wall());
    det.block_on(async move {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, put_birth_root}};
    use rtdb_store::register::Cell;
    use crate::test_support::hosted_cell::HostedCell;
    use rtdb_typed::submit::{Mutation, PutRow, Submit, Term};
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
    use rtdb_value::timestamp::Timestamp;

    use crate::{PoolLogs, databases::WriterDatabases, head_access::HeadAccess, residency::Residency};
    use crate::lifecycle::{acts::LifecycleActs, node_heads::NodeHeads, pool_heads::PoolHeads, seats::{Seats, SeatsParts}};
    use rtdb_cell_records::{name::DatabaseName, records::{LifecycleOutcome, Relocation, RouteClaim, RouteGeneration}};

    struct MoveLogs(BTreeMap<Pool, PoolLog>);
    #[async_trait::async_trait]
    impl PoolLogs for MoveLogs {
        async fn of(&self, pool: &Pool) -> Result<PoolLog> { Ok(self.0[pool].clone()) }
    }
    struct TestDatabases {
        opener: rtdb_writer::DatabaseOpener,
        collection: Arc<rtdb_collection::DomainCollection>,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    }
    impl TestDatabases {
        fn of(cell: &crate::test_support::hosted_cell::HostedCell) -> Self {
            Self { opener: cell.storage().clone(), collection: Arc::clone(cell.collection()), jobs: Arc::clone(cell.logs().jobs()) }
        }
    }
    #[async_trait::async_trait]
    impl WriterDatabases for TestDatabases {
        async fn writer_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<rtdb_writer::WriterHandle> {
            self.opener.writer_database(db.uuid()).await
        }
        async fn reader_database(&self, db: rtdb_value::coord::DatabaseId) -> Result<rtdb_writer::WriterHandle> {
            self.opener.reader_database(db.uuid()).await
        }
        fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
        fn collection(&self) -> &rtdb_collection::DomainCollection { &self.collection }
        fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
        fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
    }


    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let objects = Arc::clone(cell.store());
    let registers = DueStore::in_memory();
    let (from, to) = (Pool::new("pool"), Pool::new("destination"));
    let cell_id = named_scope("cell", "pool").cell;
    let db = Db(Uuid::from_u128(17));
    let scope = |pool: &Pool| named_scope("cell", pool.as_str());
    let fail_adoption = Arc::new(AtomicBool::new(true));
    let destination_pool = log_address::group_id(&scope(&to).pool);
    let raw = Arc::new(FireStore {
        inner: logkeeper::MemoryRegisters::new(),
        fail_publication: Arc::new(AtomicBool::new(false)),
        fail_adoption: Some((destination_pool, fail_adoption.clone())),
    });
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(log_address::cluster(&cell_id)).unwrap();
    let open = |pool: &Pool| {
        let scope = scope(pool);
        let tier = LogTier::new(
            rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&scope.pool)), Placement::Static(keepers.members())),
            raw.clone(), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()),
            rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope).with_scoped_heads(tier.scoped_heads())
    };
    let from_log = open(&from);
    let to_log = open(&to);
    let logs = Arc::new(MoveLogs(BTreeMap::from([(from.clone(), from_log.clone()), (to.clone(), to_log.clone())])));
    let databases: Arc<dyn WriterDatabases> = Arc::new(TestDatabases::of(&cell));
    let lifecycle = |pool: &Pool| {
        let residency = Arc::new(Residency::new(8, 4));
        let own = logs.0[pool].clone();
        let seats = Arc::new(Seats::new(SeatsParts {
            cell: Cell::new("cell"),
            pool: pool.clone(),
            node: rtdb_store::register::NodeId::new("node"),
            me: [1; 32],
            own: own.clone(),
            databases: Arc::clone(&databases),
            registers: registers.clone(),
            residency: Arc::clone(&residency),
        }));
        let heads = PoolHeads::new(Cell::new("cell"), pool.clone(), own, logs.clone(), registers.control_records());
        let node_heads = Arc::new(NodeHeads::new(heads, seats, logs.clone(), Arc::clone(&monotonic), Arc::clone(&wall)));
        let reporter = rtdb_cell_due::due_runner::CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), pool.clone(), "node");
        Arc::new(LifecycleActs::new(
            Cell::new("cell"),
            pool.clone(),
            residency,
            registers.control_records(),
            reporter,
            node_heads,
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        ))
    };
    let (source, destination) = (lifecycle(&from), lifecycle(&to));
    let (from_db, to_db) = (from_log.database(db.0), to_log.database(db.0));

    let cold = ColdImage::empty(DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(objects.as_ref(), db.0, &cold, None).await.unwrap();
    from_db.create(cold.root).await.unwrap();
    let writer = cell.logs().writer_on(1, from_db.clone()).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = TableName::new("app", "bytes").unwrap();
    let row_key = rtdb_value::place::row_key(b"home", b"seat");
    let row = RowAddress { table: table.table_ref(), row_key };
    writer.adapter_submit(epoch, [4; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(), guards: vec![], alternative: None,
        ops: vec![
            Mutation::Define(TableDef {
                table: table.clone(),
                columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                indexes: Vec::new(),
                valid_mode: false.into(),
                expires: false,
                place_by: None,
                domain: None,
                rewind_exempt: false,
            }),
            Mutation::Put {
                table,
                row: PutRow {
                    bound_debits: Default::default(),
                    id: b"seat".to_vec(),
                    place: b"home".to_vec(),
                    units: Default::default(),
                    valid_from: None,
                    valid_to: None,
                    expires: None,
                    columns: [("value".into(), Term::Value(TypedValue::Binary(b"standing".to_vec())))].into(),
                },
            },
        ],
    }, None, rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
    let cold = writer.park_cold().await.unwrap();
    let parked = writer.seal_parked(cold).await.unwrap();
    drop(writer);

    let timer = |role: &str, at_micros, id| RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded,
        table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id: Uuid::from_u128(id),
    };
    let ready = timer("ready", 0, 18);
    let armed = timer("armed", 20_000, 19);
    let mut slots = Slots::default();
    for timer in [&ready, &armed] {
        slots.edit(&timer.role, Edit::Set { at_micros: timer.at_micros }, || timer.event_id).unwrap();
        arm(&registers, &Cell::new("cell"), &from, db, timer, "test").await.unwrap();
    }
    let index = RowDeadlineIndex::new(registers.deadlines(), &cell.memory, "cell", db);
    let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
    from_db.compare_row_deadline_roots(parked, roots).await.unwrap();
    let timers = registers.timers();
    let ready_marker = DueMarker::of_row_deadline(from.clone(), db, &named(db, &ready).await);
    assert!(fire(&registers, &from_log, &ready_marker).await.unwrap());
    timers.clear(&ready_marker).await.unwrap();
    let head = from_db.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
    let mut earlier = Vec::new();
    index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |row| { earlier.push(row); Ok(true) }).await.unwrap();
    assert_eq!(earlier.len(), 1);
    assert_eq!(earlier[0].slot.armed.event_id, ready.event_id);

    let orders = DatabaseName::parse("orders").unwrap();
    let records = registers.control_records();
    let cell_name = Cell::new("cell");
    let relocation = Relocation::Balance(Uuid::from_u128(31));
    records.bind_name(&cell_name, &from, orders.as_str(), db, RouteClaim::Claim).await.unwrap();
    let rtdb_cell_records::records::MoveReservation::Selected(stamp) = records.reserve_route_move(
        &cell_name, &from, &to, db, RouteGeneration::FIRST, &relocation, rtdb_cell_records::records::MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected a selected move") };
    let authority = rtdb_cell_records::records::MoveAuthority::Route(stamp);
    assert!(records.holds_incoming_dues(&cell_name, &to, db).await.unwrap());
    let after = rtdb_cell_due::due::AfterErase::router_retirement(db.0, 1);
    let payload = serde_json::to_string(&after).unwrap();
    let follow_up = DueMarker::after_erase(from.clone(), db, &after);
    let due = [rtdb_cell_due::database_dues::DatabaseDue::named(follow_up.clone(), "test", payload.clone())];
    assert_eq!(registers.arm_database_dues(&cell_name, db, None, &due).await.unwrap(), from);
    assert!(matches!(source.move_out(db, to.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { to_pool, .. } if to_pool == to));
    assert!(destination.adopt(db, Some(&orders), from.clone(), &authority).await.is_err());
    assert_eq!(to_db.head().await.unwrap().owner, from_db.log_ref().owner);
    assert_eq!(records.read_route(&cell_name, db).await.unwrap().unwrap().value.pool, from);
    let copied_follow_up = DueMarker::after_erase(to.clone(), db, &after);
    let original = DueMarker::of_row_deadline(from.clone(), db, &named(db, &armed).await);
    let staged = DueMarker::of_row_deadline(to.clone(), db, &named(db, &armed).await);
    // Nothing is armed in the destination before it holds the head, so a move that stops here leaves no row key there.
    assert!(timers.markers_of(&to, &db.to_string()).await.unwrap().is_empty());
    assert!(!timers.armed(&staged).await.unwrap());
    assert!(registers.fired_dues().of_database(&to, db, 8).await.unwrap().is_empty());
    assert!(timers.armed(&follow_up).await.unwrap());

    monotonic.sleep(Duration::from_millis(100)).await;
    assert!(fire(&registers, &from_log, &original).await.is_err());
    assert!(timers.armed(&original).await.unwrap());

    fail_adoption.store(false, Ordering::SeqCst);
    let (first, retry) = futures::join!(
        destination.adopt(db, Some(&orders), from.clone(), &authority),
        destination.adopt(db, Some(&orders), from.clone(), &authority),
    );
    let first = first.unwrap();
    assert!(matches!(first, LifecycleOutcome::Moved { .. }));
    assert_eq!(retry.unwrap(), first);
    assert_eq!(to_db.observe_head().await.unwrap().last_seal.0, head.version.0 + 2);
    assert!(!timers.armed(&copied_follow_up).await.unwrap(), "the adoption reads no queue of another pool");
    assert!(timers.due(&to, &staged.prefix(), pacing_millis(armed.at_micros), 8).await.unwrap().iter().any(|work| work.marker == staged));
    assert!(!timers.armed(&DueMarker::of_row_deadline(to.clone(), db, &named(db, &ready).await)).await.unwrap());
    let heads = HeadAccess::new(registers.clone(), logs, None, Cell::new("cell"));
    assert!(heads.fired_row_deadlines_of(from.as_str(), db, 8).await.unwrap().dues.is_empty());
    assert!(heads.fired_row_deadlines_of(to.as_str(), db, 8).await.unwrap().dues.is_empty());
    assert_eq!(registers.fired_dues().of_database(&from, db, 8).await.unwrap().len(), 1);
    assert_eq!(registers.fired_dues().of_database(&to, db, 8).await.unwrap().len(), 1);
    assert!(records.publish_route_move(&cell_name, &from, db, &relocation).await.unwrap().is_some());
    assert!(!records.holds_incoming_dues(&cell_name, &to, db).await.unwrap());
    let reader = sealed_reader(&to, &to_log, cell.storage());
    let pending = || heads.pending_row_dues(&reader, to.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0),
        crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None }), None, 4);
    assert!(pending().await.is_err(), "the adopted head still carries its move fence");
    for _ in 0..2 {
        source.mark_moved(db, Some(&orders), to.clone(), &authority).await.unwrap();
    }
    let copied = timers.markers_of(&to, &db.to_string()).await.unwrap().into_iter()
        .filter(|marker| matches!(marker.kind, rtdb_cell_due::due_queue::DueKind::AfterErase))
        .collect::<Vec<_>>();
    assert_eq!(copied, [copied_follow_up.clone()], "the source hands over what the head does not name");
    assert_eq!(timers.marker_name(&copied_follow_up).await.unwrap(), Some(payload));
    let pending_before = pending().await.expect("expected the adopted database's Exact pending page");
    assert!(!pending_before.terminal);
    assert_eq!(opened_version(&pending_before), pending_before.cut);
    assert_eq!(pending_before.rows.into_iter().map(|due| due.row).collect::<Vec<_>>(), earlier);
    assert_eq!(heads.fired_row_deadlines_of(to.as_str(), db, 8).await.unwrap().dues.iter().map(|due| due.row.clone()).collect::<Vec<_>>(), earlier);
    assert!(heads.fired_row_deadlines_of(from.as_str(), db, 8).await.unwrap().dues.is_empty(), "the pool it left can no longer claim it");
    assert!(registers.fired_dues().of_database(&from, db, 8).await.unwrap().is_empty(), "and forgets it");

    // A stager that read the slots before an erase passed its last check, and woke after another call finished the move.
    let erased = RowDeadlineTimer { row_key: b"erased".to_vec(), ..timer("armed", 20_000, 20) };
    let mut late = Slots::default();
    late.edit(&erased.role, Edit::Set { at_micros: erased.at_micros }, || erased.event_id).unwrap();
    let address = RowAddress { table: erased.table.clone(), row_key: erased.row_key.clone() };
    let RowDeadlineHead::Open(current) = RowDeadlineHead::from_head(&to_db.head().await.unwrap()).unwrap() else { panic!("expected an open head"); };
    let stale = index.stage_rows(current, BTreeMap::from([(address, late)])).await.unwrap();
    let guard = rtdb_cell_records::records::MoveGuard::new(
        &records, &cell_name, db, &from, &to, &authority, rtdb_cell_records::records::MovePhase::MarkSource,
    );
    // Its two arms and its fired entry pass the check, and the look after the last write finds the move finished.
    let finished = FinishedAfter(std::sync::atomic::AtomicUsize::new(3));
    let stalled = rtdb_cell_due::selected_move::SelectedMove::new(&guard, &finished);
    let owed = rtdb_cell_due::due_runner::row_deadlines::OwedAtMove { roots: stale, set: Default::default(), index_stages: Vec::new() };
    assert!(stage_move(&registers, &stalled, &to_db, &owed, "late", &cell.memory).await.is_err());
    assert!(!timers.armed(&DueMarker::of_row_deadline(to.clone(), db, &named(db, &erased).await)).await.unwrap(), "the head names no such row");
    assert!(timers.armed(&staged).await.unwrap(), "a deadline that the head names keeps its timer");
    assert_eq!(registers.fired_dues().of_database(&to, db, 8).await.unwrap().len(), 1);

    let (old_fire, new_fire) = futures::join!(fire(&registers, &from_log, &original), fire(&registers, &to_log, &staged));
    assert!(old_fire.unwrap());
    assert!(new_fire.unwrap());
    records.release_route_move(&cell_name, &from, db, &relocation).await.unwrap();
    timers.clear(&staged).await.unwrap();
    assert!(!timers.armed(&original).await.unwrap());
    assert!(!timers.armed(&follow_up).await.unwrap());
    assert!(!timers.armed(&staged).await.unwrap());
    let fired_head = to_db.head().await.unwrap();
    assert_eq!(destination.adopt(db, Some(&orders), from.clone(), &authority).await.unwrap_err().code, rtdb_log::errors::HEAD_MOVED);
    assert_eq!(to_db.head().await.unwrap(), fired_head);
    assert!(fire(&registers, &to_log, &staged).await.unwrap());
    assert_eq!(to_db.head().await.unwrap(), fired_head);
    let after = pending().await.ok().expect("expected both pending dues");
    assert_eq!(after.rows.len(), 2);
    assert_eq!(after.rows[0].row, earlier[0]);
    assert_eq!(after.rows[1].row.slot.armed.event_id, armed.event_id);
    assert_eq!(after.rows[1].row.slot.armed.at_micros, armed.at_micros);
    assert!(after.rows[1].row.slot.fired_at_micros >= armed.at_micros);

    let annex = rtdb_log::head_annex::HeadAnnex::decode(&fired_head.annex).unwrap();
    assert!(matches!(
        rtdb_pool_feed::classify_head(&fired_head.value, &annex, &rtdb_pool_feed::FeedStanding::Serving, None).unwrap(),
        rtdb_pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == annex.row_deadlines.fired
    ));
    });
}

#[tokio::test]
async fn a_due_row_deadline_does_not_advance_a_suspended_parked_head() {
    use rtdb_cell_records::standing::{Standing, SuspensionCut, SuspensionId};

    let pool = Pool::new("pool");
    let Scope { cell: cell_id, pool: pool_id } = named_scope("cell", pool.as_str());
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(log_address::cluster(&cell_id)).unwrap();
    let db = Db(Uuid::from_u128(17));
    let registers = DueStore::in_memory();
    let raw = Arc::new(logkeeper::MemoryRegisters::new());
    let tier = LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&pool_id)), Placement::Static(keepers.members())),
        raw.clone(), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
        keepers.identities(), Arc::new(MemorySegmentKeys::new()),
        rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
    let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id })
        .with_scoped_heads(tier.scoped_heads());
    let log = logs.database(db.0);
    let created = log.create(Bytes::from_static(b"root")).await.unwrap();
    let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
    let ready = RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded,
        table: row.table.clone(), row_key: row.row_key.clone(), role: "ready".into(), at_micros: 0, event_id: Uuid::from_u128(18),
    };
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db);
    let mut slots = Slots::default();
    slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
    let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
    let parked = log.compare_row_deadline_roots(created, roots).await.unwrap();
    arm(&registers, &Cell::new("cell"), &pool, db, &ready, "test").await.unwrap();
    let marker = DueMarker::of_row_deadline(pool.clone(), db, &named(db, &ready).await);

    let identity = SuspensionId { database_id: db.0, writer_epoch: parked.version.0, retry_key: vec![9; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let cut = SuspensionCut { head_position: 0, cut_version: rtdb_value::coord::Version(0), head_version: parked.version.0 + 1, time_micros: None, frame_digest: None };
    let standing = Standing::default().suspend_at(identity, cut, None).unwrap();
    let parked = log.compare_control_annex(parked, standing.encode().unwrap()).await.unwrap();

    let refused = fire(&registers, &logs, &marker).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::SUSPENDED);
    assert_eq!(log.head().await.unwrap(), parked);
}

/// The copies an ended deadline leaves hold its row's key: a timer armed late, a fired entry whose publication was lost, and
/// the index pages the head no longer names. A live deadline keeps its own.
#[tokio::test]
async fn the_copies_of_an_ended_deadline_are_cleared_and_a_live_one_keeps_its_own() {
    let pool = Pool::new("pool");
    let Scope { cell: cell_id, pool: pool_id } = named_scope("cell", pool.as_str());
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(log_address::cluster(&cell_id)).unwrap();
    let db = Db(Uuid::from_u128(19));
    let registers = DueStore::in_memory();
    let raw = Arc::new(logkeeper::MemoryRegisters::new());
    let tier = LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&pool_id)), Placement::Static(keepers.members())),
        raw.clone(), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
        keepers.identities(), Arc::new(MemorySegmentKeys::new()),
        rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
    let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id })
        .with_scoped_heads(tier.scoped_heads());
    let log = logs.database(db.0);
    let created = log.create(Bytes::from_static(b"root")).await.unwrap();
    let timer = |key: &[u8], event: u128| RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded, table: TableRef::new("public", "seats"), row_key: key.to_vec(),
        role: "ready".into(), at_micros: 5_000_000, event_id: Uuid::from_u128(event),
    };
    let (erased, live) = (timer(b"erased", 1), timer(b"live", 2));
    let address = |timer: &RowDeadlineTimer| RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
    let slots = |timer: &RowDeadlineTimer| {
        let mut slots = Slots::default();
        slots.edit(&timer.role, Edit::Set { at_micros: timer.at_micros }, || timer.event_id).unwrap();
        slots
    };
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db);
    let armed = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([
        (address(&erased), slots(&erased)), (address(&live), slots(&live)),
    ])).await.unwrap();
    let head = log.compare_row_deadline_roots(created, armed).await.unwrap();
    let ended = index.stage_rows(armed, BTreeMap::from([(address(&erased), Slots::default())])).await.unwrap();
    log.compare_row_deadline_roots(head, ended).await.unwrap();
    for timer in [&erased, &live] { arm(&registers, &Cell::new("cell"), &pool, db, timer, "test").await.unwrap(); }
    registers.fired_dues().record(&pool, &FiredDue { db, timer: named(db, &erased).await }).await.unwrap();

    use rtdb_log::{KeeperTime, deadline::{CopyBasis, EndedCopies, ReviewedCopies, UnreadHead}};
    let cleared = ReviewedCopies { left: EndedCopies::Cleared, damaged: Default::default() };
    let places = rtdb_row_deadlines::ErasedPlaces::of(rtdb_keys::memory::lineage_keys(), []);
    let kept = CopyBasis::Kept(rtdb_log::deadline::KeptHistory { oldest: rtdb_value::coord::Version(1), erased: rtdb_value::coord::Version(1) }, &places);
    let (now, past) = (KeeperTime::new(&log).witness_scope().await.unwrap(), rtdb_log::WitnessedDeadline::from_micros(i64::MIN));
    let running = rtdb_log::WitnessedDeadline::after_key_lease(now).unwrap();
    let unread = |database, leases| UnreadHead::of_settled(database, leases, now).map(CopyBasis::Unread);
    assert!(unread(db.0, running).is_none(), "the last write of a fenced writer can still land");
    let other = unread(Uuid::from_u128(20), past).unwrap();
    assert!(clear_ended_copies(&registers, &pool, "cell", db, Some(&log), other, &memory).await.is_err(), "the end of another database forgets nothing here");
    assert_eq!(clear_ended_copies(&registers, &pool, "cell", db, Some(&log), kept, &memory).await.unwrap(), cleared);

    let timers = registers.timers();
    let left: Vec<_> = timers.row_deadline_markers_of(&pool, db).await.unwrap().into_iter().map(|(marker, _)| marker.id).collect();
    assert_eq!(left, [DueMarker::of_row_deadline(pool.clone(), db, &named(db, &live).await).id]);
    assert!(registers.fired_dues().of_database(&pool, db, usize::MAX).await.unwrap().is_empty());
    assert!(index.slots(armed, &address(&erased)).await.is_err(), "the superseded root is gone");
    assert_eq!(index.slots(ended, &address(&live)).await.unwrap(), slots(&live));

    let whole = unread(db.0, past).unwrap();
    assert_eq!(clear_ended_copies(&registers, &pool, "cell", db, Some(&log), whole, &memory).await.unwrap(), cleared);
    assert!(index.slots(ended, &address(&live)).await.is_err(), "a database that nothing reads keeps no index");
    assert!(timers.row_deadline_markers_of(&pool, db).await.unwrap().is_empty());
}

#[tokio::test]
async fn a_wake_that_is_never_consumed_keeps_an_erase_pending_until_its_enrollment_is_withdrawn() {
    an_erase_settles_only_after(WakeEnd::Withdrawn).await;
}

#[tokio::test]
async fn a_wake_holds_an_erase_until_a_bare_advance_consumes_it() { an_erase_settles_only_after(WakeEnd::Consumed).await; }

#[derive(Clone, Copy)]
enum WakeEnd { Consumed, Withdrawn }

/// An interest's wake names the place of the row that an erase ended. The erase stays pending and names the enrollment,
/// however often the images are reviewed. It settles once `end` ended the wake and a later root is published.
async fn an_erase_settles_only_after(end: WakeEnd) {
    use std::sync::atomic::AtomicI64;

    use crate::test_support::hosted_cell::HostedCell;
    use rtdb_cell_due::due_runner::CellDueReporter;
    use rtdb_erasure::{Collector, ImageStanding, ImagesHeld, Reclamation};
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue},
        submit::{EraseUnits, Evidence, Mutation, PutRow, Submit, Term, wakeup_lane::{WakeupLaneAddress, WakeupInterest, WakeupMutation}},
    };
    use rtdb_history::row_deadline::{WAKEUP_PURPOSE, Slot};
    use rtdb_value::timestamp::Timestamp;

    const DATABASE: Uuid = Uuid::from_u128(23);
    let now = Arc::new(AtomicI64::new(1_000_000));
    let clock = {
        let now = Arc::clone(&now);
        Arc::new(move || Timestamp(now.load(Ordering::SeqCst)))
    };
    let cell = HostedCell::new(clock).with_scoped_heads();
    let advance = |micros: i64| {
        let at = now.fetch_add(micros, Ordering::SeqCst) + micros;
        cell.set_keeper_interval(at, at);
    };
    let registers = DueStore::in_memory();
    let pool = Pool::new(cell.logs().observer_pool().scope.pool.name.as_str());
    let storage = cell.storage().reattached(|ports| {
        ports.due_reporter = Some(CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), pool.clone(), "test"));
        ports.row_deadline_store = Some(registers.deadlines().clone());
        ports.census_fence_reader = Some(Arc::new(registers.control_records()));
    });
    let passes = cell.collection().erasure(&storage);
    let logs = cell.logs().with_storage(storage);
    logs.create(DATABASE).await.unwrap();
    let writer = logs.writer(DATABASE, 1).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let submit = async |retry: u8, ops: Vec<Mutation>| {
        advance(1_000);
        let (receipt, _) = writer.adapter_submit(epoch, [4; 32], Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*DATABASE.as_bytes())).bytes(),
            within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([retry; 16]).unwrap(), guards: vec![],
            alternative: None, ops,
        }, None, rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "submit {retry}: {receipt:?}");
        receipt.basis.version()
    };

    let table = TableName::new("app", "seats").unwrap();
    let place = WakeupLaneAddress::new(table.table_ref(), b"person", Uuid::from_u128(73)).unwrap().row().clone();
    let enrollment = Uuid::from_u128(73);
    submit(1, vec![Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
    })]).await;
    let interest = WakeupInterest::new(enrollment, table.clone(), None, None).unwrap();
    submit(2, vec![Mutation::Wakeup(WakeupMutation::Enroll(interest))]).await;
    submit(3, vec![Mutation::Put { table, row: PutRow {
        bound_debits: Default::default(), id: b"seat".to_vec(), place: b"person".to_vec(), units: [b"unit/person".to_vec()].into(),
        valid_from: None, valid_to: None, expires: None,
        columns: [("value".into(), Term::Value(TypedValue::Binary(b"personal".to_vec())))].into(),
    } }]).await;
    advance(2_000_000);
    let erased = submit(4, vec![
        Mutation::Erase(EraseUnits { units: [b"unit/person".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None }),
    ]).await;
    writer.retained_root(None).await.unwrap();

    let log = logs.observer(DATABASE);
    let outcomes = Collector::over(&passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
    let (position, _) = outcomes.into_iter().next().expect("the erase has a ledger entry");
    let reviewed = async |ends: fn(&ImageStanding) -> bool| {
        let mut standing = None;
        for _ in 0..6 {
            // Past the collection grace and every key lease, and far before the deadline of the erase.
            advance(400_000_000);
            Reclamation::over(&passes, cell.keeper_time(DATABASE)).collect_db(&log).await.unwrap();
            let next = Collector::over(&passes, cell.keeper_time(DATABASE)).review_images(&log, DATABASE, position).await.unwrap();
            let ended = ends(&next);
            standing = Some(next);
            if ended { break; }
        }
        standing.unwrap()
    };
    let woken = |standing: &ImageStanding| matches!(standing, ImageStanding::Owed { held: ImagesHeld::Wake { .. }, .. });
    for _ in 0..2 {
        let ImageStanding::Owed { held, .. } = reviewed(woken).await else { panic!("the wake still names the erased row's place") };
        assert_eq!(held, ImagesHeld::Wake { enrollment });
    }

    let ended = match end {
        WakeEnd::Withdrawn => WakeupMutation::Withdraw { id: enrollment, owed: rtdb_typed::submit::wakeup_lane::OwedWork::GiveUp },
        WakeEnd::Consumed => {
            let index = RowDeadlineIndex::new(registers.deadlines(), &cell.memory, log.db.cell.as_str(), Db(DATABASE));
            let head = log.head().await.unwrap();
            let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&head).await.unwrap() else { panic!("expected an open head") };
            let Some(Slot::Armed(armed)) = index.slots(roots, &place).await.unwrap().get(WAKEUP_PURPOSE) else { panic!("expected an armed wake") };
            let (fired, _) = index.stage_fire(roots, place.clone(), WAKEUP_PURPOSE, armed.event_id, now.load(Ordering::SeqCst))
                .await.unwrap().unwrap();
            log.publish_row_deadline_fire(head, fired).await.unwrap();
            WakeupMutation::Advance {
                interest: enrollment, place: b"person".to_vec(), event: armed.event_id, through: erased, lost: None,
            }
        }
    };
    submit(5, vec![Mutation::Wakeup(ended)]).await;
    writer.retained_root(None).await.unwrap();
    assert_eq!(reviewed(|standing| *standing == ImageStanding::Settled).await, ImageStanding::Settled);
}

#[test]
fn a_due_row_deadline_is_deferred_while_suspended_reported_by_pending_row_dues_and_fires_once_after_resume() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    let monotonic = Arc::clone(effects.monotonic());
    det.block_on(async move {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, put_birth_root}};
    use rtdb_cell_records::standing::{Service, Standing, SuspensionCut, SuspensionId};
    use crate::test_support::hosted_cell::HostedCell;
    use rtdb_typed::submit::{Mutation, PutRow, Submit, Term};
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
    use rtdb_value::timestamp::Timestamp;

    use crate::{
        PoolLogs,
        head_access::HeadAccess,
    };

    struct SinglePool(PoolLog);
    #[async_trait::async_trait]
    impl PoolLogs for SinglePool {
        async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
    }

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let objects = Arc::clone(cell.store());
    let registers = DueStore::in_memory();
    let pool = Pool::new("pool");
    let cell_id = named_scope("cell", "pool").cell;
    let scope = named_scope("cell", pool.as_str());
    let raw = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = MemoryKeepers::at_wall_epoch(3, 3, 1_000, 1).in_cluster(log_address::cluster(&cell_id)).unwrap();
    let tier = LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&scope.pool)), Placement::Static(keepers.members())),
        raw.clone(), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
        keepers.identities(), Arc::new(MemorySegmentKeys::new()),
        rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
    let pool_log = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
        .with_scoped_heads(tier.scoped_heads());
    let logs = Arc::new(SinglePool(pool_log.clone()));
    let db = Db(Uuid::from_u128(27));
    let log = pool_log.database(db.0);

    let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(objects.as_ref(), db.0, &birth, None).await.unwrap();
    log.create(birth.root).await.unwrap();
    let writer = cell.logs().writer_on(1, pool_log.database(db.0)).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = TableName::new("app", "bytes").unwrap();
    let row_key = rtdb_value::place::row_key(b"home", b"seat");
    let row = RowAddress { table: table.table_ref(), row_key };
    writer.adapter_submit(epoch, [4; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(), guards: vec![], alternative: None,
        ops: vec![
            Mutation::Define(TableDef {
                table: table.clone(),
                columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                indexes: Vec::new(),
                valid_mode: false.into(),
                expires: false,
                place_by: None,
                domain: None,
                rewind_exempt: false,
            }),
            Mutation::Put {
                table,
                row: PutRow {
                    bound_debits: Default::default(),
                    id: b"seat".to_vec(),
                    place: b"home".to_vec(),
                    units: Default::default(),
                    valid_from: None,
                    valid_to: None,
                    expires: None,
                    columns: [("value".into(), Term::Value(TypedValue::Binary(b"standing".to_vec())))].into(),
                },
            },
        ],
    }, None, rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
    let cold = writer.park_cold().await.unwrap();
    let parked = writer.seal_parked(cold).await.unwrap();
    drop(writer);

    let timer = |role: &str, at_micros, id| RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded,
        table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id: Uuid::from_u128(id),
    };
    let earlier_fired = timer("earlier", 0, 28);
    let due_during = timer("due_during", 20_000, 29);
    let future_after = timer("future_after", 500_000_000, 30);
    let mut slots = Slots::default();
    for item in [&earlier_fired, &due_during, &future_after] {
        slots.edit(&item.role, Edit::Set { at_micros: item.at_micros }, || item.event_id).unwrap();
        arm(&registers, &Cell::new("cell"), &pool, db, item, "test").await.unwrap();
    }
    let index = RowDeadlineIndex::new(registers.deadlines(), &cell.memory, "cell", db);
    let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
    log.compare_row_deadline_roots(parked, roots).await.unwrap();
    assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &named(db, &earlier_fired).await)).await.unwrap());
    let observed = log.observe_head().await.unwrap();
    let identity = SuspensionId { database_id: db.0, writer_epoch: epoch, retry_key: vec![9; 16], began_by: rtdb_cell_records::standing::SuspensionParty::caller("owner") };
    let line = crate::head_access::observed_line(&log, &observed, Some(objects.as_ref())).await.unwrap().unwrap();
    let cut = SuspensionCut {
        head_position: observed.head.value.recorded().0, cut_version: line.version(observed.head.value.recorded()).unwrap(), head_version: observed.head.version.0 + 1,
        time_micros: observed.cut.time_micros, frame_digest: observed.cut.frame_digest,
    };
    let standing = Standing::default().suspend_at(identity, cut, None).unwrap();
    let suspended_head = log.compare_control_annex(observed.into_head(), standing.encode().unwrap()).await.unwrap();
    let cell_name = Cell::new(cell_id.as_str());

    let due_marker = DueMarker::of_row_deadline(pool.clone(), db, &named(db, &due_during).await);
    monotonic.sleep(Duration::from_millis(50)).await;
    assert_eq!(fire(&registers, &pool_log, &due_marker).await.unwrap_err().code.name, rtdb_value::error::SUSPENDED);
    assert_eq!(log.head().await.unwrap(), suspended_head);

    let heads = HeadAccess::new(registers.clone(), logs, None, cell_name.clone());
    let reader = sealed_reader(&pool, &pool_log, cell.storage());
    let selection = RowRange { table: None, start: b"", end: None };
    let while_suspended = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), crate::head_access::PendingScope::of_rows(selection), None, 4)
        .await.ok().expect("pending_row_dues succeeds while suspended");
    assert!(!while_suspended.terminal);
    assert_eq!(opened_version(&while_suspended), while_suspended.cut);
    assert_eq!(
        while_suspended.rows.iter().map(|due| (due.row.slot.armed.event_id, due.row.slot.armed.at_micros)).collect::<Vec<_>>(),
        vec![(earlier_fired.event_id, 0), (due_during.event_id, 20_000)],
    );
    let page_one = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0),
        crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None }), None, 1)
        .await.ok().expect("first suspended page");
    assert_eq!(page_one.rows.len(), 1);
    assert_eq!(page_one.rows[0].row.slot.armed.event_id, earlier_fired.event_id);
    let page_two = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0),
        crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None }), page_one.resume.map(Into::into), 1)
        .await.ok().expect("second suspended page");
    assert_eq!(page_two.rows.len(), 1);
    assert_eq!(page_two.rows[0].row.slot.armed.event_id, due_during.event_id);
    assert_eq!(page_two.rows[0].row.slot.armed.at_micros, 20_000);
    assert!(page_two.resume.is_none());
    assert_eq!(log.head().await.unwrap(), suspended_head);

    // SHARD-v2 R78 (written unrun): a watermark resumes after the last listed due at any cut, the same page a continuation
    // gives; the one owner of a database of one shard is home, whose scope lists what the unscoped read lists, and no other
    // owner lists any; a database of one shard places every row at coordinate 0.
    {
        use crate::head_access::{PendingResume, PendingScope};
        let everything = || RowRange { table: None, start: b"", end: None };
        let watermark = page_one.watermark.clone().expect("a page that lists a due carries its watermark");
        assert_eq!(watermark.after, page_one.rows[0].row.key());
        let resumed = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), PendingScope::of_rows(everything()),
            Some(PendingResume::Watermark(watermark)), 1).await.ok().expect("a watermark resumes");
        assert_eq!(resumed.rows, page_two.rows);
        let at = |owner, hashes| PendingScope { owner, hashes, ..PendingScope::of_rows(everything()) };
        let home = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), at(Some(rtdb_writer::cut_evidence::HOME_OWNER), None), None, 4)
            .await.ok().expect("home's scope");
        assert_eq!(home.rows, while_suspended.rows);
        let other = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), at(Some(7), None), None, 4)
            .await.ok().expect("another owner's scope");
        assert!(other.rows.is_empty() && other.resume.is_none() && other.watermark.is_none());
        let window = |start, end| rtdb_domain::cell::KeyHashRange::new(start, end);
        let low = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), at(None, window(0, 1)), None, 4)
            .await.ok().expect("the window of coordinate 0");
        assert_eq!(low.rows, while_suspended.rows);
        let high = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), at(None, window(1, 1 << 32)), None, 4)
            .await.ok().expect("a window above coordinate 0");
        assert!(high.rows.is_empty() && high.watermark.is_none());
    }

    let resumed = Standing::Live { service: Service::Serving { retired_through: epoch, resumed: None }, quarantine: None, retired_move: None, unbound: false };
    log.compare_control_annex(suspended_head.clone(), resumed.encode().unwrap()).await.unwrap();

    assert!(fire(&registers, &pool_log, &due_marker).await.unwrap());
    registers.timers().clear(&due_marker).await.unwrap();
    let fired_head = log.head().await.unwrap();
    assert!(fired_head.version > suspended_head.version);

    assert!(fire(&registers, &pool_log, &due_marker).await.unwrap());
    assert_eq!(log.head().await.unwrap(), fired_head);

    let after_resume = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0),
        crate::head_access::PendingScope::of_rows(selection), None, 4)
        .await.ok().expect("pending_row_dues after resume");
    assert_eq!(after_resume.rows.len(), 2);
    assert_eq!(after_resume.rows[0].row.slot.armed.event_id, earlier_fired.event_id);
    assert_eq!(after_resume.rows[1].row.slot.armed.event_id, due_during.event_id);
    assert_eq!(after_resume.rows[1].row.slot.armed.at_micros, 20_000);
    assert!(after_resume.rows[1].row.slot.fired_at_micros >= 20_000);

    let before_annex = rtdb_log::head_annex::HeadAnnex::decode(&suspended_head.annex).unwrap();
    let after_annex = rtdb_log::head_annex::HeadAnnex::decode(&fired_head.annex).unwrap();
    assert_ne!(before_annex.row_deadlines.fired, after_annex.row_deadlines.fired);
    assert!(matches!(
        rtdb_pool_feed::classify_head(&fired_head.value, &after_annex, &rtdb_pool_feed::FeedStanding::Serving, before_annex.row_deadlines.fired).unwrap(),
        rtdb_pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == after_annex.row_deadlines.fired
    ));
    });
}

#[test]
fn in_place_restore_reconciles_due_timers_refires_with_new_event_id_and_reports_discontinuity() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(0),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    let monotonic = Arc::clone(effects.monotonic());
    let wall = Arc::clone(effects.wall());
    det.block_on(async move {
    use std::sync::atomic::AtomicI64;
    use rtdb_fold_persisted::{
        meta::DEFAULT_HISTORY_WINDOW,
        durable_roots::{ColdImage, put_birth_root},
    };
    use rtdb_history::row_deadline::{Armed, Slot, restored_deadline_event_id};
    use crate::test_support::hosted_cell::HostedCell;
    use rtdb_typed::submit::{self as adapter, Evidence, Key, Mutation, PutRow, Submit, Term};
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
    use rtdb_value::timestamp::Timestamp;

    use crate::{PoolLogs, head_access::{HeadAccess, PendingRowDuesError}};
    use rtdb_cell_records::restore_points::RestoreMark;
    use rtdb_cell_due::due_runner::CellDueReporter;

    struct SinglePool(PoolLog);
    #[async_trait::async_trait]
    impl PoolLogs for SinglePool {
        async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
    }

    let now = Arc::new(AtomicI64::new(10_000));
    let clock = {
        let now = Arc::clone(&now);
        Arc::new(move || Timestamp(now.load(Ordering::SeqCst)))
    };
    let cell = HostedCell::new(clock);
    let objects = Arc::clone(cell.store());
    let registers = DueStore::in_memory();
    let pool = Pool::new("pool");
    let cell_id = named_scope("cell", "pool").cell;
    let scope = named_scope("cell", pool.as_str());
    let raw = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = MemoryKeepers::at_wall_epoch(3, 3, 1_000, 1).in_cluster(log_address::cluster(&cell_id)).unwrap();
    let tier = LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&scope.pool)), Placement::Static(keepers.members())),
        raw.clone(), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
        keepers.identities(), Arc::new(MemorySegmentKeys::new()),
        rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
    let pool_log = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
        .with_scoped_heads(tier.scoped_heads());
    let logs = Arc::new(SinglePool(pool_log.clone()));
    let _ = wall;
    let db = Db(Uuid::from_u128(41));
    let log = pool_log.database(db.0);

    let storage = cell.storage().reattached(|ports| {
        ports.due_reporter = Some(CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), pool.clone(), "test"));
        ports.row_deadline_store = Some(registers.deadlines().clone());
        ports.census_fence_reader = Some(Arc::new(registers.control_records()));
    });
    let writer_logs = cell.logs().with_storage(storage.clone());

    let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    put_birth_root(objects.as_ref(), db.0, &birth, None).await.unwrap();
    log.create(birth.root).await.unwrap();
    let writer = writer_logs.writer_on(1, pool_log.database(db.0)).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = TableName::new("app", "bytes").unwrap();
    let row_key = rtdb_value::place::row_key(b"home", b"seat");
    let key = Key { table: table.table_ref(), bytes: Bytes::from(row_key.clone()) };
    let row = RowAddress { table: table.table_ref(), row_key };
    let edit_op = |role: &str, edit: Edit<i64>| Mutation::RowDeadline(adapter::RowDeadlineEdit {
        address: adapter::RowDeadlineAddress { key: key.clone(), role: role.into() },
        edit,
    });

    // Batch 1 at cap (10 ms): arm keep (900 ms) and fire_above (20 ms).
    monotonic.sleep(Duration::from_millis(10)).await;
    let (r1, _) = writer.adapter_submit(epoch, [4; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), guards: vec![], alternative: None,
        ops: vec![
            Mutation::Define(TableDef {
                table: table.clone(),
                columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                indexes: Vec::new(),
                valid_mode: false.into(),
                expires: false,
                place_by: None,
                domain: None,
                rewind_exempt: false,
            }),
            Mutation::Put {
                table,
                row: PutRow {
                    bound_debits: Default::default(),
                    id: b"seat".to_vec(),
                    place: b"home".to_vec(),
                    units: Default::default(),
                    valid_from: None,
                    valid_to: None,
                    expires: None,
                    columns: [("value".into(), Term::Value(TypedValue::Binary(b"standing".to_vec())))].into(),
                },
            },
            edit_op("keep", Edit::Set { at_micros: 900_000 }),
            edit_op("fire_above", Edit::Set { at_micros: 20_000 }),
        ],
    }, None, rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
    let Some(Evidence::Applied { row_deadlines: cap_receipts, .. }) = &r1.adapter else { panic!("expected applied receipt"); };
    let keep_id = cap_receipts[0].armed.unwrap().event_id;
    let fire_above_id = cap_receipts[1].armed.unwrap().event_id;

    // Batch 2 above cap (50 ms): cancel keep, arm armed_above (30 ms) and stale_above (800 ms), then park.
    now.store(50_000, Ordering::SeqCst);
    monotonic.sleep(Duration::from_millis(40)).await;
    let (r2, _) = writer.adapter_submit(epoch, [4; 32], Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([2; 16]).unwrap(), guards: vec![], alternative: None,
        ops: vec![
            edit_op("keep", Edit::Cancel { event_id: keep_id }),
            edit_op("armed_above", Edit::Set { at_micros: 30_000 }),
            edit_op("stale_above", Edit::Set { at_micros: 800_000 }),
        ],
    }, None, rtdb_value::scope::DecisionScope::unrestricted()).await.unwrap();
    let Some(Evidence::Applied { row_deadlines: above_receipts, .. }) = &r2.adapter else { panic!("expected applied receipt"); };
    let armed_above_id = above_receipts[1].armed.unwrap().event_id;
    let cold = writer.park_cold().await.unwrap();
    writer.seal_parked(cold).await.unwrap();
    drop(writer);

    // Fire both fire_above and armed_above while parked at 50 ms (> cap 10 ms).
    let timer = |role: &str, at_micros, event_id| RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded,
        table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id,
    };
    assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &named(db, &timer("fire_above", 20_000, fire_above_id)).await)).await.unwrap());
    assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &named(db, &timer("armed_above", 30_000, armed_above_id)).await)).await.unwrap());

    let heads = HeadAccess::new(registers.clone(), logs, None, Cell::new(cell_id.as_str()));
    let reader = sealed_reader(&pool, &pool_log, &storage);
    let selection = || crate::head_access::PendingScope::of_rows(RowRange { table: None, start: b"", end: None });
    let pre_restore_page = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), selection(), None, 1)
        .await.ok().expect("pre-restore pending_row_dues page 1");
    assert!(pre_restore_page.last_restore.is_none());
    let pre_restore_cursor = pre_restore_page.resume.expect("page 1 leaves a continuation cursor");

    // Sealed in-place restore back to Batch 1 at 60 ms, then reconcile external due registers (d).
    now.store(60_000, Ordering::SeqCst);
    monotonic.sleep(Duration::from_millis(10)).await;
    let parked_before_restore = log.observe_head().await.unwrap();
    assert_ne!(parked_before_restore.writer_epoch.0, parked_before_restore.head.version.0);
    let restorer = storage.reader_database(db.0).await.unwrap();
    let (restored_head, _) = restorer.restore_cold(&log, r1.system_time, parked_before_restore.head.version).await.unwrap();
    let restore_at = restored_head.value.recorded().0;
    let RowDeadlineHead::Open(restored_roots) = log.read_row_deadline_head(&restored_head).await.unwrap()
        else { panic!("expected open head after cold restore"); };
    let stored = StoredCopies::list(&registers, &pool, db).await.unwrap();
    reconcile_restored(&registers, &pool, &log, &stored, restored_roots, "test", &storage.settings().memory).await.unwrap();

    let expected_rekeyed = restored_deadline_event_id(fire_above_id, restore_at, r1.basis.position());
    assert_ne!(expected_rekeyed, fire_above_id);
    let index = RowDeadlineIndex::new(registers.deadlines(), &cell.memory, "cell", db);
    let restored_slots = index.slots(restored_roots, &row).await.unwrap();
    assert_eq!(restored_roots.fired, None);
    assert_eq!(restored_slots.get("armed_above"), None);
    assert_eq!(restored_slots.get("stale_above"), None);
    assert_eq!(restored_slots.get("keep"), Some(Slot::Armed(Armed { at_micros: 900_000, event_id: keep_id })));
    assert_eq!(restored_slots.get("fire_above"), Some(Slot::Armed(Armed { at_micros: 20_000, event_id: expected_rekeyed })));

    // (d) Cell due registers outside the fold contain ONLY the restored armed timers (no stale_above, no old fire_above_id).
    let mut due_ids = Vec::new();
    for (marker, _) in registers.timers().row_deadline_markers_of(&pool, db).await.unwrap() {
        assert_eq!(marker.kind, rtdb_cell_due::due_queue::DueKind::RowDeadline);
        let payload = registers.timers().marker_name(&marker).await.unwrap().expect("row deadline payload");
        let row_timer: EventTimer = serde_json::from_str(&payload).unwrap();
        due_ids.push((row_timer.role, row_timer.at_micros, row_timer.id));
    }
    due_ids.sort();
    assert_eq!(due_ids, vec![
        ("fire_above".to_owned(), 20_000, named(db, &timer("fire_above", 20_000, expected_rekeyed)).await.id),
        ("keep".to_owned(), 900_000, named(db, &timer("keep", 900_000, keep_id)).await.id),
    ]);

    // (c) Pre-restore pending_row_dues continuation receives Restored discontinuity.
    let expected_mark = RestoreMark {
        cap: r1.basis.version(), at: rtdb_value::coord::Version(restore_at), cap_time_micros: Some(r1.system_time.0),
    };
    assert!(matches!(
        heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), selection(), Some(pre_restore_cursor.clone().into()), 4).await,
        Err(PendingRowDuesError::Restored(Some(mark))) if mark == expected_mark
    ));

    // Fire the restored fire_above deadline -> publishes NEW event_id and no stale FiredPending survives.
    assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &named(db, &timer("fire_above", 20_000, expected_rekeyed)).await)).await.unwrap());
    let post_restore = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), selection(), None, 4)
        .await.ok().expect("post-restore pending_row_dues succeeds");
    assert_eq!(post_restore.last_restore, Some(expected_mark));
    assert_eq!(post_restore.rows.len(), 1);
    assert_eq!(post_restore.rows[0].row.role, "fire_above");
    assert_eq!(post_restore.rows[0].row.slot.armed.event_id, expected_rekeyed);
    assert_ne!(post_restore.rows[0].row.slot.armed.event_id, fire_above_id);
    let watermark = post_restore.watermark.expect("the first post-restore page has a watermark");
    assert!(watermark.cut >= expected_mark.at.0);
    let resumed = heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), selection(), Some(watermark.into()), 4)
        .await.ok().expect("a watermark issued after the restore resumes");
    assert!(resumed.rows.is_empty());
    // Past the marker, the pre-restore cursor still decodes (no incarnation binds it) and still lies in the undone
    // interval: the discontinuity, never an expiry or a silent restart.
    assert!(matches!(
        heads.pending_row_dues(&reader, pool.as_str(), crate::head_access::AdmittedDatabase::unasked(db.0), selection(), Some(pre_restore_cursor.into()), 4).await,
        Err(PendingRowDuesError::Restored(Some(mark))) if mark == expected_mark
    ));

    let refired_head = log.head().await.unwrap();
    let refired_annex = rtdb_log::head_annex::HeadAnnex::decode(&refired_head.annex).unwrap();
    assert!(matches!(
        rtdb_pool_feed::classify_head(&refired_head.value, &refired_annex, &rtdb_pool_feed::FeedStanding::Serving, None).unwrap(),
        rtdb_pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == refired_annex.row_deadlines.fired
    ));
    });
}

/// A provider leaf that records every prefix it lists.
struct Listings {
    inner: Arc<dyn rtdb_blob::BlobStore>,
    listed: Arc<std::sync::Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl rtdb_blob::BlobStore for Listings {
    fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> StoreResult<CreateOutcome> { self.inner.create(key, bytes).await }
    async fn replace(&self, key: &ObjectKey, tag: &BlobTag, bytes: Bytes) -> StoreResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
    async fn delete_tagged(&self, key: &ObjectKey, tag: &BlobTag) -> StoreResult<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
    async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> StoreResult<Bytes> { self.inner.read(key, range, ctx).await }
    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> StoreResult<BlobMeta> { self.inner.head(key, ctx).await }
    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> StoreResult<Option<(Bytes, BlobTag)>> { self.inner.get_tagged(key, ctx).await }
    async fn list_page(
        &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
    ) -> StoreResult<ListPage> {
        self.listed.lock().unwrap().push(prefix.map(ToString::to_string).unwrap_or_default());
        self.inner.list_page(prefix, continuation, limit, ctx).await
    }
    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> StoreResult<UploadToken> { self.inner.stage(key, payload).await }
    async fn complete(&self, token: &UploadToken) -> StoreResult<CreateOutcome> { self.inner.complete(token).await }
    async fn abort(&self, token: &UploadToken) -> StoreResult<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
    async fn completed(&self, token: &UploadToken) -> StoreResult<Option<BlobMeta>> { self.inner.completed(token).await }
    fn certifies_tagged_absence(&self) -> bool { true }
}

#[tokio::test]
async fn the_pool_lists_fired_unclaimed_deadlines_by_table_purpose_and_prefix_until_claimed_or_rearmed() {
    use rtdb_cell_due::due::DueReporter;
    use rtdb_cell_due::fired_dues::{FiredDue, FiredSelection, FiredTables};
    use crate::head_access::HeadAccess;
    use rtdb_log::deadline::RowDeadlineHead;

    struct SinglePool(PoolLog);
    #[async_trait::async_trait]
    impl crate::PoolLogs for SinglePool {
        async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
    }

    let listed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (opened, _) = rtdb_blob::memory::MemoryBlobStore::new("ns-fired")
        .open_decorated(&rtdb_blob::StorageRoot::root(), |inner| Arc::new(Listings { inner, listed: Arc::clone(&listed) }))
        .unwrap();
    let registers = DueStore::new(opened.registers);
    let pool = Pool::new("pool");
    let Scope { cell: cell_id, pool: pool_id } = named_scope("cell", pool.as_str());
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cluster(log_address::cluster(&cell_id)).unwrap();
    let raw = Arc::new(logkeeper::MemoryRegisters::new());
    let tier = LogTier::new(
        rtdb_log::keeper::KeeperBoundary::standard(keepers.port([1; 32], NodeId(1), log_address::cluster(&cell_id), log_address::group_id(&pool_id)), Placement::Static(keepers.members())),
        raw.clone(), cell_id.clone(), pool_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
        keepers.identities(), Arc::new(MemorySegmentKeys::new()),
        rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
    ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
    let logs = PoolLog::new(tier.log().unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id })
        .with_scoped_heads(tier.scoped_heads());
    let heads = HeadAccess::new(registers.clone(), Arc::new(SinglePool(logs.clone())), None, Cell::new(cell_id.as_str()));
    let db = Db(Uuid::from_u128(7));
    let log = logs.database(db.0);
    let created = log.create(Bytes::from_static(b"root")).await.unwrap();

    let table = TableRef::new("app", "ranges");
    let timer = |row_key: &[u8], role: &str, id| RowDeadlineTimer {
        target: rtdb_row_deadlines::DueTarget::Unsharded,
        table: table.clone(), row_key: row_key.to_vec(), role: role.into(), at_micros: 0, event_id: Uuid::from_u128(id),
    };
    let fired = [
        timer(b"range/a", "owner", 1), timer(b"range/b", "owner", 2), timer(b"range/c", "owner", 3),
        timer(b"other/d", "owner", 4), timer(b"range/e", "lease", 5),
    ];
    let armed = timer(b"range/f", "owner", 6);
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db);
    let row_of = |timer: &RowDeadlineTimer| RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
    let mut rows = BTreeMap::new();
    for timer in fired.iter().chain([&armed]) {
        let mut slots = Slots::default();
        slots.edit(&timer.role, Edit::Set { at_micros: 0 }, || timer.event_id).unwrap();
        rows.insert(row_of(timer), slots);
        arm(&registers, &Cell::new("cell"), &pool, db, timer, "test").await.unwrap();
    }
    let roots = index.stage_rows(RowDeadlineRoots::default(), rows).await.unwrap();
    log.compare_row_deadline_roots(created, roots).await.unwrap();
    for timer in &fired {
        assert!(fire(&registers, &logs, &DueMarker::of_row_deadline(pool.clone(), db, &named(db, timer).await)).await.unwrap());
    }
    // A fire recorded before its head CAS, which has not landed: the slot still holds the event armed.
    let in_flight = FiredDue { db, timer: named(db, &armed).await };
    registers.fired_dues().record(&pool, &in_flight).await.unwrap();

    let before = log.head().await.unwrap();
    let indexed_before = registers.fired_dues().of_database(&pool, db, 16).await.unwrap();
    for candidate in [armed.clone(), timer(b"range/absent", "owner", 7)] {
        let placed = RowDeadlineTimer { target: rtdb_cell_due::due::DueTarget::Shard(2), ..candidate };
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &named(db, &placed).await);
        registers.timers().clear(&marker).await.unwrap();
        arm(&registers, &Cell::new("cell"), &pool, db, &placed, "test").await.unwrap();
        assert_eq!(fire(&registers, &logs, &marker).await.unwrap_err().code, rtdb_cell_records::errors::EXTENSION_UNSUPPORTED);
        assert_eq!(registers.timers().invitation(&marker).await.unwrap(), rtdb_cell_due::due_queue::Invitation::Armed { claim: None });
        assert_eq!(log.head().await.unwrap(), before);
        registers.timers().clear(&marker).await.unwrap();
    }
    assert_eq!(registers.fired_dues().of_database(&pool, db, 16).await.unwrap(), indexed_before);
    arm(&registers, &Cell::new("cell"), &pool, db, &armed, "test").await.unwrap();
    let retired = FiredDue { db, timer: named(db, &RowDeadlineTimer {
        target: rtdb_cell_due::due::DueTarget::Shard(2), ..timer(b"range/absent", "owner", 7)
    }).await };
    registers.fired_dues().record(&pool, &retired).await.unwrap();
    assert!(heads.fired_row_deadlines_of(pool.as_str(), db, 16).await.unwrap().clipped, "an entry of another build is told, and ends no page");
    assert!(registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&retired));
    let retired = registers.fired_dues().listed(&pool, retired).await.unwrap();
    assert!(registers.fired_dues().forget_listed(&retired).await.unwrap());

    struct AdmitAll;
    #[async_trait::async_trait]
    impl crate::head_access::FiredDueGate for AdmitAll {
        async fn admits(&mut self, _: &FiredDue) -> Result<bool> { Ok(true) }
        async fn admits_database(&mut self, _: Db) -> Result<bool> { Ok(true) }
    }
    let page_all = async |table: FiredTables<'_>, purpose: &str, prefix: &[u8], limit: usize| {
        let mut keys = Vec::new();
        let mut resume = None;
        loop {
            let selection = FiredSelection { table, purpose, row_key_prefix: prefix };
            let page = heads.fired_row_deadlines(pool.as_str(), &selection, resume.as_ref(), limit, AdmitAll)
                .await.unwrap();
            assert!(page.dues.len() <= limit);
            keys.extend(page.dues.into_iter().map(|due| due.row.row.row_key));
            match page.resume {
                Some(next) => resume = Some(next),
                None => {
                    keys.sort();
                    return keys;
                }
            }
        }
    };

    listed.lock().unwrap().clear();
    assert_eq!(page_all(FiredTables::Exact(&table), "owner", b"range/", 1).await, vec![b"range/a".to_vec(), b"range/b".to_vec(), b"range/c".to_vec()],
        "pages of one cover every fired, unclaimed deadline of the selection once, and never the armed one");
    assert!(listed.lock().unwrap().iter().all(|prefix| prefix.contains("/row-due-fired/row/")),
        "a page lists only its selection's part of the fired index, never the due queue or another database: {:?}", listed.lock().unwrap());
    assert_eq!(page_all(FiredTables::Exact(&table), "owner", b"", 64).await,
        vec![b"other/d".to_vec(), b"range/a".to_vec(), b"range/b".to_vec(), b"range/c".to_vec()]);
    assert_eq!(page_all(FiredTables::Exact(&table), "lease", b"", 64).await, vec![b"range/e".to_vec()]);
    listed.lock().unwrap().clear();
    let family = TableRef::new("app", "range");
    assert_eq!(page_all(FiredTables::Prefix(&family), "owner", b"range/", 1).await,
        vec![b"range/a".to_vec(), b"range/b".to_vec(), b"range/c".to_vec()]);
    let directory = rtdb_cell_records::records::ControlFamily::FiredRowDues
        .prefix(pool.as_str(), &["family", "owner", "app"]).unwrap().into_string();
    let pages = listed.lock().unwrap();
    assert!(!pages.is_empty());
    assert!(pages.iter().all(|prefix| prefix.ends_with(directory.trim_end_matches('/'))), "{pages:?}");
    drop(pages);
    assert!(registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&in_flight),
        "an entry whose fire may still land is kept");

    // Two more idle databases. The first one's oldest entry is a lost fire, and the second one's only entry is one.
    let idle = [Db(Uuid::from_u128(8)), Db(Uuid::from_u128(9))];
    for (at, &other) in idle.iter().enumerate() {
        let due = timer(b"range/idle", "lease", 30 + at as u128);
        let log = logs.database(other.0);
        let created = log.create(Bytes::from_static(b"root")).await.unwrap();
        let lost = FiredDue { db: other, timer: named(other, &timer(b"range/lost", "owner", 10)).await };
        registers.fired_dues().record(&pool, &lost).await.unwrap();
        if at == 0 {
            let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", other);
            let mut slots = Slots::default();
            slots.edit("lease", Edit::Set { at_micros: 0 }, || due.event_id).unwrap();
            let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row_of(&due), slots)])).await.unwrap();
            log.compare_row_deadline_roots(created, roots).await.unwrap();
            arm(&registers, &Cell::new("cell"), &pool, other, &due, "test").await.unwrap();
            assert!(fire(&registers, &logs, &DueMarker::of_row_deadline(pool.clone(), other, &named(other, &due).await)).await.unwrap());
        }
    }
    // One database holds an entry that this build cannot judge. It comes between the others and ends no page of them.
    let foreign = Db(Uuid::from_u128(8 << 64));
    registers.fired_dues().record(&pool, &FiredDue { db: foreign, timer: named(foreign, &RowDeadlineTimer {
        target: rtdb_cell_due::due::DueTarget::Shard(2), ..timer(b"range/foreign", "owner", 40)
    }).await }).await.unwrap();
    let mut ids = Vec::new();
    for due in &fired { ids.push((named(db, due).await.id, due.event_id.as_u128())); }
    let first = ids.iter().min().unwrap().1;
    let (mut found, mut unjudged, mut resume) = (Vec::new(), std::collections::BTreeSet::new(), None);
    loop {
        let page = heads.fired_databases(pool.as_str(), resume.as_ref(), 1, AdmitAll).await.unwrap();
        assert!(page.dues.len() <= 1);
        unjudged.extend(page.unjudged);
        found.extend(page.dues.into_iter().map(|due| (due.db, due.row.slot.armed.event_id.as_u128())));
        match page.resume { Some(next) => resume = Some(next), None => break }
    }
    assert_eq!(found, [(db, first), (idle[0], 30)], "each database with a pending fire once, whatever its table, purpose and backlog");
    assert!(registers.fired_dues().of_database(&pool, idle[1], 16).await.unwrap().is_empty(), "a lost fire names no database again");
    assert_eq!(unjudged, std::collections::BTreeSet::from([foreign]), "a database that cannot be judged is named");
    let selection = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: b"" };
    let page = heads.fired_row_deadlines(pool.as_str(), &selection, None, 64, AdmitAll).await.unwrap();
    assert_eq!(page.unnamed, 0);
    assert!(page.unjudged == unjudged && page.dues.iter().any(|due| due.db == db) && page.resume.is_none());
    registers.fired_dues().forget_database(&pool, foreign).await.unwrap();
    registers.fired_dues().forget_database(&pool, idle[0]).await.unwrap();

    // A claim (a cancel) whose writer never forgot its entry: a reader finds it spurious and forgets it.
    // A re-arm whose writer told the pool: the entry is gone before any reader looks.
    let head = log.head().await.unwrap();
    let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head") };
    let (claimed, rearmed) = (&fired[0], &fired[1]);
    let mut claim = index.slots(roots, &row_of(claimed)).await.unwrap();
    claim.edit("owner", Edit::Cancel { event_id: claimed.event_id }, || unreachable!()).unwrap();
    let mut rearm = index.slots(roots, &row_of(rearmed)).await.unwrap();
    rearm.edit("owner", Edit::Set { at_micros: 90_000_000_000 }, || Uuid::from_u128(20)).unwrap();
    let (next, ended) = index.stage_rows_ending(
        roots, BTreeMap::from([(row_of(claimed), claim), (row_of(rearmed), rearm)]),
        rtdb_row_deadlines::DeadlineTransition::Transaction,
    ).await.unwrap();
    assert_eq!(ended.len(), 2);
    log.compare_row_deadline_roots(head, next).await.unwrap();
    let reporter = rtdb_cell_due::due_runner::CellDueReporter::new(registers.clone(), rtdb_store::register::Cell::new("cell"), pool.clone(), "test");
    reporter.row_deadlines_ended(
        db.0, &[rtdb_cell_due::due::RowDeadlineDue::from(rearmed)], Box::pin(async { Ok(Some(std::collections::BTreeSet::new())) }),
    ).await.unwrap();
    let indexed = [FiredDue { db, timer: named(db, claimed).await }, FiredDue { db, timer: named(db, rearmed).await }];
    assert!(!registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&indexed[1]));
    assert!(registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&indexed[0]));

    assert_eq!(page_all(FiredTables::Exact(&table), "owner", b"range/", 64).await, vec![b"range/c".to_vec()]);
    assert!(!registers.fired_dues().of_database(&pool, db, 16).await.unwrap().contains(&indexed[0]),
        "the claimed entry a reader verified is forgotten");
    assert_eq!(
        heads.fired_row_deadlines_of(pool.as_str(), db, 16).await.unwrap().dues.iter().map(|due| due.row.slot.armed.event_id).collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from([fired[2].event_id, fired[3].event_id, fired[4].event_id]),
        "the pool watch reads the same index by database",
    );
    let clipped = heads.fired_row_deadlines_of(pool.as_str(), db, 1).await.unwrap();
    assert!(clipped.dues.len() <= 1 && clipped.clipped, "a reader is told that the database holds more");
    assert!(!heads.fired_row_deadlines_of(pool.as_str(), db, 16).await.unwrap().clipped);
    assert!(heads.fired_row_deadlines_of(pool.as_str(), db, 0).await.unwrap().clipped, "a full page still names the database");
}

/// The version that the page's own evidence states, read from the header and never from the seal.
fn opened_version(page: &crate::head_access::PendingRowDues) -> u64 {
    let Some(rtdb_writer::cut_evidence::CutOpening::Frame(exact)) = &page.opening else { panic!("the page opens no frame") };
    exact.frame.opening.header.coordinates().unwrap().version(exact.position().unwrap()).unwrap().0
}

/// What a pool stores of `timer`. The secrets of memory media are the same in every store.
async fn named(db: Db, timer: &RowDeadlineTimer) -> EventTimer {
    DeadlineStore::in_memory().timer_names("cell", db).await.unwrap().timer(timer)
}

async fn fire(registers: &DueStore, logs: &PoolLog, marker: &DueMarker) -> Result<bool> {
    let invalid = |message: String| rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::ROW_DEADLINE_PAYLOAD, message);
    if marker.pool.as_str() != logs.scope.pool.name.as_str() { return Err(invalid("The deadline marker is outside this pool".into())); }
    let (db, id) = marker.row_deadline_subject().ok_or_else(|| invalid("Malformed row deadline marker".into()))?;
    let Some(payload) = registers.timers().marker_name(marker).await? else { return Ok(true); };
    let due: EventTimer = serde_json::from_str(&payload).map_err(|error| invalid(error.to_string()))?;
    require_home_target(due.target)?;
    if due.id != id || due.at_micros < 0 || rtdb_cell_due::pacing::pacing_millis(due.at_micros) > marker.at {
        return Err(invalid("The row deadline payload does not match the marker".into()));
    }
    fire_due(registers, logs, &marker.pool, db, &due, &MemoryBudget::new(1 << 20)).await
}

fn sealed_reader(pool: &Pool, log: &PoolLog, storage: &rtdb_writer::DatabaseOpener) -> SealedChangesReader {
    SealedChangesReader::new(crate::cut_views::CutViews::new(
        pool.clone(), log.clone(), storage.clone(), MemoryBudget::new(64 << 20), 1 << 20, 64,
    ))
}
