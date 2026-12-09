use logkeeper_contract::{DbRef, EndCause, Head, Refusal, WriteError};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::row_deadlines::{RowAddress, RowDeadlineIndex, RowDeadlineTimer};
use rtdb_log::{DatabaseLog, KeeperTime, PoolLog, deadline::{RowDeadlineHead, RowDeadlineRoots}};
use rtdb_store::register::{Cell, Db, Pool};
use rtdb_value::error::{Anomaly, Result};

use crate::due_queue::{DueMarker, pacing_millis};
use crate::registers::Registers;

pub(super) async fn arm(registers: &Registers, pool: &Pool, db: Db, row: &RowDeadlineTimer, armed_by: &str) -> Result<()> {
    let payload = serde_json::to_string(row).map_err(|error| invalid(error.to_string()))?;
    registers.timers().arm_named(&DueMarker::of_row_deadline(pool.clone(), db, row), armed_by, Some(&payload)).await
}

/// Brings `db`'s armed row deadlines in step with `armed`. A deadline is one item whatever time the queue now indexes it
/// under: arming one that a claim or a back-off re-timed finds it there and leaves it, and only a deadline `armed` no
/// longer names, by its id and the deadline it was armed for, is cleared.
pub(super) async fn reconcile_timers(
    registers: &Registers, pool: &Pool, db: Db, armed: &[RowDeadlineTimer], armed_by: &str,
) -> Result<()> {
    let mut desired = std::collections::BTreeSet::new();
    for row in armed {
        let marker = DueMarker::of_row_deadline(pool.clone(), db, row);
        desired.insert((marker.id, marker.at));
        arm(registers, pool, db, row, armed_by).await?;
    }
    let timers = registers.timers();
    for (existing, deadline) in timers.row_deadline_markers_of(pool, db).await? {
        if !desired.contains(&(existing.id.clone(), deadline)) {
            timers.clear(&existing).await?;
        }
    }
    Ok(())
}

pub(crate) async fn reconcile_restored(
    registers: &Registers, pool: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str,
) -> Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, pool, db);
    let slots = index.all_slots(roots).await?;
    let armed = rtdb_fold_persisted::row_deadlines::armed_timers(&slots);
    reconcile_timers(registers, pool, db, &armed, armed_by).await
}

pub(crate) async fn stage_move(
    registers: &Registers, from: &Pool, to: &Pool, db: Db, roots: RowDeadlineRoots, armed_by: &str,
) -> Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let objects = registers.shared().objects();
    let source = RowDeadlineIndex::new(objects, &memory, from, db);
    let destination = RowDeadlineIndex::new(objects, &memory, to, db);
    destination.copy_from(&source, roots).await?;
    destination.visit_armed(roots, |row| async move { arm(registers, to, db, &row, armed_by).await }).await
}

pub(crate) async fn fire(registers: &Registers, logs: &PoolLog, marker: &DueMarker) -> Result<bool> {
    if marker.pool.as_str() != logs.scope.pool.as_str() { return Err(invalid("The deadline marker is outside this pool")); }
    let (db, event_id) = marker.row_deadline_subject().ok_or_else(|| invalid("Malformed row deadline marker"))?;
    let Some(payload) = registers.timers().marker_name(marker).await? else { return Ok(true); };
    let due: RowDeadlineTimer = serde_json::from_str(&payload).map_err(|error| invalid(error.to_string()))?;
    if due.event_id != event_id || due.at_micros < 0 || pacing_millis(due.at_micros) > marker.at {
        return Err(invalid("The row deadline payload does not match the marker"));
    }
    fire_timer(registers, logs, &marker.pool, db, &due).await
}

pub(crate) async fn fire_due(
    registers: &Registers, logs: &PoolLog, pool: &Pool, db: Db, row: &crate::due::RowDeadlineDue,
) -> Result<bool> {
    if pool.as_str() != logs.scope.pool.as_str() {
        return Err(invalid("The deadline pool does not match this pool log"));
    }
    let due = RowDeadlineTimer::from(row);
    if due.at_micros < 0 {
        return Err(invalid("The row deadline timestamp is negative"));
    }
    fire_timer(registers, logs, pool, db, &due).await
}

async fn fire_timer(
    registers: &Registers, logs: &PoolLog, pool: &Pool, db: Db, due: &RowDeadlineTimer,
) -> Result<bool> {
    let event_id = due.event_id;
    let log = logs.database(db.0);
    // Adoption stages invitations before it publishes the destination head.
    let mut observed = log.head().await.map_err(|error| {
        rtdb_log::log_error(if error == Refusal::NotFound { Refusal::Busy } else { error })
    })?;

    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, pool, db);
    let row = RowAddress { table: due.table.clone(), row_key: due.row_key.clone() };

    for _ in 0..8 {
        log.check_head(&observed.value).map_err(rtdb_log::log_error)?;
        match &observed.value {
            Head::End { cause: EndCause::Moved { to }, .. } => {
                let destination = DbRef { cell: log.db.cell.clone(), pool: to.0.clone(), db: to.1 };
                return settle_moved_invitation(&log, &destination, observed.version).await;
            }
            Head::End { .. } => return Ok(true),
            Head::Cold(_) | Head::Hot { .. } => {}
        }
        registers.control_records().suspension_admission(&Cell::new(log.db.cell.as_str()), db).await?
            .require_unsuspended(&log.db)?;
        let roots = match RowDeadlineHead::from_head(&observed) {
            Ok(RowDeadlineHead::Open(roots)) => roots,
            Ok(_) => return Ok(true),
            Err(Refusal::Busy) => {
                match log.settle_row_deadline_append(observed).await {
                    Ok(settled) => observed = settled,
                    Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) =>
                        observed = *current,
                    Err(error) => return Err(rtdb_log::write_error(error)),
                }
                continue;
            }
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        let now = KeeperTime::new(&log).bounded().await?.lower().0;
        if now < due.at_micros {
            return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EARLY, "The witnessed lower bound has not reached the row deadline"));
        }
        let Some((next, _fired)) = index.stage_fire(roots, row.clone(), &due.role, event_id, now).await? else {
            return Ok(true);
        };
        match log.publish_row_deadline_fire(observed, next).await {
            Ok(_) => return Ok(true),
            Err(WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current })) =>
                observed = *current,
            Err(error) => return Err(rtdb_log::write_error(error)),
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

async fn settle_moved_invitation(log: &DatabaseLog, destination: &DbRef, moved: logkeeper_contract::HeadVersion) -> Result<bool> {
    let heads = log.scoped_heads.as_ref().ok_or_else(|| rtdb_log::log_error(Refusal::Unreachable))?;
    match heads.read(destination, None).await {
        Ok(adopted) if adopted.head.version > moved => Ok(true),
        Ok(_) | Err(Refusal::NotFound) => Err(rtdb_log::log_error(Refusal::Busy)),
        Err(error) => Err(rtdb_log::log_error(error)),
    }
}

fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_PAYLOAD, message) }

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::Duration};

    use bytes::Bytes;
    use logkeeper::{Condition, LogConfig, RegisterError, RegisterStore, Tag};
    use logkeeper_contract::{BoxFuture, CellId, DbRef, Ending, Lsn, Next, NoRoots, NodeId, PoolId, Scope};
    use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
    use rtdb_log::{
        deadline::{RowDeadlineRoots, row::{Edit, Slots}},
        keeper::{LogTier, Placement},
    };
    use rtdb_fold_persisted::row_deadlines::RowRange;
    use rtdb_value::id::TableRef;
    use uuid::Uuid;

    use super::*;
    use crate::log_registers::LogRegisters;

    struct FireStore {
        inner: LogRegisters,
        fail_publication: Arc<AtomicBool>,
        fail_adoption: Option<(String, Arc<AtomicBool>)>,
    }

    type RegisterResult<T> = std::result::Result<T, RegisterError>;

    impl RegisterStore for FireStore {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, RegisterResult<Option<(Bytes, Tag)>>> {
            self.inner.get(key)
        }
        fn put<'a>(&'a self, key: &'a str, value: Bytes, condition: Condition) -> BoxFuture<'a, RegisterResult<Tag>> {
            if (key.starts_with("head/") && self.fail_publication.load(Ordering::SeqCst))
                || self.fail_adoption.as_ref().is_some_and(|(head, fail)| head == key && fail.load(Ordering::SeqCst))
            {
                return Box::pin(async { Err(RegisterError::Ambiguous) });
            }
            self.inner.put(key, value, condition)
        }
    }

    impl rtdb_log::scoped_head::FeedKeyLookup for FireStore {
        fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, RegisterResult<Vec<u8>>> { self.inner.feed_key(db) }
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
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), PoolId::new(pool.as_str()).unwrap());
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let db = Db(Uuid::from_u128(7));
        let fail_publication = Arc::new(AtomicBool::new(false));
        let fresh_owner = || {
            let registers = Registers::new(objects.clone());
            let raw = Arc::new(FireStore {
                inner: LogRegisters::new(registers.shared().objects().clone(), Arc::clone(&monotonic)),
                fail_publication: fail_publication.clone(),
                fail_adoption: None,
            });
            let tier = LogTier::new(
                keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
                Placement::Static(keepers.members()), cell_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
                keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
            ).unwrap().with_feed_key_lookup(raw);
            let log = PoolLog::new(tier.log(&pool_id).unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id.clone() })
                .with_scoped_heads(tier.scoped_heads());
            (registers, log)
        };
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let timer = |role: &str, id| RowDeadlineTimer {
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros: 0, event_id: Uuid::from_u128(id),
        };
        let ready = timer("ready", 8);
        let armed = timer("armed", 9);
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &ready);
        let other_marker = DueMarker::of_row_deadline(pool.clone(), db, &armed);
        assert_ne!(marker.subject(), other_marker.subject());
        assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
        {
            let (registers, logs) = fresh_owner();
            let log = logs.database(db.0);
            let created = log.create(Bytes::from_static(b"root")).await.unwrap();
            let memory = MemoryBudget::new(1 << 20);
            let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
            let mut slots = Slots::default();
            slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
            slots.edit(&armed.role, Edit::Set { at_micros: 0 }, || armed.event_id).unwrap();
            let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row.clone(), slots)])).await.unwrap();
            log.compare_row_deadline_roots(created, roots).await.unwrap();
            arm(&registers, &pool, db, &ready, "test").await.unwrap();
            arm(&registers, &pool, db, &armed, "test").await.unwrap();
            fail_publication.store(true, Ordering::SeqCst);
            assert!(fire(&registers, &logs, &marker).await.is_err());
            assert!(matches!(log.head().await.unwrap().value, Head::Cold(_)));
        }

        fail_publication.store(false, Ordering::SeqCst);
        let (registers, logs) = fresh_owner();
        let log = logs.database(db.0);
        assert!(fire(&registers, &logs, &marker).await.unwrap());
        let head = log.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
        let mut pending = Vec::new();
        index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |row| { pending.push(row); Ok(true) }).await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].slot.armed.event_id, ready.event_id);
        assert!(fire(&registers, &logs, &marker).await.unwrap());
        assert_eq!(log.head().await.unwrap(), head);

        log.seal(head.version, Next::End(Ending::Split {
            successors: vec![(logs.database(Uuid::from_u128(10)).db, [4; 32]), (logs.database(Uuid::from_u128(11)).db, [5; 32])],
            expected_end: Lsn(0),
        })).await.unwrap();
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
    fn a_pool_move_preserves_pending_dues_and_only_the_destination_fires_the_armed_event() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let effects = det.effects();
        let monotonic = Arc::clone(effects.monotonic());
        let wall = Arc::clone(effects.wall());
        det.block_on(async move {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::{ColdImage, put_birth_root}};
        use rtdb_store::register::Cell;
        use crate::test_support::placed_cell::PlacedCell;
        use rtdb_tx::adapter_request::{Mutation, PutRow, Submit, Term};
        use rtdb_tx::typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
        use rtdb_value::timestamp::Timestamp;

        use crate::{
            PoolLogs,
            databases::WriterDatabases,
            head_access::{HeadAccess, RowRange, SealedChangesReader},
            lifecycle::{
                acts::LifecycleActs,
                node_heads::NodeHeads,
                pool_heads::PoolHeads,
                seats::{Seats, SeatsParts, ServingEnds},
            },
            name::DatabaseName,
            records::LifecycleOutcome,
            residency::Residency,
        };

        struct MoveLogs(BTreeMap<Pool, PoolLog>);
        impl PoolLogs for MoveLogs {
            fn of(&self, pool: &Pool) -> Result<PoolLog> { Ok(self.0[pool].clone()) }
        }
        struct TestDatabases {
            opener: rtdb_writer::DatabaseOpener,
            collection: Arc<crate::DomainCollection>,
            jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
        }
        impl TestDatabases {
            fn of(cell: &crate::test_support::placed_cell::PlacedCell) -> Self {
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
            async fn newest_root(&self, db: rtdb_value::coord::DatabaseId) -> Result<Option<ColdImage>> {
                self.opener.newest_root(db.uuid()).await
            }
            fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
            fn collection(&self) -> &crate::DomainCollection { &self.collection }
            fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
        }
        struct NoopSources;
        impl rtdb_tx::ingest::SourceRuntime for NoopSources {
            fn validate(&self, _: rtdb_source_state::SourceKindId, _: &[u8], _: &rtdb_source_state::MapperSpec) -> Result<()> { Ok(()) }
            fn start(&self, _: [u8; 16], _: rtdb_source_state::SourceBinding, _: Option<rtdb_source_state::Cursor>, _: Arc<dyn rtdb_tx::ingest::IngestPort>, _: tokio_util::sync::CancellationToken) -> rtdb_tx::ingest::SourceRunHandle {
                unreachable!("test starts no source runtime")
            }
        }
        struct NoopEnds;
        #[async_trait::async_trait]
        impl ServingEnds for NoopEnds {
            async fn end(&self, _: Db) {}
        }

        let cell = PlacedCell::new(Arc::new(|| Timestamp(100)));
        let objects = Arc::clone(cell.store());
        let registers = Registers::in_memory();
        let (from, to) = (Pool::new("pool"), Pool::new("destination"));
        let cell_id = CellId::new("cell").unwrap();
        let db = Db(Uuid::from_u128(17));
        let scope = |pool: &Pool| Scope { cell: cell_id.clone(), pool: PoolId::new(pool.as_str()).unwrap() };
        let fail_adoption = Arc::new(AtomicBool::new(true));
        let dest_key = logkeeper::head_key(&rtdb_log::log_address::db_ref(&scope(&to), db.0));
        let raw = Arc::new(FireStore {
            inner: LogRegisters::new(registers.shared().objects().clone(), Arc::clone(&monotonic)),
            fail_publication: Arc::new(AtomicBool::new(false)),
            fail_adoption: Some((dest_key, fail_adoption.clone())),
        });
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let open = |pool: &Pool| {
            let scope = scope(pool);
            let tier = LogTier::new(
                keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), raw.clone(),
                Placement::Static(keepers.members()), cell_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
                keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
            ).unwrap().with_feed_key_lookup(raw.clone());
            let handle = tier.log(&scope.pool).unwrap();
            let log = PoolLog::new(handle.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope).with_scoped_heads(tier.scoped_heads());
            (handle, log)
        };
        let (writer_log, from_log) = open(&from);
        let (_, to_log) = open(&to);
        let logs = Arc::new(MoveLogs(BTreeMap::from([(from.clone(), from_log.clone()), (to.clone(), to_log.clone())])));
        let databases: Arc<dyn WriterDatabases> = Arc::new(TestDatabases::of(&cell));
        let lifecycle = |pool: &Pool| {
            let residency = Arc::new(Residency::new(8, 4));
            let own = logs.of(pool).unwrap();
            let seats = Arc::new(Seats::new(SeatsParts {
                cell: Cell::new("cell"),
                pool: pool.clone(),
                node: rtdb_store::register::NodeId::new("node"),
                me: [1; 32],
                own: own.clone(),
                databases: Arc::clone(&databases),
                registers: registers.clone(),
                residency: Arc::clone(&residency),
                sources: Arc::new(NoopSources),
                ends: Arc::new(NoopEnds),
            }));
            let heads = PoolHeads::new(Cell::new("cell"), pool.clone(), own, logs.clone(), registers.control_records());
            let node_heads = Arc::new(NodeHeads::new(heads, seats, logs.clone(), Arc::clone(&monotonic)));
            let reporter = crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), "node");
            Arc::new(LifecycleActs::new(
                Cell::new("cell"),
                pool.clone(),
                residency,
                registers.control_records(),
                reporter,
                node_heads,
            ))
        };
        let (source, destination) = (lifecycle(&from), lifecycle(&to));
        let (from_db, to_db) = (from_log.database(db.0), to_log.database(db.0));

        let cold = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
        put_birth_root(objects.as_ref(), db.0, &cold).await.unwrap();
        from_db.create(cold.root).await.unwrap();
        let writer = cell.logs().writer_on(db.0, 1, writer_log).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = TableName::new("app", "bytes").unwrap();
        let row_key = rtdb_format::place::row_key(b"home", b"seat");
        let row = RowAddress { table: table.table_ref(), row_key };
        writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_budget::kernel::log_database_id(*db.0.as_bytes()).0,
            within: None, retry_key: vec![9; 16], guards: vec![], alternative: None,
            ops: vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                    indexes: Vec::new(),
                    valid_time: false,
                    expires: false,
                }),
                Mutation::Put {
                    table,
                    row: PutRow {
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
        }, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None).await.unwrap();
        let cold = writer.park_cold().await.unwrap();
        let parked = writer.seal_parked(cold).await.unwrap();
        drop(writer);

        let timer = |role: &str, at_micros, id| RowDeadlineTimer {
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id: Uuid::from_u128(id),
        };
        let ready = timer("ready", 0, 18);
        let armed = timer("armed", 20_000, 19);
        let mut slots = Slots::default();
        for timer in [&ready, &armed] {
            slots.edit(&timer.role, Edit::Set { at_micros: timer.at_micros }, || timer.event_id).unwrap();
            arm(&registers, &from, db, timer, "test").await.unwrap();
        }
        let index = RowDeadlineIndex::new(registers.shared().objects(), &cell.memory, &from, db);
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
        from_db.compare_row_deadline_roots(parked, roots).await.unwrap();
        let timers = registers.timers();
        assert!(fire(&registers, &from_log, &DueMarker::of_row_deadline(from.clone(), db, &ready)).await.unwrap());
        let head = from_db.head().await.unwrap();
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&head).unwrap() else { panic!("expected an open head"); };
        let mut earlier = Vec::new();
        index.visit_fired(roots.fired, RowRange { table: None, start: b"", end: None }, None, |row| { earlier.push(row); Ok(true) }).await.unwrap();
        assert_eq!(earlier.len(), 1);
        assert_eq!(earlier[0].slot.armed.event_id, ready.event_id);

        let orders = DatabaseName::parse("orders").unwrap();
        assert!(matches!(source.move_out(db, to.clone()).await.unwrap(), LifecycleOutcome::Moved { to_pool, .. } if to_pool == to));
        assert!(destination.adopt(db, &orders, from.clone()).await.is_err());
        assert_eq!(to_db.head().await.unwrap_err(), Refusal::NotFound);
        let original = DueMarker::of_row_deadline(from.clone(), db, &armed);
        let staged = DueMarker::of_row_deadline(to.clone(), db, &armed);
        assert!(timers.due(&to, &staged.prefix(), pacing_millis(armed.at_micros), 8).await.unwrap().iter().any(|work| work.marker == staged));
        assert!(!timers.armed(&DueMarker::of_row_deadline(to.clone(), db, &ready)).await.unwrap());

        monotonic.sleep(Duration::from_millis(100)).await;
        assert!(fire(&registers, &from_log, &original).await.is_err());
        assert!(fire(&registers, &to_log, &staged).await.is_err());
        assert!(timers.armed(&original).await.unwrap());
        assert!(timers.armed(&staged).await.unwrap());

        fail_adoption.store(false, Ordering::SeqCst);
        assert!(matches!(destination.adopt(db, &orders, from.clone()).await.unwrap(), LifecycleOutcome::Moved { .. }));
        let heads = HeadAccess::new(registers.clone(), logs, None, Cell::new("cell"));
        let reader = SealedChangesReader::new(to.clone(), cell.storage().clone());
        let pending = || heads.pending_row_dues(&reader, to.as_str(), db.0,
            RowRange { table: None, start: b"", end: None }, None, 4);
        let pending_before = pending().await.ok().expect("expected the adopted database's Exact pending page");
        assert!(!pending_before.terminal);
        assert!(pending_before.seal.is_some());
        assert_eq!(pending_before.rows, earlier);

        let (old_fire, new_fire) = tokio::join!(fire(&registers, &from_log, &original), fire(&registers, &to_log, &staged));
        assert!(old_fire.unwrap());
        assert!(new_fire.unwrap());
        timers.clear(&original).await.unwrap();
        timers.clear(&staged).await.unwrap();
        assert!(!timers.armed(&original).await.unwrap());
        assert!(!timers.armed(&staged).await.unwrap());
        let fired_head = to_db.head().await.unwrap();
        destination.adopt(db, &orders, from.clone()).await.unwrap();
        assert!(fire(&registers, &to_log, &staged).await.unwrap());
        assert_eq!(to_db.head().await.unwrap(), fired_head);
        let after = pending().await.ok().expect("expected both pending dues");
        assert_eq!(after.rows.len(), 2);
        assert_eq!(after.rows[0], earlier[0]);
        assert_eq!(after.rows[1].slot.armed.event_id, armed.event_id);
        assert_eq!(after.rows[1].slot.armed.at_micros, armed.at_micros);
        assert!(after.rows[1].slot.fired_at_micros >= armed.at_micros);

        let annex = rtdb_log::head_annex::HeadAnnex::decode(&fired_head.annex).unwrap();
        assert!(matches!(
            crate::pool_feed::classify_head(&fired_head.value, &annex, &crate::standing::Standing::default(), None),
            crate::pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == annex.row_deadlines.fired
        ));
        });
    }

    #[tokio::test]
    async fn a_due_row_deadline_does_not_advance_a_suspended_parked_head() {
        use crate::records::{ScopeRef, Suspension, SuspensionRecord};
        use rtdb_value::coord::TerminalCut;

        let pool = Pool::new("pool");
        let (cell_id, pool_id) = (CellId::new("cell").unwrap(), PoolId::new(pool.as_str()).unwrap());
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let db = Db(Uuid::from_u128(17));
        let registers = Registers::in_memory();
        let raw = Arc::new(LogRegisters::new(registers.shared().objects().clone(), rtdb_effects::system::monotonic()));
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), pool_id.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), Arc::new(NoRoots),
        ).unwrap().with_feed_key_lookup(raw);
        let logs = PoolLog::new(tier.log(&pool_id).unwrap(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, Scope { cell: cell_id.clone(), pool: pool_id })
            .with_scoped_heads(tier.scoped_heads());
        let log = logs.database(db.0);
        let created = log.create(Bytes::from_static(b"root")).await.unwrap();
        let row = RowAddress { table: TableRef::new("public", "seats"), row_key: b"seat".to_vec() };
        let ready = RowDeadlineTimer {
            table: row.table.clone(), row_key: row.row_key.clone(), role: "ready".into(), at_micros: 0, event_id: Uuid::from_u128(18),
        };
        let memory = MemoryBudget::new(1 << 20);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
        let mut slots = Slots::default();
        slots.edit(&ready.role, Edit::Set { at_micros: 0 }, || ready.event_id).unwrap();
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
        let parked = log.compare_row_deadline_roots(created, roots).await.unwrap();
        arm(&registers, &pool, db, &ready, "test").await.unwrap();
        let marker = DueMarker::of_row_deadline(pool.clone(), db, &ready);

        let cell = Cell::new(cell_id.as_str());
        let suspended = SuspensionRecord::Suspended {
            suspension: Suspension {
                scope: ScopeRef { database_id: db, writer_epoch: parked.version.0 },
                retry_key: vec![9; 16],
                fence: TerminalCut { position: 0, time_micros: None },
                fence_head_version: parked.version.0,
                frame_digest: None,
                sealed: None,
            },
            verified_through: 0,
            non_erase_at: None,
            retired_through: 0,
        };
        registers.control_records().put_suspension(&cell, db, None, &suspended).await.unwrap();

        let refused = fire(&registers, &logs, &marker).await.unwrap_err();
        assert_eq!(refused.code, rtdb_value::error::SUSPENDED);
        assert_eq!(log.head().await.unwrap(), parked);
    }

    #[test]
    fn a_due_row_deadline_is_deferred_while_suspended_reported_by_pending_row_dues_and_fires_once_after_resume() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let effects = det.effects();
        let monotonic = Arc::clone(effects.monotonic());
        let wall = Arc::clone(effects.wall());
        det.block_on(async move {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::{ColdImage, put_birth_root}};
        use crate::records::{Resume, ScopeRef, Suspension, SuspensionRecord};
        use rtdb_value::coord::TerminalCut;
        use crate::test_support::placed_cell::PlacedCell;
        use rtdb_tx::adapter_request::{Mutation, PutRow, Submit, Term};
        use rtdb_tx::typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
        use rtdb_value::timestamp::Timestamp;

        use crate::{
            PoolLogs,
            head_access::{HeadAccess, RowRange, SealedChangesReader},
        };

        struct SinglePool(PoolLog);
        impl PoolLogs for SinglePool {
            fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }

        let cell = PlacedCell::new(Arc::new(|| Timestamp(100)));
        let objects = Arc::clone(cell.store());
        let registers = Registers::in_memory();
        let pool = Pool::new("pool");
        let cell_id = CellId::new("cell").unwrap();
        let scope = Scope { cell: cell_id.clone(), pool: PoolId::new(pool.as_str()).unwrap() };
        let raw = Arc::new(LogRegisters::new(registers.shared().objects().clone(), Arc::clone(&monotonic)));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
        ).unwrap().with_feed_key_lookup(raw);
        let writer_log = tier.log(&scope.pool).unwrap();
        let pool_log = PoolLog::new(writer_log.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
            .with_scoped_heads(tier.scoped_heads());
        let logs = Arc::new(SinglePool(pool_log.clone()));
        let _ = wall;
        let db = Db(Uuid::from_u128(27));
        let log = pool_log.database(db.0);

        let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
        put_birth_root(objects.as_ref(), db.0, &birth).await.unwrap();
        log.create(birth.root).await.unwrap();
        let writer = cell.logs().writer_on(db.0, 1, writer_log).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = TableName::new("app", "bytes").unwrap();
        let row_key = rtdb_format::place::row_key(b"home", b"seat");
        let row = RowAddress { table: table.table_ref(), row_key };
        writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_budget::kernel::log_database_id(*db.0.as_bytes()).0,
            within: None, retry_key: vec![9; 16], guards: vec![], alternative: None,
            ops: vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                    indexes: Vec::new(),
                    valid_time: false,
                    expires: false,
                }),
                Mutation::Put {
                    table,
                    row: PutRow {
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
        }, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None).await.unwrap();
        let cold = writer.park_cold().await.unwrap();
        let parked = writer.seal_parked(cold).await.unwrap();
        drop(writer);

        let timer = |role: &str, at_micros, id| RowDeadlineTimer {
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id: Uuid::from_u128(id),
        };
        let earlier_fired = timer("earlier", 0, 28);
        let due_during = timer("due_during", 20_000, 29);
        let future_after = timer("future_after", 500_000_000, 30);
        let mut slots = Slots::default();
        for item in [&earlier_fired, &due_during, &future_after] {
            slots.edit(&item.role, Edit::Set { at_micros: item.at_micros }, || item.event_id).unwrap();
            arm(&registers, &pool, db, item, "test").await.unwrap();
        }
        let index = RowDeadlineIndex::new(registers.shared().objects(), &cell.memory, &pool, db);
        let roots = index.stage_rows(RowDeadlineRoots::default(), BTreeMap::from([(row, slots)])).await.unwrap();
        log.compare_row_deadline_roots(parked, roots).await.unwrap();
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &earlier_fired)).await.unwrap());
        let suspended_head = log.head().await.unwrap();

        let cell_name = Cell::new(cell_id.as_str());
        let suspension = Suspension {
            scope: ScopeRef { database_id: db, writer_epoch: suspended_head.version.0 },
            retry_key: vec![9; 16],
            fence: TerminalCut { position: suspended_head.value.recorded().0, time_micros: Some(100) },
            fence_head_version: suspended_head.version.0,
            frame_digest: None,
            sealed: None,
        };
        let suspended = SuspensionRecord::Suspending {
            scope: suspension.scope, retry_key: suspension.retry_key.clone(), retired_through: 0,
        }.suspended(suspension.clone()).unwrap();
        registers.control_records().put_suspension(&cell_name, db, None, &suspended).await.unwrap();

        let due_marker = DueMarker::of_row_deadline(pool.clone(), db, &due_during);
        monotonic.sleep(Duration::from_millis(50)).await;
        assert_eq!(fire(&registers, &pool_log, &due_marker).await.unwrap_err().code, rtdb_value::error::SUSPENDED);
        assert_eq!(log.head().await.unwrap(), suspended_head);

        let heads = HeadAccess::new(registers.clone(), logs, None, cell_name.clone());
        let reader = SealedChangesReader::new(pool.clone(), cell.storage().clone());
        let selection = RowRange { table: None, start: b"", end: None };
        let while_suspended = heads.pending_row_dues(&reader, pool.as_str(), db.0, selection, None, 4)
            .await.ok().expect("pending_row_dues succeeds while suspended");
        assert!(!while_suspended.terminal);
        assert!(while_suspended.seal.is_some());
        assert_eq!(
            while_suspended.rows.iter().map(|row| (row.slot.armed.event_id, row.slot.armed.at_micros)).collect::<Vec<_>>(),
            vec![(earlier_fired.event_id, 0), (due_during.event_id, 20_000)],
        );
        let page_one = heads.pending_row_dues(&reader, pool.as_str(), db.0,
            RowRange { table: None, start: b"", end: None }, None, 1)
            .await.ok().expect("first suspended page");
        assert_eq!(page_one.rows.len(), 1);
        assert_eq!(page_one.rows[0].slot.armed.event_id, earlier_fired.event_id);
        let page_two = heads.pending_row_dues(&reader, pool.as_str(), db.0,
            RowRange { table: None, start: b"", end: None }, page_one.resume, 1)
            .await.ok().expect("second suspended page");
        assert_eq!(page_two.rows.len(), 1);
        assert_eq!(page_two.rows[0].slot.armed.event_id, due_during.event_id);
        assert_eq!(page_two.rows[0].slot.armed.at_micros, 20_000);
        assert!(page_two.resume.is_none());
        assert_eq!(log.head().await.unwrap(), suspended_head);

        let current = registers.control_records().suspension(&cell_name, db).await.unwrap().unwrap();
        let resumed = current.value.resuming(Resume {
            suspension, retry_key: vec![8; 16], resumed: TerminalCut { position: suspended_head.value.recorded().0, time_micros: Some(100) }, sealed: None,
        }, suspended_head.version.0).unwrap().resumed(suspended_head.version.0 + 1).unwrap();
        registers.control_records().put_suspension(&cell_name, db, Some(&current.tag), &resumed).await.unwrap();

        assert!(fire(&registers, &pool_log, &due_marker).await.unwrap());
        registers.timers().clear(&due_marker).await.unwrap();
        let fired_head = log.head().await.unwrap();
        assert!(fired_head.version > suspended_head.version);

        assert!(fire(&registers, &pool_log, &due_marker).await.unwrap());
        assert_eq!(log.head().await.unwrap(), fired_head);

        let after_resume = heads.pending_row_dues(&reader, pool.as_str(), db.0,
            RowRange { table: None, start: b"", end: None }, None, 4)
            .await.ok().expect("pending_row_dues after resume");
        assert_eq!(after_resume.rows.len(), 2);
        assert_eq!(after_resume.rows[0].slot.armed.event_id, earlier_fired.event_id);
        assert_eq!(after_resume.rows[1].slot.armed.event_id, due_during.event_id);
        assert_eq!(after_resume.rows[1].slot.armed.at_micros, 20_000);
        assert!(after_resume.rows[1].slot.fired_at_micros >= 20_000);

        let before_annex = rtdb_log::head_annex::HeadAnnex::decode(&suspended_head.annex).unwrap();
        let after_annex = rtdb_log::head_annex::HeadAnnex::decode(&fired_head.annex).unwrap();
        assert_ne!(before_annex.row_deadlines.fired, after_annex.row_deadlines.fired);
        assert!(matches!(
            crate::pool_feed::classify_head(&fired_head.value, &after_annex, &crate::standing::Standing::default(), before_annex.row_deadlines.fired),
            crate::pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == after_annex.row_deadlines.fired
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
            placed_roots::{ColdImage, put_birth_root},
            row_deadlines::restored_deadline_event_id,
        };
        use rtdb_log::deadline::row::{Armed, Slot};
        use crate::test_support::placed_cell::PlacedCell;
        use rtdb_tx::adapter_request::{self as adapter, Evidence, Key, Mutation, PutRow, Submit, Term};
        use rtdb_tx::typed::model::{ColumnDef, ColumnType, TableDef, TableName, Value as TypedValue};
        use rtdb_value::timestamp::Timestamp;

        use crate::{
            PoolLogs,
            head_access::{HeadAccess, PendingRowDuesError, RowRange, SealedChangesReader},
            lifecycle::restore_points::RestoreMark,
            due_runner::CellDueReporter,
        };

        struct SinglePool(PoolLog);
        impl PoolLogs for SinglePool {
            fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
        }

        let now = Arc::new(AtomicI64::new(10_000));
        let clock = {
            let now = Arc::clone(&now);
            Arc::new(move || Timestamp(now.load(Ordering::SeqCst)))
        };
        let cell = PlacedCell::new(clock);
        let objects = Arc::clone(cell.store());
        let registers = Registers::in_memory();
        let pool = Pool::new("pool");
        let cell_id = CellId::new("cell").unwrap();
        let scope = Scope { cell: cell_id.clone(), pool: PoolId::new(pool.as_str()).unwrap() };
        let raw = Arc::new(LogRegisters::new(registers.shared().objects().clone(), Arc::clone(&monotonic)));
        let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
        ).unwrap().with_feed_key_lookup(raw);
        let writer_log = tier.log(&scope.pool).unwrap();
        let pool_log = PoolLog::new(writer_log.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope.clone())
            .with_scoped_heads(tier.scoped_heads());
        let logs = Arc::new(SinglePool(pool_log.clone()));
        let _ = wall;
        let db = Db(Uuid::from_u128(41));
        let log = pool_log.database(db.0);

        let storage = cell.storage().reattached(|ports| {
            ports.due_reporter = Some(CellDueReporter::new(registers.clone(), pool.clone(), "test"));
            ports.row_deadline_store = Some(registers.shared().objects().clone());
            ports.census_fence_reader = Some(Arc::new(registers.control_records()));
        });
        let writer_logs = cell.logs().with_storage(storage.clone());

        let birth = ColdImage::empty(DEFAULT_HISTORY_WINDOW).unwrap();
        put_birth_root(objects.as_ref(), db.0, &birth).await.unwrap();
        log.create(birth.root).await.unwrap();
        let writer = writer_logs.writer_on(db.0, 1, writer_log).await.unwrap();
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let table = TableName::new("app", "bytes").unwrap();
        let row_key = rtdb_format::place::row_key(b"home", b"seat");
        let key = Key { table: table.table_ref(), bytes: Bytes::from(row_key.clone()) };
        let row = RowAddress { table: table.table_ref(), row_key };
        let edit_op = |role: &str, edit: Edit| Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress { key: key.clone(), role: role.into() },
            edit,
        });

        // Batch 1 at cap (10 ms): arm keep (900 ms) and fire_above (20 ms).
        monotonic.sleep(Duration::from_millis(10)).await;
        let (r1, _) = writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_budget::kernel::log_database_id(*db.0.as_bytes()).0,
            within: None, retry_key: vec![1; 16], guards: vec![], alternative: None,
            ops: vec![
                Mutation::Define(TableDef {
                    table: table.clone(),
                    columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
                    indexes: Vec::new(),
                    valid_time: false,
                    expires: false,
                }),
                Mutation::Put {
                    table,
                    row: PutRow {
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
        }, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None).await.unwrap();
        let Some(Evidence::Applied { row_deadlines: cap_receipts, .. }) = &r1.adapter else { panic!("expected applied receipt"); };
        let keep_id = cap_receipts[0].armed.unwrap().event_id;
        let fire_above_id = cap_receipts[1].armed.unwrap().event_id;

        // Batch 2 above cap (50 ms): cancel keep, arm armed_above (30 ms) and stale_above (800 ms), then park.
        now.store(50_000, Ordering::SeqCst);
        monotonic.sleep(Duration::from_millis(40)).await;
        let (r2, _) = writer.adapter_submit(epoch, [4; 32], Submit {
            database_id: rtdb_budget::kernel::log_database_id(*db.0.as_bytes()).0,
            within: None, retry_key: vec![2; 16], guards: vec![], alternative: None,
            ops: vec![
                edit_op("keep", Edit::Cancel { event_id: keep_id }),
                edit_op("armed_above", Edit::Set { at_micros: 30_000 }),
                edit_op("stale_above", Edit::Set { at_micros: 800_000 }),
            ],
        }, rtdb_tx::adapter_request::SubmitSeal::ReceiptOnly, None).await.unwrap();
        let Some(Evidence::Applied { row_deadlines: above_receipts, .. }) = &r2.adapter else { panic!("expected applied receipt"); };
        let armed_above_id = above_receipts[1].armed.unwrap().event_id;
        let cold = writer.park_cold().await.unwrap();
        writer.seal_parked(cold).await.unwrap();
        drop(writer);

        // Fire both fire_above and armed_above while parked at 50 ms (> cap 10 ms).
        let timer = |role: &str, at_micros, event_id| RowDeadlineTimer {
            table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(), at_micros, event_id,
        };
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &timer("fire_above", 20_000, fire_above_id))).await.unwrap());
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &timer("armed_above", 30_000, armed_above_id))).await.unwrap());

        let heads = HeadAccess::new(registers.clone(), logs, None, Cell::new(cell_id.as_str()));
        let reader = SealedChangesReader::new(pool.clone(), storage.clone());
        let selection = || RowRange { table: None, start: b"", end: None };
        let pre_restore_page = heads.pending_row_dues(&reader, pool.as_str(), db.0, selection(), None, 1)
            .await.ok().expect("pre-restore pending_row_dues page 1");
        assert!(pre_restore_page.last_restore.is_none());
        let pre_restore_cursor = pre_restore_page.resume.expect("page 1 leaves a continuation cursor");

        // Cold in-place restore back to Batch 1 at 60 ms, then reconcile external due registers (d).
        now.store(60_000, Ordering::SeqCst);
        monotonic.sleep(Duration::from_millis(10)).await;
        let parked_before_restore = log.head().await.unwrap();
        let restorer = storage.reader_database(db.0).await.unwrap();
        let (restored_head, _) = restorer.restore_cold(&log, r1.system_time, parked_before_restore.version).await.unwrap();
        let restore_at = restored_head.value.recorded().0;
        let RowDeadlineHead::Open(restored_roots) = log.read_row_deadline_head(&restored_head).await.unwrap()
            else { panic!("expected open head after cold restore"); };
        reconcile_restored(&registers, &pool, db, restored_roots, "test").await.unwrap();

        let expected_rekeyed = restored_deadline_event_id(fire_above_id, restore_at, r1.basis.position());
        assert_ne!(expected_rekeyed, fire_above_id);
        let index = RowDeadlineIndex::new(registers.shared().objects(), &cell.memory, &pool, db);
        let restored_slots = index.slots(restored_roots, &row).await.unwrap();
        assert_eq!(restored_roots.fired, None);
        assert_eq!(restored_slots.get("armed_above"), None);
        assert_eq!(restored_slots.get("stale_above"), None);
        assert_eq!(restored_slots.get("keep"), Some(Slot::Armed(Armed { at_micros: 900_000, event_id: keep_id })));
        assert_eq!(restored_slots.get("fire_above"), Some(Slot::Armed(Armed { at_micros: 20_000, event_id: expected_rekeyed })));

        // (d) Cell due registers outside the fold contain ONLY the restored armed timers (no stale_above, no old fire_above_id).
        let mut due_ids = Vec::new();
        for (marker, _) in registers.timers().row_deadline_markers_of(&pool, db).await.unwrap() {
            assert_eq!(marker.kind, crate::due_queue::DueKind::RowDeadline);
            let payload = registers.timers().marker_name(&marker).await.unwrap().expect("row deadline payload");
            let row_timer: RowDeadlineTimer = serde_json::from_str(&payload).unwrap();
            due_ids.push((row_timer.role, row_timer.at_micros, row_timer.event_id));
        }
        due_ids.sort();
        assert_eq!(due_ids, vec![
            ("fire_above".to_owned(), 20_000, expected_rekeyed),
            ("keep".to_owned(), 900_000, keep_id),
        ]);

        // (c) Pre-restore pending_row_dues continuation receives Restored discontinuity.
        let expected_mark = RestoreMark {
            cap: r1.basis.position(), at: restore_at, cap_time_micros: Some(r1.system_time.0),
        };
        assert!(matches!(
            heads.pending_row_dues(&reader, pool.as_str(), db.0, selection(), Some(pre_restore_cursor), 4).await,
            Err(PendingRowDuesError::Restored(mark)) if mark == expected_mark
        ));

        // Fire the restored fire_above deadline -> publishes NEW event_id and no stale FiredPending survives.
        assert!(fire(&registers, &pool_log, &DueMarker::of_row_deadline(pool.clone(), db, &timer("fire_above", 20_000, expected_rekeyed))).await.unwrap());
        let post_restore = heads.pending_row_dues(&reader, pool.as_str(), db.0, selection(), None, 4)
            .await.ok().expect("post-restore pending_row_dues succeeds");
        assert_eq!(post_restore.last_restore, Some(expected_mark));
        assert_eq!(post_restore.rows.len(), 1);
        assert_eq!(post_restore.rows[0].role, "fire_above");
        assert_eq!(post_restore.rows[0].slot.armed.event_id, expected_rekeyed);
        assert_ne!(post_restore.rows[0].slot.armed.event_id, fire_above_id);

        let refired_head = log.head().await.unwrap();
        let refired_annex = rtdb_log::head_annex::HeadAnnex::decode(&refired_head.annex).unwrap();
        assert!(matches!(
            crate::pool_feed::classify_head(&refired_head.value, &refired_annex, &crate::standing::Standing::default(), None),
            crate::pool_feed::FeedChangeKind::RowDue { fired_root } if Some(fired_root) == refired_annex.row_deadlines.fired
        ));
        });
    }
}
