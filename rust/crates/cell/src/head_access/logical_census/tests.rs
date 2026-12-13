use std::collections::BTreeMap;

use logkeeper_contract::{Ending, HeadVersion, Lsn, Next, Versioned};
use rtdb_value::canonical_size::document_bytes;
use rtdb_log::{PoolLog, restorable_floor::RestorableFloor};
use crate::records::{QuarantineRecord, QuarantineStatus, Resume, ScopeRef, Suspension, SuspensionRecord};
use crate::test_support::hosted_cell::HostedCell;
use rtdb_tx::transact::{Cell as TxCell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_value::{id::{EntityId, TableRef}, value::Value};

use super::*;

struct TestPool(PoolLog);

#[async_trait::async_trait]
impl PoolLogs for TestPool {
    async fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
}

struct Fixture {
    cell: HostedCell,
    log: DatabaseLog,
    access: HeadAccess,
    inventory: FootprintInventory,
}

impl Fixture {
    async fn new() -> Self {
        let database = Uuid::from_u128(42);
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(database).await;
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), database);
        let registers = Registers::in_memory();
        let access = HeadAccess::new(registers, Arc::new(TestPool(log.pool())), None, Cell::new("cell"));
        let inventory = FootprintInventory::new(cell.storage().clone());
        Self { cell, log, access, inventory }
    }

    async fn census(&self, version: HeadVersion) -> Census {
        self.access.logical_census("pool", self.log.database(), version.0, Some(&self.inventory)).await.unwrap()
    }

    async fn park(&self, writer: &rtdb_writer::WriterHandle) -> Versioned<Head> {
        let parked = writer.park_cold().await.unwrap();
        writer.seal_parked(parked).await.unwrap()
    }
}

fn request(key: u8, op: RowEffect) -> GuardedWrite {
    GuardedWrite {
        adapter: None, request_digest: None, request_memory: None, anchor: Default::default(), key: vec![key; 16],
        require: vec![], window: Window::default(), guards: vec![], then: op.into(), otherwise: Effects::default(), requires: vec![],
    }
}

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    request(key, RowEffect::Put {
        table: TableRef::new("public", "docs"),
        rows: vec![Row {
            id: EntityId::Integer(id), valid: None,
            cells: [("text".into(), TxCell::Value(Value::Utf8(text.into())))].into(),
        }],
        if_absent: false,
    })
}

fn assert_docs(census: Census, head: &Versioned<Head>, live: u64) -> [u64; 4] {
    let Census::At(CensusAt { version, cut, register, contents: CensusContents::Exact(aggregate), .. }) = census
        else { panic!("expected exact census totals") };
    assert_eq!(version, head.version.0);
    assert_eq!(cut.position, head.value.recorded().0);
    assert_eq!(&register, aggregate.register());
    let mut docs = aggregate.ungrouped();
    for (_, group) in aggregate.groups() {
        docs.live_keys += group.live_keys;
        docs.logical_key_bytes += group.logical_key_bytes;
        docs.logical_value_bytes += group.logical_value_bytes;
        docs.index_bytes += group.index_bytes;
    }
    assert_eq!(docs.live_keys, live);
    assert_eq!(docs.logical_key_bytes, live * 9);
    assert_eq!(docs.index_bytes, 0);
    [docs.live_keys, docs.logical_key_bytes, docs.logical_value_bytes, docs.index_bytes]
}

#[tokio::test]
async fn logical_census_reads_a_parked_root_and_returns_new_totals_after_an_erase() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "superseded")).await.unwrap();
    writer.transact(put(2, 1, "retained")).await.unwrap();
    writer.transact(put(3, 2, "erase me")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let totals = assert_docs(fixture.census(before.version).await, &before, 2);
    let value = |text: &str| document_bytes(&[("text".into(), Value::Utf8(text.into()))].into()).unwrap();
    assert_eq!(totals[2], value("retained") + value("erase me"));
    assert_eq!(assert_docs(fixture.census(before.version).await, &before, 2), totals);
    assert_eq!(fixture.log.head().await.unwrap(), before);

    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(request(4, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    let after = fixture.park(&mut writer).await;
    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: None, .. })
            if version == after.version.0 && cut.position == after.value.recorded().0));
    assert_eq!(assert_docs(fixture.census(after.version).await, &after, 1)[2], value("retained"));
    assert_eq!(fixture.log.head().await.unwrap(), after);
}

async fn recount_parked_docs(
    fixture: &Fixture, head: &Versioned<Head>, register: &CensusRegister, ids: &[i64],
) -> (BTreeMap<String, rtdb_fold_persisted::census::Totals>, rtdb_fold_persisted::census::Totals) {
    use rtdb_fold_persisted::{
        census::Totals, persisted::{ReadKey, prefetch}, catalog::Admission,
    };
    use rtdb_format::event::StoredOperation;

    let reader = fixture.inventory.0.recorded_reader_at_head(fixture.log.clone(), head.clone()).await.unwrap();
    let snapshot = reader.applied_head().await.unwrap();
    let view = fixture.log.observe_head().await.unwrap();
    assert_eq!(view.head.version, head.version);
    let time = view.cut.time_micros.map_or(snapshot.cut().system_time, Timestamp);
    let table = TableRef::new("public", "docs");
    let key_id = snapshot.snapshot().lineage_keys().table(&table);
    let iids = ids.iter().map(|&id| (id, key_id.of(&EntityId::Integer(id)))).collect::<Vec<_>>();
    let points = iids.iter().map(|&(_, iid)| ReadKey::Point { table: table.clone(), iid }).collect();
    let mut budget = Admission::read(&rtdb_budget::memory::MemoryBudget::new(1 << 20)).unwrap();
    let rows = prefetch(&snapshot, &reader.buffers(), &points, snapshot.cut(), &mut budget).await.unwrap();
    let mut grouped: BTreeMap<String, Totals> = register.groups().iter().map(|group| (group.name.clone(), Totals::default())).collect();
    let mut remainder = Totals::default();
    for (id, iid) in iids {
        let history = rows.point(&table, iid).unwrap();
        let erased = history.iter().filter(|event| matches!(event.operation, StoredOperation::Erase))
            .map(|event| event.header().precedence()).max();
        let visible = history.iter().filter(|event| {
            !matches!(event.operation, StoredOperation::Erase)
                && event.system_from <= time && event.valid_time.contains(time)
                && Some(event.header().precedence()) > erased
        }).max_by_key(|event| event.header().precedence());
        let Some(StoredOperation::Put(cells)) = visible.map(|event| &event.operation) else { continue; };
        let key = ((id as u64) ^ (1 << 63)).to_be_bytes();
        let Some(Value::Utf8(text)) = cells.get("text") else { panic!("expected the fixture document"); };
        let value = [("text".into(), Value::Utf8(text.clone()))].into();
        let total = register.groups().iter().find(|group| group.admits(&table, &key))
            .map_or(&mut remainder, |group| grouped.get_mut(&group.name).unwrap());
        total.live_keys += 1;
        total.logical_key_bytes += 9;
        total.logical_value_bytes += document_bytes(&value).unwrap();
    }
    (grouped, remainder)
}

#[tokio::test]
async fn logical_census_matches_a_recount_through_restore_register_rebuild_and_quarantine() {
    use rtdb_format::census::CensusGroup;

    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    let restored_to = writer.transact(put(1, 1, "original")).await.unwrap().system_time;
    writer.transact(put(2, 1, "overwritten")).await.unwrap();
    writer.transact(put(3, 2, "deleted")).await.unwrap();
    writer.transact(request(4, RowEffect::Delete {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], valid: None,
    })).await.unwrap();
    writer.transact(put(5, 3, "erased")).await.unwrap();
    writer.transact(request(6, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(3)], permit_digest: None,
    })).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let (version_one, first_remainder) = recount_parked_docs(&fixture, &before, &CensusRegister::ungrouped(), &[1, 2, 3]).await;
    let Census::At(CensusAt { contents: CensusContents::Exact(prior), .. }) = fixture.census(before.version).await
        else { panic!("expected a census of the original register"); };
    assert!(version_one.is_empty());
    assert_eq!(prior.ungrouped(), first_remainder);

    let mut writer = fixture.cell.writer(database, 1).await;
    writer.restore_to(restored_to, None).await.unwrap();
    let restored = fixture.park(&mut writer).await;
    let (_, restored_remainder) = recount_parked_docs(&fixture, &restored, &CensusRegister::ungrouped(), &[1, 2, 3]).await;
    let Census::At(CensusAt { contents: CensusContents::Exact(prior), .. }) = fixture.census(restored.version).await
        else { panic!("expected the restored census"); };
    assert_eq!(prior.ungrouped(), restored_remainder);
    assert_eq!(restored_remainder.live_keys, 1);
    assert!(restored_remainder.logical_value_bytes < first_remainder.logical_value_bytes);

    let mut writer = fixture.cell.writer(database, 1).await;
    let old = fixture.log.head().await.unwrap();
    let replacement = CensusRegister::new(2, vec![CensusGroup {
        name: "accounts".into(), table: TableRef::new("public", "docs"), selector: rtdb_value::place::Selector::Family(b"acct".to_vec()),
    }]).unwrap();
    assert!(matches!(fixture.census(old.version).await, Census::At(CensusAt { register, contents: CensusContents::Exact(totals), .. })
        if register.version() == 1 && totals.ungrouped() == restored_remainder));
    writer.edit_census_register(replacement.clone()).await.unwrap();
    let edited = fixture.park(&mut writer).await;
    let (expected, remainder) = recount_parked_docs(&fixture, &edited, &replacement, &[1, 2, 3]).await;
    let Census::At(CensusAt { register, contents: CensusContents::Exact(after), cut, .. }) = fixture.census(edited.version).await
        else { panic!("expected a census under the installed declaration"); };
    assert_eq!(register, replacement);
    assert_eq!(after.groups().map(|(name, total)| (name.to_owned(), total)).collect::<BTreeMap<_, _>>(), expected);
    assert_eq!(after.ungrouped(), remainder);

    let incident = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    let quarantine = fixture.access.registers.control_records();
    quarantine.record_quarantine(&fixture.access.cell, Db(database), &incident).await.unwrap();
    assert!(matches!(fixture.census(edited.version).await,
        Census::At(CensusAt { version, cut: quarantined_cut, register, contents: CensusContents::WriterQuarantined, .. })
            if version == edited.version.0 && quarantined_cut == cut && register.digest() == replacement.digest()));
    quarantine.forget_quarantine(&fixture.access.cell, Db(database)).await.unwrap();
    assert!(matches!(fixture.census(edited.version).await, Census::At(CensusAt { contents: CensusContents::Exact(totals), .. }) if totals == after));
}

#[tokio::test]
async fn logical_census_reads_the_recorded_cut_while_a_suspend_is_sealing() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "before the recorded cut")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let expected = assert_docs(fixture.census(before.version).await, &before, 1);
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(2, 2, "after the recorded cut")).await.unwrap();
    let hot = fixture.log.head().await.unwrap();
    let scope = ScopeRef { database_id: Db(database), writer_epoch: hot.version.0 };
    let suspensions = fixture.access.registers.control_records();
    let opening = SuspensionRecord::Suspending { scope, retry_key: vec![5; 16], retired_through: 0 };
    suspensions.put_suspension(&fixture.access.cell, Db(database), None, &opening).await.unwrap();
    let prepared = writer.park_cold().await.unwrap();
    let committed = fixture.cell.logs().committed(database).await.unwrap();
    assert_eq!(assert_docs(fixture.census(hot.version).await, &hot, 1), expected);
    assert_eq!(fixture.log.head().await.unwrap(), hot);
    assert_eq!(fixture.cell.logs().committed(database).await.unwrap(), committed);
    let parked = writer.seal_parked(prepared).await.unwrap();
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let suspended = opening.suspended(Suspension {
        scope, retry_key: vec![5; 16], fence, fence_head_version: parked.version.0,
        frame_digest: observed.cut.frame_digest, sealed: None,
    }).unwrap();
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &suspended).await.unwrap();
    assert!(matches!(fixture.census(hot.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == parked.version.0 && cut == fence && held.scope == scope && held.retry_key == vec![5; 16]));
}

#[tokio::test]
async fn logical_census_names_the_quarantined_head_and_cut() {
    let fixture = Fixture::new().await;
    let head = fixture.log.head().await.unwrap();
    let quarantine = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    fixture.access.registers.control_records().record_quarantine(&fixture.access.cell, Db(fixture.log.database()), &quarantine).await.unwrap();
    assert!(matches!(fixture.census(head.version).await,
        Census::At(CensusAt { version, cut, register, contents: CensusContents::WriterQuarantined, .. })
            if version == head.version.0 && cut.position == head.value.recorded().0 && cut.time_micros.is_none()
                && register.version() == 1 && register.digest() == CensusRegister::ungrouped().digest()));
}

#[tokio::test]
async fn logical_census_replaces_a_floor_raise_and_erase_during_sealing_under_the_same_suspension() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "retained")).await.unwrap();
    writer.transact(put(2, 2, "erase during sealing")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let scope = ScopeRef { database_id: Db(database), writer_epoch: before.version.0 };
    let key = vec![5; 16];
    let suspensions = fixture.access.registers.control_records();
    let suspended = SuspensionRecord::Suspending { scope, retry_key: key.clone(), retired_through: 0 }
        .suspended(Suspension {
            scope, retry_key: key.clone(), fence, fence_head_version: before.version.0,
            frame_digest: observed.cut.frame_digest, sealed: None,
        }).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), None, &suspended).await.unwrap();

    let raised = fixture.log.raise_restorable_floor(observed, RestorableFloor {
        position: fence.position, time_micros: fence.time_micros,
    }, logkeeper_contract::Lsn(fence.position)).await.unwrap();
    assert_ne!(raised.version, before.version);
    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == raised.version.0 && cut == fence && held.scope == scope && held.retry_key == key));

    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(request(3, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    let after = fixture.park(&mut writer).await;
    let after_cut = recorded_cut(&fixture.log.observe_head().await.unwrap());
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let verified = current.value.verified(fence.position, after_cut.position).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &verified).await.unwrap();

    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == after.version.0 && cut == after_cut && held.scope == scope && held.retry_key == key));
    assert_docs(fixture.census(after.version).await, &after, 1);
}

#[tokio::test]
async fn logical_census_never_answers_a_retired_version_and_reports_absence_or_a_new_suspension_after_resume() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "before resume")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let first_scope = ScopeRef { database_id: Db(database), writer_epoch: before.version.0 };
    let first_key = vec![5; 16];
    let suspension = Suspension {
        scope: first_scope, retry_key: first_key.clone(), fence, fence_head_version: before.version.0,
        frame_digest: observed.cut.frame_digest, sealed: None,
    };
    let suspensions = fixture.access.registers.control_records();
    let suspended = SuspensionRecord::Suspending { scope: first_scope, retry_key: first_key, retired_through: 0 }
        .suspended(suspension.clone()).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), None, &suspended).await.unwrap();

    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let resuming = current.value.resuming(Resume {
        suspension, retry_key: vec![8; 16], resumed: fence, sealed: None,
    }, before.version.0).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &resuming).await.unwrap();

    let retired = fixture.access.logical_census("pool", database, before.version.0, Some(&fixture.inventory)).await.unwrap_err();
    assert_eq!(retired.code.name, rtdb_value::error::GONE);

    let mut writer = fixture.cell.writer(database, 1).await;
    let after_resume = fixture.log.head().await.unwrap();
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let resumed = current.value.resumed(after_resume.version.0).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &resumed).await.unwrap();

    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, held: None, .. }) if version == after_resume.version.0));

    let second_scope = ScopeRef { database_id: Db(database), writer_epoch: after_resume.version.0 };
    let second_key = vec![7; 16];
    let second_parked = fixture.park(&mut writer).await;
    let second_observed = fixture.log.observe_head().await.unwrap();
    let second_cut = recorded_cut(&second_observed);
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let second_suspended = SuspensionRecord::Suspending {
        scope: second_scope, retry_key: second_key.clone(), retired_through: before.version.0,
    }.suspended(Suspension {
        scope: second_scope, retry_key: second_key.clone(), fence: second_cut,
        fence_head_version: second_parked.version.0, frame_digest: second_observed.cut.frame_digest, sealed: None,
    }).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &second_suspended).await.unwrap();

    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == second_parked.version.0 && cut == second_cut && held.scope == second_scope && held.retry_key == second_key));
}

#[tokio::test]
async fn logical_census_refuses_an_ended_head_even_while_a_suspension_record_remains() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.transact(put(1, 1, "dropped while suspended")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let scope = ScopeRef { database_id: Db(database), writer_epoch: before.version.0 };
    let suspended = SuspensionRecord::Suspending { scope, retry_key: vec![5; 16], retired_through: 0 }
        .suspended(Suspension {
            scope, retry_key: vec![5; 16], fence, fence_head_version: before.version.0,
            frame_digest: observed.cut.frame_digest, sealed: None,
        }).unwrap();
    fixture.access.registers.control_records()
        .put_suspension(&fixture.access.cell, Db(database), None, &suspended).await.unwrap();
    fixture.log.seal(before.version, Next::End(Ending::Terminal {
        expected_end: Lsn(before.value.recorded().0), memo: bytes::Bytes::new(),
    })).await.unwrap();

    let ended = fixture.access.logical_census("pool", database, before.version.0, Some(&fixture.inventory)).await.unwrap_err();
    assert_eq!(ended.code.name, rtdb_value::error::GONE);
    assert_eq!(ended.context.get("cause").and_then(|cause| cause.as_str()), Some("ended"));
}

#[tokio::test]
async fn logical_census_preserves_suspension_identity_totals_and_census_register_across_a_pool_move() {
    use std::time::Duration;

    use logkeeper::LogConfig;
    use logkeeper_contract::{CellId, NodeId, Scope};
    use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::{ColdImage, ColdRoot, put_birth_root}};
    use rtdb_format::census::{CensusGroup, CensusRegister};
    use rtdb_log::keeper::{LogTier, Placement};
    use crate::{
        databases::WriterDatabases,
        lifecycle::{
            acts::LifecycleActs,
            node_heads::NodeHeads,
            pool_heads::PoolHeads,
            seats::{SeatKind, Seats, SeatsParts, ServingEnds},
        },
        feed_keys::BirthFeedKeys,
        name::DatabaseName,
        records::LifecycleOutcome,
        residency::Residency,
    };

    struct MovePools(BTreeMap<Pool, PoolLog>);
    #[async_trait::async_trait]
    impl PoolLogs for MovePools {
        async fn of(&self, pool: &Pool) -> Result<PoolLog> { Ok(self.0[pool].clone()) }
    }

    struct TestDatabases {
        opener: rtdb_writer::DatabaseOpener,
        collection: Arc<crate::erasure_bridge::DomainCollection>,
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
        async fn newest_root(&self, db: rtdb_value::coord::DatabaseId) -> Result<Option<ColdImage>> {
            self.opener.newest_root(db.uuid()).await
        }
        fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
        fn collection(&self) -> &crate::erasure_bridge::DomainCollection { &self.collection }
        fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    }

    struct NoopEnds;
    #[async_trait::async_trait]
    impl ServingEnds for NoopEnds {
        async fn end(&self, _: Db) {}
    }

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let objects = Arc::clone(cell.store());
    let registers = Registers::in_memory();
    let (from, to) = (Pool::new("pool"), Pool::new("destination"));
    let cell_id = CellId::new("cell").unwrap();
    let scope_of = |pool: &Pool| Scope { cell: cell_id.clone(), pool: logkeeper_testkit::test_pool(pool.as_str()) };
    let raw = Arc::new(logkeeper::MemoryRegisters::new());
    let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
    let open = |pool: &Pool| {
        let scope = scope_of(pool);
        let tier = LogTier::new(
            keepers.port([1; 32], NodeId(1), cell_id.clone(), scope.pool.clone()), raw.clone(),
            Placement::Static(keepers.members()), cell_id.clone(), scope.pool.clone(), 1_000, LogConfig::new(Duration::from_secs(1)),
            keepers.identities(), Arc::new(MemorySegmentKeys::new()), cell.storage().parent_roots(),
        ).unwrap().with_feed_key_lookup(Arc::new(BirthFeedKeys::new(registers.control_records())));
        let handle = tier.log().unwrap();
        let log = PoolLog::new(handle.clone(), keepers.identities(), rtdb_log::CellLimits::TEST_DEFAULT, scope).with_scoped_heads(tier.scoped_heads());
        (handle, log)
    };
    let (writer_log, from_log) = open(&from);
    let (_, to_log) = open(&to);
    let logs = Arc::new(MovePools(BTreeMap::from([(from.clone(), from_log.clone()), (to.clone(), to_log.clone())])));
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
            ends: Arc::new(NoopEnds),
        }));
        let heads = PoolHeads::new(Cell::new("cell"), pool.clone(), own, logs.clone(), registers.control_records());
        let node_heads = Arc::new(NodeHeads::new(heads, seats, logs.clone(), rtdb_effects::system::monotonic()));
        let reporter = crate::due_runner::CellDueReporter::new(registers.clone(), pool.clone(), "node");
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
    let access = HeadAccess::new(registers.clone(), logs, None, Cell::new("cell"));
    let inventory = FootprintInventory::new(cell.storage().clone());

    let register = CensusRegister::new(2, vec![
        CensusGroup { name: "alpha".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) },
        CensusGroup { name: "beta".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) },
    ]).unwrap();

    let db = Db(Uuid::from_u128(43));
    let (from_db, to_db) = (from_log.database(db.0), to_log.database(db.0));
    let birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register.clone()).unwrap();
    put_birth_root(objects.as_ref(), db.0, &birth, None).await.unwrap();
    from_db.create(birth.root).await.unwrap();

    let mut writer = cell.logs().writer_on(db.0, 1, writer_log).await.unwrap();
    writer.transact(put(1, 1, "first")).await.unwrap();
    writer.transact(put(2, 2, "second")).await.unwrap();
    let cold = writer.park_cold().await.unwrap();
    let parked = writer.seal_parked(cold).await.unwrap();
    drop(writer);

    let observed = from_db.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let scope = ScopeRef { database_id: db, writer_epoch: parked.version.0 };
    let retry_key = vec![5; 16];
    let suspended = SuspensionRecord::Suspending { scope, retry_key: retry_key.clone(), retired_through: 0 }
        .suspended(Suspension {
            scope, retry_key: retry_key.clone(), fence, fence_head_version: parked.version.0,
            frame_digest: observed.cut.frame_digest, sealed: None,
        }).unwrap();
    registers.control_records().put_suspension(&Cell::new("cell"), db, None, &suspended).await.unwrap();

    let before = access.logical_census(from.as_str(), db.0, parked.version.0, Some(&inventory)).await.unwrap();
    let Census::At(CensusAt { as_of: before_as_of, contents: CensusContents::Exact(ref before_aggregate), .. }) = before
        else { panic!("expected the parked census") };
    let before_aggregate = before_aggregate.clone();
    let before_totals = assert_docs(before, &parked, 2);

    use crate::records::{MoveAdmission, MoveAuthority, MoveReservation, Relocation, RouteGeneration};
    let records = registers.control_records();
    let cell_name = Cell::new("cell");
    let order = Relocation::Balance(Uuid::from_u128(45));
    records.create_named(&cell_name, db, &crate::records::NamedRecord::new("orders")).await.unwrap();
    records.bind_name(&Cell::new("cell"), &from, "orders", db, crate::records::RouteClaim::Claim).await.unwrap();
    let MoveReservation::Selected(stamp) = records.reserve_route_move(
        &cell_name, &from, &to, db, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected a selected move") };
    let authority = MoveAuthority::Route(stamp);
    assert!(matches!(source.move_out(db, to.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { to_pool, .. } if to_pool == to));
    let in_flight = access.logical_census(from.as_str(), db.0, parked.version.0, Some(&inventory)).await.unwrap_err();
    assert_eq!(in_flight.code, crate::errors::MOVE_IN_FLIGHT, "the route does not name the destination yet");

    assert!(matches!(destination.adopt(db, Some(&DatabaseName::parse("orders").unwrap()), from.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { .. }));
    assert_eq!(records.publish_route_move(&cell_name, &from, db, &order).await.unwrap(), Some(stamp));
    let route = records.read_route(&cell_name, db).await.unwrap().unwrap().value;
    let moved = access.logical_census(from.as_str(), db.0, parked.version.0, Some(&inventory)).await.unwrap_err();
    assert_eq!(moved.code.name, rtdb_value::error::MOVED);
    assert_eq!(moved.moved_to(), Some((to.as_str(), route.generation.0)), "the stale pool names the route's pool and generation");
    let adopted = to_db.head().await.unwrap();
    assert!(matches!(adopted.value, Head::Cold(..)));
    assert!(adopted.version > parked.version);

    assert_eq!(destination.wake(db, false, SeatKind::Serving).await.unwrap_err().code.name, rtdb_value::error::SUSPENDED);
    assert_eq!(to_db.head().await.unwrap(), adopted);

    assert!(matches!(
        access.logical_census(to.as_str(), db.0, parked.version.0, Some(&inventory)).await.unwrap(),
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == adopted.version.0 && cut == fence && held.scope == scope && held.retry_key == retry_key
    ));
    let after = access.logical_census(to.as_str(), db.0, adopted.version.0, Some(&inventory)).await.unwrap();
    let Census::At(CensusAt { as_of: after_as_of, contents: CensusContents::Exact(ref after_aggregate), .. }) = after
        else { panic!("expected the adopted census") };
    assert!(after_as_of >= before_as_of);
    assert_eq!(registers.control_records().read_census_fence(&Cell::new("cell"), db).await.unwrap(), Some(after_as_of.0));
    assert_eq!(after_aggregate, &before_aggregate);
    assert_eq!(assert_docs(after, &adopted, 2), before_totals);

    let reader = cell.storage().recorded_reader_at_head(to_db, adopted).await.unwrap();
    assert_eq!(reader.applied_head().await.unwrap().meta.census_register(), &register);

    let empty_db = Db(Uuid::from_u128(44));
    let (empty_from_db, empty_to_db) = (from_log.database(empty_db.0), to_log.database(empty_db.0));
    let empty_birth = ColdImage::empty_birth(DEFAULT_HISTORY_WINDOW, register.clone()).unwrap();
    put_birth_root(objects.as_ref(), empty_db.0, &empty_birth, None).await.unwrap();
    let empty_parked = empty_from_db.create(empty_birth.root).await.unwrap();
    let empty_scope = ScopeRef { database_id: empty_db, writer_epoch: empty_parked.version.0 };
    let empty_suspended = SuspensionRecord::Suspending { scope: empty_scope, retry_key: vec![6; 16], retired_through: 0 }
        .suspended(Suspension {
            scope: empty_scope, retry_key: vec![6; 16], fence: TerminalCut { position: 0, time_micros: None },
            fence_head_version: empty_parked.version.0, frame_digest: None, sealed: None,
        }).unwrap();
    registers.control_records().put_suspension(&Cell::new("cell"), empty_db, None, &empty_suspended).await.unwrap();
    records.publish_unnamed_route(&cell_name, &from, empty_db).await.unwrap();
    let MoveReservation::Selected(stamp) = records.reserve_route_move(
        &cell_name, &from, &to, empty_db, RouteGeneration::FIRST, &order, MoveAdmission::Order { name: None },
    ).await.unwrap() else { panic!("expected a selected move") };
    let authority = MoveAuthority::Route(stamp);
    assert!(matches!(source.move_out(empty_db, to.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { to_pool, .. } if to_pool == to));
    assert!(matches!(destination.adopt(empty_db, Some(&DatabaseName::parse("empty").unwrap()), from.clone(), &authority).await.unwrap(), LifecycleOutcome::Moved { .. }));
    let empty_adopted = empty_to_db.head().await.unwrap();
    assert!(matches!(
        ColdImage::of_cold_head(&empty_adopted.value).unwrap().decode().unwrap(),
        ColdRoot::Empty { census, .. } if census == register
    ));
    assert!(matches!(
        access.logical_census(to.as_str(), empty_db.0, empty_parked.version.0, Some(&inventory)).await.unwrap(),
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == empty_adopted.version.0 && cut == TerminalCut { position: 0, time_micros: None }
                && held.scope == empty_scope && held.retry_key == vec![6; 16]
    ));
}

#[tokio::test]
async fn parent_erase_masking_a_suspended_child_advances_version_and_census_gives_head_changed_with_same_identity() {
    use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, durable_roots::ForkCut};
    use crate::records::WriterAdmission;

    let fixture = Fixture::new().await;
    let parent = fixture.log.database();
    let child = Uuid::from_u128(45);

    let mut parent_writer = fixture.cell.writer(parent, 1).await;
    parent_writer.transact(put(1, 1, "kept")).await.unwrap();
    parent_writer.transact(put(2, 2, "erased after fork")).await.unwrap();
    let (at, root) = parent_writer.retained_root(None).await.unwrap();
    parent_writer.fork_at(rtdb_value::coord::DatabaseId::from(child), at).await.unwrap();
    fixture.cell.logs().bear_fork(child, parent, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();

    let mut child_writer = fixture.cell.writer(child, 1).await;
    let before = fixture.park(&mut child_writer).await;
    drop(child_writer);

    let child_log = fixture.log.pool().database(child);
    let observed_before = child_log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed_before);
    let scope = ScopeRef { database_id: Db(child), writer_epoch: before.version.0 };
    let retry_key = vec![7; 16];
    let suspended = SuspensionRecord::Suspending { scope, retry_key: retry_key.clone(), retired_through: 0 }
        .suspended(Suspension {
            scope, retry_key: retry_key.clone(), fence, fence_head_version: before.version.0,
            frame_digest: observed_before.cut.frame_digest, sealed: None,
        }).unwrap();
    let tag = match fixture.access.registers.control_records()
        .put_suspension(&Cell::new("cell"), Db(child), None, &suspended).await.unwrap()
    {
        rtdb_store::register::CasOutcome::Applied(tag) => tag,
        rtdb_store::register::CasOutcome::Conflict => panic!("initial suspension put must apply"),
    };

    assert_docs(
        fixture.access.logical_census("pool", child, before.version.0, Some(&fixture.inventory)).await.unwrap(),
        &before, 2,
    );
    let mut reader = fixture.cell.storage().recorded_reader_at_head(child_log.clone(), before.clone()).await.unwrap();
    assert!(!reader.pending_lineage_masks().await.unwrap(), "no ancestor erase mask is pending before the parent erases");
    drop(reader);

    parent_writer.transact(request(3, RowEffect::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    fixture.cell.past_lease();

    let stale = fixture.access.logical_census("pool", child, before.version.0, Some(&fixture.inventory)).await.unwrap_err();
    assert_eq!(stale.code.name, "rtdb.census/masks-changed",
        "census at the old version must never silently return erased totals before the child head advances");

    let mut child_writer = fixture.cell.writer_with_grant(
        child,
        1,
        rtdb_writer::SeatGrant::from_admission(WriterAdmission::Suspended {
            scope, fence: Some(fence), retired_through: 0,
        }),
    ).await;
    assert_eq!(
        child_writer.transact(put(4, 3, "blocked while suspended")).await.unwrap_err().code.name,
        rtdb_value::error::SUSPENDED,
    );
    assert!(child_writer.apply_lineage_masks().await.unwrap(),
        "the mask-advance path commits the inherited erase mask as an ordered erase effect");
    let reading = child_writer
        .read_suspended(rtdb_writer::ReadTo::Head, Some(fence.position)).await.unwrap();
    let Some(rtdb_writer::SegmentReading::Erasure { from, end }) = reading else {
        panic!("expected erasure-only reading after lineage mask advance, got {reading:?}");
    };
    let after = fixture.park(&mut child_writer).await;
    drop(child_writer);

    let observed_after = child_log.observe_head().await.unwrap();
    let after_cut = recorded_cut(&observed_after);
    assert!(after.version > before.version, "parent erase masking a suspended child must advance the child head version");
    assert!(after_cut.position > fence.position);
    assert_eq!(end, after_cut.position);
    let verified = suspended.verified(from, after_cut.position).unwrap();
    assert!(matches!(
        fixture.access.registers.control_records()
            .put_suspension(&Cell::new("cell"), Db(child), Some(&tag), &verified).await.unwrap(),
        rtdb_store::register::CasOutcome::Applied(_)
    ));

    let changed = fixture.access.logical_census("pool", child, before.version.0, Some(&fixture.inventory)).await.unwrap();
    assert!(matches!(
        changed,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held), .. })
            if version == after.version.0 && cut == after_cut && held.scope == scope && held.retry_key == retry_key
    ), "census at the old version must give HeadChanged with the exact same suspension identity");

    assert_docs(
        fixture.access.logical_census("pool", child, after.version.0, Some(&fixture.inventory)).await.unwrap(),
        &after, 1,
    );
    let mut reader = fixture.cell.storage().recorded_reader_at_head(child_log, after).await.unwrap();
    assert!(!reader.pending_lineage_masks().await.unwrap(), "no further advance is owed once recorded");
}

#[tokio::test]
async fn logical_census_fences_the_first_batch_after_a_wake_and_after_a_resume() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let shared_logs = fixture.cell.logs().with_storage(
        fixture.cell.storage().reattached(|ports| {
            ports.row_deadline_store = Some(fixture.access.registers.shared().objects().clone());
            ports.census_fence_reader = Some(Arc::new(fixture.access.registers.control_records()));
        }),
    );

    // 1. Initial write at keeper time 10_000 and park.
    shared_logs.set_time(10_000);
    let mut writer = shared_logs.writer(database, 1).await.unwrap();
    writer.transact(put(1, 1, "initial")).await.unwrap();
    let parked = fixture.park(&mut writer).await;
    drop(writer);

    // 2. Parked LogicalCensus at keeper time 50_000 issues as_of = 50_000 and advances the durable read fence without waking.
    shared_logs.set_time(50_000);
    let Census::At(CensusAt { as_of, contents: CensusContents::Exact(_), .. }) = fixture.census(parked.version).await
        else { panic!("expected exact parked census") };
    assert_eq!(as_of, Timestamp(50_000));
    assert_eq!(fixture.log.head().await.unwrap(), parked, "LogicalCensus must not wake a parked database");

    // 3. Keepers that lost their media witness 20_000; wake and write: the first batch after wake must be timed
    // >= 50_000.
    shared_logs.replace_keepers(20_000);
    let mut writer = shared_logs.writer(database, 1).await.unwrap();
    writer.transact(put(2, 2, "after wake")).await.unwrap();
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= as_of,
        "first batch after wake must be timed at or after issued as_of");
    let before_suspend = fixture.park(&mut writer).await;
    drop(writer);

    // 4. Suspend at before_suspend, read LogicalCensus at keeper time 90_000 while suspended.
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let scope = ScopeRef { database_id: Db(database), writer_epoch: before_suspend.version.0 };
    let suspensions = fixture.access.registers.control_records();
    let suspended = SuspensionRecord::Suspending { scope, retry_key: vec![5; 16], retired_through: 0 }
        .suspended(Suspension {
            scope, retry_key: vec![5; 16], fence, fence_head_version: before_suspend.version.0,
            frame_digest: observed.cut.frame_digest, sealed: None,
        }).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), None, &suspended).await.unwrap();

    shared_logs.set_time(90_000);
    let Census::At(CensusAt { as_of: suspended_as_of, contents: CensusContents::Exact(_), .. }) = fixture.census(before_suspend.version).await
        else { panic!("expected exact suspended census") };
    assert_eq!(suspended_as_of, Timestamp(90_000));

    // 5. Resume from suspension with keepers that lost their media witnessing 30_000: first batch after Resume must be
    // timed >= 90_000.
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let resuming = current.value.resuming(Resume {
        suspension: Suspension {
            scope, retry_key: vec![5; 16], fence, fence_head_version: before_suspend.version.0,
            frame_digest: observed.cut.frame_digest, sealed: None,
        },
        retry_key: vec![8; 16], resumed: fence, sealed: None,
    }, before_suspend.version.0).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &resuming).await.unwrap();

    shared_logs.replace_keepers(30_000);
    let mut writer = shared_logs.writer(database, 1).await.unwrap();
    let resumed_head = fixture.log.head().await.unwrap();
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let resumed = current.value.resumed(resumed_head.version.0).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &resumed).await.unwrap();

    writer.transact(put(3, 3, "after resume")).await.unwrap();
    assert!(writer.applied_head().await.unwrap().meta.census_fold().moment_time() >= suspended_as_of,
        "first batch after Resume must be timed at or after issued as_of");
}
