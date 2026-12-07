use logkeeper_contract::{Ending, HeadVersion, Lsn, Next, Versioned};
use rtdb_log::{PoolLog, restorable_floor::RestorableFloor};
use rtdb_store::directory::registers::{
    quarantine::{QuarantineRecord, QuarantineStatus},
    suspension::{Resume, ScopeRef, Suspension, SuspensionRecord},
};
use rtdb_testkit::{memory_store::MemoryStore, placed::TestCell};
use rtdb_tx::transact::{Cell as TxCell, Op, Row, Transact, Window};

use super::*;

struct TestPool(PoolLog);

impl PoolLogs for TestPool {
    fn of(&self, _: &Pool) -> Result<PoolLog> { Ok(self.0.clone()) }
}

struct Fixture {
    cell: TestCell,
    log: DatabaseLog,
    access: HeadAccess,
    inventory: FootprintInventory,
}

impl Fixture {
    async fn new() -> Self {
        let database = Uuid::from_u128(42);
        let cell = TestCell::new(Arc::new(|| Timestamp(10)));
        cell.create(database).await;
        let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), database);
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let access = HeadAccess::new(registers, Arc::new(TestPool(log.pool())), None, None, Cell::new("cell"));
        let inventory = FootprintInventory::new(cell.storage().clone());
        Self { cell, log, access, inventory }
    }

    async fn census(&self, version: HeadVersion) -> Census {
        self.access.logical_census("pool", self.log.database(), version.0, Some(&self.inventory)).await.unwrap()
    }

    async fn park(&self, writer: &mut rtdb_writer::MultiDatabase) -> Versioned<Head> {
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        writer.seat_lifecycle().seal_parked(parked).await.unwrap()
    }
}

fn request(key: u8, op: Op) -> Transact {
    Transact {
        custody_request_digest: None, request_memory: None, anchor: Default::default(), key: vec![key; 16],
        require: vec![], window: Window::default(), guards: vec![], ops: vec![op], otherwise: vec![], requires: vec![],
    }
}

fn put(key: u8, id: i64, text: &str) -> Transact {
    request(key, Op::Put {
        table: TableRef::new("public", "docs"),
        rows: vec![Row {
            id: EntityId::Integer(id), valid: None, custody_group: None, protected_columns: Vec::new(), custody_payload: None,
            cells: [("text".into(), TxCell::Value(Value::Utf8(text.into())))].into(),
        }],
        if_absent: false,
    })
}

fn assert_docs(census: Census, head: &Versioned<Head>, live: u64) -> [CensusMetric; 4] {
    let Census::At(CensusAt { version, cut, contents: CensusContents::Tables(tables) }) = census
        else { panic!("expected exact table inventory") };
    assert_eq!(version, head.version.0);
    assert_eq!(cut.position, head.value.recorded().0);
    let docs = tables.iter().find(|table| table.table == TableRef::new("public", "docs")).unwrap();
    assert_eq!(docs.live_keys, CensusMetric::Exact(live));
    assert_eq!(docs.key_bytes, CensusMetric::Exact(live * 9));
    assert_eq!(docs.index_bytes, CensusMetric::Exact(0));
    [docs.live_keys, docs.key_bytes, docs.value_bytes, docs.index_bytes]
}

#[tokio::test]
async fn logical_census_reads_a_parked_root_and_returns_new_totals_after_an_erase() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&put(1, 1, "superseded")).await.unwrap();
    writer.apply_transaction(&put(2, 1, "retained")).await.unwrap();
    writer.apply_transaction(&put(3, 2, "erase me")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let totals = assert_docs(fixture.census(before.version).await, &before, 2);
    let value = |text: &str| encode_msgpack(&document_to_transit(&[("text".into(), Value::Utf8(text.into()))].into()).unwrap()).unwrap().len() as u64;
    assert_eq!(totals[2], CensusMetric::Exact(value("retained") + value("erase me")));
    assert_eq!(assert_docs(fixture.census(before.version).await, &before, 2), totals);
    assert_eq!(fixture.log.head().await.unwrap(), before);

    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&request(4, Op::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    let after = fixture.park(&mut writer).await;
    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: None })
            if version == after.version.0 && cut.position == after.value.recorded().0));
    assert_eq!(assert_docs(fixture.census(after.version).await, &after, 1)[2], CensusMetric::Exact(value("retained")));
    assert_eq!(fixture.log.head().await.unwrap(), after);
}

#[tokio::test]
async fn logical_census_reads_the_recorded_cut_while_a_suspend_is_sealing() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&put(1, 1, "before the recorded cut")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let expected = assert_docs(fixture.census(before.version).await, &before, 1);
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&put(2, 2, "after the recorded cut")).await.unwrap();
    let hot = fixture.log.head().await.unwrap();
    let scope = ScopeRef { database_id: Db(database), writer_epoch: hot.version.0 };
    let suspensions = fixture.access.registers.shared().suspensions();
    let opening = SuspensionRecord::Suspending { scope, retry_key: vec![5; 16], retired_through: 0 };
    suspensions.put_suspension(&fixture.access.cell, Db(database), None, &opening).await.unwrap();
    let prepared = writer.seat_lifecycle().park_cold().await.unwrap();
    let committed = fixture.cell.logs().committed(database).await.unwrap();
    assert_eq!(assert_docs(fixture.census(hot.version).await, &hot, 1), expected);
    assert_eq!(fixture.log.head().await.unwrap(), hot);
    assert_eq!(fixture.cell.logs().committed(database).await.unwrap(), committed);
    let parked = writer.seat_lifecycle().seal_parked(prepared).await.unwrap();
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let suspended = opening.suspended(Suspension {
        scope, retry_key: vec![5; 16], fence, fence_head_version: parked.version.0,
        frame_digest: observed.cut.frame_digest, sealed: None,
    }).unwrap();
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &suspended).await.unwrap();
    assert!(matches!(fixture.census(hot.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held) })
            if version == parked.version.0 && cut == fence && held.scope == scope && held.retry_key == vec![5; 16]));
}

#[tokio::test]
async fn logical_census_names_the_quarantined_head_and_cut() {
    let fixture = Fixture::new().await;
    let head = fixture.log.head().await.unwrap();
    let quarantine = QuarantineRecord { genesis: vec![1], held: None, sent: vec![2], status: QuarantineStatus::Pending };
    fixture.access.registers.shared().quarantines().record(&fixture.access.cell, Db(fixture.log.database()), &quarantine).await.unwrap();
    assert!(matches!(fixture.census(head.version).await,
        Census::At(CensusAt { version, cut, contents: CensusContents::Unknown(CensusUnknown::WriterQuarantined) })
            if version == head.version.0 && cut.position == head.value.recorded().0 && cut.time_micros.is_none()));
}

#[tokio::test]
async fn logical_census_replaces_a_floor_raise_and_erase_during_sealing_under_the_same_suspension() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&put(1, 1, "retained")).await.unwrap();
    writer.apply_transaction(&put(2, 2, "erase during sealing")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let scope = ScopeRef { database_id: Db(database), writer_epoch: before.version.0 };
    let key = vec![5; 16];
    let suspensions = fixture.access.registers.shared().suspensions();
    let suspended = SuspensionRecord::Suspending { scope, retry_key: key.clone(), retired_through: 0 }
        .suspended(Suspension {
            scope, retry_key: key.clone(), fence, fence_head_version: before.version.0,
            frame_digest: observed.cut.frame_digest, sealed: None,
        }).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), None, &suspended).await.unwrap();

    let raised = fixture.log.raise_restorable_floor(observed, RestorableFloor {
        position: fence.position, time_micros: fence.time_micros,
    }).await.unwrap();
    assert_ne!(raised.version, before.version);
    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held) })
            if version == raised.version.0 && cut == fence && held.scope == scope && held.retry_key == key));

    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&request(3, Op::Erase {
        table: TableRef::new("public", "docs"), ids: vec![EntityId::Integer(2)], permit_digest: None,
    })).await.unwrap();
    let after = fixture.park(&mut writer).await;
    let after_cut = recorded_cut(&fixture.log.observe_head().await.unwrap());
    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let verified = current.value.verified(fence.position, after_cut.position).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &verified).await.unwrap();

    assert!(matches!(fixture.census(before.version).await,
        Census::HeadChanged(CensusHead { version, cut, held: Some(held) })
            if version == after.version.0 && cut == after_cut && held.scope == scope && held.retry_key == key));
    assert_docs(fixture.census(after.version).await, &after, 1);
}

#[tokio::test]
async fn logical_census_never_answers_a_retired_version_and_reports_absence_or_a_new_suspension_after_resume() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&put(1, 1, "before resume")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let first_scope = ScopeRef { database_id: Db(database), writer_epoch: before.version.0 };
    let first_key = vec![5; 16];
    let suspension = Suspension {
        scope: first_scope, retry_key: first_key.clone(), fence, fence_head_version: before.version.0,
        frame_digest: observed.cut.frame_digest, sealed: None,
    };
    let suspensions = fixture.access.registers.shared().suspensions();
    let suspended = SuspensionRecord::Suspending { scope: first_scope, retry_key: first_key, retired_through: 0 }
        .suspended(suspension.clone()).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), None, &suspended).await.unwrap();

    let current = suspensions.suspension(&fixture.access.cell, Db(database)).await.unwrap().unwrap();
    let resuming = current.value.resuming(Resume {
        suspension, retry_key: vec![8; 16], resumed: fence, sealed: None,
    }, before.version.0).unwrap();
    suspensions.put_suspension(&fixture.access.cell, Db(database), Some(&current.tag), &resuming).await.unwrap();

    let retired = fixture.access.logical_census("pool", database, before.version.0, Some(&fixture.inventory)).await.unwrap_err();
    assert_eq!(retired.code, rtdb_value::error::GONE);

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
        Census::HeadChanged(CensusHead { version, cut, held: Some(held) })
            if version == second_parked.version.0 && cut == second_cut && held.scope == second_scope && held.retry_key == second_key));
}

#[tokio::test]
async fn logical_census_refuses_an_ended_head_even_while_a_suspension_record_remains() {
    let fixture = Fixture::new().await;
    let database = fixture.log.database();
    let mut writer = fixture.cell.writer(database, 1).await;
    writer.apply_transaction(&put(1, 1, "dropped while suspended")).await.unwrap();
    let before = fixture.park(&mut writer).await;
    let observed = fixture.log.observe_head().await.unwrap();
    let fence = recorded_cut(&observed);
    let scope = ScopeRef { database_id: Db(database), writer_epoch: before.version.0 };
    let suspended = SuspensionRecord::Suspending { scope, retry_key: vec![5; 16], retired_through: 0 }
        .suspended(Suspension {
            scope, retry_key: vec![5; 16], fence, fence_head_version: before.version.0,
            frame_digest: observed.cut.frame_digest, sealed: None,
        }).unwrap();
    fixture.access.registers.shared().suspensions()
        .put_suspension(&fixture.access.cell, Db(database), None, &suspended).await.unwrap();
    fixture.log.seal(before.version, Next::End(Ending::Terminal {
        expected_end: Lsn(before.value.recorded().0), memo: bytes::Bytes::new(),
    })).await.unwrap();

    let ended = fixture.access.logical_census("pool", database, before.version.0, Some(&fixture.inventory)).await.unwrap_err();
    assert_eq!(ended.code, rtdb_value::error::GONE);
    assert_eq!(ended.context.get("cause").and_then(|cause| cause.as_str()), Some("ended"));
}
