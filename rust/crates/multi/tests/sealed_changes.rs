#![cfg(feature = "hosted")]

use rtdb_trust::rights::{Right, RightSet};
use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use bytes::Bytes;
use logkeeper_contract::{Ending, Head, Lsn, Next};
use rtdb_adapter_server::{
    AdapterHeadsRoute,
    heads::route::{HeadsRoute, NodeHeads},
    protocol::{
        ChangeResponse,
        proto::{
            self, Empty,
            refusal::{BasisRetired, Reason, RetiredCause},
            touch::Target,
        },
        seal_evidence::decode,
    },
};
use rtdb_auth::{
    AuthConfig, Authenticator, HttpRequest, HttpResponse, HttpTransport, Method, MethodRule, PasswordHash,
    Principal,
};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::{
    PoolLogs,
    head_access::{HeadAccess, SealedChangesReader},
    records::NameRecord,
    registers::Registers,
};
use rtdb_fold_persisted::{meta::{DEFAULT_HISTORY_WINDOW, FoldMetaView as _}, placed_roots::ForkCut};
use rtdb_log::{PoolLog, restorable_floor::RestorableFloor, writer_seal::VerifiedSeal};
use rtdb_store::directory::{
    Cell, Db, Pool,
    registers::{
        named::NamedRecord,
        terminal::{ScopedTerminalRecord, TerminalCut, TerminalDecision, TerminalRecord},
    },
};
use rtdb_testkit::{
    log_cell::LogCell,
    memory_store::MemoryStore,
    placed::{FixedWitnesses, TestCell},
};
use rtdb_tx::{
    adapter_request as adapter,
    transact::{Declaration, Op, Transact, Window},
};
use rtdb_unit_store::collection::CollectionRecords;
use rtdb_value::{
    error::{Anomaly, AnomalyCategory, Result},
    id::{EntityId, TableRef},
    timestamp::Timestamp,
};
use uuid::Uuid;

struct CellLogs(LogCell);

impl PoolLogs for CellLogs {
    fn of(&self, pool: &Pool) -> Result<PoolLog> {
        if pool.as_str() != "pool" {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.test/pool", "Unknown pool"));
        }
        Ok(PoolLog::new(Arc::new(self.0.handle(0)), self.0.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, LogCell::scope()))
    }
}

struct NoHttp;

#[async_trait::async_trait]
impl HttpTransport for NoHttp {
    async fn request(&self, _: HttpRequest) -> Result<HttpResponse> {
        Err(Anomaly::fault("test/http", "Unexpected HTTP request"))
    }
}

async fn reader(grants: &[&str]) -> Arc<Principal> {
    let auth = Authenticator::open(
        AuthConfig::UserList {
            users: [("reader".into(), PasswordHash::bcrypt("secret").unwrap())].into(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: [(
                "reader".into(),
                grants.iter().map(|name| (name.to_string(), RightSet::only(Right::Read))).collect(),
            )]
            .into(),
        },
        MemoryBudget::new(1 << 20),
        Arc::new(rtdb_testkit::TestHostClock),
        Arc::new(NoHttp),
    )
    .await
    .unwrap();
    auth.authenticate_trusted("reader").unwrap()
}

fn single_op(key: u8, op: Op) -> Transact {
    Transact {
        request_digest: None,
        request_memory: None,
        anchor: Default::default(),
        key: vec![key; 16],
        require: vec![],
        window: Window { not_before: None, before: None, not_after: None },
        guards: vec![],
        requires: vec![],
        ops: vec![op],
        otherwise: vec![],
    }
}

async fn register_database(registers: &Registers, name: &str, db: Db) {
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    registers.shared().named_records().create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
    registers.control_records().put_route(&cell, name, None, &pool).await.unwrap();
    registers.control_records().put_name(&pool, name, None, &NameRecord::bound(db)).await.unwrap();
}

async fn seal_with_hold(
    logs: &CellLogs,
    registers: &Registers,
    name: &str,
    db: Db,
    successor: Db,
    floor: Option<(u64, i64)>,
    retain_until: Option<Timestamp>,
) -> u64 {
    let log = logs.of(&Pool::new("pool")).unwrap().database(db.0);
    let parked = match floor {
        Some((position, time_micros)) => {
            let observed = log.observe_head().await.unwrap();
            log.raise_restorable_floor(observed, RestorableFloor { position, time_micros: Some(time_micros) }).await.unwrap()
        }
        None => log.head().await.unwrap(),
    };
    let Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, .. }, .. }) = parked.value else {
        panic!("expected a parked head before terminal seal");
    };
    let decision = TerminalDecision {
        retain_for: if retain_until.is_some() { 3_600 } else { 0 },
        ..TerminalDecision::successor(successor, TerminalCut { position: through.0, time_micros: None }, [9; 32])
    };
    let end = Next::End(Ending::Terminal {
        expected_end: through,
        memo: decision.memo().unwrap().encode().into_bytes(),
    });
    log.seal(parked.version, end).await.unwrap();
    let scoped = ScopedTerminalRecord {
        pool: Pool::new("pool"),
        name: name.into(),
        record: TerminalRecord::Sealed(decision),
        retain_until,
    };
    registers.shared().terminals().put_terminal(&Cell::new("cell"), db, None, &scoped).await.unwrap();
    through.0
}

fn sealed_request(db: Db, after: u64, through: Option<u64>, limit_groups: u32) -> proto::SealedChangesRequest {
    proto::SealedChangesRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        after,
        through,
        ranges: vec![],
        projection: proto::ChangeProjection::Full.into(),
        limit_groups,
        table: Some(proto::Table { schema: "public".into(), name: "bytes".into() }),
    }
}

fn assert_exact_seal(page: &proto::ChangePage, expected_cut: u64) {
    let through = page.through.as_ref().expect("page carries through cut");
    assert_eq!(through.position, expected_cut);
    let sealed = page.sealed.as_ref().expect("positive-position page carries Exact seal");
    assert_eq!(sealed.kind, i32::from(proto::SealKind::Exact));
    assert!(!sealed.genesis.is_empty(), "Exact seal inlines segment genesis");
    let (genesis, seal) = decode(sealed, None).expect("Exact seal decodes with inline genesis");
    let seal = seal.expect("Exact seal carries a batch seal");
    VerifiedSeal::verify(&genesis, &seal).expect("Exact seal verifies cryptographically");
    assert!(seal.holds(Lsn(expected_cut)), "Exact seal holds the page cut");
}

#[tokio::test]
async fn sealed_changes_pages_exact_writes_within_hold_including_after_drop_and_refuses_outside_hold_or_floor() {
    let store = Arc::new(MemoryStore::default());
    let clock = Arc::new(AtomicI64::new(100));
    let cell = TestCell::over(
        Arc::clone(&store) as Arc<dyn rtdb_unit_store::ObjectStore>,
        {
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        },
        Arc::new(FixedWitnesses { lower: Timestamp(0), upper: Timestamp(1) }),
    );
    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        None,
        Cell::new("cell"),
    ));
    heads.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let route = HeadsRoute(heads);

    let db = Db(Uuid::from_u128(11));
    let live_db = Db(Uuid::from_u128(12));
    let successor = Db(Uuid::from_u128(13));
    register_database(&registers, "orders", db).await;
    register_database(&registers, "live", live_db).await;
    cell.create(db.0).await;
    cell.create(live_db.0).await;

    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_budget::kernel::log_database_id(writer.database_id()).0;
    let table = TableRef::new("public", "bytes");
    writer.transact(single_op(1, Op::Declare { table: table.clone(), change: Declaration::Erasable })).await.unwrap();

    let submit = |retry: u8, _micros: i64, ops| adapter::Submit {
        database_id,
        retry_key: vec![retry; 16],
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };

    clock.store(110, Ordering::SeqCst);
    let floor_pos = writer.adapter_submit(epoch, [4; 32], submit(2, 110, vec![adapter::Op::Put {
        key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"floor") },
        value: Bytes::from_static(b"f0"),
    }]), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();

    clock.store(120, Ordering::SeqCst);
    let _erased_put = writer.adapter_submit(epoch, [4; 32], submit(3, 120, vec![adapter::Op::Put {
        key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"erased") },
        value: Bytes::from_static(b"pii"),
    }]), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();

    clock.store(130, Ordering::SeqCst);
    let receipt_put = writer.adapter_submit(epoch, [4; 32], submit(4, 130, vec![adapter::Op::Put {
        key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"receipt") },
        value: Bytes::from_static(b"v1"),
    }]), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();

    clock.store(140, Ordering::SeqCst);
    let receipt_del = writer.adapter_submit(epoch, [4; 32], submit(5, 140, vec![adapter::Op::Delete(
        adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"receipt") },
    )]), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();

    clock.store(150, Ordering::SeqCst);
    let tail_put = writer.adapter_submit(epoch, [4; 32], submit(6, 150, vec![adapter::Op::Put {
        key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"tail") },
        value: Bytes::from_static(b"v2"),
    }]), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();

    clock.store(160, Ordering::SeqCst);
    let erase_pos = writer.transact(single_op(
        7,
        Op::Erase { table: table.clone(), ids: vec![EntityId::Binary(b"erased".to_vec())], permit_digest: None },
    )).await.unwrap().basis.position();

    writer.park().await.unwrap();
    drop(writer);

    let retain_until = Timestamp(1_000_000_000);
    cell.logs().log().lock().unwrap().set_time(500_000_000);
    let terminal = seal_with_hold(
        &logs,
        &registers,
        "orders",
        db,
        successor,
        Some((floor_pos, 110)),
        Some(retain_until),
    ).await;
    assert!(terminal >= erase_pos);

    let authorized = route.bind(reader(&["orders", "live"]).await, None);

    // Page 1: starting at pinned floor, the erased batch is masked BEFORE paging, so page 1
    // skips the erased write without consuming a group slot and lands directly on `receipt_put`.
    let ChangeResponse::Page(page1, rows1) = authorized
        .sealed_changes(sealed_request(db, floor_pos, None, 1)).await.unwrap()
    else {
        panic!("expected first sealed changes page");
    };
    assert_eq!(page1.seen, terminal);
    assert_exact_seal(&page1, receipt_put);
    assert_eq!(page1.groups.len(), 1);
    assert_eq!(page1.groups[0].at, receipt_put);
    assert!(matches!(page1.groups[0].touches[0].target, Some(Target::Put(_))));
    assert_eq!(rows1.len(), 1);
    let row1 = rows1.get(0).unwrap();
    assert_eq!(row1.key, b"receipt");
    assert_eq!(row1.value, Some(&b"v1"[..]));

    // Page 2: the subsequent delete of `receipt` is delivered on its own page, without hiding page 1's write.
    let ChangeResponse::Page(page2, rows2) = authorized
        .sealed_changes(sealed_request(db, receipt_put, None, 1)).await.unwrap()
    else {
        panic!("expected second sealed changes page");
    };
    assert_exact_seal(&page2, receipt_del);
    assert_eq!(page2.groups.len(), 1);
    assert_eq!(page2.groups[0].at, receipt_del);
    assert!(matches!(page2.groups[0].touches[0].target, Some(Target::Delete(_))));
    assert_eq!(rows2.get(0).unwrap().key, b"receipt");

    // Page 3: `tail_put`.
    let ChangeResponse::Page(page3, rows3) = authorized
        .sealed_changes(sealed_request(db, receipt_del, None, 1)).await.unwrap()
    else {
        panic!("expected third sealed changes page");
    };
    assert_exact_seal(&page3, tail_put);
    assert_eq!(page3.groups[0].at, tail_put);
    assert_eq!(rows3.get(0).unwrap().key, b"tail");
    assert_eq!(rows3.get(0).unwrap().value, Some(&b"v2"[..]));

    // Page 4: reaches the erase batch and terminal cut.
    let ChangeResponse::Page(page4, _) = authorized
        .sealed_changes(sealed_request(db, tail_put, None, 10)).await.unwrap()
    else {
        panic!("expected final sealed changes page");
    };
    assert_exact_seal(&page4, terminal);
    assert_eq!(page4.seen, terminal);

    // Dropping the sealed database during its retention hold keeps serving the same Exact pages.
    assert!(registers.shared().terminals().drop_terminal(&Cell::new("cell"), db).await.unwrap().is_some());
    let ChangeResponse::Page(after_drop, after_drop_rows) = authorized
        .sealed_changes(sealed_request(db, floor_pos, None, 1)).await.unwrap()
    else {
        panic!("expected sealed changes page after drop during hold");
    };
    assert_exact_seal(&after_drop, receipt_put);
    assert_eq!(after_drop_rows.get(0).unwrap().key, b"receipt");
    assert_eq!(after_drop_rows.get(0).unwrap().value, Some(&b"v1"[..]));

    // Refusals: below pinned floor (including cursor 0), above terminal, writer_epoch, unauthorized, live db.
    for below in [0, floor_pos - 1] {
        let err = authorized.sealed_changes(sealed_request(db, below, None, 1)).await.err();
        let Some(Reason::CursorExpired(expired)) = err else {
            panic!("expected CursorExpired for after={below}, got {err:?}");
        };
        assert_eq!(expired.floor.unwrap().position, floor_pos);
    }
    assert!(matches!(
        authorized.sealed_changes(sealed_request(db, terminal + 1, None, 1)).await.err(),
        Some(Reason::CutUnsealable(_))
    ));
    assert!(matches!(
        authorized.sealed_changes(sealed_request(db, floor_pos, Some(terminal + 1), 1)).await.err(),
        Some(Reason::CutUnsealable(_))
    ));
    assert_eq!(
        route.bind(reader(&["orders"]).await, Some(1)).sealed_changes(sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::Forbidden(Empty {}))
    );
    assert_eq!(
        route.bind(reader(&["other"]).await, None).sealed_changes(sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::Unauthorized(Empty {}))
    );
    assert_eq!(
        authorized.sealed_changes(sealed_request(live_db, 0, None, 1)).await.err(),
        Some(Reason::NoDecision(Empty {}))
    );

    // Hold expired: keeper lower bound reaches retain_until.
    cell.logs().log().lock().unwrap().set_time(retain_until.0);
    assert_eq!(
        authorized.sealed_changes(sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::BasisRetired(BasisRetired {
            cause: RetiredCause::HoldExpired.into(),
            floor: None,
            guard_index: None,
        }))
    );

    // Disposed: even with keeper time inside the hold window, a disposal tombstone refuses BasisRetired{Disposed}.
    cell.logs().log().lock().unwrap().set_time(500_000_000);
    CollectionRecords::new(store.as_ref()).write_tombstone(db.0, None).await.unwrap();
    assert_eq!(
        authorized.sealed_changes(sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::BasisRetired(BasisRetired {
            cause: RetiredCause::Disposed.into(),
            floor: None,
            guard_index: None,
        }))
    );
}

#[tokio::test]
async fn sealed_changes_masks_post_seal_ancestor_erase_before_paging() {
    let store = Arc::new(MemoryStore::default());
    let clock = Arc::new(AtomicI64::new(100));
    let cell = TestCell::over(
        Arc::clone(&store) as Arc<dyn rtdb_unit_store::ObjectStore>,
        {
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        },
        Arc::new(FixedWitnesses { lower: Timestamp(0), upper: Timestamp(1) }),
    );
    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        None,
        Cell::new("cell"),
    ));
    heads.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let route = HeadsRoute(heads);

    let parent_db = Db(Uuid::from_u128(21));
    let child_db = Db(Uuid::from_u128(22));
    let successor = Db(Uuid::from_u128(23));
    register_database(&registers, "parent", parent_db).await;
    register_database(&registers, "child", child_db).await;
    cell.create(parent_db.0).await;

    let table = TableRef::new("public", "bytes");
    let parent = cell.writer(parent_db.0, 1).await;
    parent.transact(single_op(1, Op::Declare { table: table.clone(), change: Declaration::Erasable })).await.unwrap();
    let (fork_at, fork_root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(child_db.0), fork_at).await.unwrap();
    cell.logs().bear_fork(child_db.0, parent_db.0, fork_at, fork_root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();

    let child = cell.writer(child_db.0, 2).await;
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    let child_database_id = rtdb_budget::kernel::log_database_id(child.database_id()).0;
    let submit = |retry: u8, _micros: i64, ops| adapter::Submit {
        database_id: child_database_id,
        retry_key: vec![retry; 16],
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };

    clock.store(210, Ordering::SeqCst);
    let post_erased_pos = child.adapter_submit(child_epoch, [4; 32], submit(2, 210, vec![adapter::Op::Put {
        key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"post_erased") },
        value: Bytes::from_static(b"secret"),
    }]), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();

    clock.store(220, Ordering::SeqCst);
    let kept_pos = child.adapter_submit(child_epoch, [4; 32], submit(3, 220, vec![adapter::Op::Put {
        key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"child_kept") },
        value: Bytes::from_static(b"ok"),
    }]), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();

    child.park().await.unwrap();
    drop(child);

    cell.logs().log().lock().unwrap().set_time(500_000_000);
    let _terminal = seal_with_hold(
        &logs,
        &registers,
        "child",
        child_db,
        successor,
        None,
        Some(Timestamp(1_000_000_000)),
    ).await;

    let authorized = route.bind(reader(&["child"]).await, None);
    let ChangeResponse::Page(before_erase, before_rows) = authorized
        .sealed_changes(sealed_request(child_db, fork_at, None, 1)).await.unwrap()
    else {
        panic!("expected sealed changes page before post-seal erase");
    };
    assert_exact_seal(&before_erase, post_erased_pos);
    assert_eq!(before_rows.get(0).unwrap().key, b"post_erased");

    // Erase the key on the ancestor AFTER the child was sealed.
    clock.store(300, Ordering::SeqCst);
    parent.transact(single_op(
        4,
        Op::Erase { table: table.clone(), ids: vec![EntityId::Binary(b"post_erased".to_vec())], permit_digest: None },
    )).await.unwrap();

    // Sealed changes refreshes ancestor ledgers afresh and masks `post_erased` BEFORE paging.
    let ChangeResponse::Page(after_erase, after_rows) = authorized
        .sealed_changes(sealed_request(child_db, fork_at, None, 1)).await.unwrap()
    else {
        panic!("expected sealed changes page after post-seal erase");
    };
    assert_exact_seal(&after_erase, kept_pos);
    assert_eq!(after_erase.groups.len(), 1);
    assert_eq!(after_erase.groups[0].at, kept_pos);
    assert_eq!(after_rows.len(), 1);
    assert_eq!(after_rows.get(0).unwrap().key, b"child_kept");
    assert_eq!(after_rows.get(0).unwrap().value, Some(&b"ok"[..]));
}

#[tokio::test]
async fn pending_row_dues_survive_a_cold_owner_and_a_split_freezes_the_fired_rows() {
    use rtdb_cell::grant_roots::{GrantRoots, GrantSource};
    use rtdb_fold_persisted::row_deadlines::{RowAddress, RowDeadlineIndex};
    use rtdb_adapter_server::row_due::RowDueStatement;
    use rtdb_crypto::signed::Signed;
    use rtdb_trust::capability::Attestation;
    use rtdb_log::deadline::{RowDeadlineRoots, row::{Edit, Slots}};
    use rtdb_store::directory::registers::terminal::TerminalCause;
    use rtdb_testkit::TestHostClock;
    use rtdb_unit_store::crypt::due_signing::DueSigningKeys;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = TestCell::over(
        Arc::new(MemoryStore::default()) as Arc<dyn rtdb_unit_store::ObjectStore>,
        {
            let clock = clock.clone();
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        },
        Arc::new(FixedWitnesses { lower: Timestamp(0), upper: Timestamp(1) }),
    );
    let directory = Arc::new(MemoryStore::default());
    let registers = Registers::new(directory.clone());
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let pool = Pool::new("pool");
    let due_key_bucket = Arc::new(keyhome::MemoryKeyBucket::new("primary"));
    let due_replica_bucket = Arc::new(keyhome::MemoryKeyBucket::new("replica"));
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([2; 32])));
    let domain = rtdb_value::names::DomainName::try_from("domain".to_owned()).unwrap();
    let cell_name = rtdb_value::names::CellName::try_from("cell".to_owned()).unwrap();
    let pool_name = rtdb_value::names::PoolName::try_from("pool".to_owned()).unwrap();
    let due_keys = || DueSigningKeys::new(&domain, &cell_name, &pool_name, due_key_bucket.clone(), due_replica_bucket.clone(), kms.clone());
    let signer = due_keys().stage(1).await.unwrap();
    GrantRoots::new(directory, &TestHostClock).activate_signer(&pool, 1, &due_keys()).await.unwrap();

    let db = Db(Uuid::from_u128(31));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = TableRef::new("public", "bytes");
    let key = adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"seat") };
    clock.store(120, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], adapter::Submit {
        database_id: rtdb_budget::kernel::log_database_id(*db.0.as_bytes()).0,
        within: None,
        retry_key: vec![9; 16], guards: vec![], alternative: None,
        ops: vec![adapter::Op::Put { key, value: Bytes::from_static(b"standing") }],
    }, adapter::SubmitSeal::None, None).await.unwrap();
    writer.park().await.unwrap();
    drop(writer);

    let log = logs.of(&pool).unwrap().database(db.0);
    let memory = MemoryBudget::new(1 << 20);
    let row = RowAddress { table, row_key: b"seat".to_vec() };
    let fired_event = Uuid::from_u128(32);
    let armed_event = Uuid::from_u128(33);
    {
        let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
        let mut slots = Slots::default();
        slots.edit("ready", Edit::Set { at_micros: 10_000 }, || fired_event).unwrap();
        slots.edit("future", Edit::Set { at_micros: 20_000 }, || armed_event).unwrap();
        let armed = index.stage_rows(RowDeadlineRoots::default(), [(row.clone(), slots)].into()).await.unwrap();
        let before = log.compare_row_deadline_roots(log.head().await.unwrap(), armed).await.unwrap();
        let (fired, _) = index.stage_fire(armed, row, "ready", fired_event, 10_000).await.unwrap().unwrap();
        log.compare_row_deadline_roots(before, fired).await.unwrap();
    }

    let source = GrantSource::new(registers.shared().clone(), pool.clone());
    let host = Arc::new(TestHostClock);
    let follower = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(&host) as Arc<dyn rtdb_effects::Monotonic>, source, due_keys());
    let roots = follower.freshness();
    let rotations = rtdb_cell::grant_roots::GrantRotations::new(None, logkeeper_contract::PoolId::new(pool.as_str()).unwrap());
    let cancellation = tokio_util::sync::CancellationToken::new();
    drop(tokio::spawn(follower.follow(rotations, cancellation.clone())));
    let _stop_follower = cancellation.drop_guard();
    roots.for_version(1).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while roots.signer().is_none() {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();

    let route = || {
        let heads = NodeHeads::new(HeadAccess::new(registers.clone(), logs.clone(), None, None, Cell::new("cell")));
        heads.attach_pool_watch(
            pool.to_string(),
            Arc::clone(&host) as Arc<dyn rtdb_effects::Monotonic>,
            Arc::clone(&host) as Arc<dyn rtdb_effects::WallClock>,
            Arc::clone(&roots),
        );
        heads.attach_sealed_changes_reader(SealedChangesReader::new(pool.clone(), cell.storage().clone()));
        HeadsRoute(heads)
    };
    let request = proto::PendingRowDuesRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()), range: None, continuation: None, limit: 1,
    };
    let principal = reader(&["orders"]).await;
    let rtdb_adapter_server::protocol::PendingRowDuesResponse::Page(open) = route().bind(principal.clone(), None).pending_row_dues(request.clone()).await.unwrap() else {
        panic!("expected pending row dues page");
    };
    assert!(!open.terminal);
    assert!(open.last_restore.is_none());
    assert_eq!(open.dues.len(), 1);
    let pending = &open.dues[0];
    assert_eq!(pending.event_id.as_ref(), fired_event.as_bytes());
    assert_eq!(pending.address.as_ref().unwrap().row_key.as_ref(), b"seat");
    let ticket = Signed::<Attestation<RowDueStatement>>::from_bytes(&pending.ticket).unwrap();
    let statement = Attestation::verify_at(&ticket, &signer.slot(), Timestamp(100)).unwrap().statement;
    assert_eq!(&statement.event_id, fired_event.as_bytes());
    assert_eq!(statement.row_key, b"seat");

    let parked = log.head().await.unwrap();
    let through = parked.value.recorded();
    let children = vec![(Db(Uuid::from_u128(34)), [1; 32]), (Db(Uuid::from_u128(35)), [2; 32])];
    let successors = children.iter().map(|(child, digest)| (log.sibling(child.0).db, *digest)).collect();
    log.seal(parked.version, Next::End(Ending::Split { successors, expected_end: through })).await.unwrap();
    let decision = TerminalDecision {
        cause: TerminalCause::Split { children, source: None },
        expected: TerminalCut { position: through.0, time_micros: Some(120) },
        capture_digest: [9; 32], retain_for: 1_000,
    };
    let retain_until = Timestamp(1_000_000_000);
    registers.shared().terminals().put_terminal(&Cell::new("cell"), db, None, &ScopedTerminalRecord {
        pool: pool.clone(), name: "orders".into(), record: TerminalRecord::Sealed(decision), retain_until: Some(retain_until),
    }).await.unwrap();
    cell.logs().log().lock().unwrap().set_time(500_000_000);
    let rtdb_adapter_server::protocol::PendingRowDuesResponse::Page(frozen) = route().bind(principal.clone(), None).pending_row_dues(request.clone()).await.unwrap() else {
        panic!("expected frozen pending row dues page");
    };
    assert!(frozen.terminal);
    assert_eq!(frozen.through.unwrap().position, through.0);
    assert_eq!(frozen.sealed.unwrap().kind, i32::from(proto::SealKind::Exact));
    assert_eq!(frozen.dues.len(), 1);
    assert_eq!(frozen.dues[0].event_id.as_ref(), fired_event.as_bytes());

    cell.logs().log().lock().unwrap().set_time(retain_until.0 + 1_000_000);
    assert!(matches!(route().bind(principal, None).pending_row_dues(request).await, Err(Reason::Gone(_))));
}

#[tokio::test]
async fn sealed_changes_refuses_undone_after_and_through_positions() {
    let store = Arc::new(MemoryStore::default());
    let clock = Arc::new(AtomicI64::new(100));
    let cell = TestCell::over(
        Arc::clone(&store) as Arc<dyn rtdb_unit_store::ObjectStore>,
        {
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        },
        Arc::new(FixedWitnesses { lower: Timestamp(0), upper: Timestamp(1) }),
    );
    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        None,
        Cell::new("cell"),
    ));
    heads.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let route = HeadsRoute(heads);

    let db = Db(Uuid::from_u128(51));
    let successor = Db(Uuid::from_u128(52));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;

    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_budget::kernel::log_database_id(writer.database_id()).0;
    let table = TableRef::new("public", "bytes");
    let submit = |retry: u8, _micros: i64, value: &'static [u8]| adapter::Submit {
        database_id,
        retry_key: vec![retry; 16],
        guards: vec![],
        ops: vec![adapter::Op::Put {
            key: adapter::Key { table: table.clone(), bytes: Bytes::from_static(b"k") },
            value: Bytes::from_static(value),
        }],
        alternative: None,
        within: None,
    };

    clock.store(110, Ordering::SeqCst);
    let cap_pos = writer.adapter_submit(epoch, [4; 32], submit(1, 110, b"v1"), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    let undone_pos = writer.adapter_submit(epoch, [4; 32], submit(2, 120, b"v2"), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();
    writer.flush().await.unwrap();

    writer.restore_to(Timestamp(110), None).await.unwrap();
    let marker = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
    assert!(cap_pos < undone_pos && undone_pos < marker);

    clock.store(150, Ordering::SeqCst);
    let after_restore = writer.adapter_submit(epoch, [4; 32], submit(3, 150, b"v3"), adapter::SubmitSeal::None, None).await.unwrap().0.basis.position();
    writer.park().await.unwrap();
    drop(writer);

    let retain_until = Timestamp(1_000_000_000);
    cell.logs().log().lock().unwrap().set_time(500_000_000);
    let terminal = seal_with_hold(&logs, &registers, "orders", db, successor, None, Some(retain_until)).await;
    assert!(terminal >= after_restore);

    let authorized = route.bind(reader(&["orders"]).await, None);
    let expected = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: marker, time_micros: Some(110) }),
        cap: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: cap_pos, time_micros: Some(110) }),
    });
    assert_eq!(authorized.sealed_changes(sealed_request(db, undone_pos, None, 10)).await.err(), Some(expected.clone()));
    assert_eq!(authorized.sealed_changes(sealed_request(db, 0, Some(undone_pos), 10)).await.err(), Some(expected));

    // Reading up to cap_pos stays readable.
    let ChangeResponse::Page(page, rows) = authorized.sealed_changes(sealed_request(db, 0, Some(cap_pos), 10)).await.unwrap() else {
        panic!("expected sealed changes page at cap");
    };
    assert_exact_seal(&page, cap_pos);
    assert_eq!(rows.get(0).unwrap().value, Some(&b"v1"[..]));
}
