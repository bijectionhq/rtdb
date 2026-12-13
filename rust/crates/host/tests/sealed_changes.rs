#![cfg(feature = "hosted")]

const POOL: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/pool", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound));

mod fixtures;
#[path = "flight_support/multi.rs"]
mod serving_fixture;

use rtdb_trust::rights::{Right, RightSet};
use rtdb_value::labels::DecisionVisibility;
use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use bytes::Bytes;
use logkeeper_contract::{Ending, Head, Lsn, Next};
use rtdb_adapter_server::{
    cell::heads::route::{BoundHeads, NodeHeads},
    protocol::{
        verbs,
        proto::{
            self, Empty,
            refusal::{BasisRetired, Reason, RetiredCause},
            row_event::Event,
        },
        seal_evidence::decode,
    },
};
use rtdb_auth::{
    AuthConfig, Authenticator, Method, MethodRule, PasswordHash,
    Principal,
};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::{
    PoolLogs,
    head_access::{HeadAccess, SealedChangesReader},
    records::NameRecord,
    registers::Registers,
    records::NamedRecord,
};
use rtdb_fold_persisted::{meta::{DEFAULT_HISTORY_WINDOW}, durable_roots::ForkCut};
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_log::{PoolLog, restorable_floor::RestorableFloor};
use rtdb_value::coord::TerminalCut;
use rtdb_log::terminal_register::{ScopedTerminalRecord, TerminalDecision, TerminalRecord};
use rtdb_store::register::{Cell, Db, Pool};
use fixtures::hosted_cell::HostedCell;
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, TableDef, TableName, Value}};
use rtdb_unit_store::reclaim_ledger::CollectionRecords;
use rtdb_value::{
    error::{Anomaly, Result},
    timestamp::Timestamp,
};
use uuid::Uuid;

#[derive(Debug)]
struct DirectoryIngress;

#[async_trait::async_trait]
impl rtdb_adapter_server::data::adapter::AdapterIngress for DirectoryIngress {
    fn pool(&self) -> &str { "pool" }

    async fn reader(
        &self, _: &str, _: &Principal, _: rtdb_grpc::origin::RequestOrigin, _: rtdb_database::ReplicaRead,
    ) -> Result<rtdb_adapter_server::data::adapter::ReaderTarget> {
        panic!("directory reads use the shared heads route")
    }

    async fn writer(
        &self, _: &str, _: &Principal, _: rtdb_grpc::origin::RequestOrigin, _: rtdb_adapter_server::data::adapter::WriterPurpose,
    ) -> Result<rtdb_adapter_server::data::adapter::WriterTarget> {
        panic!("directory reads use the shared heads route")
    }
}

async fn serve_directory(
    heads: Arc<NodeHeads>, grants: &[(&str, rtdb_auth::PolicyGrant)],
) -> (serving_fixture::Running, rtdb_adapter_api::DataClient<tonic::transport::Channel>) {
    use rtdb_adapter_server::data::service::{DataRoutes, PoolData};
    use rtdb_flight_sql::{FlightPorts, FlightTransport};

    let password = PasswordHash::bcrypt("secret").unwrap();
    let auth = AuthConfig::UserList {
        users: grants.iter().map(|(name, _)| ((*name).into(), password.clone())).collect(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: grants.iter().map(|(name, grant)| ((*name).into(), [("orders".into(), grant.clone())].into())).collect(),
    };
    let data = DataRoutes::Pool(PoolData { ingress: Arc::new(DirectoryIngress), heads, successor: None });
    let running = serving_fixture::Running::start_with_grpc(
        None, FlightTransport::default(), FlightPorts::default(),
        serving_fixture::Grpc { data: Some(data), auth: Some(auth), ..Default::default() }, &[],
    ).await;
    let channel = tonic::transport::Channel::from_shared(format!("http://{}", running.server.address())).unwrap()
        .connect().await.unwrap();
    (running, rtdb_adapter_api::DataClient::new(channel))
}

fn directory_request<T>(user: &str, message: T) -> tonic::Request<T> {
    use base64::Engine;
    let mut request = tonic::Request::new(message);
    let basic = base64::engine::general_purpose::STANDARD.encode(format!("{user}:secret"));
    request.metadata_mut().insert("authorization", format!("Basic {basic}").parse().unwrap());
    request
}

struct CellLogs(fixtures::cell_logs::CellLogs);

#[async_trait::async_trait]
impl PoolLogs for CellLogs {
    async fn of(&self, pool: &Pool) -> Result<PoolLog> {
        if pool.as_str() != "pool" {
            return Err(Anomaly::from_code(POOL, "Unknown pool"));
        }
        Ok(PoolLog::new(Arc::new(self.0.handle(0)), self.0.verifier(), rtdb_log::CellLimits::TEST_DEFAULT, fixtures::cell_logs::CellLogs::scope()))
    }
}

async fn reader(grants: &[&str]) -> Arc<Principal> {
    let auth = Authenticator::open(
        AuthConfig::UserList {
            users: [("reader".into(), PasswordHash::bcrypt("secret").unwrap())].into(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: [(
                "reader".into(),
                grants.iter().map(|name| (name.to_string(), rtdb_auth::PolicyGrant::rights(RightSet::only(Right::Read)))).collect(),
            )]
            .into(),
        },
        MemoryBudget::new(1 << 20),
        rtdb_effects::system::wall(),
        None,
    )
    .await
    .unwrap();
    auth.authenticate_trusted("reader").unwrap()
}

const PLACE: &[u8] = b"home";

fn table() -> TableName {
    TableName::new("app", "rows").unwrap()
}

fn define() -> adapter::Mutation {
    adapter::Mutation::Define(TableDef {
        table: table(),
        columns: vec![ColumnDef { name: "value".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: false,
        place_by: None,
    })
}

fn put(id: &[u8], value: &[u8], unit: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: table(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(),
            place: PLACE.to_vec(),
            units: [unit.to_vec()].into(),
            valid_from: None,
            valid_to: None,
            expires: None,
            columns: [("value".to_owned(), adapter::Term::Value(Value::Binary(value.to_vec())))].into(),
        },
    }
}

fn delete(id: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Delete { table: table(), place: PLACE.to_vec(), id: id.to_vec() }
}

fn erase(unit: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Erase(adapter::EraseUnits { units: [unit.to_vec()].into(), permit: [5; 32], hold: None })
}

/// Each event of the page as (position, id, kind).
fn events(page: &proto::RowChangePage) -> Vec<(u64, Vec<u8>, &'static str)> {
    page.groups.iter().flat_map(|group| group.events.iter().map(move |event| {
        assert_eq!(event.place.as_ref(), PLACE);
        let kind = match event.event {
            Some(Event::Put(_)) => "put",
            Some(Event::Delete(_)) => "delete",
            Some(Event::Erased(_)) => "erased",
            Some(Event::ErasedRange(_)) => "erased_range",
            Some(Event::ErasedAddress(_)) => "erased_address",
            Some(Event::Touched(_)) => "touched",
            Some(Event::Schema(_)) => "schema",
            None => "none",
        };
        (group.at, event.id.to_vec(), kind)
    })).collect()
}

async fn sealed_changes(
    heads: &BoundHeads,
    request: proto::SealedChangesRequest,
) -> std::result::Result<proto::RowChangePage, Reason> {
    use proto::sealed_changes_reply::Outcome;
    match verbs::sealed_changes(heads, request).await.unwrap().outcome.unwrap() {
        Outcome::Page(page) => Ok(page),
        Outcome::Refusal(refusal) => Err(refusal.reason.unwrap()),
        other => panic!("expected a sealed changes page or refusal, got {other:?}"),
    }
}

async fn sealed_read(
    heads: &BoundHeads,
    request: proto::SealedReadRequest,
) -> std::result::Result<proto::ReadPage, Reason> {
    use proto::sealed_read_reply::Outcome;
    match verbs::sealed_read(heads, request, &rtdb_typed::read::ReadReport::default()).await.unwrap().outcome.unwrap() {
        Outcome::Page(page) => Ok(page),
        Outcome::Refusal(refusal) => Err(refusal.reason.unwrap()),
    }
}

async fn register_database(registers: &Registers, name: &str, db: Db) {
    let (cell, pool) = (Cell::new("cell"), Pool::new("pool"));
    registers.control_records().create_named(&cell, db, &NamedRecord::new(name)).await.unwrap();
    registers.control_records().claim_route(&cell, name, &pool, db, true).await.unwrap();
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
    let log = logs.of(&Pool::new("pool")).await.unwrap().database(db.0);
    let parked = match floor {
        Some((position, time_micros)) => {
            let observed = log.observe_head().await.unwrap();
            log.raise_restorable_floor(observed, RestorableFloor { position, time_micros: Some(time_micros) }, logkeeper_contract::Lsn(position)).await.unwrap()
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
    log.heads.seal(&log.db, parked.version, end).await.unwrap();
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
        limit_groups,
        interests: vec![proto::Interest {
            id: 1,
            target: Some(proto::interest::Target::Selection(proto::Selection {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                places: vec![Bytes::from_static(PLACE)],
                ..Default::default()
            })),
        }],
        writer_epoch: None,
        expected_registry_digest: None,
        owner_scope: None,
        pin_id: None,
    }
}

fn assert_exact_seal(page: &proto::RowChangePage, expected_cut: u64) {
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
async fn remote_idle_beacon_requires_an_eligible_checked_archive_and_an_advanced_reply() {
    use rtdb_cell::head_access::IdleBeacon;
    use rtdb_value::coord::{DatabaseId, Version};
    use std::sync::Mutex;

    struct Beacon {
        response: Version,
        requests: Mutex<Vec<(DatabaseId, Version)>>,
    }

    #[async_trait::async_trait]
    impl IdleBeacon for Beacon {
        async fn request(&self, database: DatabaseId, through: Version) -> Result<Version> {
            self.requests.lock().unwrap().push((database, through));
            Ok(self.response)
        }
    }

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let database = Uuid::from_u128(0x424541434f4e);
    cell.create(database).await;
    let writer = cell.writer(database, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let db = DatabaseId::from(database);
    let (receipt, _) = writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit {
            database_id: rtdb_value::coord::LogId::of(db).bytes(), retry_key: vec![1; 16],
            guards: vec![], ops: vec![define()], alternative: None, within: None,
        },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    let at = receipt.basis.version();
    let through = Version(at.0 + 1);
    let access = HeadAccess::new(Registers::in_memory(), Arc::new(CellLogs(cell.logs().clone())), None, Cell::new("cell"));
    let reader = || SealedChangesReader::new(Pool::new("pool"), cell.storage().clone());
    let passive = access.open_owner_archive(&reader(), "pool", database).await.unwrap();
    assert!(!access.advance_idle_owner_time("pool", &passive, at, through).await.unwrap());

    for (response, advanced) in [(Version(0), false), (at, false), (through, true)] {
        let beacon = Arc::new(Beacon { response, requests: Mutex::default() });
        let reader = reader().with_idle_beacon(beacon.clone());
        let archive = access.open_owner_archive(&reader, "pool", database).await.unwrap();
        assert_eq!(archive.home().cut().basis.version(), at);
        assert!(!access.advance_idle_owner_time("pool", &archive, Version(at.0 - 1), through).await.unwrap());
        assert!(!access.advance_idle_owner_time("pool", &archive, through, Version(through.0 + 1)).await.unwrap());
        assert!(!access.advance_idle_owner_time("pool", &archive, at, at).await.unwrap());
        assert!(beacon.requests.lock().unwrap().is_empty());
        assert_eq!(access.advance_idle_owner_time("pool", &archive, at, through).await.unwrap(), advanced);
        assert_eq!(*beacon.requests.lock().unwrap(), vec![(db, through)]);
    }
}

#[tokio::test]
async fn never_placed_sealed_changes_certifies_home_from_the_retained_single_log() {
    use rtdb_adapter_api::evidence::certificate::verify_owner_change_page;
    use rtdb_adapter_api::evidence::certificate::ClientState;
    use rtdb_history::certificate::{Selection, SINGLE_LOG_TILE};
    use rtdb_value::cell::CellRange;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let db = Db(Uuid::from_u128(0x4e31));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database = *db.0.as_bytes();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(database)).bytes();
    let submit = |retry, ops| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );
    let after = submit(1, vec![define()]).await.unwrap().0.basis.position();
    clock.store(120, Ordering::SeqCst);
    let receipt = submit(2, vec![put(b"one", b"value", b"unit")]).await.unwrap().0;
    let through = receipt.basis.position();
    let oid = writer.confirmed_head().await.unwrap().snapshot().table_entry(&table().table_ref()).unwrap().oid;
    writer.park().await.unwrap();
    drop(writer);

    let logs = Arc::new(CellLogs(cell.logs().clone()));
    cell.logs().set_time(125);
    seal_with_hold(&logs, &registers, "orders", db, Db(Uuid::from_u128(0x4e32)), None, Some(Timestamp(1_000))).await;
    let route = NodeHeads::new(HeadAccess::new(registers, logs, None, Cell::new("cell")), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    route.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let authorized = route.bind(reader(&["orders"]).await, None);
    let mut request = sealed_request(db, after, Some(through), 10);
    request.owner_scope = Some(proto::OwnerScope {
        table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
        cells: Some(proto::CellWindow { start: 0, end: None }),
        owner_hint: Some(0),
    });
    let page = sealed_changes(&authorized, request).await.unwrap();
    assert_eq!(events(&page), [(through, b"one".to_vec(), "put")]);
    let selection = Selection { tables: vec![oid], windows: vec![CellRange::ALL] };
    let mut state = ClientState::default().with_keeper_verifier(cell.logs().observer(db.0).verifier.clone());
    let verified = verify_owner_change_page(&page, database, after, &selection, 0, &mut state).unwrap();
    assert_eq!(verified.owner_windows, [SINGLE_LOG_TILE]);
    let progress = verified.owner_page.unwrap();
    assert_eq!((progress.owner, progress.epoch, verified.version, progress.time), (0, 0, through, Some(receipt.system_time)));

    let mut tampered = page.clone();
    tampered.owner_complete_through.as_mut().unwrap().time_micros = Some(receipt.system_time.0 + 1);
    assert!(verify_owner_change_page(&tampered, database, after, &selection, 0, &mut state).is_err());
    state.history.placed_from = Some(through);
    assert!(verify_owner_change_page(&page, database, after, &selection, 0, &mut state).is_err());
}


#[tokio::test]
async fn sealed_changes_pages_exact_writes_within_hold_including_after_drop_and_refuses_outside_hold_or_floor() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        Cell::new("cell"),
    ), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    heads.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let route = heads;

    let db = Db(Uuid::from_u128(11));
    let live_db = Db(Uuid::from_u128(12));
    let successor = Db(Uuid::from_u128(13));
    register_database(&registers, "orders", db).await;
    register_database(&registers, "live", live_db).await;
    cell.create(db.0).await;
    cell.create(live_db.0).await;

    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, _micros: i64, ops| adapter::Submit {
        database_id,
        retry_key: vec![retry; 16],
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };

    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(1, 105, vec![define()]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();

    clock.store(110, Ordering::SeqCst);
    let floor_pos = writer.adapter_submit(epoch, [4; 32], submit(2, 110, vec![put(b"floor", b"f0", b"unit-floor")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(120, Ordering::SeqCst);
    let _erased_put = writer.adapter_submit(epoch, [4; 32], submit(3, 120, vec![put(b"erased", b"pii", b"unit-erased")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(130, Ordering::SeqCst);
    let receipt_put = writer.adapter_submit(epoch, [4; 32], submit(4, 130, vec![put(b"receipt", b"v1", b"unit-receipt")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(140, Ordering::SeqCst);
    let receipt_del = writer.adapter_submit(epoch, [4; 32], submit(5, 140, vec![delete(b"receipt")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(150, Ordering::SeqCst);
    let tail_put = writer.adapter_submit(epoch, [4; 32], submit(6, 150, vec![put(b"tail", b"v2", b"unit-tail")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(160, Ordering::SeqCst);
    let erase_pos = writer.adapter_submit(epoch, [4; 32], submit(7, 160, vec![erase(b"unit-erased")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    writer.park().await.unwrap();
    drop(writer);

    let retain_until = Timestamp(1_000_000_000);
    cell.logs().set_time(500_000_000);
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
    let page1 = sealed_changes(&authorized, sealed_request(db, floor_pos, None, 1)).await.unwrap();
    assert_exact_seal(&page1, receipt_put);
    assert_eq!(events(&page1), [(receipt_put, b"receipt".to_vec(), "put")]);
    assert_eq!(page1.rows.len(), 1);

    // Page 2: the subsequent delete of `receipt` is delivered on its own page, without hiding page 1's write.
    let page2 = sealed_changes(&authorized, sealed_request(db, receipt_put, None, 1)).await.unwrap();
    assert_exact_seal(&page2, receipt_del);
    assert_eq!(events(&page2), [(receipt_del, b"receipt".to_vec(), "delete")]);

    // Page 3: `tail_put`.
    let page3 = sealed_changes(&authorized, sealed_request(db, receipt_del, None, 1)).await.unwrap();
    assert_exact_seal(&page3, tail_put);
    assert_eq!(events(&page3), [(tail_put, b"tail".to_vec(), "put")]);

    // Page 4: reaches the erase batch and terminal cut.
    let page4 = sealed_changes(&authorized, sealed_request(db, tail_put, None, 10)).await.unwrap();
    assert_exact_seal(&page4, terminal);

    // Dropping the sealed database during its retention hold keeps serving the same Exact pages.
    assert!(registers.shared().terminals().drop_terminal(&Cell::new("cell"), db).await.unwrap().is_some());
    let after_drop = sealed_changes(&authorized, sealed_request(db, floor_pos, None, 1)).await.unwrap();
    assert_exact_seal(&after_drop, receipt_put);
    assert_eq!(events(&after_drop), [(receipt_put, b"receipt".to_vec(), "put")]);

    // Refusals: below pinned floor (including cursor 0), above terminal, writer_epoch, unauthorized, live db.
    for below in [0, floor_pos - 1] {
        let err = sealed_changes(&authorized, sealed_request(db, below, None, 1)).await.err();
        let Some(Reason::CursorExpired(expired)) = err else {
            panic!("expected CursorExpired for after={below}, got {err:?}");
        };
        assert_eq!(expired.floor.unwrap().position, floor_pos);
    }
    assert!(matches!(
        sealed_changes(&authorized, sealed_request(db, terminal + 1, None, 1)).await.err(),
        Some(Reason::CutUnsealable(_))
    ));
    assert!(matches!(
        sealed_changes(&authorized, sealed_request(db, floor_pos, Some(terminal + 1), 1)).await.err(),
        Some(Reason::CutUnsealable(_))
    ));
    assert_eq!(
        sealed_changes(&route.bind(reader(&["orders"]).await, Some(1)), sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::Forbidden(Empty {}))
    );
    assert_eq!(
        sealed_changes(&route.bind(reader(&["other"]).await, None), sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::Unauthorized(Default::default()))
    );
    assert_eq!(
        sealed_changes(&authorized, sealed_request(live_db, 0, None, 1)).await.err(),
        Some(Reason::NoDecision(Empty {}))
    );

    // Hold expired: keeper lower bound reaches retain_until.
    cell.logs().set_time(retain_until.0);
    assert_eq!(
        sealed_changes(&authorized, sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::BasisRetired(BasisRetired {
            cause: RetiredCause::HoldExpired.into(),
            floor: None,
            guard_index: None,
        }))
    );

    // Disposed: even with keeper time inside the hold window (a keeper that lost its media witnesses 500_000_000, so
    // the witnessed lower bound falls back below retain_until), a disposal tombstone refuses BasisRetired{Disposed}.
    cell.logs().replace_keeper(logkeeper_contract::KeeperId(1), 500_000_000);
    CollectionRecords::new(cell.store().as_ref()).write_tombstone(db.0, None, rtdb_unit_store::reclaim_ledger::DisposalEnd::Unborn).await.unwrap();
    assert_eq!(
        sealed_changes(&authorized, sealed_request(db, floor_pos, None, 1)).await.err(),
        Some(Reason::BasisRetired(BasisRetired {
            cause: RetiredCause::Disposed.into(),
            floor: None,
            guard_index: None,
        }))
    );
}

#[tokio::test]
async fn a_lagging_follower_refuses_both_bounds_below_an_acknowledged_raise() {
    use rtdb_database::{DatabaseHandle, ReadConsistency};
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_session::serving::Attachment;
    use tokio_util::sync::CancellationToken;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let db = Db(Uuid::from_u128(31));
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let submit = |retry: u8, ops| adapter::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
        retry_key: vec![retry; 16],
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };
    let (older, _) = writer.adapter_submit(epoch, [4; 32], submit(1, vec![define()]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    clock.store(200, Ordering::SeqCst);
    let (newer, _) = writer.adapter_submit(epoch, [4; 32], submit(2, vec![put(b"kept", b"v", b"u")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    writer.park().await.unwrap();
    drop(writer);

    let follower = Arc::new(DatabaseHandle::follow(std::sync::Arc::new(cell.reader(db.0).await)).await.unwrap());
    let stale = follower.follower_head().unwrap().cut();
    let attachment = Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(&follower), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
    let cancellation = CancellationToken::new();
    let below = older.basis.position();
    let query = rtdb_adapter_api::typed::queries(&count_at(db, below).queries).unwrap().remove(0).query;
    let until = rtdb_effects::system::monotonic().now().saturating_add(std::time::Duration::from_secs(10));
    let bounded = |at, min_cut| {
        let ReadConsistency::Bounded(read) = ReadConsistency::of(None, at, min_cut) else { panic!("expected bounded read") };
        attachment.placed().adapter_read_replica(vec![query.clone()], read, until, AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancellation, false)
    };
    assert!(bounded(Some(below), None).await.is_ok());
    assert!(bounded(None, Some(below)).await.is_ok());

    let writer = cell.writer(db.0, 2).await;
    let raised = writer.raise_floor(newer.basis.position()).await.unwrap();
    assert!(raised.floor.position > below);
    assert_eq!(follower.follower_head().unwrap().cut(), stale);
    for (at, min_cut) in [(Some(below), None), (None, Some(below))] {
        assert_eq!(bounded(at, min_cut).await.err().unwrap().code, rtdb_writer::errors::CUT_RETIRED);
    }
    assert_eq!(
        attachment.follower().unwrap().placed().check_delivery(older.basis, Timestamp(200), &cancellation).await.unwrap_err().code,
        rtdb_writer::errors::CUT_RETIRED,
    );
}

#[tokio::test]
async fn family_erasure_gates_lagging_held_and_sealed_reads() {
    use rtdb_database::{DatabaseHandle, ReadConsistency, read_progress::{FeedAdvance, InflightBasis}};
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_session::serving::Attachment;
    use rtdb_typed::query::Answer;
    use tokio_util::sync::CancellationToken;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        Cell::new("cell"),
    ), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    heads.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let route = heads;

    let parent_db = Db(Uuid::from_u128(21));
    let child_db = Db(Uuid::from_u128(22));
    let successor = Db(Uuid::from_u128(23));
    register_database(&registers, "parent", parent_db).await;
    register_database(&registers, "child", child_db).await;
    cell.create(parent_db.0).await;

    let parent = cell.writer(parent_db.0, 1).await;
    let parent_epoch = parent.adapter_writer().await.unwrap().epoch;
    let parent_database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(parent.database_id())).bytes();
    let parent_submit = |retry: u8, ops| adapter::Submit {
        database_id: parent_database_id,
        retry_key: vec![retry; 16],
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };
    parent.adapter_submit(parent_epoch, [4; 32], parent_submit(1, vec![define()]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let (fork_at, fork_root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(rtdb_value::coord::DatabaseId::from(child_db.0), fork_at).await.unwrap();
    cell.logs().bear_fork(child_db.0, parent_db.0, fork_at, fork_root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();

    let child = cell.writer(child_db.0, 2).await;
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    let child_database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(child.database_id())).bytes();
    let submit = |retry: u8, _micros: i64, ops| adapter::Submit {
        database_id: child_database_id,
        retry_key: vec![retry; 16],
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };

    clock.store(210, Ordering::SeqCst);
    let post_erased_pos = child.adapter_submit(child_epoch, [4; 32], submit(2, 210, vec![put(b"post_erased", b"secret", b"unit-post")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(220, Ordering::SeqCst);
    let kept_pos = child.adapter_submit(child_epoch, [4; 32], submit(3, 220, vec![put(b"child_kept", b"ok", b"unit-kept")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    child.park().await.unwrap();
    drop(child);

    let follower = Arc::new(DatabaseHandle::follow(std::sync::Arc::new(cell.reader(child_db.0).await)).await.unwrap());
    let stale = follower.follower_head().unwrap();
    let held = InflightBasis::of(&stale);
    let attachment = Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(&follower), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
    let feed = attachment.placed().adapter_feed_family_basis().await.unwrap().unwrap();
    let cancellation = CancellationToken::new();
    let query = rtdb_adapter_api::typed::queries(&count_at(child_db, post_erased_pos).queries).unwrap().remove(0).query;
    let until = rtdb_effects::system::monotonic().now().saturating_add(std::time::Duration::from_secs(10));
    let bounded = |at, min_cut| {
        let ReadConsistency::Bounded(read) = ReadConsistency::of(None, at, min_cut) else { panic!("expected bounded read") };
        attachment.placed().adapter_read_replica(vec![query.clone()], read, until, AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancellation, false)
    };
    let (rows, delivery) = bounded(Some(post_erased_pos), None).await.unwrap();
    assert_eq!(rows.answers[0].answer, Answer::Count(1));

    clock.store(300, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], parent_submit(4, vec![erase(b"unit-post")]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted())
        .await.unwrap();
    let watch = rtdb_database::read_progress::FeedWatch::default();
    let advanced = attachment.placed().adapter_wait_applied(
        stale.cut().basis.position(), None, None, &watch, Some(&feed), &cancellation,
    ).await.unwrap();
    assert!(matches!(advanced, FeedAdvance::FamilyMaskAdvanced));
    assert_eq!(bounded(Some(post_erased_pos), None).await.unwrap().0.answers[0].answer, Answer::Count(0));
    assert_eq!(bounded(None, Some(post_erased_pos)).await.unwrap().0.answers[0].answer, Answer::Count(1));
    assert_eq!(follower.follower_head().unwrap().cut(), stale.cut());

    let child = Arc::new(cell.writer(child_db.0, 3).await);
    let live = rtdb_database::serving::HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&child))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let (fresh, _) = live.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None,
        &rtdb_value::labels::ReaderScope::Unrestricted, &cancellation, false).await.unwrap();
    assert_eq!(fresh.answers[0].answer, Answer::Count(1));
    assert_eq!(follower.follower_head().unwrap().cut(), stale.cut());
    assert_eq!(bounded(Some(post_erased_pos), None).await.unwrap().0.answers[0].answer, Answer::Count(0));
    assert_eq!(bounded(None, Some(post_erased_pos)).await.unwrap().0.answers[0].answer, Answer::Count(1));
    assert_eq!(follower.check_erased_since(&stale, &held).await.unwrap_err().code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    assert!(delivery.grant(&cancellation).await.is_err());
    drop(live);
    child.park().await.unwrap();
    drop(child);

    cell.logs().set_time(500_000_000);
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
    let after_erase = sealed_changes(&authorized, sealed_request(child_db, fork_at, None, 1)).await.unwrap();
    assert_exact_seal(&after_erase, kept_pos);
    assert_eq!(events(&after_erase), [(kept_pos, b"child_kept".to_vec(), "put")]);
    assert_eq!(counted(&sealed_read(&authorized, count_at(child_db, post_erased_pos)).await.unwrap()), 0);

    clock.store(400, Ordering::SeqCst);
    let erased = parent.adapter_submit(parent_epoch, [4; 32], parent_submit(5, vec![erase(b"unit-kept")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis;
    let parent = DatabaseHandle::open(Arc::new(parent));
    let head = parent.current_head().await.unwrap();
    assert!(matches!(parent.erase_status(erased, &head, None).await.unwrap(),
        rtdb_typed::purge::ErasureState::Pending { family_masked: true, .. }));
    let after_erase = sealed_changes(&authorized, sealed_request(child_db, fork_at, None, 1)).await.unwrap();
    assert!(events(&after_erase).iter().all(|(_, _, kind)| *kind != "put"));
    assert_eq!(counted(&sealed_read(&authorized, count_at(child_db, kept_pos)).await.unwrap()), 0);
}

#[tokio::test]
async fn speculative_read_and_delivery_admit_the_live_family_mask_without_a_child_write() {
    use rtdb_database::{DatabaseHandle, serving::HostedDatabase};
    use rtdb_typed::query::Answer;
    use rtdb_value::{coord::{DatabaseId, LogId}, labels::ReaderScope};
    use tokio_util::sync::CancellationToken;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let (parent, child) = (Db(Uuid::from_u128(41)), Db(Uuid::from_u128(42)));
    cell.create(parent.0).await;
    let root = cell.writer(parent.0, 1).await;
    let root_epoch = root.adapter_writer().await.unwrap().epoch;
    let submit = |db: Db, retry, ops| adapter::Submit {
        database_id: LogId::of(DatabaseId(*db.0.as_bytes())).bytes(),
        retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
    };
    root.adapter_submit(root_epoch, [4; 32], submit(parent, 1, vec![define()]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let (fork_at, fork_root) = root.retained_root(None).await.unwrap();
    root.fork_at(DatabaseId::from(child.0), fork_at).await.unwrap();
    cell.logs().bear_fork(child.0, parent.0, fork_at, fork_root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();
    let member = Arc::new(cell.writer(child.0, 2).await);
    let member_epoch = member.adapter_writer().await.unwrap().epoch;
    clock.store(200, Ordering::SeqCst);
    let pos = member.adapter_submit(member_epoch, [4; 32], submit(child, 2, vec![put(b"own", b"secret", b"unit-own")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    let handle = Arc::new(DatabaseHandle::open(member));
    let serving = HostedDatabase::new(Arc::clone(&handle), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let cancellation = CancellationToken::new();
    let query = rtdb_adapter_api::typed::queries(&count_at(child, pos).queries).unwrap().remove(0).query;
    let read = || serving.adapter_read_speculative(vec![query.clone()], None, None, &ReaderScope::Unrestricted, &cancellation, false);
    let (before, held, generation, position) = read().await.unwrap();
    assert_eq!(before.answers[0].answer, Answer::Count(1));

    clock.store(300, Ordering::SeqCst);
    root.adapter_submit(root_epoch, [4; 32], submit(parent, 3, vec![erase(b"unit-own")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();

    assert_eq!(held.grant(&cancellation).await.err().unwrap().code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    let (after, delivery, next_generation, next_position) = read().await.unwrap();
    assert_eq!((next_generation, next_position), (generation, position));
    assert_eq!(after.answers[0].answer, Answer::Count(0));
    assert!(delivery.grant(&cancellation).await.is_ok());
}

#[tokio::test]
async fn speculative_delivery_refuses_a_capture_below_a_new_live_floor() {
    use rtdb_database::{DatabaseHandle, serving::HostedDatabase};
    use rtdb_value::{coord::{DatabaseId, LogId}, labels::ReaderScope};
    use tokio_util::sync::CancellationToken;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let db = Db(Uuid::from_u128(43));
    cell.create(db.0).await;
    let writer = Arc::new(cell.writer(db.0, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let submit = |retry, ops| adapter::Submit {
        database_id: LogId::of(DatabaseId(*db.0.as_bytes())).bytes(),
        retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
    };
    writer.adapter_submit(epoch, [4; 32], submit(1, vec![define()]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let serving = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&writer))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let cancellation = CancellationToken::new();
    let capture = || serving.adapter_read_speculative(vec![], None, None, &ReaderScope::Unrestricted, &cancellation, false);
    let (_, held, generation, older) = capture().await.unwrap();

    clock.store(200, Ordering::SeqCst);
    let (newer, _) = writer.adapter_submit(epoch, [4; 32], submit(2, vec![put(b"new", b"v", b"unit")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let floor = newer.basis.position();
    assert!(older < floor);
    assert_eq!(writer.speculative_head().unwrap().1, generation);
    let log = cell.logs().observer(db.0);
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor {
        position: floor, time_micros: Some(newer.system_time.0),
    }, logkeeper_contract::Lsn(floor)).await.unwrap();

    assert_eq!(held.grant(&cancellation).await.err().unwrap().code, rtdb_writer::errors::CUT_RETIRED);
    let (_, current, live, position) = capture().await.unwrap();
    assert_eq!((live, position), (generation, floor));
    assert!(current.grant(&cancellation).await.is_ok());
}

#[tokio::test]
async fn configured_read_cannot_open_governed_census_or_footprint_evidence() {
    use rtdb_format::census::{CensusGroup, CensusRegister};
    use rtdb_value::{labels::{LabelScope, Visibility}, place::Selector};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let db = Db(Uuid::from_u128(24));
    register_database(&registers, "orders", db).await;
    let private = TableName::new("app", "private_rows").unwrap();
    let group = |name: &str, table: TableName| CensusGroup {
        name: name.into(), table: table.table_ref(), selector: Selector::Family(PLACE.to_vec()),
    };
    let census = CensusRegister::new(1, vec![group("private", private.clone()), group("public", table())]).unwrap();
    cell.logs().bear(db.0, &fixtures::lineage::empty_birth(census)).await.unwrap();
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let adapter::Mutation::Define(mut def) = define() else { unreachable!() };
    def.table = private.clone();
    let mut hidden = put(b"private", b"secret", b"private-unit");
    let adapter::Mutation::Put { table: target, .. } = &mut hidden else { unreachable!() };
    *target = private;
    clock.store(120, Ordering::SeqCst);
    let (receipt, _) = writer.adapter_submit(epoch, [4; 32], adapter::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: vec![8; 16], guards: vec![], alternative: None,
        ops: vec![
            define(), adapter::Mutation::DefineGoverned { def, visibility: Visibility { column: "value".into() } },
            put(b"public", b"visible", b"public-unit"), hidden,
        ],
    }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.park().await.unwrap();
    drop(writer);

    let pool = Pool::new("pool");
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let current = logs.of(&pool).await.unwrap().database(db.0).head().await.unwrap().version.0;
    let runtime = rtdb_host::database_runtime::install();
    let heads = NodeHeads::new(HeadAccess::new(registers, logs, None, Cell::new("cell")), runtime.cut_verifier(), runtime.frame_facts());
    let grant = rtdb_auth::PolicyGrant::scoped(RightSet::only(Right::Read), LabelScope::default());
    let (running, mut client) = serve_directory(heads, &[("reader", grant)]).await;
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let absent = Bytes::copy_from_slice(Uuid::from_u128(999).as_bytes());
    let expected = proto::Refusal::new(Reason::Unauthorized(Default::default()), proto::RefusalEffect::NotApplied);
    let reply = client.logical_census(directory_request("reader", proto::LogicalCensusRequest {
        databases: [id.clone(), absent].into_iter().map(|database_id| proto::LogicalCensusQuery {
            database_id, expected_head_version: current,
        }).collect(),
    })).await.unwrap().into_inner();
    let Some(proto::logical_census_reply::Outcome::Read(censuses)) = reply.outcome else { panic!("{reply:?}") };
    assert_eq!(censuses.databases.len(), 2);
    for entry in censuses.databases {
        assert_eq!(entry.outcome, Some(proto::logical_census_entry::Outcome::Refusal(expected.clone())));
    }
    let reply = client.retained_footprint(directory_request("reader", proto::RetainedFootprintRequest {
        databases: vec![proto::HeadQuery { database_id: id.clone(), incarnation_name: None }],
    })).await.unwrap().into_inner();
    let Some(proto::retained_footprint_reply::Outcome::Read(footprints)) = reply.outcome else { panic!("{reply:?}") };
    assert_eq!(footprints.databases[0].outcome, Some(proto::retained_footprint_entry::Outcome::Refusal(expected.clone())));
    let reply = client.retained_floor(directory_request("reader", proto::RetainedFloorRequest { database_id: id.clone() }))
        .await.unwrap().into_inner();
    assert_eq!(reply.outcome, Some(proto::retained_floor_reply::Outcome::Refusal(expected.clone())));
    let reply = client.restorable_floors(directory_request("reader", proto::RestorableFloorsRequest { database_id: id }))
        .await.unwrap().into_inner();
    assert_eq!(reply.outcome, Some(proto::restorable_floors_reply::Outcome::Refusal(expected)));
    running.stop().await;
}

#[tokio::test]
async fn reaction_debt_observes_the_armed_successor_at_the_conversion_root() {
    use std::collections::BTreeMap;

    use proto::reaction_debt_reply::Outcome;
    use rtdb_fold_persisted::row_deadlines::{DueTarget, RowDeadlineIndex};
    use rtdb_history::row_deadline::{REACTION_PURPOSE, RowAddress, Slots};
    use rtdb_log::deadline::RowDeadlineRoots;
    use rtdb_typed::{
        changes::{KeySelector, WriterChangeCursor, lanes::LaneCount},
        submit::reaction::{ReactionAddress, ReactionFiring, ReactionInterest},
    };
    use rtdb_value::coord::Version;

    async fn observe(
        client: &mut rtdb_adapter_api::DataClient<tonic::transport::Channel>, request: &proto::ReactionDebtRequest,
    ) -> proto::ReactionDebtObservation {
        let reply = client.reaction_debt(directory_request("full", request.clone())).await.unwrap().into_inner();
        let Some(Outcome::Observation(observation)) = reply.outcome else { panic!("{reply:?}"); };
        observation
    }

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let registers = Registers::in_memory();
    let db = Db(Uuid::from_u128(25));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let (receipt, _) = writer.adapter_submit(epoch, [4; 32], adapter::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: vec![8; 16], guards: vec![], alternative: None, ops: vec![define()],
    }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.park().await.unwrap();
    drop(writer);

    let pool = Pool::new("pool");
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let log = logs.of(&pool).await.unwrap().database(db.0);
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
    let id = Uuid::from_u128(u128::MAX);
    let table = table();
    let address = ReactionAddress::new(table.table_ref(), PLACE, id).unwrap();
    let neighbor = ReactionAddress::new(table.table_ref(), b"home-neighbor", id).unwrap().lane(Version(1), 0);
    let interest = ReactionInterest::new_keyed(id, table, None, KeySelector::RowId, LaneCount::ONE).unwrap();
    let roots = index.stage_reaction_enroll(RowDeadlineRoots::default(), [4; 32], interest, Version(1)).await.unwrap();
    let mut slots = Slots::default();
    slots.observe_reaction(1, || Uuid::from_u128(1)).unwrap();
    let roots = index.stage_rows(roots, BTreeMap::from([(neighbor.row().clone(), slots)])).await.unwrap();
    let observed = log.compare_row_deadline_roots(log.head().await.unwrap(), roots).await.unwrap();

    let runtime = rtdb_host::database_runtime::install();
    let heads = NodeHeads::new(HeadAccess::new(registers.clone(), logs, None, Cell::new("cell")), runtime.cut_verifier(), runtime.frame_facts());
    heads.attach_sealed_changes_reader(SealedChangesReader::new(pool.clone(), cell.storage().clone()));
    let read = RightSet::only(Right::Read);
    let (running, mut client) = serve_directory(heads, &[
        ("public", rtdb_auth::PolicyGrant::rights(read)),
        ("label-only", rtdb_auth::PolicyGrant::scoped(read.with(Right::ReadProtected), rtdb_value::labels::LabelScope {
            read: [b"a".to_vec()].into(), ..Default::default()
        })),
        ("full", rtdb_auth::PolicyGrant::rights(read.with(Right::ReadProtected))),
    ]).await;
    let request = proto::ReactionDebtRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        table: Some(proto::Table { schema: address.row().table.schema.clone(), name: address.row().table.table.clone() }),
        reaction_id: Bytes::copy_from_slice(id.as_bytes()),
        place: Bytes::from_static(PLACE),
    };
    let empty = observe(&mut client, &request).await;
    assert_eq!((empty.armed, empty.fired, empty.earliest_armed_at_micros), (0, 0, None));
    assert_eq!(empty.through.as_ref().unwrap().database_id, request.database_id);
    assert_eq!(empty.slots_root, roots.slots.map(|root| Bytes::copy_from_slice(&root)));
    let restricted = Some(Outcome::Refusal(proto::Refusal::new(
        Reason::Forbidden(Empty {}), proto::RefusalEffect::NotApplied,
    )));
    for user in ["public", "label-only"] {
        let refused = client.reaction_debt(directory_request(user, request.clone())).await.unwrap().into_inner();
        assert_eq!(refused.outcome, restricted);
    }

    let (roots, _) = index.stage_reaction_observation(roots, &address, [4; 32], Version(1)).await.unwrap();
    let old = address.lane(Version(1), 0);
    let event = Uuid::from_u128(2);
    let mut slots = Slots::default();
    slots.observe_reaction(1, || event).unwrap();
    let roots = index.stage_rows(roots, BTreeMap::from([(old.row().clone(), slots)])).await.unwrap();
    let (roots, _) = index.stage_fire(roots, old.row().clone(), REACTION_PURPOSE, event, 100).await.unwrap().unwrap();
    let roots = index.stage_repartition(roots, [4; 32], id, Version(1), LaneCount::try_from(2).unwrap(), Version(2)).await.unwrap();
    let observed = log.compare_row_deadline_roots(observed, roots).await.unwrap();
    let pending = observe(&mut client, &request).await;
    assert_eq!((pending.armed, pending.fired, pending.earliest_armed_at_micros), (0, 1, None));
    assert_eq!(pending.slots_root, roots.slots.map(|root| Bytes::copy_from_slice(&root)));

    let firing = ReactionFiring::new(old.row().table.clone(), &old.row().row_key, event).unwrap();
    let converted = index.stage_reaction_conversion(roots, &firing, Version(2), DueTarget::Unsharded, |_, lane| {
        let hash = lane.range().start();
        let receipt = if hash == 0 { [3; 32] } else { [4; 32] };
        Ok(Some((hash, WriterChangeCursor::event(Version(1), receipt))))
    }).await.unwrap().unwrap();
    assert!(converted.roots.fired.is_none());
    let observed = log.compare_row_deadline_roots(observed, converted.roots).await.unwrap();
    let successor = observe(&mut client, &request).await;
    assert_eq!((successor.armed, successor.fired, successor.earliest_armed_at_micros), (2, 0, Some(0)));
    assert_eq!(successor.through, pending.through);
    assert_eq!(successor.slots_root, converted.roots.slots.map(|root| Bytes::copy_from_slice(&root)));
    assert_ne!(successor.slots_root, pending.slots_root);
    let timer = &converted.armed[0];
    let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
    let (mixed, _) = index.stage_fire(converted.roots, row, REACTION_PURPOSE, timer.event_id, 100)
        .await.unwrap().unwrap();
    log.compare_row_deadline_roots(observed, mixed).await.unwrap();
    let mixed = observe(&mut client, &request).await;
    assert_eq!((mixed.armed, mixed.fired, mixed.earliest_armed_at_micros), (1, 1, Some(0)));
    running.stop().await;
}


#[tokio::test]
async fn sealed_changes_refuses_undone_after_and_through_positions() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        Cell::new("cell"),
    ), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    heads.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let route = heads;

    let db = Db(Uuid::from_u128(51));
    let successor = Db(Uuid::from_u128(52));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;

    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, _micros: i64, value: &'static [u8]| adapter::Submit {
        database_id,
        retry_key: vec![retry; 16],
        guards: vec![],
        ops: if retry == 0 { vec![define()] } else { vec![put(b"k", value, b"unit-k")] },
        alternative: None,
        within: None,
    };

    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(0, 105, b""), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();

    clock.store(110, Ordering::SeqCst);
    let cap_pos = writer.adapter_submit(epoch, [4; 32], submit(1, 110, b"v1"), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    let undone_pos = writer.adapter_submit(epoch, [4; 32], submit(2, 120, b"v2"), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();
    writer.flush().await.unwrap();

    writer.restore_to(Timestamp(110), None).await.unwrap();
    let marker = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
    assert!(cap_pos < undone_pos && undone_pos < marker);

    clock.store(150, Ordering::SeqCst);
    let after_restore = writer.adapter_submit(epoch, [4; 32], submit(3, 150, b"v3"), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();
    writer.park().await.unwrap();
    drop(writer);

    let retain_until = Timestamp(1_000_000_000);
    cell.logs().set_time(500_000_000);
    let terminal = seal_with_hold(&logs, &registers, "orders", db, successor, None, Some(retain_until)).await;
    assert!(terminal >= after_restore);

    let authorized = route.bind(reader(&["orders"]).await, None);
    let expected = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: marker, time_micros: Some(110) }),
        cap: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: cap_pos, time_micros: Some(110) }),
    });
    assert_eq!(sealed_changes(&authorized, sealed_request(db, undone_pos, None, 10)).await.err(), Some(expected.clone()));
    assert_eq!(sealed_changes(&authorized, sealed_request(db, 0, Some(undone_pos), 10)).await.err(), Some(expected));

    // Reading up to cap_pos stays readable.
    let at_cap = sealed_changes(&authorized, sealed_request(db, 0, Some(cap_pos), 10)).await.unwrap();
    assert_exact_seal(&at_cap, cap_pos);
    assert_eq!(events(&at_cap).last(), Some(&(cap_pos, b"k".to_vec(), "put")));
}

fn count_at(db: Db, at: u64) -> proto::SealedReadRequest {
    proto::SealedReadRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        at,
        queries: vec![proto::Query {
            predicate: Some(proto::Predicate {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                places: vec![Bytes::from_static(PLACE)],
                valid: Some(proto::ValidSelect { select: Some(proto::valid_select::Select::All(Empty {})) }),
                ..Default::default()
            }),
            shape: Some(proto::query::Shape::Count(Empty {})),
            staged: None,
            section_after: None,
        }],
        report_work: true,
    }
}

fn counted(page: &proto::ReadPage) -> u64 {
    match page.answers[0].answer {
        Some(proto::answer::Answer::Count(count)) => count,
        ref other => panic!("expected a count, got {other:?}"),
    }
}


#[tokio::test]
async fn retained_place_census_on_a_fork_includes_its_inherited_cap_and_own_history() {
    use rtdb_database::{DatabaseHandle, serving::HostedDatabase};
    use rtdb_typed::place_census::{Next, Request, Start};
    use rtdb_value::{coord::{DatabaseId, LogId}, labels::ReaderScope};
    use std::num::NonZeroUsize;
    use tokio_util::sync::CancellationToken;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let parent_id = Uuid::from_u128(77);
    let child_id = Uuid::from_u128(78);
    cell.create(parent_id).await;
    let parent = cell.writer(parent_id, 1).await;
    let parent_epoch = parent.adapter_writer().await.unwrap().epoch;
    let batch = |database, retry, ops| adapter::Submit {
        database_id: LogId::of(DatabaseId::from(database)).bytes(), retry_key: vec![retry; 16],
        guards: vec![], ops, alternative: None, within: None,
    };
    let at_place = |id: &[u8], place: &[u8], unit: &[u8]| {
        let adapter::Mutation::Put { table, mut row } = put(id, b"value", unit) else { unreachable!() };
        row.place = place.to_vec();
        adapter::Mutation::Put { table, row }
    };
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 1, vec![define(), put(b"inherited", b"old", b"u-old")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    clock.store(110, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 2, vec![delete(b"inherited")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(DatabaseId::from(child_id), at).await.unwrap();
    cell.logs().bear_fork(child_id, parent_id, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();
    clock.store(120, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 3, vec![at_place(b"later", b"parent-later", b"u-later")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();

    let child = Arc::new(cell.writer(child_id, 2).await);
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    clock.store(130, Ordering::SeqCst);
    child.adapter_submit(child_epoch, [4; 32], batch(child_id, 1, vec![at_place(b"local", b"own", b"u-own")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let driver = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&child))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let cancellation = CancellationToken::new();
    let request = || Request { table: table(), start: Start::Head, limit: NonZeroUsize::new(16).unwrap(), hold: None };
    let report = rtdb_typed::read::ReadReport::default();
    let (before, _) = driver.place_census(request(), &ReaderScope::Unrestricted, &cancellation, &report).await.unwrap();
    assert_eq!(before.page.places, [b"home".to_vec(), b"own".to_vec()]);
    assert!(matches!(before.page.next, Next::Witness(_)));

    clock.store(140, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 4, vec![erase(b"u-old")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let report = rtdb_typed::read::ReadReport::default();
    let (after, _) = driver.place_census(request(), &ReaderScope::Unrestricted, &cancellation, &report).await.unwrap();
    assert_eq!(after.page.places, [b"own".to_vec()]);
}

#[tokio::test]
async fn indexed_sealed_changes_stop_before_the_registry_commit_and_reopen_at_its_pin() {
    use rtdb_typed::{
        filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector, PlaceSetSelector, PlaceSetUnion},
        interest::Selection,
        model::{IndexDef, IndexKind},
    };
    use proto::sealed_changes_reply::Outcome;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let route = NodeHeads::new(HeadAccess::new(registers.clone(), logs.clone(), None, Cell::new("cell")), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    route.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let db = Db(Uuid::from_u128(61));
    let successor = Db(Uuid::from_u128(62));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let write = async |retry: u8, ops: Vec<adapter::Mutation>| {
        clock.store(100 + i64::from(retry), Ordering::SeqCst);
        let write = adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None };
        writer.adapter_submit(epoch, [4; 32], write, adapter::SubmitSeal::ReceiptOnly, None,
            DecisionVisibility::unrestricted()).await.unwrap().0.basis.position()
    };
    let registry = TableName::new("app", "grants").unwrap();
    let grant = |member: &[u8]| {
        let adapter::Mutation::Put { mut row, .. } = put(b"grant", member, b"registry-unit") else { unreachable!() };
        row.place = b"registry".to_vec();
        adapter::Mutation::Put { table: registry.clone(), row }
    };
    let data = |id: &[u8], place: &[u8]| {
        let adapter::Mutation::Put { table, mut row } = put(id, b"image", b"data-unit") else { unreachable!() };
        row.place = place.to_vec();
        adapter::Mutation::Put { table, row }
    };
    let old = b"team\0old";
    let new = b"team\0new";
    let direct = b"direct\0compound";
    write(1, vec![define(), adapter::Mutation::Define(TableDef {
        table: registry.clone(),
        columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: vec![IndexDef { name: "members".into(), kind: IndexKind::Ordered { columns: vec!["value".into()] } }],
        valid_time: false, expires: false, place_by: None,
    })]).await;
    let opening = write(2, vec![grant(old)]).await;
    let first = write(3, vec![data(b"first", old)]).await;
    let second = write(4, vec![data(b"second", direct)]).await;
    let changed = write(5, vec![grant(new), data(b"boundary", old)]).await;
    let tail = write(6, vec![data(b"old-tail", old), data(b"new-tail", new)]).await;
    let reverted = write(7, vec![grant(old)]).await;
    writer.park().await.unwrap();
    cell.logs().set_time(500_000_000);
    let terminal = seal_with_hold(&logs, &registers, "orders", db, successor, None, Some(Timestamp(1_000_000_000))).await;
    assert!(reverted <= terminal);
    let heads = route.bind(reader(&["orders"]).await, None);

    let membership = IndexedMembership {
        registry: MembershipRegistry { table: registry, index: "members".into(), place: b"registry".to_vec(),
            valid: None, member_column: "value".into() },
        selector: MembershipSelector::Range { lower: None, upper: None },
    };
    let selection = Selection {
        table: table(), places: Default::default(), families: Default::default(), ids_only: true,
        filter: Some(Filter::PlaceSetUnion {
            union: PlaceSetUnion::new([
                PlaceSetSelector::Indexed { family: b"team".to_vec(), membership: membership.clone() },
                PlaceSetSelector::ExactDestination(direct.to_vec()),
            ]).unwrap(), residual: None,
        }),
    };
    let mut request = sealed_request(db, opening, Some(reverted), 1);
    request.interests[0].target = Some(proto::interest::Target::Selection(rtdb_adapter_api::typed::selection_to_wire(&selection)));
    let reply = |request| verbs::sealed_changes(&heads, request);
    let Outcome::IndexedPage(page) = reply(request.clone()).await.unwrap().outcome.unwrap() else { panic!("expected a bounded prefix") };
    let page_cut = page.page.as_ref().unwrap().through.as_ref().unwrap();
    assert_eq!(page_cut.position, first);
    let frontier = page.registry_frontier.unwrap();
    assert_eq!(frontier.cut.as_ref(), Some(page_cut));
    assert_eq!(frontier.digest.len(), 32);

    request.after = first;
    request.expected_registry_digest = Some(frontier.digest.clone());
    let Outcome::RegistryChanged(change) = reply(request.clone()).await.unwrap().outcome.unwrap() else { panic!("expected a registry terminal") };
    let prefix = change.prefix.unwrap().page.unwrap();
    assert_exact_seal(&prefix, second);
    let ids = |page: &proto::RowChangePage| page.groups.iter().flat_map(|group| &group.events)
        .map(|event| event.id.clone()).collect::<Vec<_>>();
    assert_eq!(ids(&prefix), [Bytes::from_static(b"second")]);
    let pin = change.registry_pin.unwrap();
    assert_eq!(pin.cut.as_ref().unwrap().position, changed);
    assert_ne!(pin.digest, frontier.digest);
    assert_eq!(change.sealed.unwrap().kind(), proto::SealKind::Exact);

    request.after = changed;
    let Outcome::Refusal(refusal) = reply(request.clone()).await.unwrap().outcome.unwrap() else { panic!("the old pin cannot reopen") };
    assert!(matches!(refusal.reason, Some(Reason::InvalidReadWitness(_))));
    request.expected_registry_digest = Some(pin.digest);
    request.through = Some(tail);
    let Outcome::IndexedPage(page) = reply(request).await.unwrap().outcome.unwrap() else { panic!("expected a replacement page") };
    let page = page.page.unwrap();
    assert_exact_seal(&page, tail);
    assert_eq!(ids(&page), [Bytes::from_static(b"new-tail")]);

    let mut request = sealed_request(db, opening, Some(reverted), 1);
    let empty = Selection {
        families: [b"absent-family".to_vec()].into(), filter: Some(Filter::PlaceSet { membership, residual: None }), ..selection
    };
    request.interests[0].target = Some(proto::interest::Target::Selection(rtdb_adapter_api::typed::selection_to_wire(&empty)));
    let Outcome::IndexedPage(page) = reply(request).await.unwrap().outcome.unwrap() else { panic!("expected empty covered page") };
    let rows = page.page.unwrap();
    assert_exact_seal(&rows, reverted);
    assert!(rows.groups.is_empty());
    assert_eq!(page.registry_frontier.unwrap().cut, rows.through);
}

#[tokio::test]
async fn family_subject_scan_finds_a_parked_child_binding_for_root_erasure() {
    erase_descendant_bindings_by_name(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]

async fn erase_descendant_bindings_by_name(placed: bool) {
    use rtdb_cell::pool_reads::{FamilyMember, FamilyRoster, PoolReads, PoolReadsParts};
    use rtdb_database::{DatabaseHandle, serving::{FamilyPointGrant, FamilySubjectGrant, MemberRead, MemberSubjectWork, HostedDatabase}};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_typed::{
        erase::binding::{self, BindingIntent, BindingRef, BoundUnit, DescendantBindingProbe, SubjectHit},
        filter::{Predicate, ValidSelect},
    };
    use rtdb_value::{cell::Cell as RowCell, coord::{DatabaseId, LogId}, labels::{ProtectedRowUnreadable, ReaderScope, Visibility}};
    use tokio_util::sync::CancellationToken;

    struct Grant(ReaderScope);

    #[async_trait::async_trait]
    impl FamilySubjectGrant for Grant {
        fn reader_scope(&self) -> ReaderScope { self.0.clone() }
        fn mark_principal(&self) -> Option<[u8; 32]> { Some([4; 32]) }
        async fn check(&self) -> Result<()> { Ok(()) }
    }

    struct ProbeGrant { denied: Option<usize> }

    #[async_trait::async_trait]
    impl FamilyPointGrant for ProbeGrant {
        fn mark_principal(&self) -> [u8; 32] { [4; 32] }

        async fn check_write(&self, ordinal: usize, _: &BindingRef) -> Result<()> {
            if self.denied == Some(ordinal) { return Err(ProtectedRowUnreadable.into()); }
            Ok(())
        }
    }

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let parent_id = Uuid::from_u128(77);
    let child_id = Uuid::from_u128(78);
    let batch = |database, retry, ops| adapter::Submit {
        database_id: LogId::of(DatabaseId::from(database)).bytes(), retry_key: vec![retry; 16],
        guards: vec![], ops, alternative: None, within: None,
    };
    cell.create(parent_id).await;
    let parent = Arc::new(cell.writer(parent_id, 1).await);
    let parent_epoch = parent.adapter_writer().await.unwrap().epoch;
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 1, vec![
        define(),
        adapter::Mutation::DefineGoverned { def: binding::definition(), visibility: Visibility { column: "_place".into() } },
    ]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    parent.fork_at(DatabaseId::from(child_id), at).await.unwrap();
    cell.logs().bear_fork(child_id, parent_id, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();

    let child = Arc::new(cell.writer(child_id, 2).await);
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    let subject = [42; 32];
    let place = b"bindings\x00a0000000".to_vec();
    let head = child.confirmed_head().await.unwrap();
    let binding_cell = |place: &[u8], subject: [u8; 32]| {
        let key = rtdb_value::place::row_key(place, &subject);
        let RowCell::At(cell) =
            rtdb_tx::typed::placer::place_row(&head, &binding::table(), &key)
            .unwrap() else { panic!("binding uses a placed row key") };
        cell
    };
    let cell_number = binding_cell(&place, subject);
    let unit = BoundUnit::new_dated(cell_number, 0, [19; 10]).unwrap();
    let binding = BindingRef { place: place.clone(), subject, intent: BindingIntent::Propose(unit) };
    let home_place = b"bindings\x00b0000000".to_vec();
    let home_cell = binding_cell(&home_place, subject);
    let home_unit = BoundUnit::new_dated(home_cell, 0, [20; 10]).unwrap();
    let adapter::Mutation::Put { table, mut row } = put(b"child-row", b"value", b"fixture") else { unreachable!() };
    row.units.clear();
    clock.store(105, Ordering::SeqCst);
    child.adapter_submit(child_epoch, [4; 32], batch(child_id, 1, vec![
        adapter::Mutation::PutBound { table, row, bindings: vec![binding] },
    ]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    let member_database_id = DatabaseId::from(child_id);
    let mut expected = vec![SubjectHit { member_database_id, unit, place: place.clone() }];
    if placed {
        let adapter::Mutation::Put { table, mut row } = put(b"home-row", b"value", b"fixture") else { unreachable!() };
        row.units.clear();
        let binding = BindingRef { place: home_place.clone(), subject, intent: BindingIntent::Propose(home_unit) };
        clock.store(125, Ordering::SeqCst);
        child.adapter_submit(child_epoch, [4; 32], batch(child_id, 2, vec![
            adapter::Mutation::PutBound { table, row, bindings: vec![binding] },
        ]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
        expected.insert(0, SubjectHit { member_database_id, unit: home_unit, place: home_place });
    }
    let pool = Pool::new("pool");
    let logs = CellLogs(cell.logs().clone()).of(&pool).await.unwrap();
    let reads = PoolReads::new(PoolReadsParts {
        cell: Cell::new("cell"), pool, registers: Registers::new(rtdb_store::register::RegisterStore::in_memory().space().clone()),
        log: logs.clone(), opener: cell.storage().clone(), max_followed: 2,
        unprovisioned_access: rtdb_database::serving::UnprovisionedAccess::Open,
    });
    let child_history = reads.family_subject_history(child_id.into());
    let root_history = reads.family_subject_history(parent_id.into());
    let child_attachment = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&child))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let routes = Predicate {
        table: binding::table(), places: Default::default(), families: [b"bindings".to_vec()].into(),
        valid: ValidSelect::All, filter: None,
    };
    let cancel = CancellationToken::new();
    let grant = Grant(ReaderScope::Unrestricted);
    let placed_points = if placed {
        let other_subject = [43; 32];
        let other_cell = binding_cell(&place, other_subject);
        let placement = child.confirmed_head().await.unwrap();
        assert_eq!(RowCell::At(cell_number).place(), RowCell::At(other_cell).place());
        assert_eq!(placement.meta.placed_decide().owner_shard(RowCell::At(other_cell)), ShardId::HOME);
        let other_unit = BoundUnit::new_dated(other_cell, 0, [21; 10]).unwrap();
        let carrier = BindingRef { place: place.clone(), subject: other_subject, intent: BindingIntent::Propose(other_unit) };
        let adapter::Mutation::Put { table, mut row } = put(b"other-half", b"value", b"fixture") else { unreachable!() };
        row.units.clear();
        clock.store(126, Ordering::SeqCst);
        child.adapter_submit(child_epoch, [4; 32], batch(child_id, 3, vec![
            adapter::Mutation::PutBound { table, row, bindings: vec![carrier] },
        ]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();

        let adopt = |subject, unit| BindingRef {
            place: place.clone(), subject, intent: BindingIntent::Adopt { unit, descendant: DatabaseId::from(child_id) },
        };
        let absent_subject = [44; 32];
        let points = [
            adopt(subject, unit),
            adopt(other_subject, other_unit),
            adopt(absent_subject, BoundUnit::new_dated(binding_cell(&place, absent_subject), 0, [22; 10]).unwrap()),
            adopt(subject, BoundUnit::new_dated(cell_number, 0, [23; 10]).unwrap()),
        ];
        let visibility = DecisionVisibility::unrestricted();
        let (verdicts, _) = child_attachment.descendant_binding_probe(
            MemberRead::Writer, &child_history, &ProbeGrant { denied: None }, &visibility, &points, &cancel,
        ).await.unwrap();
        assert!(matches!(verdicts.as_slice(), [
            DescendantBindingProbe::Live { unit: upper, issued: a, basis: first },
            DescendantBindingProbe::Live { unit: lower, issued: b, basis: second },
            DescendantBindingProbe::NotLive,
            DescendantBindingProbe::NotLive,
        ] if *upper == unit && *lower == other_unit && a < b && first == second));

        let denied = child_attachment.descendant_binding_probe(
            MemberRead::Writer, &child_history, &ProbeGrant { denied: Some(0) }, &visibility, &points, &cancel,
        ).await.err().expect("The non-Home owner's delegation must be admitted");
        assert!(denied.is(&rtdb_value::error::Kind::Forbidden(
            rtdb_value::error::ForbiddenKind::ProtectedRowUnreadable,
        )));
        Some((points, verdicts))
    } else {
        None
    };
    let root_attachment = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&parent))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let (root_intake, _) = root_attachment.family_subject_page(MemberRead::Writer, &root_history, &grant, &routes,
        subject, MemberSubjectWork::Intake, 10, &cancel).await.unwrap();
    let (root_page, _) = root_attachment.family_subject_page(MemberRead::Writer, &root_history, &grant, &routes,
        subject, MemberSubjectWork::Scan {
            ceiling: root_intake.ceiling, position: Default::default(), rows: std::num::NonZeroU32::MIN,
        }, 10, &cancel).await.unwrap();
    assert!(root_page.hits.is_empty());
    let (hot, _) = child_attachment.family_subject_page(MemberRead::Writer, &child_history, &grant, &routes,
        subject, MemberSubjectWork::Intake, 1, &cancel).await.unwrap();
    let parked = child.park_cold().await.unwrap();
    assert!(matches!(child.seal_parked(parked).await.unwrap().value, Head::Cold(_)));

    let child = DatabaseId::from(child_id);
    let family_root = DatabaseId::from(parent_id);
    let mut roster = FamilyRoster::new(family_root);
    let mut members = None;
    for _ in 0..32 {
        let mut visits = 1;
        members = reads.family_members(&mut roster, &mut visits, 8).await.unwrap();
        if members.is_some() { break; }
        assert_eq!(visits, 0);
        roster = FamilyRoster::decode(&roster.encode().unwrap(), family_root).unwrap();
    }
    assert_eq!(members.unwrap(), [family_root, child].into());
    if let Some((points, hot_verdicts)) = placed_points {
        let FamilyMember::Dormant(handle) = reads.family_member(child).await.unwrap() else { panic!("child must stay parked") };
        let attachment = HostedDatabase::new(handle, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
        let (cold_verdicts, _) = attachment.descendant_binding_probe(
            MemberRead::Dormant, &child_history, &ProbeGrant { denied: None }, &DecisionVisibility::unrestricted(),
            &points, &cancel,
        ).await.unwrap();
        assert_eq!(cold_verdicts, hot_verdicts);
    }
    let root_only = rtdb_trust::capability::Coverage::Database {
        id: DatabaseId::from(parent_id).0, birth_key: Vec::new(), labels: rtdb_trust::capability::LabelCoverage::All,
    };
    assert!(reads.admit_family_member(DatabaseId::from(parent_id), None, &root_only).await.is_ok());
    assert!(reads.admit_family_member(child, None, &root_only).await.is_err());
    let read_parked = async || {
        let FamilyMember::Dormant(handle) = reads.family_member(child).await.unwrap() else { panic!("child must stay parked") };
        let attachment = HostedDatabase::new(handle, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
        let mut position = Default::default();
        let mut hits = Vec::new();
        for _ in 0..64 {
            let (page, _) = attachment.family_subject_page(MemberRead::Dormant, &child_history, &grant, &routes,
                subject, MemberSubjectWork::Scan { ceiling: hot.ceiling, position, rows: std::num::NonZeroU32::MIN },
                1, &cancel).await.unwrap();
            assert!(page.rows_scanned <= 1);
            hits.extend(page.hits);
            let Some(next) = page.next else { return hits; };
            position = next;
        }
        panic!("the parked scan did not exhaust its fixed member");
    };
    let hits = read_parked().await;
    assert_eq!(hits.len(), expected.len());
    assert!(expected.iter().all(|hit| hits.contains(hit)));
    assert!(hits.iter().all(|hit| hit.label() == hit.place.as_slice()));
    clock.store(130, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 2, vec![
        adapter::Mutation::Erase(adapter::EraseUnits {
            units: hits.into_iter().map(|hit| hit.unit.bytes()).collect(), permit: [8; 32], hold: None,
        }),
    ]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(read_parked().await.is_empty());
    assert!(matches!(logs.database(child_id).head().await.unwrap().value, Head::Cold(_)));
}
