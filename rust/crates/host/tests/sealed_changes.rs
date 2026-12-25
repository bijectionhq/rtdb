#![recursion_limit = "256"]

mod fixtures;
#[path = "flight_support/multi.rs"]
mod serving_fixture;

use rtdb_value::coord::HOME_OWNER;
use rtdb_trust::rights::{Right, RightSet};
use rtdb_value::labels::DecisionVisibility;
use std::sync::{Arc, atomic::{AtomicI64, Ordering}};

use bytes::Bytes;
use logkeeper_contract::{Head, Lsn};
use rtdb_adapter_server::protocol::{
    proto::{
        self, Empty,
        refusal::{BasisRetired, Reason, RetiredCause},
        row_event::Event,
    },
    seal_evidence::decode,
};
use rtdb_adapter_server::cell::heads::route::{BoundHeads, NodeHeads};
use rtdb_adapter_server::protocol::proto::refusal::cursor_expired::End;
use rtdb_adapter_server::verbs;
use rtdb_auth::{
    AuthConfig, Authenticator, Method, MethodRule, PasswordHash,
    Principal,
};
use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::{PoolLogs, head_access::{AdmittedDatabase, HeadAccess}};
use rtdb_cell_due::due_store::DueStore;
use rtdb_fold_persisted::{meta::{DEFAULT_HISTORY_WINDOW}, durable_roots::ForkCut};
use rtdb_history::writer_evidence::VerifiedSeal;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_log::terminal_register::{ScopedTerminalRecord, TerminalRecord, TerminalRegisters, cas_at};
use rtdb_store::register::{CasOutcome, Cell, Db, Pool};
use fixtures::{hosted_cell::HostedCell, sealed::{CellLogs, cut_views, register_database, sealed_changes_reader, seal_with_hold}};
use rtdb_typed::{submit as adapter, model::{ColumnDef, ColumnType, TableDef, TableName, Value}};
use rtdb_reclaim_ledger::collection::CollectionRecords;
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

    let password = rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap());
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
    let channel = running.server.channel().await;
    (running, rtdb_adapter_api::DataClient::new(channel))
}

fn directory_request<T>(user: &str, message: T) -> tonic::Request<T> {
    use base64::Engine;
    let mut request = tonic::Request::new(message);
    let basic = base64::engine::general_purpose::STANDARD.encode(format!("{user}:secret"));
    request.metadata_mut().insert("authorization", format!("Basic {basic}").parse().unwrap());
    request
}

async fn reader(grants: &[&str]) -> Arc<Principal> {
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let auth = Authenticator::open(
        AuthConfig::UserList {
            users: [("reader".into(), rtdb_auth::LocalAccount::new(PasswordHash::bcrypt("secret").unwrap(), rtdb_auth::AccountIncarnation::new([1; 16]).unwrap()))].into(),
            rules: vec![MethodRule::any(Method::Password)],
            grants: [(
                "reader".into(),
                grants.iter().map(|name| (name.to_string(), rtdb_auth::PolicyGrant::rights(rights))).collect(),
            )]
            .into(),
        },
        MemoryBudget::new(1 << 20),
        rtdb_effects::system::monotonic(),
        None,
    )
    .await
    .unwrap();
    auth.verify_password("reader", "secret").await.unwrap()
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
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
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
    adapter::Mutation::Delete { table: table(), place: PLACE.to_vec(), id: id.to_vec(), units: Default::default() }
}

fn erase(unit: &[u8]) -> adapter::Mutation {
    adapter::Mutation::Erase(adapter::EraseUnits { units: [unit.to_vec()].into(), permit: [5; 32], hold: None, requested_at: None })
}

/// Each event of the page as (position, id, kind).
fn events(page: &proto::RowChangePage) -> Vec<(u64, Vec<u8>, &'static str)> {
    page.groups.iter().flat_map(|group| group.events.iter().map(move |event| {
        assert_eq!(event.place.as_ref(), if matches!(event.event, Some(Event::Schema(_) | Event::ErasedAddress(_))) { &[][..] } else { PLACE });
        let kind = match event.event {
            Some(Event::Put(_)) => "put",
            Some(Event::Delete(_)) => "delete",
            Some(Event::Erased(_)) => "erased",
            Some(Event::ErasedRange(_)) => "erased_range",
            Some(Event::ErasedAddress(_)) => "erased_address",
            Some(Event::Touched(_)) => "touched",
            Some(Event::Schema(_)) => "schema",
            Some(Event::InstantSeries(_)) => "instant_series",
            None => "none",
        };
        (group.at.unwrap(), event.id.to_vec(), kind)
    })).collect()
}

async fn sealed_changes(
    heads: &BoundHeads,
    request: proto::SealedChangesRequest,
) -> std::result::Result<proto::RowChangePage, Reason> {
    use proto::sealed_changes_reply::Outcome;
    match verbs::sealed_changes(heads, request).await.unwrap().reply().outcome.clone().unwrap() {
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
    match verbs::sealed_read(heads, request, &rtdb_typed::read::ReadReport::default()).await.unwrap().reply().outcome.clone().unwrap() {
        Outcome::Page(page) => Ok(page),
        Outcome::Refusal(refusal) => Err(refusal.reason.unwrap()),
    }
}

fn sealed_request(db: Db, after: u64, through: Option<u64>, limit_groups: u32) -> proto::SealedChangesRequest {
    proto::SealedChangesRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        after,
        until: Some(proto::sealed_changes_request::Until::of(through)),
        limit_groups,
        interests: vec![proto::Interest {
            id: Some(1),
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
    assert_eq!(through.position, Some(expected_cut));
    let sealed = page.sealed.as_ref().expect("positive-position page carries Exact seal");
    assert_eq!(sealed.kind, i32::from(proto::SealKind::Exact));
    assert!(!sealed.genesis.is_empty(), "Exact seal inlines segment genesis");
    let (genesis, seal) = decode(sealed, None).expect("Exact seal decodes with inline genesis");
    let seal = seal.expect("Exact seal carries a batch seal");
    VerifiedSeal::verify(&genesis, &seal).expect("Exact seal verifies cryptographically");
    assert!(seal.holds(Lsn(expected_cut)), "Exact seal holds the page cut");
    rtdb_adapter_server::protocol::fields::sealed_at(Some(sealed), page.frame.as_ref(), through).expect("the page's own frame is under the seal");
    assert!(page.frame.is_some() && page.inherited.is_none());
}

#[tokio::test]
async fn remote_idle_beacon_requires_an_eligible_checked_archive_and_an_advanced_reply() {
    use rtdb_cell::head_access::IdleBeacon;
    use rtdb_value::coord::{DatabaseId, Version};
    use rtdb_writer::writer::IdleMark;
    use std::sync::Mutex;

    struct Beacon {
        response: Option<IdleMark>,
        requests: Mutex<Vec<(DatabaseId, Version)>>,
    }

    #[async_trait::async_trait]
    impl IdleBeacon for Beacon {
        async fn request(&self, database: DatabaseId, through: Version) -> Result<Option<IdleMark>> {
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
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(db).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap(),
            guards: vec![], ops: vec![define()], alternative: None, within: None,
        },
        None, DecisionVisibility::unrestricted(),
    ).await.unwrap();
    let at = receipt.basis.version();
    let through = Version(at.0 + 1);
    let access = HeadAccess::new(DueStore::in_memory(), Arc::new(CellLogs(cell.logs().clone())), None, Cell::new("cell"));
    let reader = || sealed_changes_reader(&cell);
    let passive = access.open_owner_archive(&reader(), "pool", AdmittedDatabase::unasked(database)).await.unwrap();
    assert!(!access.advance_idle_owner_time("pool", &passive, at, through).await.unwrap());

    for (response, advanced) in [(None, false), (Some(at), false), (Some(through), true)] {
        let response = response.map(|at| IdleMark { at, time: Timestamp(100) });
        let beacon = Arc::new(Beacon { response, requests: Mutex::default() });
        let reader = reader().with_idle_beacon(beacon.clone());
        let archive = access.open_owner_archive(&reader, "pool", AdmittedDatabase::unasked(database)).await.unwrap();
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
    use rtdb_history::certificate::Selection;
    use rtdb_domain::cell::CellRange;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    }).with_scoped_heads();
    let registers = DueStore::in_memory();
    let db = Db(Uuid::from_u128(0x4e31));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database = *db.0.as_bytes();
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(database)).bytes();
    let submit = |retry, ops| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { fence_lineage: None, blinding: None, database_id, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), guards: vec![], ops, alternative: None, within: None },
        None, DecisionVisibility::unrestricted(),
    );
    let after = submit(1, vec![define()]).await.unwrap().0.basis.position();
    clock.store(120, Ordering::SeqCst);
    let receipt = submit(2, vec![put(b"one", b"value", b"unit-one")]).await.unwrap().0;
    let through = receipt.basis.position();
    let oid = writer.confirmed_head().await.unwrap().snapshot().table_entry(&table().table_ref()).unwrap().oid;
    let parked = writer.park_cold().await.unwrap();
    assert!(matches!(writer.seal_parked(parked).await.unwrap().value, logkeeper_contract::Head::Cold(_)));
    drop(writer);

    let logs = Arc::new(CellLogs(cell.logs().clone()));
    cell.logs().set_time(125);
    seal_with_hold(&logs, &registers, "orders", db, Db(Uuid::from_u128(0x4e32)), None, Some(Timestamp(1_000))).await;
    let route = NodeHeads::new(HeadAccess::new(registers, logs, None, Cell::new("cell")), rtdb_host::database_runtime::install().frame_facts(), rtdb_adapter_server::cell::heads::collaborators::CellHeadsCollaborators {
        sealed_changes_reader: Some(sealed_changes_reader(&cell)), ..Default::default()
    });
    let authorized = route.bind(reader(&["orders"]).await, None);
    let mut request = sealed_request(db, after, Some(through), 10);
    request.owner_scope = Some(proto::OwnerScope {
        table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
        cells: Some(proto::CellWindow { start: Some(0), end: None }),
        owner_hint: Some(0),
    });
    let page = sealed_changes(&authorized, request).await.unwrap();
    assert_eq!(events(&page), [(through, b"one".to_vec(), "put")]);
    let selection = Selection { tables: vec![oid], windows: vec![CellRange::ALL] };
    let mut state = ClientState::default().with_keeper_verifier(cell.logs().observer(db.0).verifier.clone());
    let verified = verify_owner_change_page(&page, database, after, &selection, 0, &mut state).unwrap();
    assert_eq!(verified.window, CellRange::ALL);
    let progress = verified.owner_page.unwrap();
    assert_eq!((progress.owner, progress.epoch, verified.version, progress.time), (0, 0, through, Some(receipt.system_time)));

    let mut tampered = page.clone();
    tampered.owner_complete_through.as_mut().unwrap().time_micros = Some(receipt.system_time.0 + 1);
    assert!(verify_owner_change_page(&tampered, database, after, &selection, 0, &mut state).is_err());
}


/// A database whose log is read by the owner feed while it is parked.
struct ParkedOwner {
    cell: HostedCell,
    db: Db,
    heads: BoundHeads,
}

impl ParkedOwner {
    async fn new(id: u128) -> Self {
        let cell = HostedCell::new(Arc::new(|| Timestamp(100))).with_scoped_heads();
        let registers = DueStore::in_memory();
        let db = Db(Uuid::from_u128(id));
        register_database(&registers, "orders", db).await;
        cell.create(db.0).await;
        let logs = Arc::new(CellLogs(cell.logs().clone()));
        let route = NodeHeads::new(HeadAccess::new(registers, logs, None, Cell::new("cell")), rtdb_host::database_runtime::install().frame_facts(), rtdb_adapter_server::cell::heads::collaborators::CellHeadsCollaborators {
            sealed_changes_reader: Some(sealed_changes_reader(&cell)), ..Default::default()
        });
        let heads = route.bind(reader(&["orders"]).await, None);
        Self { cell, db, heads }
    }

    fn log(&self) -> rtdb_log::DatabaseLog { self.cell.logs().observer(self.db.0) }

    /// Commits `ops` and answers the version of the commit.
    async fn commit(&self, writer: &rtdb_writer::WriterHandle, retry: u8, ops: Vec<adapter::Mutation>) -> u64 {
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        writer.adapter_submit(epoch, [4; 32], adapter::Submit {
            fence_lineage: None, blinding: None,
            database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
            guards: vec![], ops, alternative: None, within: None,
        }, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position()
    }

    /// Parks as a cell does: seals the head cold, then drops the segment that the parked root covers.
    async fn park(&self, writer: rtdb_writer::WriterHandle) {
        let log = self.log();
        let Head::Hot { genesis, .. } = log.head().await.unwrap().value else { panic!("a serving writer's head is hot") };
        let segment = logkeeper_contract::SegmentRef::new(genesis);
        let parked = writer.park_cold().await.unwrap();
        let cold = writer.seal_parked(parked).await.unwrap();
        writer.drop_parked_history(&log, &segment, cold.value.checkpoint().unwrap()).await.unwrap();
    }

    /// Suspends the parked database and answers the log position of its fence.
    async fn suspend(&self) -> u64 {
        use rtdb_cell_records::standing::{Standing, SuspensionCut, SuspensionId, SuspensionParty};

        let log = self.log();
        let observed = log.observe_head().await.unwrap();
        let fence = observed.head.value.recorded().0;
        let standing = Standing::default().suspend_at(
            SuspensionId {
                database_id: self.db.0, writer_epoch: observed.writer_epoch.0, retry_key: b"restore".to_vec(),
                began_by: SuspensionParty::caller("owner"),
            },
            SuspensionCut { head_position: fence, cut_version: rtdb_value::coord::Version(fence), head_version: observed.head.version.0 + 1, time_micros: observed.cut.time_micros, frame_digest: observed.cut.frame_digest },
            None,
        ).unwrap();
        log.compare_control_annex(observed.head, standing.encode().unwrap()).await.unwrap();
        fence
    }

    /// Ends the suspension as a completed resume leaves it, and answers the epoch that it retired.
    async fn resume(&self) -> u64 {
        use rtdb_cell_records::standing::{Service, Standing};

        let log = self.log();
        let observed = log.observe_head().await.unwrap();
        let retired_through = observed.writer_epoch.0;
        let serving = Standing::Live { service: Service::Serving { retired_through, resumed: None }, quarantine: None, retired_move: None, unbound: false };
        log.compare_control_annex(observed.head, serving.encode().unwrap()).await.unwrap();
        retired_through
    }

    /// One page of every place of `table` after `after`, through the head.
    async fn page(&self, table: &str, after: u64, limit_groups: u32) -> std::result::Result<proto::RowChangePage, Reason> {
        let table = proto::Table { schema: "app".into(), name: table.into() };
        let mut request = sealed_request(self.db, after, None, limit_groups);
        request.interests = vec![proto::Interest {
            id: Some(1),
            target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(table.clone()), ..Default::default() })),
        }];
        request.owner_scope = Some(proto::OwnerScope {
            table: Some(table), cells: Some(proto::CellWindow { start: Some(0), end: None }), owner_hint: Some(0),
        });
        sealed_changes(&self.heads, request).await
    }

    /// Every event of `table` in `(after, through]`, read in pages of two commits. The last page ends at `through`.
    async fn list(&self, table: &str, mut after: u64, through: u64) -> Vec<(u64, Vec<u8>, &'static str)> {
        let mut listed = Vec::new();
        while after < through {
            let page = self.page(table, after, 2).await.unwrap();
            let end = page.through.as_ref().unwrap().position.unwrap();
            assert!(after < end && end <= through, "{after} {end} {through}");
            listed.extend(events(&page));
            after = end;
        }
        listed
    }
}

fn in_files(mutation: adapter::Mutation) -> adapter::Mutation {
    let table = TableName::new("app", "files").unwrap();
    match mutation {
        adapter::Mutation::Define(def) => adapter::Mutation::Define(TableDef { table, ..def }),
        adapter::Mutation::Put { row, .. } => adapter::Mutation::Put { table, row },
        other => panic!("not a definition or a put: {other:?}"),
    }
}

#[tokio::test]
async fn a_suspended_database_lists_every_tables_commits_through_its_fence_and_wakes_nothing() {
    let owner = ParkedOwner::new(0x5e01).await;
    let writer = owner.cell.writer(owner.db.0, 1).await;
    owner.commit(&writer, 1, vec![define(), in_files(define())]).await;
    let cut = owner.commit(&writer, 2, vec![put(b"old", b"o0", b"unit-old"), in_files(put(b"old", b"f0", b"unit-old-file"))]).await;
    let first = owner.commit(&writer, 3, vec![in_files(put(b"new", b"f1", b"unit-new-file"))]).await;
    let ended = owner.commit(&writer, 4, vec![delete(b"old")]).await;
    let again = owner.commit(&writer, 5, vec![put(b"old", b"o1", b"unit-old")]).await;
    let last = owner.commit(&writer, 6, vec![put(b"gone", b"private", b"unit-gone")]).await;
    owner.park(writer).await;

    let log = owner.log();
    let observed = log.observe_head().await.unwrap();
    log.raise_restorable_floor(observed, RestorableFloor { position: cut, time_micros: Some(100) }, Lsn(cut)).await.unwrap();
    let fence = owner.suspend().await;
    let suspended = log.head().await.unwrap();

    assert_eq!(owner.list("files", cut, last).await, [(first, b"new".to_vec(), "put")]);
    let rows = owner.list("rows", cut, last).await;
    assert_eq!(rows, [(ended, b"old".to_vec(), "delete"), (again, b"old".to_vec(), "put"), (last, b"gone".to_vec(), "put")]);

    // The row stood at the cut. Its put after the cut replaces nothing all the same, because the commit before it ended the row.
    let page = owner.page("rows", ended, 1).await.unwrap();
    assert_eq!(page.groups[0].events[0].replaced, i32::from(proto::Replaced::Nothing));

    let below = owner.page("rows", cut - 1, 2).await.unwrap_err();
    let Reason::CursorExpired(expired) = below else { panic!("expected a cursor below the floor: {below:?}") };
    let Some(End::Retired(floor)) = expired.end else { panic!("the history below the floor is gone: {expired:?}") };
    assert_eq!(floor.position, Some(cut));
    assert_eq!(sealed_changes(&owner.heads, sealed_request(owner.db, cut, None, 2)).await.err(), Some(Reason::NoDecision(Empty {})),
        "without an owner scope only an ended database is read");
    assert_eq!(log.head().await.unwrap(), suspended, "no read seats a writer or moves the head");

    // An erase is the one commit that a suspended database takes.
    let writer = fixtures::suspension::suspended(&owner.cell, owner.db.0, 2, fence).await;
    owner.cell.pass_writes();
    let erased = owner.commit(&writer, 7, vec![erase(b"unit-gone")]).await;
    owner.park(writer).await;
    assert!(erased > last);
    let rows = owner.list("rows", cut, erased).await;
    assert!(rows.iter().all(|(_, id, kind)| id != b"gone" || *kind != "put"), "no page shows an erased row: {rows:?}");
    assert!(rows.iter().any(|(at, _, kind)| *at == erased && kind.starts_with("erased")), "the erase is told at its own version: {rows:?}");
    for kept in [(ended, b"old".to_vec(), "delete"), (again, b"old".to_vec(), "put")] { assert!(rows.contains(&kept), "{rows:?}"); }
    let files = owner.list("files", cut, erased).await;
    assert!(files.contains(&(first, b"new".to_vec(), "put")), "{files:?}");

    // After a resume the same call goes on past the fence, and the end of its page says so.
    let retired = owner.resume().await;
    let writer = fixtures::suspension::successor(&owner.cell, owner.db.0, 3, retired).await;
    let later = owner.commit(&writer, 8, vec![put(b"later", b"l0", b"unit-later")]).await;
    owner.park(writer).await;
    let page = owner.page("rows", erased, 2).await.unwrap();
    assert_eq!(page.through.as_ref().unwrap().position.unwrap(), later);
    assert_eq!(events(&page), [(later, b"later".to_vec(), "put")]);
}

/// `RTDB.Read.FeedSum`: the rows that the events of a commit give, less the images that they replaced, are its change.
#[tokio::test]
async fn a_commit_that_writes_a_row_twice_or_ends_it_again_lists_each_write_with_what_it_replaced() {
    use rtdb_adapter_api::typed::changes::decode_images_untyped;

    let owner = ParkedOwner::new(0x5e02).await;
    let writer = owner.cell.writer(owner.db.0, 1).await;
    owner.commit(&writer, 1, vec![define()]).await;
    let cut = owner.commit(&writer, 2, vec![put(b"kept", b"k0", b"unit-kept")]).await;
    let brief = owner.commit(&writer, 3, vec![put(b"brief", b"b0", b"unit-brief"), delete(b"brief")]).await;
    let twice = owner.commit(&writer, 4, vec![put(b"kept", b"k1", b"unit-kept"), put(b"kept", b"k2", b"unit-kept")]).await;
    owner.park(writer).await;
    owner.suspend().await;

    let page = owner.page("rows", cut, 0).await.unwrap();
    let images = decode_images_untyped(&page.rows).unwrap();
    let value = |index: &u32| match &images[&table()][*index as usize].row.columns["value"] {
        Value::Binary(value) => value.clone(),
        other => panic!("not a binary value: {other:?}"),
    };
    let told = page.groups.iter().flat_map(|group| group.events.iter().map(move |event| {
        let put = match &event.event { Some(Event::Put(index)) => Some(value(index)), Some(Event::Delete(_)) => None, other => panic!("{other:?}") };
        (group.at.unwrap(), event.id.to_vec(), put, event.before.iter().map(value).collect::<Vec<_>>(), event.replaced)
    })).collect::<Vec<_>>();
    let (nothing, shown, unsaid) = (i32::from(proto::Replaced::Nothing), i32::from(proto::Replaced::Shown), i32::from(proto::Replaced::Unspecified));
    assert_eq!(told, [
        (brief, b"brief".to_vec(), Some(b"b0".to_vec()), vec![], nothing),
        (brief, b"brief".to_vec(), None, vec![b"b0".to_vec()], unsaid),
        (twice, b"kept".to_vec(), Some(b"k1".to_vec()), vec![b"k0".to_vec()], shown),
        (twice, b"kept".to_vec(), Some(b"k2".to_vec()), vec![b"k1".to_vec()], shown),
    ]);
}

#[tokio::test]
async fn sealed_changes_pages_exact_writes_within_hold_including_after_drop_and_refuses_outside_hold_or_floor() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    }).with_scoped_heads();
    let registers = DueStore::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        Cell::new("cell"),
    ), rtdb_host::database_runtime::install().frame_facts(), rtdb_adapter_server::cell::heads::collaborators::CellHeadsCollaborators {
        sealed_changes_reader: Some(sealed_changes_reader(&cell)), ..Default::default()
    });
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
        fence_lineage: None, blinding: None,
        database_id,
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };

    clock.store(105, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(1, 105, vec![define()]), None, DecisionVisibility::unrestricted()).await.unwrap();

    clock.store(110, Ordering::SeqCst);
    let floor_pos = writer.adapter_submit(epoch, [4; 32], submit(2, 110, vec![put(b"floor", b"f0", b"unit-floor")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(120, Ordering::SeqCst);
    let _erased_put = writer.adapter_submit(epoch, [4; 32], submit(3, 120, vec![put(b"erased", b"pii", b"unit-erased")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(130, Ordering::SeqCst);
    let receipt_put = writer.adapter_submit(epoch, [4; 32], submit(4, 130, vec![put(b"receipt", b"v1", b"unit-receipt")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(140, Ordering::SeqCst);
    let receipt_del = writer.adapter_submit(epoch, [4; 32], submit(5, 140, vec![delete(b"receipt")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(150, Ordering::SeqCst);
    let tail_put = writer.adapter_submit(epoch, [4; 32], submit(6, 150, vec![put(b"tail", b"v2", b"unit-tail")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(160, Ordering::SeqCst);
    cell.pass_writes();
    let erase_pos = writer.adapter_submit(epoch, [4; 32], submit(7, 160, vec![erase(b"unit-erased")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    let parked = writer.park_cold().await.unwrap();
    assert!(matches!(writer.seal_parked(parked).await.unwrap().value, logkeeper_contract::Head::Cold(_)));
    drop(writer);

    let retain_until = Timestamp(1_000_000_000);
    cell.logs().set_time(500_000_000);
    let end = seal_with_hold(
        &logs,
        &registers,
        "orders",
        db,
        successor,
        Some((floor_pos, 110)),
        Some(retain_until),
    ).await;
    let terminal = erase_pos;
    assert!(end > terminal, "Parking adds log records after the terminal row change");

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
    let cell_id = Cell::new("cell");
    let sealed = registers.directory().shared().terminals().terminal(&cell_id, db).await.unwrap().unwrap();
    let TerminalRecord::Sealed(decision) = sealed.value.record else { panic!("expected a sealed fixture"); };
    let dropped = ScopedTerminalRecord { record: TerminalRecord::Dropped(decision), ..sealed.value };
    let key = TerminalRegisters::terminal_key(&cell_id, db).unwrap();
    assert!(matches!(cas_at(registers.directory().shared().objects(), &key, Some(&sealed.tag), &dropped, 6).await.unwrap(), CasOutcome::Applied(_)));
    let after_drop = sealed_changes(&authorized, sealed_request(db, floor_pos, None, 1)).await.unwrap();
    assert_exact_seal(&after_drop, receipt_put);
    assert_eq!(events(&after_drop), [(receipt_put, b"receipt".to_vec(), "put")]);

    // Refusals: below pinned floor (including cursor 0), above terminal, writer_epoch, unauthorized, live db.
    for below in [0, floor_pos - 1] {
        let err = sealed_changes(&authorized, sealed_request(db, below, None, 1)).await.err();
        let Some(Reason::CursorExpired(expired)) = err else {
            panic!("expected CursorExpired for after={below}, got {err:?}");
        };
        let Some(End::Retired(floor)) = expired.end else { panic!("the history below the floor is gone: {expired:?}") };
        assert_eq!(floor.position, Some(floor_pos));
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
    CollectionRecords::new(cell.store().as_ref()).write_tombstone(db.0, None, rtdb_reclaim_ledger::collection::DisposalEnd::Unborn).await.unwrap();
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
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };
    let (older, _) = writer.adapter_submit(epoch, [4; 32], submit(1, vec![define()]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    clock.store(200, Ordering::SeqCst);
    let (newer, _) = writer.adapter_submit(epoch, [4; 32], submit(2, vec![put(b"kept", b"v", b"unit-kept")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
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
        assert_eq!(bounded(at, min_cut).await.err().unwrap().code, rtdb_fold_persisted::errors::CUT_RETIRED);
    }
    assert_eq!(
        attachment.query().admit(rtdb_database::read_selector::ReadSelector::exact(older.basis), Timestamp(200), &cancellation).await.err().unwrap().code,
        rtdb_fold_persisted::errors::CUT_RETIRED,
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
    }).with_scoped_heads();
    let registers = DueStore::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        Cell::new("cell"),
    ), rtdb_host::database_runtime::install().frame_facts(), rtdb_adapter_server::cell::heads::collaborators::CellHeadsCollaborators {
        sealed_changes_reader: Some(sealed_changes_reader(&cell)), ..Default::default()
    });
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
        fence_lineage: None, blinding: None,
        database_id: parent_database_id,
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };
    parent.adapter_submit(parent_epoch, [4; 32], parent_submit(1, vec![define()]), None, DecisionVisibility::unrestricted()).await.unwrap();
    let (fork_at, fork_root) = parent.retained_root(None).await.unwrap();
    cell.logs().bear_fork(child_db.0, parent_db.0, fork_at, fork_root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();

    let child = cell.writer(child_db.0, 2).await;
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    let child_database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(child.database_id())).bytes();
    let submit = |retry: u8, _micros: i64, ops| adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: child_database_id,
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    };

    clock.store(210, Ordering::SeqCst);
    let post_erased_pos = child.adapter_submit(child_epoch, [4; 32], submit(2, 210, vec![put(b"post_erased", b"secret", b"unit-post")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    clock.store(220, Ordering::SeqCst);
    let kept_pos = child.adapter_submit(child_epoch, [4; 32], submit(3, 220, vec![put(b"child_kept", b"ok", b"unit-kept")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    let parked = child.park_cold().await.unwrap();
    assert!(matches!(child.seal_parked(parked).await.unwrap().value, logkeeper_contract::Head::Cold(_)));
    drop(child);

    let follower = Arc::new(DatabaseHandle::follow(std::sync::Arc::new(cell.reader(child_db.0).await)).await.unwrap());
    let stale = follower.follower_head().unwrap();
    let held = InflightBasis::of(&stale);
    let attachment = Attachment::new(rtdb_database::serving::HostedDatabase::new(Arc::clone(&follower), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
    let feed = attachment.placed().adapter_feed_family_basis().await.unwrap().unwrap();
    assert!(attachment.placed().adapter_clear_feed(Some(&feed), ()).await.unwrap().is_some());
    let cancellation = CancellationToken::new();
    let query = rtdb_adapter_api::typed::queries(&count_at(child_db, post_erased_pos).queries).unwrap().remove(0).query;
    let until = rtdb_effects::system::monotonic().now().saturating_add(std::time::Duration::from_secs(10));
    let bounded = |at, min_cut| {
        let ReadConsistency::Bounded(read) = ReadConsistency::of(None, at, min_cut) else { panic!("expected bounded read") };
        attachment.placed().adapter_read_replica(vec![query.clone()], read, until, AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancellation, false)
    };
    let rtdb_database::serving::CommittedRead { rows, delivery, .. } = bounded(Some(post_erased_pos), None).await.unwrap();
    assert_eq!(rows.answers[0].answer, Answer::Count(1));

    clock.store(300, Ordering::SeqCst);
    cell.pass_writes();
    parent.adapter_submit(parent_epoch, [4; 32], parent_submit(4, vec![erase(b"unit-post")]), None, DecisionVisibility::unrestricted())
        .await.unwrap();
    let watch = rtdb_database::read_progress::FeedWatch::default();
    let reached = attachment.placed().adapter_wait_applied(
        stale.cut().basis.position(), None, None, Some(stale.cut().system_time), &watch, None, &cancellation,
    ).await.unwrap();
    assert!(matches!(reached, FeedAdvance::Applied));
    let advanced = attachment.placed().adapter_wait_applied(
        stale.cut().basis.position(), None, None, Some(stale.cut().system_time), &watch, Some(&feed), &cancellation,
    ).await.unwrap();
    assert!(matches!(advanced, FeedAdvance::FamilyMaskAdvanced));
    assert!(attachment.placed().adapter_clear_feed(Some(&feed), ()).await.unwrap().is_none(), "a page read before the ancestor's erase never clears");
    assert_eq!(bounded(Some(post_erased_pos), None).await.unwrap().rows.answers[0].answer, Answer::Count(0));
    assert_eq!(bounded(None, Some(post_erased_pos)).await.unwrap().rows.answers[0].answer, Answer::Count(1));
    assert_eq!(follower.follower_head().unwrap().cut(), stale.cut());

    let child = Arc::new(cell.writer(child_db.0, 3).await);
    let live = rtdb_database::serving::HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&child))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let (fresh, _) = live.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None,
        &rtdb_value::labels::ReaderScope::Unrestricted, &cancellation, false).await.unwrap();
    assert_eq!(fresh.answers[0].answer, Answer::Count(1));
    assert_eq!(follower.follower_head().unwrap().cut(), stale.cut());
    assert_eq!(bounded(Some(post_erased_pos), None).await.unwrap().rows.answers[0].answer, Answer::Count(0));
    assert_eq!(bounded(None, Some(post_erased_pos)).await.unwrap().rows.answers[0].answer, Answer::Count(1));
    assert_eq!(follower.check_erased_since(&held).await.unwrap_err().code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    assert!(delivery.grant(&cancellation).await.is_err());
    drop(live);
    let parked = child.park_cold().await.unwrap();
    assert!(matches!(child.seal_parked(parked).await.unwrap().value, Head::Cold(_)));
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
    cell.pass_writes();
    let erased = parent.adapter_submit(parent_epoch, [4; 32], parent_submit(5, vec![erase(b"unit-kept")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis;
    let parent = DatabaseHandle::open(Arc::new(parent));
    let head = parent.applied_head().await.unwrap();
    assert!(matches!(parent.erase_status(erased, &head).await.unwrap(),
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
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(*db.0.as_bytes())).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), guards: vec![], ops, alternative: None, within: None,
    };
    root.adapter_submit(root_epoch, [4; 32], submit(parent, 1, vec![define()]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    let (fork_at, fork_root) = root.retained_root(None).await.unwrap();
    cell.logs().bear_fork(child.0, parent.0, fork_at, fork_root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();
    let member = Arc::new(cell.writer(child.0, 2).await);
    let member_epoch = member.adapter_writer().await.unwrap().epoch;
    clock.store(200, Ordering::SeqCst);
    let pos = member.adapter_submit(member_epoch, [4; 32], submit(child, 2, vec![put(b"own", b"secret", b"unit-own")]),
        None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();

    let handle = Arc::new(DatabaseHandle::open(member));
    let serving = HostedDatabase::new(Arc::clone(&handle), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let cancellation = CancellationToken::new();
    let query = rtdb_adapter_api::typed::queries(&count_at(child, pos).queries).unwrap().remove(0).query;
    let read = || serving.adapter_read_speculative(vec![query.clone()], None, None, &ReaderScope::Unrestricted, &cancellation, false);
    let (before, held, generation, position) = read().await.unwrap();
    assert_eq!(before.answers[0].answer, Answer::Count(1));

    clock.store(300, Ordering::SeqCst);
    cell.pass_writes();
    root.adapter_submit(root_epoch, [4; 32], submit(parent, 3, vec![erase(b"unit-own")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();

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
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId(*db.0.as_bytes())).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), guards: vec![], ops, alternative: None, within: None,
    };
    writer.adapter_submit(epoch, [4; 32], submit(1, vec![define()]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    let serving = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&writer))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let cancellation = CancellationToken::new();
    let capture = || serving.adapter_read_speculative(vec![], None, None, &ReaderScope::Unrestricted, &cancellation, false);
    let (_, held, generation, older) = capture().await.unwrap();

    clock.store(200, Ordering::SeqCst);
    let (newer, _) = writer.adapter_submit(epoch, [4; 32], submit(2, vec![put(b"new", b"v", b"unit-new")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    let floor = newer.basis.position();
    assert!(older < floor);
    assert_eq!(writer.speculative_head(Some(epoch), None).await.unwrap().1, generation);
    let log = cell.logs().observer(db.0);
    log.raise_restorable_floor(log.observe_head().await.unwrap(), RestorableFloor {
        position: floor, time_micros: Some(newer.system_time.0),
    }, logkeeper_contract::Lsn(floor)).await.unwrap();

    assert_eq!(held.grant(&cancellation).await.err().unwrap().code, rtdb_fold_persisted::errors::CUT_RETIRED);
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
    let registers = DueStore::in_memory();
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
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![8; 16]).unwrap(), guards: vec![], alternative: None,
        ops: vec![
            define(), adapter::Mutation::DefineGoverned { def, visibility: Visibility { column: "value".into() } },
            put(b"public", b"visible", b"public-unit"), hidden,
        ],
    }, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.park().await.unwrap();
    drop(writer);

    let pool = Pool::new("pool");
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let current = logs.of(&pool).await.unwrap().database(db.0).head().await.unwrap().version.0;
    let runtime = rtdb_host::database_runtime::install();
    let heads = NodeHeads::new(HeadAccess::new(registers, logs, None, Cell::new("cell")), runtime.frame_facts(), Default::default());
    let grant = rtdb_auth::PolicyGrant::scoped(RightSet::only(Right::Read), LabelScope::default());
    let (running, mut client) = serve_directory(heads, &[
        ("reader", grant), ("footprints", rtdb_auth::PolicyGrant::rights(RightSet::only(Right::ReadFootprint))),
    ]).await;
    let id = Bytes::copy_from_slice(db.0.as_bytes());
    let absent = Bytes::copy_from_slice(Uuid::from_u128(999).as_bytes());
    let expected = proto::Refusal::new(Reason::Unauthorized(Default::default()), proto::RefusalEffect::NotApplied);
    let reply = client.logical_census(directory_request("reader", proto::LogicalCensusRequest {
        databases: [id.clone(), absent].into_iter().map(|database_id| proto::LogicalCensusQuery {
            database_id, expected_head_version: Some(current), final_at_micros: None,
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
    assert_eq!(reply.outcome, Some(proto::restorable_floors_reply::Outcome::Refusal(expected.clone())));

    // The right is judged before the id: only a caller that has it learns that an id is malformed.
    let malformed = Bytes::from_static(b"fifteen bytes..");
    let census = || proto::LogicalCensusRequest {
        databases: vec![proto::LogicalCensusQuery { database_id: malformed.clone(), expected_head_version: Some(0), final_at_micros: None }],
    };
    let retained = || proto::RetainedFloorRequest { database_id: malformed.clone() };
    let restorable = || proto::RestorableFloorsRequest { database_id: malformed.clone() };
    let reply = client.logical_census(directory_request("reader", census())).await.unwrap().into_inner();
    let Some(proto::logical_census_reply::Outcome::Read(censuses)) = reply.outcome else { panic!("{reply:?}") };
    assert_eq!(censuses.databases, [proto::LogicalCensusEntry {
        database_id: malformed.clone(), outcome: Some(proto::logical_census_entry::Outcome::Refusal(expected.clone())),
    }]);
    let reply = client.retained_floor(directory_request("reader", retained())).await.unwrap().into_inner();
    assert_eq!(reply.outcome, Some(proto::retained_floor_reply::Outcome::Refusal(expected.clone())));
    let reply = client.restorable_floors(directory_request("reader", restorable())).await.unwrap().into_inner();
    assert_eq!(reply.outcome, Some(proto::restorable_floors_reply::Outcome::Refusal(expected)));
    for refused in [
        client.logical_census(directory_request("footprints", census())).await.unwrap_err(),
        client.retained_floor(directory_request("footprints", retained())).await.unwrap_err(),
        client.restorable_floors(directory_request("footprints", restorable())).await.unwrap_err(),
    ] {
        assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    }
    running.stop().await;
}

/// A history that owes each lane one change.
struct OwesEachLane;

#[async_trait::async_trait]
impl rtdb_row_deadlines::LaneHistory for OwesEachLane {
    async fn newest_work(
        &self, _: &rtdb_typed::changes::KeySelector, lane: &rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>, _: rtdb_value::coord::Version,
    ) -> rtdb_value::error::Result<Option<rtdb_typed::changes::lanes::LaneWork<rtdb_typed::changes::WriterChangeCursor>>> {
        let hash = lane.range().start();
        let receipt = if hash == 0 { [3; 32] } else { [4; 32] };
        Ok(Some(rtdb_typed::changes::lanes::LaneWork::Change(hash, rtdb_typed::changes::WriterChangeCursor::event(rtdb_value::coord::Version(1), receipt))))
    }
}

#[tokio::test]
async fn reaction_debt_observes_the_armed_successor_at_the_conversion_root() {
    use std::collections::BTreeMap;

    use proto::reaction_debt_reply::Outcome;
    use rtdb_row_deadlines::{DueTarget, RowDeadlineIndex};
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
    let registers = DueStore::in_memory();
    let db = Db(Uuid::from_u128(25));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let (receipt, _) = writer.adapter_submit(epoch, [4; 32], adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![8; 16]).unwrap(), guards: vec![], alternative: None, ops: vec![define()],
    }, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.park().await.unwrap();
    drop(writer);

    let pool = Pool::new("pool");
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let log = logs.of(&pool).await.unwrap().database(db.0);
    let memory = MemoryBudget::new(1 << 20);
    let index = RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db)
        .with_lineage(&rtdb_keys::memory::lineage_keys());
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
    let heads = NodeHeads::new(HeadAccess::new(registers.clone(), logs, None, Cell::new("cell")), runtime.frame_facts(), rtdb_adapter_server::cell::heads::collaborators::CellHeadsCollaborators {
        sealed_changes_reader: Some(sealed_changes_reader(&cell)), ..Default::default()
    });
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
    assert_eq!((empty.armed, empty.fired, empty.earliest_armed_at_micros), (Some(0), Some(0), None));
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
    assert_eq!((pending.armed, pending.fired, pending.earliest_armed_at_micros), (Some(0), Some(1), None));
    assert_eq!(pending.slots_root, roots.slots.map(|root| Bytes::copy_from_slice(&root)));

    let firing = ReactionFiring::new(old.row().table.clone(), &old.row().row_key, event).unwrap();
    let converted = index.stage_reaction_conversion(roots, &firing, Version(2), DueTarget::Unsharded, &OwesEachLane).await.unwrap().unwrap();
    assert!(converted.roots.fired.is_none());
    let observed = log.compare_row_deadline_roots(observed, converted.roots).await.unwrap();
    let successor = observe(&mut client, &request).await;
    assert_eq!((successor.armed, successor.fired, successor.earliest_armed_at_micros), (Some(2), Some(0), Some(0)));
    assert_eq!(successor.through, pending.through);
    assert_eq!(successor.slots_root, converted.roots.slots.map(|root| Bytes::copy_from_slice(&root)));
    assert_ne!(successor.slots_root, pending.slots_root);
    let timer = &converted.armed[0];
    let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
    let (mixed, _) = index.stage_fire(converted.roots, row, REACTION_PURPOSE, timer.event_id, 100)
        .await.unwrap().unwrap();
    log.compare_row_deadline_roots(observed, mixed).await.unwrap();
    let mixed = observe(&mut client, &request).await;
    assert_eq!((mixed.armed, mixed.fired, mixed.earliest_armed_at_micros), (Some(1), Some(1), Some(0)));
    running.stop().await;
}


#[tokio::test]
async fn sealed_changes_refuses_undone_after_and_through_positions() {
    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    }).with_scoped_heads();
    let registers = DueStore::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let heads = NodeHeads::new(HeadAccess::new(
        registers.clone(),
        Arc::clone(&logs) as Arc<dyn PoolLogs>,
        None,
        Cell::new("cell"),
    ), rtdb_host::database_runtime::install().frame_facts(), rtdb_adapter_server::cell::heads::collaborators::CellHeadsCollaborators {
        sealed_changes_reader: Some(sealed_changes_reader(&cell)), ..Default::default()
    });
    let route = heads;

    let db = Db(Uuid::from_u128(51));
    let successor = Db(Uuid::from_u128(52));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;

    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, _micros: i64, value: &'static [u8]| adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id,
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![],
        ops: match retry {
            0 => vec![define(), put(b"gone", b"private", b"unit-gone")],
            4 => vec![erase(b"unit-gone")],
            _ => vec![put(b"k", value, b"unit-key")],
        },
        alternative: None,
        within: None,
    };

    clock.store(105, Ordering::SeqCst);
    cell.logs().set_time(105);
    let (definition, _) = writer.adapter_submit(epoch, [4; 32], submit(0, 105, b""),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    let floor_pos = definition.basis.position();

    clock.store(110, Ordering::SeqCst);
    cell.logs().set_time(110);
    let (cap_receipt, _) = writer.adapter_submit(epoch, [4; 32], submit(1, 110, b"v1"), None, DecisionVisibility::unrestricted()).await.unwrap();
    let (cap_pos, cap_time) = (cap_receipt.basis.position(), cap_receipt.system_time);
    writer.flush().await.unwrap();

    clock.store(120, Ordering::SeqCst);
    cell.logs().set_time(120);
    let (undone_receipt, _) = writer.adapter_submit(epoch, [4; 32], submit(2, 120, b"v2"), None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(cap_time < undone_receipt.system_time);
    let undone_pos = undone_receipt.basis.position();
    clock.store(125, Ordering::SeqCst);
    cell.logs().set_time(125);
    cell.pass_writes();
    writer.adapter_submit(epoch, [4; 32], submit(4, 125, b""), None, DecisionVisibility::unrestricted()).await.unwrap();
    writer.flush().await.unwrap();

    writer.restore_to(cap_time).await.unwrap();
    let marker = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
    assert!(cap_pos < undone_pos && undone_pos < marker);

    clock.store(150, Ordering::SeqCst);
    cell.logs().reach_interval(150, 150);
    let after_restore = writer.adapter_submit(epoch, [4; 32], submit(3, 150, b"v3"), None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();
    let parked = writer.park_cold().await.unwrap();
    assert!(matches!(writer.seal_parked(parked).await.unwrap().value, Head::Cold(_)));
    drop(writer);

    let retain_until = Timestamp(1_000_000_000);
    cell.logs().set_time(500_000_000);
    let terminal = seal_with_hold(&logs, &registers, "orders", db, successor, None, Some(retain_until)).await;
    assert!(terminal >= after_restore);

    let authorized = route.bind(reader(&["orders"]).await, None);
    let expected = Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: Some(marker), time_micros: Some(cap_time.0) }),
        cap: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: Some(cap_pos), time_micros: Some(cap_time.0) }),
    });
    assert_eq!(sealed_changes(&authorized, sealed_request(db, undone_pos, None, 10)).await.err(), Some(expected.clone()));
    assert_eq!(sealed_changes(&authorized, sealed_request(db, 0, Some(undone_pos), 10)).await.err(), Some(expected));

    let below_floor = sealed_changes(&authorized, sealed_request(db, 0, Some(cap_pos), 10)).await.unwrap_err();
    let Reason::CursorExpired(expired) = below_floor else { panic!("expected a retired cursor: {below_floor:?}") };
    assert_eq!(expired.end, Some(End::Retired(proto::Cut {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: Some(floor_pos), time_micros: Some(definition.system_time.0),
    })));
    let at_cap = sealed_changes(&authorized, sealed_request(db, floor_pos, Some(cap_pos), 10)).await.unwrap();
    assert_exact_seal(&at_cap, cap_pos);
    assert_eq!(events(&at_cap).last(), Some(&(cap_pos, b"k".to_vec(), "put")));

    // The restore undid the batch of the erase and not the erase, which no page after the marker tells of.
    let over_the_erase = sealed_changes(&authorized, sealed_request(db, cap_pos, None, 10)).await.unwrap_err();
    let Reason::CursorExpired(expired) = over_the_erase else { panic!("the reader may hold the erased row: {over_the_erase:?}") };
    assert!(matches!(expired.end, Some(End::Cut(_))), "the history stands: {expired:?}");
    let Some(proto::refusal::cursor_expired::Restores::LastRestore(restore)) = expired.restores else { panic!("the refusal names the restore") };
    assert_eq!((restore.cap, restore.at), (Some(cap_pos), Some(marker)));
}

fn count_at(db: Db, at: u64) -> proto::SealedReadRequest {
    proto::SealedReadRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()),
        at: Some(at),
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
        require_audit_proof: false,
        report_work: true,
        max_page_bytes: None,
    }
}

fn counted(page: &proto::ReadPage) -> u64 {
    match page.answers[0].answer {
        Some(proto::answer::Answer::Count(count)) => count,
        ref other => panic!("expected a count, got {other:?}"),
    }
}


#[tokio::test]
async fn bitemporal_place_census_keeps_ended_and_boundary_puts_but_excludes_future_puts() {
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
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId::from(database)).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![], ops, alternative: None, within: None,
    };
    let temporal = |place: &[u8], from, to| {
        let adapter::Mutation::Put { table, mut row } = put(place, b"value", &[b"unit-", place].concat()) else { unreachable!() };
        row.place = place.to_vec();
        row.valid_from = Some(adapter::Instant::At(from));
        row.valid_to = Some(adapter::Instant::At(to));
        adapter::Mutation::Put { table, row }
    };
    let adapter::Mutation::Define(mut definition) = define() else { unreachable!() };
    definition.valid_mode = (true).into();
    let ops = vec![
        adapter::Mutation::Define(definition),
        temporal(b"ended", 1, 10),
        temporal(b"boundary", 200, 300),
        temporal(b"future", 201, 300),
    ];
    let (receipt, _) = parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 1, ops),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })), "{:?}", receipt.adapter);
    assert!(receipt.system_time > Timestamp(200));
    let (at, root) = parent.retained_root(None).await.unwrap();
    let cut = ForkCut::Exact {
        position: receipt.basis.position(), time: receipt.system_time, cap: None, valid_time: Some(Timestamp(200)),
    };
    cell.logs().bear_fork(child_id, parent_id, at, root, cut, DEFAULT_HISTORY_WINDOW).await.unwrap();
    clock.store(120, Ordering::SeqCst);
    let child = Arc::new(cell.writer(child_id, 2).await);
    let driver = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&child))), Arc::clone(&cell.memory))
        .with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let request = || Request { table: table(), start: Start::Head, limit: NonZeroUsize::new(16).unwrap(), hold: None };
    let report = rtdb_typed::read::ReadReport::default();
    let (answer, _) = driver.place_census(request(), &ReaderScope::Unrestricted, &CancellationToken::new(), &report).await.unwrap();
    assert_eq!(answer.page.places, [b"boundary".to_vec(), b"ended".to_vec()], "root {at}, receipt {:?} at {:?}", receipt.basis, receipt.system_time);
    let epoch = child.adapter_writer().await.unwrap().epoch;
    let (own, _) = child.adapter_submit(epoch, [4; 32], batch(child_id, 2, vec![temporal(b"own", 201, 300)]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(own.adapter, Some(adapter::Evidence::Applied { .. })), "{:?}, parent {:?} at {:?}, root {at}", own.adapter, receipt.basis, receipt.system_time);
    let report = rtdb_typed::read::ReadReport::default();
    let (answer, _) = driver.place_census(request(), &ReaderScope::Unrestricted, &CancellationToken::new(), &report).await.unwrap();
    assert_eq!(answer.page.places, [b"boundary".to_vec(), b"ended".to_vec(), b"own".to_vec()]);
    assert!(matches!(answer.page.next, Next::Witness(_)));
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
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId::from(database)).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![], ops, alternative: None, within: None,
    };
    let at_place = |id: &[u8], place: &[u8], unit: &[u8]| {
        let adapter::Mutation::Put { table, mut row } = put(id, b"value", unit) else { unreachable!() };
        row.place = place.to_vec();
        adapter::Mutation::Put { table, row }
    };
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 1, vec![define(), put(b"inherited", b"old", b"unit-old")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    clock.store(110, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 2, vec![delete(b"inherited")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
    cell.logs().bear_fork(child_id, parent_id, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();
    clock.store(120, Ordering::SeqCst);
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 3, vec![at_place(b"later", b"parent-later", b"unit-later")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();

    let child = Arc::new(cell.writer(child_id, 2).await);
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    clock.store(130, Ordering::SeqCst);
    let (own_write, _) = child.adapter_submit(child_epoch, [4; 32], batch(child_id, 5, vec![at_place(b"local", b"own", b"unit-own")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(own_write.adapter, Some(adapter::Evidence::Applied { .. })), "{:?}", own_write.adapter);
    let driver = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&child))), Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let cancellation = CancellationToken::new();
    let request = || Request { table: table(), start: Start::Head, limit: NonZeroUsize::new(16).unwrap(), hold: None };
    let report = rtdb_typed::read::ReadReport::default();
    let (before, _) = driver.place_census(request(), &ReaderScope::Unrestricted, &cancellation, &report).await.unwrap();
    assert_eq!(before.page.places, [b"home".to_vec(), b"own".to_vec()]);
    assert!(matches!(before.page.next, Next::Witness(_)));

    clock.store(140, Ordering::SeqCst);
    cell.pass_writes();
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 4, vec![erase(b"unit-old")]),
        None, DecisionVisibility::unrestricted()).await.unwrap();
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
    }).with_scoped_heads();
    let registers = DueStore::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let route = NodeHeads::new(HeadAccess::new(registers.clone(), logs.clone(), None, Cell::new("cell")), rtdb_host::database_runtime::install().frame_facts(), rtdb_adapter_server::cell::heads::collaborators::CellHeadsCollaborators {
        sealed_changes_reader: Some(sealed_changes_reader(&cell)), ..Default::default()
    });
    let db = Db(Uuid::from_u128(61));
    let successor = Db(Uuid::from_u128(62));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let write = async |retry: u8, ops: Vec<adapter::Mutation>| {
        clock.store(100 + i64::from(retry), Ordering::SeqCst);
        let write = adapter::Submit { fence_lineage: None, blinding: None, database_id, retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(), guards: vec![], ops, alternative: None, within: None };
        writer.adapter_submit(epoch, [4; 32], write, None,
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
        valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
    })]).await;
    let opening = write(2, vec![grant(old)]).await;
    let first = write(3, vec![data(b"first", old)]).await;
    let second = write(4, vec![data(b"second", direct)]).await;
    let changed = write(5, vec![grant(new), data(b"boundary", old)]).await;
    let tail = write(6, vec![data(b"old-tail", old), data(b"new-tail", new)]).await;
    let reverted = write(7, vec![grant(old)]).await;
    let parked = writer.park_cold().await.unwrap();
    assert!(matches!(writer.seal_parked(parked).await.unwrap().value, logkeeper_contract::Head::Cold(_)));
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
        table: table(), places: Default::default(), families: Default::default(), projection: rtdb_typed::interest::ChangeProjection::Ids,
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
    let outcome = reply(request.clone()).await.unwrap().reply().outcome.clone().unwrap();
    let Outcome::IndexedPage(page) = outcome else { panic!("expected a bounded prefix, got {outcome:?}") };
    let page_cut = page.page.as_ref().unwrap().through.as_ref().unwrap();
    assert_eq!(page_cut.position, Some(first));
    let frontier = page.registry_frontier.unwrap();
    assert_eq!(frontier.cut.as_ref(), Some(page_cut));
    assert_eq!(frontier.digest.len(), 32);

    request.after = first;
    request.expected_registry_digest = Some(frontier.digest.clone());
    let Outcome::RegistryChanged(change) = reply(request.clone()).await.unwrap().reply().outcome.clone().unwrap() else { panic!("expected a registry terminal") };
    let prefix = change.prefix.unwrap().page.unwrap();
    assert_exact_seal(&prefix, second);
    let ids = |page: &proto::RowChangePage| page.groups.iter().flat_map(|group| &group.events)
        .map(|event| event.id.clone()).collect::<Vec<_>>();
    assert_eq!(ids(&prefix), [Bytes::from_static(b"second")]);
    let pin = change.registry_pin.unwrap();
    assert_eq!(pin.cut.as_ref().unwrap().position.unwrap(), changed);
    assert_ne!(pin.digest, frontier.digest);
    assert_eq!(change.sealed.unwrap().kind(), proto::SealKind::Exact);

    request.after = changed;
    let Outcome::Refusal(refusal) = reply(request.clone()).await.unwrap().reply().outcome.clone().unwrap() else { panic!("the old pin cannot reopen") };
    assert!(matches!(refusal.reason, Some(Reason::InvalidReadWitness(_))));
    request.expected_registry_digest = Some(pin.digest);
    request.until = Some(proto::sealed_changes_request::Until::of(Some(tail)));
    let Outcome::IndexedPage(page) = reply(request).await.unwrap().reply().outcome.clone().unwrap() else { panic!("expected a replacement page") };
    let page = page.page.unwrap();
    assert_exact_seal(&page, tail);
    assert_eq!(ids(&page), [Bytes::from_static(b"new-tail")]);

    let mut request = sealed_request(db, opening, Some(reverted), 1);
    let empty = Selection {
        families: [b"absent-family".to_vec()].into(), filter: Some(Filter::PlaceSet { membership, residual: None }), ..selection
    };
    request.interests[0].target = Some(proto::interest::Target::Selection(rtdb_adapter_api::typed::selection_to_wire(&empty)));
    let Outcome::IndexedPage(page) = reply(request).await.unwrap().reply().outcome.clone().unwrap() else { panic!("expected empty covered page") };
    let rows = page.page.unwrap();
    assert_exact_seal(&rows, reverted);
    assert!(rows.groups.is_empty());
    assert_eq!(page.registry_frontier.unwrap().cut, rows.through);
}

#[tokio::test]
async fn family_subject_scan_finds_a_parked_child_binding_for_root_erasure() {
    use rtdb_cell::pool_reads::{FamilyMember, FamilyRoster, PoolReads, PoolReadsParts};
    use rtdb_database::{DatabaseHandle, serving::{FamilySubjectGrant, MemberRead, MemberSubjectWork, HostedDatabase}};
    use rtdb_typed::{
        erase::binding::{self, BindingIntent, BindingRef, BoundUnit, SubjectHit},
        filter::{Predicate, ValidSelect},
    };
    use rtdb_value::{coord::{DatabaseId, LogId}, labels::{ProtectedRowUnreadable, ReaderScope, Visibility}};
    use rtdb_value::cell::Cell as RowCell;
    use tokio_util::sync::CancellationToken;

    struct Grant(ReaderScope);

    #[async_trait::async_trait]
    impl FamilySubjectGrant for Grant {
        fn reader_scope(&self) -> ReaderScope { self.0.clone() }
        async fn check(&self) -> Result<()> { Ok(()) }
    }

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let parent_id = Uuid::from_u128(77);
    let child_id = Uuid::from_u128(78);
    let batch = |database, retry, ops| adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: LogId::of(DatabaseId::from(database)).bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![], ops, alternative: None, within: None,
    };
    cell.create(parent_id).await;
    let parent = Arc::new(cell.writer(parent_id, 1).await);
    let parent_epoch = parent.adapter_writer().await.unwrap().epoch;
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 1, vec![
        define(),
        adapter::Mutation::DefineGoverned { def: binding::definition(), visibility: Visibility { column: "_place".into() } },
    ]), None, DecisionVisibility::unrestricted()).await.unwrap();
    let (at, root) = parent.retained_root(None).await.unwrap();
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
    let adapter::Mutation::Put { table, mut row } = put(b"child-row", b"value", b"unit-fixture") else { unreachable!() };
    row.units.clear();
    clock.store(105, Ordering::SeqCst);
    let (own_write, _) = child.adapter_submit(child_epoch, [4; 32], batch(child_id, 3, vec![
        adapter::Mutation::PutBound { table, row, bindings: vec![binding] },
    ]), None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(own_write.adapter, Some(adapter::Evidence::Applied { .. })), "{:?}", own_write.adapter);
    let member_database_id = DatabaseId::from(child_id);
    let expected = vec![SubjectHit { member_database_id, unit, place: place.clone() }];
    let pool = Pool::new("pool");
    let logs = CellLogs(cell.logs().clone()).of(&pool).await.unwrap();
    let registers = DueStore::in_memory();
    register_database(&registers, "parent", Db(parent_id)).await;
    let reads = PoolReads::new(PoolReadsParts {
        cell: Cell::new("cell"), registers, views: cut_views(&cell), max_followed: 2,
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
    let over_root = |birth_key| rtdb_trust::capability::Coverage::Database {
        id: family_root.0, birth_key, labels: rtdb_trust::capability::LabelCoverage::All,
    };
    let root_only = over_root(reads.feed_key(family_root).await.unwrap());
    assert!(reads.admit_family_member(family_root, None, &root_only).await.is_ok());
    let refused = reads.admit_family_member(family_root, None, &over_root(b"another birth".to_vec())).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::error::Anomaly::from(rtdb_value::labels::ProtectedRowUnreadable).code,
        "a capability for another birth under the same id");
    for hidden in [child, DatabaseId::from(Uuid::from_u128(0x5eed))] {
        let refused = reads.admit_family_member(hidden, None, &root_only).await.unwrap_err();
        assert_eq!(refused.code, rtdb_value::error::Anomaly::from(rtdb_value::labels::ProtectedRowUnreadable).code, "{hidden:?}");
    }
    let read_parked = async || {
        let FamilyMember::Dormant(view) = reads.family_member(child).await.unwrap() else { panic!("child must stay parked") };
        let (attachment, _view) = view.into_hosted(Arc::clone(&cell.memory));
        let attachment = attachment.with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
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
    cell.pass_writes();
    parent.adapter_submit(parent_epoch, [4; 32], batch(parent_id, 2, vec![
        adapter::Mutation::Erase(adapter::EraseUnits {
            units: hits.into_iter().map(|hit| hit.unit.bytes()).collect(), permit: [8; 32], hold: None,
            requested_at: None,
        }),
    ]), None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(read_parked().await.is_empty());
    assert!(matches!(logs.database(child_id).head().await.unwrap().value, Head::Cold(_)));
}
