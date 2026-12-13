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

#[cfg(feature = "shard")]
struct LiveOwnerFixture {
    cell: HostedCell,
    access: HeadAccess,
    reader: SealedChangesReader,
    writer: Arc<rtdb_writer::WriterHandle>,
    database: Db,
    after: u64,
    through: u64,
    owner_at: u64,
    cells: rtdb_value::cell::CellRange,
}

#[cfg(feature = "shard")]
impl LiveOwnerFixture {
    async fn new() -> Self {
        use rtdb_format::log_record::shard::{PlaceRange, ShardId};
        use rtdb_shard::WriterShards as _;
        use rtdb_tx::transact::{CatalogEffect, Effects, GuardedWrite};
        use rtdb_typed::model::PlaceBy;

        let clock = Arc::new(AtomicI64::new(100));
        let cell = HostedCell::new({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        });
        let registers = Registers::in_memory();
        let database = Db(Uuid::from_u128(0x4f574e4552));
        register_database(&registers, "orders", database).await;
        cell.create(database.0).await;
        let writer = Arc::new(cell.writer(database.0, 1).await);
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
        let submit = |retry, ops| writer.adapter_submit(
            epoch, [4; 32],
            adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None },
            adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
        );
        let adapter::Mutation::Define(mut definition) = define() else { unreachable!() };
        definition.place_by = Some(PlaceBy::place());
        clock.store(105, Ordering::SeqCst);
        submit(1, vec![adapter::Mutation::Define(definition)]).await.unwrap();
        clock.store(106, Ordering::SeqCst);
        let declaration = GuardedWrite {
            key: vec![31; 16], require: vec![], window: Default::default(), guards: vec![], requires: vec![],
            then: CatalogEffect::Declare {
                table: table().table_ref(),
                change: fixtures::fold::label_visibility("value"),
            }.into(),
            otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None, anchor: Default::default(),
        };
        assert_eq!(writer.transact(declaration).await.unwrap().outcome, rtdb_tx::transaction_api::settlement::Outcome::Then);

        let head = writer.confirmed_head().await.unwrap();
        let row_cell = |id| rtdb_tx::typed::placer::declared_cell(
            &head, &table().table_ref(), &rtdb_value::place::row_key(PLACE, id),
        ).number().unwrap();
        let low = row_cell(b"owned");
        let high = low.checked_add(1).unwrap();
        assert_ne!(low, row_cell(b"home-row"));
        clock.store(110, Ordering::SeqCst);
        writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        let split = writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::of_cells(low, u128::from(high))]).await.unwrap();
        clock.store(120, Ordering::SeqCst);
        let owner_at = submit(2, vec![put(b"owned", b"allowed", b"unit-owned")]).await.unwrap().0.basis.position();
        clock.store(130, Ordering::SeqCst);
        let through = submit(3, vec![put(b"home-row", b"allowed", b"unit-home")]).await.unwrap().0.basis.position();
        let reads = writer.shard_reads().await.unwrap().unwrap();
        reads.mark(rtdb_value::coord::Version(through), None).await.unwrap();
        cell.logs().set_time(135);
        let cells = rtdb_value::cell::CellRange::new(low, Some(high)).unwrap();
        let access = HeadAccess::new(registers, Arc::new(CellLogs(cell.logs().clone())), None, Cell::new("cell"));
        let reader = SealedChangesReader::new(Pool::new("pool"), cell.storage().clone());
        Self { cell, access, reader, writer, database, after: split.place.0, through, owner_at, cells }
    }

    async fn owner(&self) -> (
        rtdb_cell::head_access::OwnerArchive, rtdb_cell::head_access::LiveOwner, rtdb_database::read_capture::CapturedHead,
    ) {
        let archive = self.access.open_owner_feed_archive(&self.reader, "pool", self.database.0).await.unwrap();
        let seat = archive.live_owner(rtdb_value::coord::Version(self.after), &self.cells).await.unwrap();
        assert_ne!(seat.database, self.database.0);
        assert!(seat.installed_head.is_some());
        let head = archive.live_owner_head(&seat).await.unwrap();
        (archive, seat, head)
    }

    async fn named_pin(&self, name: &str) -> Result<rtdb_index::witness::PlaceCensusHold> {
        let (_, seat, owner) = self.owner().await;
        let now = self.access.feed_pin_witness(seat.pool.as_str(), seat.database).await?;
        owner.named_feed_hold(name, self.after, now)
    }

}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "shard")]
async fn an_owner_seat_binds_the_pin_from_its_own_named_floor() {
    let fixture = LiveOwnerFixture::new().await;
    let name = rtdb_history::history_pin::feed_pin_name(b"reader", 17);
    fixture.writer.pin_feed(&name, fixture.after, Timestamp(1_000)).await.unwrap();
    let pinned = fixture.named_pin(&name).await.unwrap();
    let other = rtdb_history::history_pin::feed_pin_name(b"another-reader", 17);
    assert_eq!(fixture.named_pin(&other).await.unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
    fixture.writer.pin_feed(&name, fixture.after, Timestamp(2_000)).await.unwrap();
    assert_eq!(fixture.named_pin(&name).await.unwrap(), pinned);
    fixture.writer.release_pin(&name).await.unwrap();
    assert_eq!(fixture.named_pin(&name).await.unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
}

#[cfg(feature = "shard")]
struct OwnerFixtureClock<'a> {
    archive: &'a rtdb_cell::head_access::OwnerArchive,
    certificate: &'a rtdb_cell::head_access::ArchiveOwnerCertificate,
    seat: &'a rtdb_cell::head_access::LiveOwner,
    head: &'a rtdb_database::read_capture::CapturedHead,
}

#[async_trait::async_trait]
#[cfg(feature = "shard")]
impl rtdb_database::feeds::LineClock for OwnerFixtureClock<'_> {
    async fn time_at(&self, version: u64) -> Result<Option<Timestamp>> {
        let files = self.archive.files();
        if let Some(time) = rtdb_fold_persisted::persisted::recorded_time(self.head.state(), files.engine_files(), rtdb_value::coord::Version(version)).await? {
            return Ok(Some(time));
        }
        self.archive.cursor_time(self.certificate, self.seat.shard, rtdb_value::coord::Version(version)).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "shard")]
async fn owner_page_rows_equal_home_feed_rows_clipped_to_the_cells() {
    use rtdb_database::{DatabaseHandle, feeds::{AdapterChanges, AdapterChangesRequest, OwnerFeed, read_adapter_owner_changes}, serving::HostedDatabase};
    use rtdb_value::{coord::Version, labels::{LabelScope, ReaderScope}};

    let fixture = LiveOwnerFixture::new().await;
    let (archive, seat, owner) = fixture.owner().await;
    let table = table().table_ref();
    let oid = archive.home().state().snapshot().table_entry(&table).unwrap().oid;
    let selection = rtdb_history::certificate::Selection { tables: vec![oid], windows: vec![fixture.cells] };
    let rtdb_cell::head_access::ArchiveOwnerCut::Page { certificate, .. } = archive.certify(
        Version(fixture.after), Version(fixture.through), &selection, Some(seat.shard), None, false,
    ).await.unwrap() else { panic!("expected an owner page") };
    assert_eq!(certificate.version(), fixture.through);
    let rtdb_cell::head_access::ArchiveOwnerCut::Page { certificate: partial, .. } = archive.certify(
        Version(fixture.owner_at), Version(fixture.through), &selection, Some(seat.shard), None, true,
    ).await.unwrap() else { panic!("expected partial owner commit") };
    assert_eq!(partial.version(), fixture.owner_at);
    let home = HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&fixture.writer))), Arc::clone(&fixture.cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let clock = OwnerFixtureClock { archive: &archive, certificate: &certificate, seat: &seat, head: &owner };
    let selected_key = rtdb_value::place::row_key(PLACE, b"owned");
    for (label, allowed) in [(b"allowed".to_vec(), true), (b"other".to_vec(), false)] {
        let scope = ReaderScope::Scoped { labels: LabelScope { read: [label].into(), write: Default::default() } };
        let request = AdapterChangesRequest {
            table: table.clone(), ranges: vec![], after: fixture.after, after_event: None, scan_events: None,
            through: Some(fixture.through), scope,
        };
        let cancellation = tokio_util::sync::CancellationToken::new();
        let AdapterChanges::Touches { touches: home_rows, .. } = home.adapter_changes(request.clone(), &cancellation).await.unwrap()
            else { panic!("expected Home changes") };
        let AdapterChanges::Touches { touches: owner_rows, .. } = read_adapter_owner_changes(
            archive.home(), OwnerFeed { shard: seat.shard, head: &owner }, Some(fixture.cells), &archive.files(),
            &request, certificate.version(), archive.floor().position, &clock,
        ).await.unwrap() else { panic!("expected owner changes") };
        let expected = home_rows.into_iter().filter(|row| row.key == selected_key).collect::<Vec<_>>();
        assert_eq!(owner_rows, expected);
        assert_eq!(owner_rows.iter().filter(|row| row.visible).count(), usize::from(allowed));
    }
}

#[tokio::test]
#[cfg(feature = "shard")]
async fn live_owner_pages_share_one_selected_home_client_across_checked_archives() {
    use rtdb_cell::head_access::LiveOwnerFeed;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard::{OwnerFeedPorts, ShardPort, ShardRuntimeFactory, WriterShards as _};
    use rtdb_value::coord::{DatabaseId, Version};
    use rtdb_writer::runtime::DatabaseRuntimes;
    use std::sync::atomic::AtomicUsize;

    struct HomePorts {
        database: DatabaseId,
        port: Arc<dyn ShardPort>,
        openings: AtomicUsize,
    }

    impl OwnerFeedPorts for HomePorts {
        fn port_of(&self, database: DatabaseId) -> Arc<dyn ShardPort> {
            assert_eq!(database, self.database);
            self.openings.fetch_add(1, Ordering::SeqCst);
            self.port.clone()
        }
    }

    let fixture = LiveOwnerFixture::new().await;
    let reads = fixture.writer.shard_reads().await.unwrap().unwrap();
    let home = Arc::new(HomePorts {
        database: DatabaseId::from(fixture.database.0), port: reads.readers[&ShardId::HOME].port(),
        openings: AtomicUsize::new(0),
    });
    let opener = fixture.cell.storage().reattached(|ports| {
        ports.database_runtimes = DatabaseRuntimes::with_placed(Arc::new(
            ShardRuntimeFactory::with_owner_feeds(home.clone()),
        ));
    });
    let reader = SealedChangesReader::new(Pool::new("pool"), opener);
    let open = || fixture.access.open_owner_feed_archive(&reader, "pool", fixture.database.0);
    let archive = open().await.unwrap();
    let binding = LiveOwnerFeed::open(&archive).await.unwrap();
    let first = binding.read(&archive).await.unwrap().unwrap();
    assert_eq!(home.openings.load(Ordering::SeqCst), 0);
    first.ensure_registered().await.unwrap();

    let next = open().await.unwrap();
    let selected = binding.read(&next).await.unwrap().unwrap();
    assert!(first.same_installation(&selected));
    selected.ensure_registered().await.unwrap();
    selected.feed().unwrap().request_mark(Version(fixture.through), None).await.unwrap();
    assert_eq!(home.openings.load(Ordering::SeqCst), 1);
}

#[tokio::test]
#[cfg(feature = "shard")]
async fn an_idle_owner_advances_the_archives_witness_at_the_same_version() {
    use rtdb_adapter_api::evidence::certificate::verify_owner_change_page;
    use rtdb_history::certificate::Selection;
    use rtdb_shard_proof::TimeWitness;
    use rtdb_cell::head_access::{ArchiveOwnerCut, ArchiveOwnerProof};
    use rtdb_shard::WriterShards;
    use rtdb_value::coord::Version;

    let fixture = LiveOwnerFixture::new().await;
    let (archive, seat, _) = fixture.owner().await;
    let oid = archive.home().state().snapshot().table_entry(&table().table_ref()).unwrap().oid;
    let selection = Selection { tables: vec![oid], windows: vec![fixture.cells] };
    let before = archive.certify(Version(fixture.after), Version(u64::MAX), &selection, Some(seat.shard), None, false).await.unwrap();
    let ArchiveOwnerCut::Page { certificate, owner } = before else { panic!("the first page carries a timed Mark") };
    assert!(matches!(certificate.proof().unwrap(), ArchiveOwnerProof::Placed { witness: Some(witness), .. } if TimeWitness::open(&witness) == Ok(TimeWitness::Judge)));
    let version = certificate.version();
    let old_time = owner.time.unwrap();
    fixture.cell.logs().set_time(4_000);
    let witnessed = fixture.access.feed_pin_witness("pool", fixture.database.0).await.unwrap();
    assert!(old_time < witnessed);
    let reads = fixture.writer.shard_reads().await.unwrap().unwrap();
    let _registration = reads.attach().await.unwrap();

    let route = NodeHeads::new(fixture.access, rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    route.attach_sealed_changes_reader(fixture.reader);
    let authorized = route.bind(reader(&["orders"]).await, None);
    let mut request = sealed_request(fixture.database, version, Some(version), 10);
    request.owner_scope = Some(proto::OwnerScope {
        table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
        cells: Some(proto::CellWindow { start: fixture.cells.start, end: fixture.cells.end }),
        owner_hint: Some(seat.shard.0),
    });
    let page = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let page = sealed_changes(&authorized, request.clone()).await.unwrap();
            if page.owner_complete_through.as_ref().and_then(|owner| owner.time_micros) > Some(old_time.0) {
                break page;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
    }).await.expect("Home's backstop must publish a new time with no transactions");
    assert!(page.groups.is_empty());
    assert_eq!(page.through.as_ref().unwrap().position, version);
    let mut state = rtdb_host::database_runtime::install().evidence_client();
    let verified = verify_owner_change_page(&page, fixture.database.0.into_bytes(), version, &selection, seat.shard.0, &mut state).unwrap();
    assert_eq!(verified.owner_page.unwrap().time, Some(witnessed));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[cfg(feature = "shard")]
async fn parked_owner_archive_certifies_the_giver_before_returning_its_merge_boundary() {
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    use rtdb_shard::WriterShards as _;
    use rtdb_typed::model::PlaceBy;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let db = Db(Uuid::from_u128(0x4152_4348_4956_4501));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry, ops| writer.adapter_submit(
        epoch, [4; 32],
        adapter::Submit { database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None },
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted(),
    );
    let adapter::Mutation::Define(mut definition) = define() else { unreachable!() };
    definition.place_by = Some(PlaceBy::place());
    clock.store(105, Ordering::SeqCst);
    let before_split = submit(1, vec![adapter::Mutation::Define(definition)]).await.unwrap().0.basis.position();

    let head = writer.confirmed_head().await.unwrap();
    let table_ref = table().table_ref();
    let cell_of = |id: &[u8]| rtdb_tx::typed::placer::declared_cell(&head, &table_ref, &rtdb_value::place::row_key(PLACE, id));
    let id = b"receiver";
    let low = cell_of(id).number().unwrap();
    let high = low.checked_add(1).unwrap();
    assert_ne!(cell_of(b"home-row"), cell_of(id));
    clock.store(110, Ordering::SeqCst);
    writer.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
    submit(4, vec![put(id, b"before placement", b"unit-old")]).await.unwrap();
    let split = writer.split_shard(ShardId::HOME, ShardId(1), vec![PlaceRange::of_cells(low, u128::from(high))]).await.unwrap();

    clock.store(120, Ordering::SeqCst);
    let remote_at = submit(2, vec![put(id, b"remote", b"unit-remote")]).await.unwrap().0.basis.position();
    clock.store(130, Ordering::SeqCst);
    submit(3, vec![put(b"home-row", b"local", b"unit-local")]).await.unwrap();
    let pin_id = 17;
    let pin_name = rtdb_history::history_pin::feed_pin_name(b"reader", pin_id);
    cell.logs().set_time(135);
    writer.pin_feed(&pin_name, split.place.0, Timestamp(1_000)).await.unwrap();

    let parked = writer.park_cold().await.unwrap();
    let parked = writer.seal_parked(parked).await.unwrap();
    assert!(matches!(parked.value, Head::Cold(_)));
    drop(writer);

    // The test node has the durable logs and storage but no writer or owner attachment.
    let route = NodeHeads::new(HeadAccess::new(registers, Arc::new(CellLogs(cell.logs().clone())), None, Cell::new("cell")), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    route.attach_sealed_changes_reader(SealedChangesReader::new(Pool::new("pool"), cell.storage().clone()));
    let authorized = route.bind(reader(&["orders"]).await, None);
    let request = |after| {
        let mut request = sealed_request(db, after, None, 10);
        request.owner_scope = Some(proto::OwnerScope {
            table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
            cells: Some(proto::CellWindow { start: low, end: Some(high) }),
            owner_hint: Some(1),
        });
        request
    };

    let home_request = |after| {
        let mut request = request(after);
        let scope = request.owner_scope.as_mut().unwrap();
        scope.owner_hint = Some(0);
        // Include the moved row cell and the adjacent Home gap.
        scope.cells.as_mut().unwrap().end = Some(high + 1);
        request
    };
    let prefix = sealed_changes(&authorized, home_request(before_split)).await.unwrap();
    let predecessor = split.place.0 - 1;
    assert_eq!(prefix.through.as_ref().unwrap().position, predecessor);
    let home_proof = prefix.owner_complete_through.unwrap();
    assert_eq!((home_proof.owner, home_proof.version), (0, predecessor));
    assert!(matches!(home_proof.certificate.unwrap().opening, Some(proto::cut_certificate::Opening::SingleLog(_))));
    let first_boundary = sealed_changes(&authorized, home_request(predecessor)).await.unwrap();
    assert!(first_boundary.placement_boundary && first_boundary.groups.is_empty());
    assert_eq!(first_boundary.through.unwrap().position, split.place.0);
    assert!(matches!(first_boundary.certificate.unwrap().opening, Some(proto::cut_certificate::Opening::CriticalPlaced(_))));
    assert!(matches!(sealed_changes(&authorized, home_request(split.place.0)).await, Err(Reason::ShardMoved(_))));

    let mut pinned = request(split.place.0);
    pinned.pin_id = Some(pin_id);
    pinned.through = Some(remote_at);
    let at_old_to = sealed_changes(&authorized, pinned.clone()).await.unwrap();
    assert_eq!(at_old_to.through.unwrap().position, remote_at);
    let complete = at_old_to.owner_complete_through.unwrap();
    assert_eq!((complete.owner, complete.certificate.unwrap().version), (1, remote_at));

    let last = sealed_changes(&authorized, request(split.place.0)).await.unwrap();
    assert_eq!(events(&last), [(remote_at, id.to_vec(), "put")]);
    let through = last.through.unwrap().position;
    let complete = last.owner_complete_through.unwrap();
    assert_eq!(complete.owner, 1);
    assert_eq!(complete.version, through);
    assert!(complete.version >= remote_at);
    assert_eq!(complete.certificate.unwrap().version, through);
    assert_eq!(complete.time_micros.is_some(), complete.time_witness.is_some());

    let boundary = sealed_changes(&authorized, request(through)).await.unwrap();
    assert!(boundary.placement_boundary);
    assert!(boundary.groups.is_empty());
    let moved_at = boundary.through.unwrap().position;
    assert_eq!(moved_at, through + 1);
    assert_eq!(boundary.certificate.unwrap().version, moved_at);
    assert!(matches!(sealed_changes(&authorized, request(moved_at)).await, Err(Reason::ShardMoved(_))));
    let current = cell.logs().observer(db.0).head().await.unwrap();
    assert_eq!(current.version, parked.version);
    assert!(matches!(current.value, Head::Cold(_)));

    cell.logs().set_time(1_000);
    assert!(matches!(sealed_changes(&authorized, pinned).await, Err(Reason::CursorExpired(_))));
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
        stale.cut().basis.position(), None, None, &watch, false, Some(&feed), &cancellation,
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
#[cfg(feature = "shard")]
async fn pending_row_dues_survive_a_cold_owner_and_a_split_freezes_the_fired_rows() {
    use rtdb_cell::grant_roots::{GrantRoots, GrantSource};
    use rtdb_fold_persisted::row_deadlines::RowDeadlineIndex;
    use rtdb_history::row_deadline::RowAddress;
    use rtdb_value::labels::{LabelScope, Visibility};
    use proto::pending_row_dues_reply::Outcome;
    use proto::pending_row_dues_page::Remainder;

    fn page(reply: proto::PendingRowDuesReply) -> proto::PendingRowDuesPage {
        match reply.outcome {
            Some(Outcome::Page(page)) => page,
            outcome => panic!("expected pending dues page, received {outcome:?}"),
        }
    }

    fn key(due: &proto::RowDueEvent) -> &[u8] {
        &due.address.as_ref().unwrap().row_key
    }

    fn reopens(reply: proto::PendingRowDuesReply) {
        let expected = proto::Refusal::new(
            Reason::CursorExpired(proto::refusal::CursorExpired { floor: None, restores: None }),
            proto::RefusalEffect::NotApplied,
        );
        assert_eq!(reply.outcome, Some(Outcome::Refusal(expected)));
    }
    use rtdb_adapter_server::cell::row_due::RowDueStatement;
    use rtdb_crypto::signed::Signed;
    use rtdb_trust::capability::Attestation;
    use {rtdb_log::deadline::RowDeadlineRoots, rtdb_history::row_deadline::{Edit, Slots}};
    use rtdb_log::terminal_register::TerminalCause;
    use rtdb_host::KeyHomeMedia;
    use rtdb_trust::capability::SignerCustody;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = clock.clone();
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let directory = rtdb_store::register::RegisterStore::in_memory().space().clone();
    let registers = Registers::new(directory.clone());
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let pool = Pool::new("pool");
    let due_key_bucket = Arc::new(keyhome::MemoryKeyBucket::new("primary"));
    let due_replica_bucket = Arc::new(keyhome::MemoryKeyBucket::new("replica"));
    let kms = Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new([2; 32])));
    let domain = rtdb_keys::StorageDomain::new("domain").unwrap();
    let key_home = KeyHomeMedia::new(domain, due_key_bucket, due_replica_bucket, kms);
    let due_keys = || key_home.due_signing_keys("cell", pool.as_str()).unwrap();
    let signer = due_keys().stage(1).await.unwrap();
    GrantRoots::new(directory, rtdb_store::register::Cell::new("cell")).activate_signer(&pool, 1, &due_keys()).await.unwrap();

    let db = Db(Uuid::from_u128(31));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = table().table_ref();
    let governed = TableName::new("app", "regulated").unwrap();
    let adapter::Mutation::Define(mut definition) = define() else { unreachable!() };
    definition.table = governed.clone();
    let labels: [(&[u8], Option<&[u8]>); 6] = [
        (b"0-hidden", Some(b"b")), (b"1-allowed", Some(b"a")), (b"2-hidden", Some(b"b")),
        (b"3-allowed", Some(b"a")), (b"4-hidden", Some(b"b")), (b"5-missing", None),
    ];
    let mut ops = vec![
        define(),
        adapter::Mutation::DefineGoverned { def: definition, visibility: Visibility { column: "value".into() } },
        put(b"seat", b"standing", b"unit-seat"),
        put(b"seat-2", b"standing", b"unit-seat-2"),
    ];
    for (id, label) in labels {
        let mut op = put(id, label.unwrap_or_default(), id);
        let adapter::Mutation::Put { table, row } = &mut op else { unreachable!() };
        *table = governed.clone();
        if label.is_none() { row.columns.clear(); }
        ops.push(op);
    }
    clock.store(120, Ordering::SeqCst);
    let (receipt, _) = writer.adapter_submit(epoch, [4; 32], adapter::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None,
        retry_key: vec![9; 16], guards: vec![], alternative: None,
        ops,
    }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.park().await.unwrap();
    drop(writer);

    let log = logs.of(&pool).await.unwrap().database(db.0);
    let memory = MemoryBudget::new(1 << 20);
    let row = RowAddress { table: table.clone(), row_key: b"seat".to_vec() };
    let fired_event = Uuid::from_u128(32);
    let armed_event = Uuid::from_u128(33);
    let index = RowDeadlineIndex::new(registers.shared().objects(), &memory, &pool, db);
    let mut rows = vec![(row.clone(), fired_event), (RowAddress { table: table.clone(), row_key: b"seat-2".to_vec() }, Uuid::from_u128(40))];
    for (index, (id, _)) in labels.into_iter().enumerate() {
        rows.push((RowAddress { table: governed.table_ref(), row_key: id.to_vec() }, Uuid::from_u128(41 + index as u128)));
    }
    let mut entries = std::collections::BTreeMap::new();
    for (row, event) in &rows {
        let mut slots = Slots::default();
        slots.edit("ready", Edit::Set { at_micros: 10_000 }, || *event).unwrap();
        if *event == fired_event {
            slots.edit("future", Edit::Set { at_micros: 20_000 }, || armed_event).unwrap();
        }
        entries.insert(row.clone(), slots);
    }
    let armed = index.stage_rows(RowDeadlineRoots::default(), entries).await.unwrap();
    let mut version = log.compare_row_deadline_roots(log.head().await.unwrap(), armed).await.unwrap();
    let mut roots = armed;
    let (later_hidden, later_event) = rows.iter().find(|(row, _)| row.row_key == b"4-hidden").unwrap().clone();
    for (row, event) in rows {
        if row == later_hidden { continue; }
        let (fired, _) = index.stage_fire(roots, row, "ready", event, 10_000).await.unwrap().unwrap();
        version = log.compare_row_deadline_roots(version, fired).await.unwrap();
        roots = fired;
    }

    let source = GrantSource::new(registers.shared().clone(), rtdb_store::register::Cell::new("cell"), pool.clone());
    let effects = rtdb_effects::system::effects();
    let follower = rtdb_trust::trust_roots::follower::TrustRootFollower::new(Arc::clone(effects.monotonic()), source, due_keys());
    let roots = follower.freshness();
    let rotations = rtdb_cell::grant_roots::GrantRotations::new(registers.shared().clone(), rtdb_store::register::Cell::new("cell"), pool.clone());
    let cancellation = tokio_util::sync::CancellationToken::new();
    drop(tokio::spawn(follower.follow(rotations, cancellation.clone())));
    let _stop_follower = cancellation.drop_guard();
    roots.for_version(rtdb_trust::capability::RootVersions { cell: 0, signer: 1 }).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while roots.signer().is_none() {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();

    let route = || {
        let heads = NodeHeads::new(HeadAccess::new(registers.clone(), logs.clone(), None, Cell::new("cell")), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
        heads.attach_pool_watch(
            pool.to_string(),
            Arc::clone(effects.monotonic()),
            Arc::clone(effects.wall()),
            Arc::clone(&roots),
        );
        heads.attach_sealed_changes_reader(SealedChangesReader::new(pool.clone(), cell.storage().clone()));
        heads
    };
    let request = proto::PendingRowDuesRequest {
        database_id: Bytes::copy_from_slice(db.0.as_bytes()), range: None, continuation: None, limit: 1, writer_epoch: None, ..Default::default()
    };
    let read = RightSet::only(Right::Read);
    let protected = read.with(Right::ReadProtected);
    let (running, mut client) = serve_directory(route(), &[
        ("public", rtdb_auth::PolicyGrant::rights(read)),
        ("label-a", rtdb_auth::PolicyGrant::scoped(protected, LabelScope { read: [b"a".to_vec()].into(), ..Default::default() })),
        ("full", rtdb_auth::PolicyGrant::rights(protected)),
    ]).await;
    let public = page(client.pending_row_dues(directory_request("public", request.clone())).await.unwrap().into_inner());
    assert_eq!(key(&public.dues[0]), b"seat");
    assert!(public.through.is_none() && public.sealed.is_none() && !public.terminal && public.last_restore.is_none());
    let Some(Remainder::Continuation(public_cursor)) = public.remainder else { panic!("second public due"); };
    let allowed = page(client.pending_row_dues(directory_request("label-a", request.clone())).await.unwrap().into_inner());
    assert_eq!(key(&allowed.dues[0]), b"1-allowed");
    assert!(allowed.through.is_none() && allowed.sealed.is_none() && !allowed.terminal && allowed.last_restore.is_none());
    let Some(Remainder::Continuation(label_cursor)) = allowed.remainder else { panic!("second allowed due"); };
    let watermark = allowed.watermark.unwrap();
    for opaque in [&label_cursor, &watermark] {
        for (address, event) in [(&later_hidden, later_event), (&row, fired_event)] {
            assert!(!opaque.windows(address.row_key.len()).any(|bytes| bytes == address.row_key));
            assert!(!opaque.windows(16).any(|bytes| bytes == event.as_bytes()));
        }
        assert!(!opaque.windows(b"1-allowed".len()).any(|bytes| bytes == b"1-allowed"));
    }

    let (fired_with_hidden_row, _) = index.stage_fire(roots, later_hidden, "ready", later_event, 10_000).await.unwrap().unwrap();
    log.compare_row_deadline_roots(version, fired_with_hidden_row).await.unwrap();
    let resume = |continuation, watermark| proto::PendingRowDuesRequest { continuation, watermark, ..request.clone() };
    let public_two = page(client.pending_row_dues(directory_request("public", resume(Some(public_cursor), None)))
        .await.unwrap().into_inner());
    assert_eq!(key(&public_two.dues[0]), b"seat-2");
    assert!(matches!(public_two.remainder, Some(Remainder::Complete(_))));
    for (cursor, mark) in [(Some(label_cursor.clone()), None), (None, Some(watermark.clone()))] {
        let next = page(client.pending_row_dues(directory_request("label-a", resume(cursor.clone(), mark.clone())))
            .await.unwrap().into_inner());
        assert_eq!(key(&next.dues[0]), b"3-allowed");
        assert!(matches!(next.remainder, Some(Remainder::Complete(_))));
        reopens(client.pending_row_dues(directory_request("public", resume(cursor, mark))).await.unwrap().into_inner());
    }
    let hidden_range = proto::KeyRange {
        table: Some(proto::Table { schema: "app".into(), name: "regulated".into() }),
        start: Bytes::from_static(b"4-hidden"), end: None,
    };
    let restricted_range = proto::PendingRowDuesRequest {
        range: Some(hidden_range.clone()), ..request.clone()
    };
    let empty = page(client.pending_row_dues(directory_request("label-a", restricted_range)).await.unwrap().into_inner());
    assert!(empty.dues.is_empty() && empty.watermark.is_none() && empty.through.is_none());
    assert!(matches!(empty.remainder, Some(Remainder::Complete(_))));

    let hidden_row_request = proto::PendingRowDuesRequest {
        range: Some(proto::KeyRange { end: Some(Bytes::from_static(b"4-hidden\0")), ..hidden_range }),
        ..request.clone()
    };
    let before_erase = page(client.pending_row_dues(directory_request("full", hidden_row_request.clone()))
        .await.unwrap().into_inner());
    assert_eq!(before_erase.dues.len(), 1);
    assert_eq!(key(&before_erase.dues[0]), b"4-hidden");
    assert_eq!(before_erase.dues[0].event_id.as_ref(), later_event.as_bytes());
    assert_eq!(before_erase.dues[0].owner, Some(0));
    assert!(!before_erase.dues[0].ticket.is_empty());

    let writer = cell.writer(db.0, 2).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    clock.store(130, Ordering::SeqCst);
    let (receipt, _) = writer.adapter_submit(epoch, [4; 32], adapter::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(*db.0.as_bytes())).bytes(),
        within: None, retry_key: vec![10; 16], guards: vec![], alternative: None,
        ops: vec![erase(b"4-hidden")],
    }, adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(adapter::Evidence::Applied { .. })));
    writer.park().await.unwrap();
    drop(writer);
    reopens(client.pending_row_dues(directory_request("label-a", resume(Some(label_cursor), None))).await.unwrap().into_inner());
    reopens(client.pending_row_dues(directory_request("label-a", resume(None, Some(watermark)))).await.unwrap().into_inner());

    let erased_head = log.head().await.unwrap();
    log.compare_row_deadline_roots(erased_head, fired_with_hidden_row).await.unwrap();
    let after_erase = page(client.pending_row_dues(directory_request("full", hidden_row_request))
        .await.unwrap().into_inner());
    assert!(after_erase.dues.is_empty());
    assert!(after_erase.watermark.is_none());
    assert!(matches!(after_erase.remainder, Some(Remainder::Complete(_))));

    let request = proto::PendingRowDuesRequest {
        range: Some(proto::KeyRange {
            table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
            start: Bytes::from_static(b"seat"), end: Some(Bytes::from_static(b"seat-2")),
        }), ..request.clone()
    };
    let open = page(client.pending_row_dues(directory_request("full", request.clone())).await.unwrap().into_inner());
    assert!(!open.terminal);
    assert!(open.last_restore.is_none());
    assert_eq!(open.dues.len(), 1);
    let pending = &open.dues[0];
    assert_eq!(pending.event_id.as_ref(), fired_event.as_bytes());
    assert_eq!(pending.owner, Some(0));
    assert_eq!(pending.lineage_id.as_deref(), Some(db.0.as_bytes().as_slice()));
    assert_eq!(pending.address.as_ref().unwrap().row_key.as_ref(), b"seat");
    let ticket = Signed::<Attestation<RowDueStatement>>::from_bytes(&pending.ticket).unwrap();
    let statement = Attestation::verify_at(&ticket, &signer.slot(), Timestamp(100)).unwrap().statement;
    assert_eq!(&statement.event_id, fired_event.as_bytes());
    assert_eq!(statement.row_key, b"seat");

    let parked = log.head().await.unwrap();
    let through = parked.value.recorded();
    let children = vec![(Db(Uuid::from_u128(34)), [1; 32]), (Db(Uuid::from_u128(35)), [2; 32])];
    let successors = children.iter().map(|(child, digest)| (log.sibling(child.0).db, *digest)).collect();
    log.heads.seal(&log.db, parked.version, Next::End(Ending::Split { successors, expected_end: through })).await.unwrap();
    let decision = TerminalDecision {
        cause: TerminalCause::Split { children, source: None },
        expected: TerminalCut { position: through.0, time_micros: Some(130) },
        capture_digest: [9; 32], retain_for: 1_000,
    };
    let retain_until = Timestamp(1_000_000_000);
    registers.shared().terminals().put_terminal(&Cell::new("cell"), db, None, &ScopedTerminalRecord {
        pool: pool.clone(), name: "orders".into(), record: TerminalRecord::Sealed(decision), retain_until: Some(retain_until),
    }).await.unwrap();
    cell.logs().set_time(500_000_000);
    let frozen = page(client.pending_row_dues(directory_request("full", request.clone())).await.unwrap().into_inner());
    let filtered = page(client.pending_row_dues(directory_request("public", request.clone())).await.unwrap().into_inner());
    assert_eq!(key(&filtered.dues[0]), b"seat");
    assert!(filtered.through.is_none() && filtered.sealed.is_none() && !filtered.terminal && filtered.last_restore.is_none());
    assert!(frozen.terminal);
    assert_eq!(frozen.through.unwrap().position, through.0);
    assert_eq!(frozen.sealed.unwrap().kind, i32::from(proto::SealKind::Exact));
    assert_eq!(frozen.dues.len(), 1);
    assert_eq!(frozen.dues[0].event_id.as_ref(), fired_event.as_bytes());
    assert_eq!(frozen.dues[0].owner, Some(0));
    assert_eq!(frozen.dues[0].lineage_id, pending.lineage_id);

    cell.logs().set_time(retain_until.0 + 1_000_000);
    let ended = proto::Refusal::new(
        Reason::Gone(proto::refusal::Gone {
            cause: proto::refusal::GoneCause::Ended.into(), rescope: None, current_scope: None,
        }),
        proto::RefusalEffect::NotApplied,
    );
    for account in ["public", "label-a"] {
        let response = client.pending_row_dues(directory_request(account, request.clone())).await.unwrap().into_inner();
        assert_eq!(response.outcome, Some(Outcome::Refusal(ended.clone())));
    }
    let response = client.pending_row_dues(directory_request("full", request)).await.unwrap().into_inner();
    assert!(matches!(response.outcome, Some(Outcome::Refusal(refusal)) if matches!(refusal.reason, Some(Reason::Gone(_)))));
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
#[cfg(feature = "shard")]
async fn a_split_parent_answers_typed_snapshot_reads_from_its_pinned_floor_within_its_hold_only() {
    use rtdb_log::terminal_register::TerminalCause;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let registers = Registers::in_memory();
    let logs = Arc::new(CellLogs(cell.logs().clone()));
    let pool = Pool::new("pool");
    let route = NodeHeads::new(HeadAccess::new(registers.clone(), Arc::clone(&logs) as Arc<dyn PoolLogs>, None, Cell::new("cell")), rtdb_host::database_runtime::install().cut_verifier(), rtdb_host::database_runtime::install().frame_facts());
    route.attach_sealed_changes_reader(SealedChangesReader::new(pool.clone(), cell.storage().clone()));

    let db = Db(Uuid::from_u128(41));
    register_database(&registers, "orders", db).await;
    cell.create(db.0).await;
    let writer = cell.writer(db.0, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let database_id = rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.database_id())).bytes();
    let submit = |retry: u8, ops| adapter::Submit {
        database_id, retry_key: vec![retry; 16], guards: vec![], ops, alternative: None, within: None,
    };
    use rtdb_tx::transact::{CatalogEffect, Effects, GuardedWrite};
    clock.store(102, Ordering::SeqCst);
    writer.adapter_submit(epoch, [4; 32], submit(9, vec![define()]), adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap();
    clock.store(104, Ordering::SeqCst);
    let declaration = GuardedWrite {
        key: vec![93; 16], require: vec![], window: Default::default(), guards: vec![], requires: vec![],
        then: CatalogEffect::Declare {
            table: table().table_ref(),
            change: fixtures::fold::label_visibility("value"),
        }.into(),
        otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None, anchor: Default::default(),
    };
    assert_eq!(
        writer.transact(declaration).await.unwrap().outcome,
        rtdb_tx::transaction_api::settlement::Outcome::Then,
    );
    clock.store(105, Ordering::SeqCst);
    let below = writer.adapter_submit(epoch, [4; 32], submit(1, vec![put(b"a", b"1", b"unit-a")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();
    clock.store(110, Ordering::SeqCst);
    let floor_pos = writer.adapter_submit(epoch, [4; 32], submit(2, vec![put(b"b", b"2", b"unit-b")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();
    clock.store(120, Ordering::SeqCst);
    let second = writer.adapter_submit(epoch, [4; 32], submit(3, vec![put(b"c", b"3", b"unit-c")]),
        adapter::SubmitSeal::ReceiptOnly, None, DecisionVisibility::unrestricted()).await.unwrap().0.basis.position();
    let cancel = tokio_util::sync::CancellationToken::new();
    use rtdb_database::ReadConsistency;
    let ReadConsistency::Bounded(bound) = ReadConsistency::of(None, Some(second), None) else { unreachable!() };
    let until = rtdb_effects::system::monotonic().now().saturating_add(std::time::Duration::from_secs(10));
    let query = rtdb_adapter_api::typed::queries(&count_at(db, second).queries).unwrap().remove(0).query;
    let follower = rtdb_database::DatabaseHandle::follow(std::sync::Arc::new(cell.reader(db.0).await)).await.unwrap();
    let follower = rtdb_session::serving::Attachment::new(rtdb_database::serving::HostedDatabase::new(follower, Arc::clone(&cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open));
    for (scope, expected) in [(rtdb_value::labels::ReaderScope::PublicOnly, 0), (rtdb_value::labels::ReaderScope::Unrestricted, 3)] {
        let head = rtdb_database::read_capture::CapturedHead::from(writer.applied_head().await.unwrap());
        let live = rtdb_database::feeds::read_typed(&head, follower.placed().files(), std::slice::from_ref(&query), Some(second), &scope, false).await.unwrap();
        let (followed, _) = follower.placed().adapter_read_replica(
            vec![query.clone()], bound, until, rtdb_database::feeds::AdapterReadEvidence::None, &scope, &cancel,
            false,
        ).await.unwrap();
        for answer in [&live.answers[0].answer, &followed.answers[0].answer] {
            assert!(matches!(answer, rtdb_typed::query::Answer::Count(count) if *count == expected));
        }
    }
    writer.park().await.unwrap();
    drop(writer);

    let log = logs.of(&pool).await.unwrap().database(db.0);
    let observed = log.observe_head().await.unwrap();
    let parked = log.raise_restorable_floor(observed, RestorableFloor { position: floor_pos, time_micros: Some(110) }, logkeeper_contract::Lsn(floor_pos)).await.unwrap();
    let through = parked.value.recorded();
    let children = vec![(Db(Uuid::from_u128(42)), [1; 32]), (Db(Uuid::from_u128(43)), [2; 32])];
    let successors = children.iter().map(|(child, digest)| (log.sibling(child.0).db, *digest)).collect();
    log.heads.seal(&log.db, parked.version, Next::End(Ending::Split { successors, expected_end: through })).await.unwrap();
    let retain_until = Timestamp(1_000_000_000);
    registers.shared().terminals().put_terminal(&Cell::new("cell"), db, None, &ScopedTerminalRecord {
        pool: pool.clone(),
        name: "orders".into(),
        record: TerminalRecord::Sealed(TerminalDecision {
            cause: TerminalCause::Split { children, source: None },
            expected: TerminalCut { position: through.0, time_micros: Some(120) },
            capture_digest: [9; 32],
            retain_for: 35 * 86_400,
        }),
        retain_until: Some(retain_until),
    }).await.unwrap();
    cell.logs().set_time(500_000_000);

    let read = RightSet::only(Right::Read);
    let access = |rights| {
        let policy = rtdb_auth::AccessPolicy::new(RightSet::NONE, [("orders".to_owned(), rights)].into());
        let user = rtdb_auth::AccountIdentity::Local(rtdb_auth::UserName::new("reader").unwrap());
        rtdb_auth::Principal::configured(user, policy, &cell.memory).unwrap()
    };
    let restricted = route.bind(access(read), None);
    let authorized = route.bind(access(read.with(Right::ReadProtected)), None);
    let filtered = sealed_read(&restricted, count_at(db, floor_pos)).await.unwrap();
    assert_eq!(counted(&filtered), 0);
    assert_eq!((filtered.work[0].rows_examined, filtered.work[0].rows_returned), (0, 0));
    let filtered = sealed_changes(&restricted, sealed_request(db, floor_pos, None, 10)).await.unwrap();
    assert!(events(&filtered).is_empty());
    let visible = sealed_changes(&authorized, sealed_request(db, floor_pos, None, 10)).await.unwrap();
    assert_eq!(events(&visible), [(second, b"c".to_vec(), "put")]);
    let at_floor = sealed_read(&authorized, count_at(db, floor_pos)).await.unwrap();
    assert_eq!(at_floor.cut.as_ref().unwrap().position, floor_pos);
    assert_eq!(counted(&at_floor), 2, "the snapshot at the floor holds the rows written through it");
    assert_eq!((at_floor.work[0].rows_examined, at_floor.work[0].rows_returned), (2, 0));
    let evidence = at_floor.evidence.as_ref().unwrap();
    assert!(matches!(evidence.anchor, Some(proto::read_cut_evidence::Anchor::Record(_))));
    let sealed = evidence.sealed.as_ref().unwrap();
    assert_eq!(sealed.kind, i32::from(proto::SealKind::Exact));
    let (genesis, seal) = decode(sealed, None).unwrap();
    let seal = seal.unwrap();
    VerifiedSeal::verify(&genesis, &seal).unwrap();
    assert!(seal.holds(Lsn(floor_pos)));

    let at_terminal = sealed_read(&authorized, count_at(db, through.0)).await.unwrap();
    assert!(through.0 >= second);
    assert_eq!(counted(&at_terminal), 3);

    let below_floor = Reason::CutRetired(proto::refusal::CutRetired {
        cut: Some(proto::Cut { database_id: Bytes::copy_from_slice(db.0.as_bytes()), position: below, time_micros: None }),
    });
    assert_eq!(sealed_read(&authorized, count_at(db, below)).await.err(), Some(below_floor));
    assert!(matches!(sealed_read(&authorized, count_at(db, through.0 + 1)).await.err(), Some(Reason::CutUnsealable(_))));
    let mut every_place = count_at(db, floor_pos);
    every_place.queries[0].predicate.as_mut().unwrap().places.clear();
    assert_eq!(sealed_read(&authorized, every_place).await.err(), Some(Reason::Unauthorized(Default::default())));
    assert_eq!(
        sealed_read(&route.bind(reader(&["other"]).await, None), count_at(db, floor_pos)).await.err(),
        Some(Reason::Unauthorized(Default::default()))
    );

    cell.logs().set_time(retain_until.0);
    assert_eq!(
        sealed_read(&authorized, count_at(db, floor_pos)).await.err(),
        Some(Reason::BasisRetired(BasisRetired { cause: RetiredCause::HoldExpired.into(), floor: None, guard_index: None }))
    );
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
#[cfg(feature = "shard")]
async fn erase_by_name_closes_bindings_issued_by_a_placed_descendant() {
    erase_descendant_bindings_by_name(true).await;
}

async fn erase_descendant_bindings_by_name(placed: bool) {
    use rtdb_cell::pool_reads::{FamilyMember, FamilyRoster, PoolReads, PoolReadsParts};
    use rtdb_database::{DatabaseHandle, serving::{FamilyPointGrant, FamilySubjectGrant, MemberRead, MemberSubjectWork, HostedDatabase}};
    use rtdb_format::log_record::shard::{PlaceRange, ShardId};
    #[cfg(feature = "shard")]
    use rtdb_shard::WriterShards as _;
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
        let (RowCell::At(cell), _) = rtdb_tx::typed::placer::place_row(&head, &binding::table(), &key)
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
    #[cfg(feature = "shard")]
    if placed {
        assert_ne!(cell_number, home_cell);
        clock.store(110, Ordering::SeqCst);
        child.start_shards_with(std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        child.split_shard(ShardId::HOME, ShardId(1), vec![
            PlaceRange::of_cells(cell_number, u128::from(cell_number) + 1),
        ]).await.unwrap();
        let head = child.confirmed_head().await.unwrap();
        let placement = head.meta.placed_decide();
        assert_eq!(placement.owner_shard(RowCell::At(cell_number)), ShardId(1));
        assert_eq!(placement.owner_shard(RowCell::At(home_cell)), ShardId::HOME);
    }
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
        log: logs.clone(), opener: cell.storage().clone(), max_followed: 2, home: None,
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

#[tokio::test]
#[cfg(feature = "shard")]
async fn first_placement_junction_opens_the_live_home_predecessor_and_the_split_window() {
    use rtdb_adapter_api::evidence::certificate;
    use rtdb_database::DatabaseHandle;
    use rtdb_history::{certificate::{ReadKind, Selection}, mark_fold::{PlacementLeaf, UndoneLeaf}};
    use rtdb_cell::head_access::ArchiveOwnerCut;
    use rtdb_value::{cell::CellRange, coord::Version};

    let fixture = LiveOwnerFixture::new().await;
    let archive = fixture.access.open_owner_feed_archive(&fixture.reader, "pool", fixture.database.0).await.unwrap();
    let database = fixture.database.0.into_bytes();
    let after = fixture.after - 1;
    let window = CellRange { end: fixture.cells.end.map(|end| end + 1), ..fixture.cells };
    let oid = archive.home().state().snapshot().table_entry(&table().table_ref()).unwrap().oid;
    let selection = Selection { tables: vec![oid], windows: vec![window] };
    let home = archive.live_owner(Version(after), &window).await.unwrap();
    assert_eq!((home.shard.0, home.database), (0, fixture.database.0));
    assert!(archive.live_owner(Version(fixture.after), &window).await.is_err());
    let ArchiveOwnerCut::Boundary(edge) = archive.certify(
        Version(after), Version(fixture.through), &selection, Some(home.shard), None, false,
    ).await.unwrap() else { panic!("expected the first placement boundary") };
    let mut state = rtdb_host::database_runtime::install().evidence_client();
    let boundary = certificate::verify_evidence(&edge, database, fixture.after, &selection, &ReadKind::FeedBoundary { after }, &mut state).unwrap();
    assert!(boundary.boundary.unwrap().first_placement);

    let driver = rtdb_database::serving::HostedDatabase::new(Arc::new(DatabaseHandle::open(Arc::clone(&fixture.writer))),
        Arc::clone(&fixture.cell.memory)).with_attachment_access(rtdb_database::serving::AttachmentAccess::Open);
    let frame = driver.adapter_cut_frame(after).await.unwrap().unwrap();
    let proof = rtdb_history::certificate::SealedFrame {
        genesis: frame.witness.genesis, seal: frame.witness.seal.unwrap(),
        opening: frame.frame.opening, path: frame.frame.path,
    };
    let (sealed, frame) = certificate::encode_frame(&proof).unwrap();
    let page = proto::ReadPage {
        cut: Some(proto::Cut {
            database_id: database.to_vec().into(), position: after,
            time_micros: proof.opening.header.system_time().unwrap().map(|time| time.0),
        }),
        placed_from: Some(after),
        evidence: Some(proto::ReadCutEvidence {
            anchor: Some(proto::read_cut_evidence::Anchor::Record(proto::read_cut_evidence::Record {
                frame_digest: proof.opening.header.digest().to_vec().into(),
            })),
            sealed: Some(sealed), frame: Some(frame), ..Default::default()
        }),
        ..Default::default()
    };
    let before = certificate::verify_handoff_predecessor(&page, database, after, &boundary, window, &mut state).unwrap();
    assert_eq!(before.owner_windows, [PlacementLeaf { shard: 0, start: window.start, end: window.end }]);
    assert_eq!(before.rows.iter().map(|row| (row.shard, row.database, row.epoch)).collect::<Vec<_>>(), [(0, database, 0)]);
    assert_eq!(state.history.single_log_high, after);
    assert!(certificate::verify_handoff_predecessor(&page, database, after - 1, &boundary, window, &mut state).is_err());
    let mut later = boundary.clone();
    later.boundary.as_mut().unwrap().first_placement = false;
    assert!(certificate::verify_handoff_predecessor(&page, database, after, &later, window, &mut state).is_err());
    let mut undone = boundary;
    undone.undone.push(UndoneLeaf { cap_version: after - 1, marker_version: after });
    assert!(certificate::verify_handoff_predecessor(&page, database, after, &undone, window, &mut state).is_err());
}
